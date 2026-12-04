package host

import (
	"context"
	"crypto/ed25519"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/lanyulei/reborn/backend/kit/plugin"
	"github.com/lanyulei/reborn/backend/kit/plugin/internal/protocol"
)

// policy 故障处理的时间参数。包内固定；测试里会调小。
type policy struct {
	// backoffBase / backoffMax 崩溃或启动失败后，下一次允许拉起之前的等待：base × 2^(连续失败数-1)，封顶 max。
	backoffBase time.Duration
	backoffMax  time.Duration
	// stableAfter 进程存活超过这么久再崩溃，连续失败数从头算。
	stableAfter time.Duration
	// crashWindow / crashLimit / quarantine 在 crashWindow 内失败 crashLimit 次的包被隔离 quarantine 这么久。
	crashWindow time.Duration
	crashLimit  int
	quarantine  time.Duration
	// hangThreshold 连续这么多次调用超时，进程按卡死处理。
	hangThreshold int32
	// stopGrace 要求进程优雅退出后等待的时长，之后强杀。
	stopGrace time.Duration
	// maxDrain 摘下进程后等待在途调用结束的时长上限。
	maxDrain time.Duration
}

var defaultPolicy = policy{
	backoffBase:   200 * time.Millisecond,
	backoffMax:    30 * time.Second,
	stableAfter:   time.Minute,
	crashWindow:   time.Minute,
	crashLimit:    5,
	quarantine:    5 * time.Minute,
	hangThreshold: 3,
	stopGrace:     5 * time.Second,
	maxDrain:      30 * time.Second,
}

// Manager 宿主侧的插件管理器：加载、按需拉起、监管、限额、热替换插件包，并把调用路由到对应进程。
// 并发安全。用完必须 Close。
type Manager struct {
	log          *slog.Logger
	binDir       string
	runDir       string
	trusted      []ed25519.PublicKey
	maxProcs     int32
	cgroupParent string
	isolation    Isolation
	sample       time.Duration
	pol          policy
	lockFile     *os.File

	// mu 保护 bundles、routes、closed。
	mu      sync.RWMutex
	bundles map[string]*bundle
	routes  map[string]*bundle // 插件名 → 所属的包
	closed  bool

	// live 存活（含正在拉起）的进程数。
	live atomic.Int32
	// seq cgroup 子组命名用的序号。
	seq atomic.Uint64
	// wg 管理器派生的全部 goroutine：看门狗、每个进程的等待与输出读取、空闲回收。Close 等它们结束。
	wg   sync.WaitGroup
	stop chan struct{}
}

// NewManager 创建管理器并启动看门狗。o.Dir 由它独占：加排他锁（已被占用则失败），并清空其中遗留的内容。
func NewManager(o Options) (*Manager, error) {
	if o.Dir == "" {
		return nil, errors.New("plugin: Options.Dir is required")
	}
	dir, err := filepath.Abs(o.Dir)
	if err != nil {
		return nil, err
	}
	m := &Manager{
		log:          o.Logger,
		binDir:       filepath.Join(dir, "bin"),
		runDir:       filepath.Join(dir, "run"),
		trusted:      slices.Clone(o.TrustedKeys),
		maxProcs:     int32(min(max(o.MaxProcesses, 0), 1<<20)),
		cgroupParent: o.CgroupParent,
		isolation:    IsolationWatchdog,
		sample:       o.SampleInterval,
		pol:          defaultPolicy,
		bundles:      make(map[string]*bundle),
		routes:       make(map[string]*bundle),
		stop:         make(chan struct{}),
	}
	if m.log == nil {
		m.log = slog.Default()
	}
	if m.maxProcs == 0 {
		m.maxProcs = defaultMaxProcesses
	}
	if m.sample <= 0 {
		m.sample = defaultSampleInterval
	}
	// 运行目录形如 <dir>/run/p<随机数>/s，留出 24 个字符。
	if len(m.runDir)+24 > maxSocketPath {
		return nil, fmt.Errorf("plugin: Options.Dir %q is too long for a unix socket path", dir)
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("plugin: create dir: %w", err)
	}
	lock, err := os.OpenFile(filepath.Join(dir, "lock"), os.O_CREATE|os.O_RDWR, 0o600) //nolint:gosec // 路径来自宿主配置
	if err != nil {
		return nil, fmt.Errorf("plugin: open lock: %w", err)
	}
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = lock.Close()
		return nil, fmt.Errorf("plugin: %s is in use by another manager: %w", dir, err)
	}
	m.lockFile = lock
	for _, d := range []string{m.binDir, m.runDir} {
		if err := os.RemoveAll(d); err == nil {
			err = os.Mkdir(d, 0o700)
			if err == nil {
				continue
			}
		}
		_ = lock.Close()
		return nil, fmt.Errorf("plugin: prepare %s: %w", d, err)
	}

	switch {
	case o.CgroupParent != "":
		err := prepareCgroupParent(o.CgroupParent)
		if err == nil {
			m.isolation = IsolationCgroup
			break
		}
		if o.RequireCgroup {
			_ = lock.Close()
			return nil, err
		}
		m.log.Warn("plugin: cgroup unavailable, falling back to watchdog isolation", "error", err)
	case o.RequireCgroup:
		_ = lock.Close()
		return nil, errors.New("plugin: RequireCgroup is set but Options.CgroupParent is empty")
	}

	m.wg.Add(1)
	go m.watch()
	return m, nil
}

// Isolation 实际生效的资源隔离强度。
func (m *Manager) Isolation() Isolation { return m.isolation }

// Load 加载一个插件包；同名的包已存在时是替换（热替换）。
//
// 新包只做准入（复制、核对摘要与签名、登记路由），进程在首次调用或 Warm 时才拉起；
// spec.Probe 为 true 时则立即拉起并握手，失败就不登记；握手通过后这个预检进程随即停掉，
// 进程仍在首次调用时才常驻（正在运行的包被替换时例外：新进程直接接替旧进程）。
// 替换时若旧进程正在运行：先拉起新进程，握手成功才切换，旧进程处理完在途调用后退出，Load 在旧进程退出后返回；
// 新进程起不来则返回错误，旧版本原样继续服务。替换成功会清掉这个包的退避与隔离状态。
func (m *Manager) Load(ctx context.Context, spec Spec) error {
	spec, err := spec.normalize()
	if err != nil {
		return err
	}
	if len(m.trusted) > 0 && len(spec.Signature) == 0 {
		return fmt.Errorf("plugin: %s: signature is required", spec.Name)
	}
	m.mu.RLock()
	closed := m.closed
	m.mu.RUnlock()
	if closed {
		return plugin.ErrClosed
	}
	bin, err := install(m.binDir, spec, m.trusted)
	if err != nil {
		return err
	}

	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		m.discardBinary(spec.Name, bin)
		return plugin.ErrClosed
	}
	for _, name := range spec.Plugins {
		if owner := m.routes[name]; owner != nil && owner.name != spec.Name {
			m.mu.Unlock()
			m.discardBinary(spec.Name, bin)
			return fmt.Errorf("plugin: %q is already provided by bundle %q", name, owner.name)
		}
	}
	b := m.bundles[spec.Name]
	isNew := b == nil
	if isNew {
		b = &bundle{name: spec.Name, op: make(chan struct{}, 1), spec: spec, bin: bin}
		m.bundles[spec.Name] = b
	}
	var added []string
	for _, name := range spec.Plugins {
		if m.routes[name] == nil {
			m.routes[name] = b
			added = append(added, name)
		}
	}
	m.mu.Unlock()
	if isNew && !spec.Probe {
		m.log.Info("plugin bundle loaded", "bundle", spec.Name, "version", spec.Version, "plugins", spec.Plugins)
		return nil
	}

	// 替换，或带预检的加载。失败时撤回新登记的路由与新副本；新包连同登记一起撤回。
	rollback := func(err error) error {
		m.mu.Lock()
		for _, name := range added {
			if m.routes[name] == b {
				delete(m.routes, name)
			}
		}
		if isNew && m.bundles[spec.Name] == b {
			delete(m.bundles, spec.Name)
		}
		m.mu.Unlock()
		if isNew {
			// 登记期间已经拿到这个包的调用不再拉起它。
			b.mu.Lock()
			b.removed = true
			b.mu.Unlock()
			_ = os.Remove(bin)
		} else {
			m.discardBinary(spec.Name, bin)
		}
		return err
	}
	if err := b.lock(ctx); err != nil {
		return rollback(err)
	}
	defer b.unlock()
	b.mu.Lock()
	old, oldSpec, oldBin, removed := b.proc, b.spec, b.bin, b.removed
	b.mu.Unlock()
	if removed {
		return rollback(fmt.Errorf("plugin: bundle %q was unloaded concurrently", spec.Name))
	}
	keeping := ""
	if !isNew {
		keeping = fmt.Sprintf(", keeping %q", oldSpec.Version)
	}
	var next *process
	if old != nil || spec.Probe {
		if old != nil {
			m.live.Add(1) // 新旧进程短暂并存：替换不受进程数上限约束
		} else if err := m.reserve(ctx, b); err != nil {
			return rollback(fmt.Errorf("plugin: %s: cannot verify the new version%s: %w", spec.Name, keeping, err))
		}
		if next, err = m.startProcess(b, spec, bin); err != nil {
			return rollback(fmt.Errorf("plugin: %s: new version failed to start%s: %w", spec.Name, keeping, err))
		}
	}
	b.mu.Lock()
	if next != nil && !next.alive() {
		b.mu.Unlock()
		return rollback(fmt.Errorf("plugin: %s: new version exited right after start%s", spec.Name, keeping))
	}
	b.spec, b.bin = spec, bin
	if next != nil && old != nil {
		b.proc = next
		b.starts++
		b.lastUsed = time.Now()
		next = nil
	}
	b.clearFailures()
	b.mu.Unlock()
	if next != nil {
		// 原本没有进程在跑（新包、未运行或停用中的包）：预检完就停掉，保持按需拉起——
		// 否则每个登记的包都会常驻一个进程。
		next.retire(ctx)
	}

	if isNew {
		m.log.Info("plugin bundle loaded", "bundle", spec.Name, "version", spec.Version, "plugins", spec.Plugins)
		return nil
	}
	m.mu.Lock()
	for _, name := range oldSpec.Plugins {
		if !slices.Contains(spec.Plugins, name) && m.routes[name] == b {
			delete(m.routes, name)
		}
	}
	m.mu.Unlock()
	m.log.Info("plugin bundle replaced", "bundle", spec.Name, "from", oldSpec.Version, "to", spec.Version, "plugins", spec.Plugins)
	if old != nil {
		old.retire(ctx)
	}
	if oldBin != bin {
		_ = os.Remove(oldBin)
	}
	return nil
}

// discardBinary 删除一份没用上的可执行文件副本。内容相同的版本副本同名：包 name 正在用它时不删。
func (m *Manager) discardBinary(name, bin string) {
	m.mu.RLock()
	b := m.bundles[name]
	m.mu.RUnlock()
	if b != nil {
		b.mu.Lock()
		inUse := b.bin == bin
		b.mu.Unlock()
		if inUse {
			return
		}
	}
	_ = os.Remove(bin)
}

// Unload 卸载一个插件包：摘掉路由，等在途调用结束后停掉进程。包不存在返回 plugin.ErrNotFound。
func (m *Manager) Unload(ctx context.Context, name string) error {
	m.mu.RLock()
	b := m.bundles[name]
	m.mu.RUnlock()
	if b == nil {
		return fmt.Errorf("%w: bundle %s", plugin.ErrNotFound, name)
	}
	if err := b.lock(ctx); err != nil {
		return err
	}
	defer b.unlock()
	m.mu.Lock()
	if m.bundles[name] == b {
		delete(m.bundles, name)
	}
	for pluginName, owner := range m.routes {
		if owner == b {
			delete(m.routes, pluginName)
		}
	}
	m.mu.Unlock()
	if p, bin := b.detach(); p != nil || bin != "" {
		if p != nil {
			p.retire(ctx)
		}
		_ = os.Remove(bin)
	}
	m.log.Info("plugin bundle unloaded", "bundle", name)
	return nil
}

// bundle 按包名查找已加载的包。
func (m *Manager) bundle(name string) (*bundle, error) {
	m.mu.RLock()
	b, closed := m.bundles[name], m.closed
	m.mu.RUnlock()
	if closed {
		return nil, plugin.ErrClosed
	}
	if b == nil {
		return nil, fmt.Errorf("%w: bundle %s", plugin.ErrNotFound, name)
	}
	return b, nil
}

// Warm 确保包 name 的进程已经拉起（加载后自检、预热用）。
func (m *Manager) Warm(ctx context.Context, name string) error {
	b, err := m.bundle(name)
	if err != nil {
		return err
	}
	p, err := m.acquire(ctx, b)
	if err != nil {
		return err
	}
	p.active.Add(-1)
	return nil
}

// Disable 停用包 name：保留登记与路由，等在途调用结束后停掉进程，之后对它的调用返回 plugin.ErrDisabled，
// 直到 Enable。已停用时是空操作。停用状态只在内存里：管理器重建后要由调用方重新设置。
func (m *Manager) Disable(ctx context.Context, name string) error {
	b, err := m.bundle(name)
	if err != nil {
		return err
	}
	if err := b.lock(ctx); err != nil {
		return err
	}
	defer b.unlock()
	b.mu.Lock()
	if b.removed {
		b.mu.Unlock()
		return fmt.Errorf("%w: bundle %s", plugin.ErrNotFound, name)
	}
	already := b.disabled
	p := b.proc
	b.proc, b.disabled = nil, true
	b.mu.Unlock()
	if p != nil {
		p.retire(ctx)
	}
	if !already {
		m.log.Info("plugin bundle disabled", "bundle", name)
	}
	return nil
}

// Enable 启用包 name，并清掉它的退避与隔离状态。进程在下一次调用或 Warm 时拉起。未停用时只清状态。
func (m *Manager) Enable(ctx context.Context, name string) error {
	b, err := m.bundle(name)
	if err != nil {
		return err
	}
	if err := b.lock(ctx); err != nil {
		return err
	}
	defer b.unlock()
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.removed {
		return fmt.Errorf("%w: bundle %s", plugin.ErrNotFound, name)
	}
	if b.disabled {
		m.log.Info("plugin bundle enabled", "bundle", name)
	}
	b.disabled = false
	b.clearFailures()
	return nil
}

// Restart 用当前规格重新拉起包 name 的进程，返回时新进程已在服务，退避与隔离状态已清掉。
// 原进程在运行时与热替换相同：新进程握手成功才切换，旧进程处理完在途调用后退出，期间不丢调用；
// 新进程起不来则返回错误，旧进程原样继续服务。原本没有进程时就是拉起一个。包已停用返回 plugin.ErrDisabled。
func (m *Manager) Restart(ctx context.Context, name string) error {
	b, err := m.bundle(name)
	if err != nil {
		return err
	}
	if err := b.lock(ctx); err != nil {
		return err
	}
	defer b.unlock()
	b.mu.Lock()
	old, spec, bin, removed, disabled := b.proc, b.spec, b.bin, b.removed, b.disabled
	b.mu.Unlock()
	switch {
	case removed:
		return fmt.Errorf("%w: bundle %s", plugin.ErrNotFound, name)
	case disabled:
		return fmt.Errorf("%w: bundle %s", plugin.ErrDisabled, name)
	case old != nil:
		m.live.Add(1) // 新旧进程短暂并存：不受进程数上限约束
	default:
		if err := m.reserve(ctx, b); err != nil {
			return err
		}
	}
	next, err := m.startProcess(b, spec, bin)
	if err != nil {
		return fmt.Errorf("%w: %s: restart failed: %v", plugin.ErrUnavailable, name, err)
	}
	b.mu.Lock()
	if !next.alive() {
		b.mu.Unlock()
		return fmt.Errorf("%w: %s exited right after restart", plugin.ErrUnavailable, name)
	}
	b.proc = next
	b.starts++
	b.lastUsed = time.Now()
	b.clearFailures()
	b.mu.Unlock()
	m.log.Info("plugin process restarted", "bundle", name, "version", spec.Version, "pid", next.pid)
	if old != nil {
		old.retire(ctx)
	}
	return nil
}

// Call 调用插件 name 的方法 method，req 与返回值是双方约定编码的原始字节。
//
// 错误（errors.Is / errors.As）：*Error 是插件返回的业务错误；plugin.ErrNotFound、plugin.ErrUnavailable（可重试）、
// plugin.ErrTimeout、plugin.ErrTooLarge、plugin.ErrDisabled、plugin.ErrClosed 见各自的说明；调用方的 ctx 结束时返回 ctx 的错误。
// 进程尚未运行时这次调用负责拉起它，最多多等 Spec.StartTimeout。
func (m *Manager) Call(ctx context.Context, name, method string, req []byte) ([]byte, error) {
	m.mu.RLock()
	b, closed := m.routes[name], m.closed
	m.mu.RUnlock()
	if closed {
		return nil, plugin.ErrClosed
	}
	if b == nil {
		return nil, fmt.Errorf("%w: %s", plugin.ErrNotFound, name)
	}
	if !protocol.ValidName(method) {
		return nil, fmt.Errorf("plugin: invalid method name %q", method)
	}
	p, err := m.acquire(ctx, b)
	if err != nil {
		return nil, err
	}
	defer p.active.Add(-1)
	if int64(len(req)) > p.spec.MaxRequestBytes {
		return nil, fmt.Errorf("%w: request to %s", plugin.ErrTooLarge, name)
	}
	return p.call(ctx, name, method, req)
}

// acquire 取得包 b 的进程并给它的 active 加一；没有进程时拉起一个。
func (m *Manager) acquire(ctx context.Context, b *bundle) (*process, error) {
	if p := b.current(); p != nil {
		return p, nil
	}
	if err := b.lock(ctx); err != nil {
		return nil, err
	}
	defer b.unlock()
	if p := b.current(); p != nil {
		return p, nil
	}
	spec, bin, err := b.startGate(time.Now())
	if err != nil {
		return nil, err
	}
	if err := m.reserve(ctx, b); err != nil {
		return nil, err
	}
	p, err := m.startProcess(b, spec, bin)
	if err != nil {
		b.fail(time.Now(), 0, "start failed: "+err.Error(), m.pol)
		m.log.Warn("plugin process failed to start", "bundle", spec.Name, "version", spec.Version, "error", err)
		return nil, fmt.Errorf("%w: %s: %v", plugin.ErrUnavailable, spec.Name, err)
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if !p.alive() {
		// 握手之后、挂上之前就退出了：退出清理已经记过账。
		return nil, fmt.Errorf("%w: %s exited right after start", plugin.ErrUnavailable, spec.Name)
	}
	b.proc = p
	b.starts++
	b.lastUsed = time.Now()
	p.active.Add(1)
	m.log.Info("plugin process started", "bundle", spec.Name, "version", spec.Version, "pid", p.pid)
	return p, nil
}

// reserve 占一个进程名额。满了就停掉空闲最久的那个进程腾位置；没有空闲的则失败。
func (m *Manager) reserve(ctx context.Context, self *bundle) error {
	for {
		n := m.live.Load()
		if n < m.maxProcs {
			if m.live.CompareAndSwap(n, n+1) {
				return nil
			}
			continue
		}
		if !m.evictIdle(ctx, self) {
			return fmt.Errorf("%w: process limit %d reached and none is idle", plugin.ErrUnavailable, m.maxProcs)
		}
	}
}

// evictIdle 停掉一个空闲的进程（self 除外），返回是否停掉了一个。按空闲时间从久到近逐个尝试：
// 排在前面的那个正被别的操作占着、或刚好又有了调用，就试下一个，而不是放弃。
func (m *Manager) evictIdle(ctx context.Context, self *bundle) bool {
	m.mu.RLock()
	type candidate struct {
		b        *bundle
		lastUsed time.Time
	}
	candidates := make([]candidate, 0, len(m.bundles))
	for _, b := range m.bundles {
		if b == self {
			continue
		}
		b.mu.Lock()
		if b.proc != nil && b.proc.active.Load() == 0 {
			candidates = append(candidates, candidate{b: b, lastUsed: b.lastUsed})
		}
		b.mu.Unlock()
	}
	m.mu.RUnlock()
	sort.Slice(candidates, func(i, j int) bool { return candidates[i].lastUsed.Before(candidates[j].lastUsed) })
	for _, c := range candidates {
		if !c.b.tryLock() {
			continue
		}
		p := c.b.detachIdle()
		if p == nil {
			c.b.unlock()
			continue
		}
		m.log.Info("plugin process evicted to make room", "bundle", c.b.name, "pid", p.pid)
		p.retire(ctx)
		c.b.unlock()
		return true
	}
	return false
}

// watch 看门狗循环：管理器的唯一后台循环，Close 时结束。
func (m *Manager) watch() {
	defer m.wg.Done()
	t := time.NewTicker(m.sample)
	defer t.Stop()
	for {
		select {
		case <-m.stop:
			return
		case <-t.C:
			m.sweep(time.Now())
		}
	}
}

// sweep 一轮巡视：回收空闲进程，采样内存并杀掉超限的。
func (m *Manager) sweep(now time.Time) {
	m.mu.RLock()
	bundles := make([]*bundle, 0, len(m.bundles))
	for _, b := range m.bundles {
		bundles = append(bundles, b)
	}
	m.mu.RUnlock()

	var (
		procs []*process
		pids  []int
	)
	for _, b := range bundles {
		b.mu.Lock()
		p := b.proc
		idle := p != nil && p.spec.IdleTimeout > 0 && p.active.Load() == 0 && now.Sub(b.lastUsed) >= p.spec.IdleTimeout
		b.mu.Unlock()
		switch {
		case p == nil:
		case idle && b.tryLock():
			if victim := b.detachIdle(); victim != nil {
				m.log.Info("plugin process idle, stopping", "bundle", b.name, "pid", victim.pid)
				// 停进程可能要等到强杀：放到单独的 goroutine 里，不耽误本轮的内存检查。
				// 它在进程退出后结束（retire 有时限），期间一直持有这个包的操作锁。
				m.wg.Go(func() {
					defer b.unlock()
					victim.retire(context.Background())
				})
			} else {
				b.unlock()
			}
		default:
			procs = append(procs, p)
			pids = append(pids, p.pid)
		}
	}
	if len(pids) == 0 {
		return
	}
	rss := sampleRSS(pids)
	for _, p := range procs {
		n, ok := rss[p.pid]
		if !ok {
			continue
		}
		p.rss.Store(n)
		// cgroup 下由内核按整组强制，这里只采样供 Status 展示。
		if m.isolation == IsolationWatchdog && n > p.spec.Limits.MemoryBytes {
			m.log.Warn("plugin process over memory limit, killing", "bundle", p.spec.Name, "pid", p.pid, "rss", n, "limit", p.spec.Limits.MemoryBytes)
			p.kill("memory limit exceeded")
		}
	}
}

// Status 一个插件包的当前状态。
type Status struct {
	// Name / Version / Plugins 来自 Spec。
	Name    string
	Version string
	Plugins []string
	// State 取值：running（进程在运行）、stopped（未运行，下次调用时拉起）、
	// backoff（刚失败过，退避中）、quarantined（反复失败，隔离中）、disabled（已停用）。
	State string
	// PID 进程号；未运行为 0。
	PID int
	// Active 在途调用数。
	Active int64
	// MemoryBytes 最近一次采样的常驻内存；未运行或尚未采样为 0。
	MemoryBytes int64
	// Starts 累计拉起次数。
	Starts int
	// LastError 最近一次失败的原因；替换成功后清空。
	LastError string
}

// 插件包的状态（Status.State）。
const (
	StateRunning     = "running"
	StateStopped     = "stopped"
	StateBackoff     = "backoff"
	StateQuarantined = "quarantined"
	StateDisabled    = "disabled"
)

// Status 全部插件包的状态，按包名排序。
func (m *Manager) Status() []Status {
	m.mu.RLock()
	bundles := make([]*bundle, 0, len(m.bundles))
	for _, b := range m.bundles {
		bundles = append(bundles, b)
	}
	m.mu.RUnlock()
	now := time.Now()
	out := make([]Status, 0, len(bundles))
	for _, b := range bundles {
		out = append(out, b.status(now))
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

// Close 关闭管理器：拒绝新的加载与调用，等在途调用结束后停掉全部进程（ctx 结束则立即强杀），
// 返回时没有任何插件进程与后台 goroutine 残留。可重复调用。
func (m *Manager) Close(ctx context.Context) error {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return nil
	}
	m.closed = true
	bundles := make([]*bundle, 0, len(m.bundles))
	for _, b := range m.bundles {
		bundles = append(bundles, b)
	}
	m.mu.Unlock()
	close(m.stop)

	var stopping sync.WaitGroup
	for _, b := range bundles {
		stopping.Go(func() {
			// 不带 ctx 地等操作锁：持锁的一方（拉起、替换、回收）都有时限。
			b.op <- struct{}{}
			defer b.unlock()
			if p, _ := b.detach(); p != nil {
				p.retire(ctx)
			}
		})
	}
	stopping.Wait()
	m.wg.Wait()
	_ = os.RemoveAll(m.binDir)
	_ = os.RemoveAll(m.runDir)
	return m.lockFile.Close()
}

// bundle 一个已加载的插件包及其运行状态。
type bundle struct {
	name string
	// op 操作锁（容量 1 的信道，可随 ctx 放弃等待）：拉起、替换、停止这些慢操作互斥。
	// 持有它时可以再取 mu，反过来不行；不同包的操作锁之间只允许 tryLock。
	op chan struct{}

	// mu 保护以下字段。
	mu   sync.Mutex
	spec Spec
	bin  string
	// proc 当前进程；nil 表示未运行。只在持有 op 时由 nil 变为非 nil。
	proc *process
	// removed 包已卸载或管理器已关闭：不再拉起。
	removed bool
	// disabled 包已停用：不拉起进程，调用返回 plugin.ErrDisabled。为 true 时 proc 恒为 nil。
	disabled bool
	lastUsed time.Time
	starts   int
	lastErr  string
	// failures 连续失败数；recent 是 crashWindow 内各次失败的时刻。
	failures         int
	recent           []time.Time
	notBefore        time.Time
	quarantinedUntil time.Time
}

func (b *bundle) lock(ctx context.Context) error {
	select {
	case b.op <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (b *bundle) tryLock() bool {
	select {
	case b.op <- struct{}{}:
		return true
	default:
		return false
	}
}

func (b *bundle) unlock() { <-b.op }

// current 当前进程（active 已加一）；未运行返回 nil。
func (b *bundle) current() *process {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.proc == nil {
		return nil
	}
	b.proc.active.Add(1)
	b.lastUsed = time.Now()
	return b.proc
}

// startGate 现在能否拉起进程；能则返回当前的规格与可执行文件。持有 op 时调用。
func (b *bundle) startGate(now time.Time) (Spec, string, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	switch {
	case b.removed:
		return Spec{}, "", fmt.Errorf("%w: bundle %s is unloaded", plugin.ErrUnavailable, b.name)
	case b.disabled:
		return Spec{}, "", fmt.Errorf("%w: bundle %s", plugin.ErrDisabled, b.name)
	case now.Before(b.quarantinedUntil):
		return Spec{}, "", fmt.Errorf("%w: bundle %s is quarantined after repeated failures (%s)", plugin.ErrUnavailable, b.name, b.lastErr)
	case now.Before(b.notBefore):
		return Spec{}, "", fmt.Errorf("%w: bundle %s is backing off after a failure (%s)", plugin.ErrUnavailable, b.name, b.lastErr)
	}
	return b.spec, b.bin, nil
}

// clearFailures 清掉退避与隔离状态。持有 mu 时调用。
func (b *bundle) clearFailures() {
	b.failures, b.recent, b.notBefore, b.quarantinedUntil, b.lastErr = 0, nil, time.Time{}, time.Time{}, ""
}

// detach 摘下进程并标记包不再可用（卸载、关闭）；返回摘下的进程（可能为 nil）与可执行文件。持有 op 时调用。
func (b *bundle) detach() (*process, string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	p := b.proc
	b.proc, b.removed = nil, true
	return p, b.bin
}

// detachIdle 当前进程没有在途调用时把它摘下并返回，否则返回 nil。持有 op 时调用。
func (b *bundle) detachIdle() *process {
	b.mu.Lock()
	defer b.mu.Unlock()
	p := b.proc
	if p == nil || p.active.Load() != 0 {
		return nil
	}
	b.proc = nil
	return p
}

// onExit 进程 p 退出时由它的等待 goroutine 调用。
func (b *bundle) onExit(p *process, reason string) {
	now := time.Now()
	if !p.expected.Load() {
		if reason == "" {
			reason = "process crashed"
			if p.waitErr != nil {
				reason += ": " + p.waitErr.Error()
			}
		}
		b.fail(now, now.Sub(p.startedAt), reason, p.m.pol)
	}
	b.mu.Lock()
	if b.proc == p {
		b.proc = nil
	}
	b.mu.Unlock()
}

// fail 记一次失败（崩溃、被杀、启动失败），推进退避与隔离。uptime 是进程存活了多久（启动失败为 0）。
func (b *bundle) fail(now time.Time, uptime time.Duration, reason string, pol policy) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if uptime >= pol.stableAfter {
		b.failures = 0
	}
	b.failures++
	b.lastErr = reason
	b.notBefore = now.Add(min(pol.backoffBase<<min(b.failures-1, 16), pol.backoffMax))
	recent := b.recent[:0]
	for _, t := range b.recent {
		if now.Sub(t) < pol.crashWindow {
			recent = append(recent, t)
		}
	}
	b.recent = append(recent, now)
	if len(b.recent) >= pol.crashLimit {
		b.quarantinedUntil = now.Add(pol.quarantine)
		b.recent = nil
	}
}

func (b *bundle) status(now time.Time) Status {
	b.mu.Lock()
	defer b.mu.Unlock()
	s := Status{
		Name: b.name, Version: b.spec.Version, Plugins: slices.Clone(b.spec.Plugins),
		State: StateStopped, Starts: b.starts, LastError: b.lastErr,
	}
	switch {
	case b.disabled:
		s.State = StateDisabled
	case b.proc != nil:
		s.State, s.PID = StateRunning, b.proc.pid
		s.Active, s.MemoryBytes = b.proc.active.Load(), b.proc.rss.Load()
	case now.Before(b.quarantinedUntil):
		s.State = StateQuarantined
	case now.Before(b.notBefore):
		s.State = StateBackoff
	}
	return s
}
