package pluginhost

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/lanyulei/reborn/backend/kit/plugin"
	"github.com/lanyulei/reborn/backend/kit/plugin/host"
)

// Bundle 登记表里一个插件包的期望状态（plugin_bundle 一行加上它的 plugin_item）。
type Bundle struct {
	ID        string
	Name      string
	Version   string
	FileName  string
	SHA256    string
	Signature []byte
	// Items 登记的插件（名称、展示名、资源类型）：加载时与进程自报的清单逐项核对。
	Items      []ManifestPlugin
	Limits     Limits
	Enabled    bool
	Revision   int64
	RestartSeq int64
}

// InstanceState 一个插件包在本实例上的实际状态（plugin_instance 一行）。
type InstanceState struct {
	BundleID    string
	Revision    int64
	Version     string
	State       string
	PID         int
	Starts      int
	MemoryBytes int64
	LastError   string
}

// HostInfo 宿主实例的心跳内容（plugin_host 一行）。
type HostInfo struct {
	InstanceID string
	Group      string
	// BootID 进程启动时生成的随机串。
	BootID            string
	Isolation         host.Isolation
	SignatureRequired bool
	// Seen 本进程此前是否已经成功上报过心跳。为 true 时若发现这一行被别的 BootID 改写过，
	// 说明另有一个在线进程在用同一个实例标识。
	Seen bool
}

// Store 登记表的读写（PGStore 实现）。
type Store interface {
	// Desired 返回分组 group 下全部插件包的期望状态（含停用的）。
	Desired(ctx context.Context, group string) ([]Bundle, error)
	// Report 以 states 整体覆盖实例 instanceID 在分组 group 下的状态行。
	Report(ctx context.Context, instanceID, group string, isolation host.Isolation, states []InstanceState) error
	// Heartbeat 上报心跳，返回是否检测到实例标识冲突（见 HostInfo.Seen）。
	Heartbeat(ctx context.Context, info HostInfo) (conflict bool, err error)
	// ReportDiscoveries 以 found 整体覆盖实例 instanceID 发现的文件。
	ReportDiscoveries(ctx context.Context, instanceID, group string, found []Discovery) error
}

// Options Host 的配置。
type Options struct {
	// Group 本宿主加载哪个分组的插件包（必填）。
	Group string
	// InstanceID 本实例的标识，上报状态用（必填）。同一时刻不应有两个实例共用一个标识。
	InstanceID string
	// SourceDir 本机的插件文件目录（必填）：登记表里的 file_name 相对于它。
	SourceDir string
	// Manager 插件管理器（必填）。Host 不负责关闭它。
	Manager *host.Manager
	// Store 登记表（必填）。
	Store Store
	// Defaults 本分组的缺省上限：登记表里没有设置的项取这里的值，这里也没有设置的取 kit/plugin/host 的缺省值。
	// 各分组的调用形态不同（采集器一次调用要翻一页云接口，比通知渠道慢得多），缺省值由宿主服务给。
	Defaults Limits
	// TrustedKeys 受信的 ed25519 公钥（与 Manager 用的是同一组）：用来给发现的文件验签。
	TrustedKeys []ed25519.PublicKey
	// Logger 日志；nil 取 slog.Default()。
	Logger *slog.Logger
}

const (
	// loadRetryBase / loadRetryMax 某个规格版本加载失败后，下一次重试之前的等待：base × 2^(失败数-1)，封顶 max。
	// 加载失败多半是「文件还没放到这台机器上」或摘要不符，隔几秒就重试只会刷日志。
	loadRetryBase = 5 * time.Second
	loadRetryMax  = 5 * time.Minute
)

// applied 一个插件包在本实例上已经生效到哪一步。
type applied struct {
	id string
	// revision / version 已成功加载的规格版本；0 表示还没有成功加载过。
	revision int64
	version  string
	// disabled 登记表里这个包当前是不是停用的（期望状态）。
	disabled bool
	// enabled / restartSeq 已对齐到的启停状态与重启序号。
	enabled    bool
	restartSeq int64
	// loadedNames 已加载的规格提供的插件名；names 是其中当前可调用的（包停用时为空）。
	loadedNames []string
	names       []string
	// failedRevision 最近一次加载失败的规格版本；failures、retryAt、lastErr 是它的重试状态。
	failedRevision int64
	failures       int
	retryAt        time.Time
	lastErr        string
}

// Host 让一个 host.Manager 跟随登记表：Sync 做一轮比对，由调用方放进周期循环（kit/loop）里。
// 登记表读不到时保持现状——已加载的插件照常服务，正确性不依赖数据库在线。
type Host struct {
	group     string
	instance  string
	sourceDir string
	m         *host.Manager
	store     Store
	log       *slog.Logger
	now       func() time.Time

	bootID            string
	signatureRequired bool
	defaults          Limits

	// mu 串行化 Sync，并保护以下字段。
	mu sync.Mutex
	// applied 包名 → 生效状态。
	applied map[string]*applied
	scanner *scanner
	// states / found 上一次成功写入的状态与发现结果，statesAt / foundAt 是写入时刻（零值 = 需要重写）。
	states   []InstanceState
	statesAt time.Time
	found    []Discovery
	foundAt  time.Time
	// seen 本进程是否已经成功上报过心跳；conflict 是最近一次心跳的冲突检测结果。
	seen     bool
	conflict bool
}

// New new a Host.
func New(o Options) (*Host, error) {
	switch {
	case !ValidGroup(o.Group):
		return nil, fmt.Errorf("pluginhost: unknown group %q", o.Group)
	case o.InstanceID == "" || len(o.InstanceID) > 128:
		return nil, errors.New("pluginhost: InstanceID is required and at most 128 characters")
	case o.SourceDir == "":
		return nil, errors.New("pluginhost: SourceDir is required")
	case o.Manager == nil || o.Store == nil:
		return nil, errors.New("pluginhost: Manager and Store are required")
	}
	if err := o.Defaults.Validate(); err != nil {
		return nil, fmt.Errorf("pluginhost: Options.Defaults: %w", err)
	}
	if o.Logger == nil {
		o.Logger = slog.Default()
	}
	boot := make([]byte, 12)
	if _, err := rand.Read(boot); err != nil {
		return nil, fmt.Errorf("pluginhost: generate boot id: %w", err)
	}
	return &Host{
		group: o.Group, instance: o.InstanceID, sourceDir: o.SourceDir, m: o.Manager, store: o.Store,
		log: o.Logger.With("plugin_group", o.Group), now: time.Now, applied: make(map[string]*applied),
		bootID: hex.EncodeToString(boot), signatureRequired: len(o.TrustedKeys) > 0, defaults: o.Defaults,
		scanner: newScanner(o.SourceDir, o.TrustedKeys),
	}, nil
}

// Loaded 本实例当前可调用的插件名（已加载且启用的包提供的），升序。业务侧据此判断「这个任务本实例能不能做」。
func (h *Host) Loaded() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	var out []string
	for _, a := range h.applied {
		out = append(out, a.names...)
	}
	slices.Sort(out)
	return out
}

// Conflict 报告最近一次心跳是否发现另有在线进程在用同一个实例标识。
func (h *Host) Conflict() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.conflict
}

// Call 调用本宿主加载的插件（host.Manager.Call 的直通）。
func (h *Host) Call(ctx context.Context, name, method string, req []byte) ([]byte, error) {
	return h.m.Call(ctx, name, method, req)
}

// Sync 做一轮比对：把本实例的插件包对齐到登记表，然后上报实际状态。返回本轮生效的变更数。
// 只有读登记表失败才返回错误；单个包的失败记在它自己的状态里，不影响其他包。
func (h *Host) Sync(ctx context.Context) (int, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.heartbeat(ctx)
	h.discover(ctx)
	desired, err := h.store.Desired(ctx, h.group)
	if err != nil {
		return 0, fmt.Errorf("pluginhost: load registry: %w", err)
	}
	changes := 0
	seen := make(map[string]struct{}, len(desired))
	for i := range desired {
		d := &desired[i]
		seen[d.Name] = struct{}{}
		changes += h.apply(ctx, d)
	}
	// 登记表里已经没有的包：卸载。
	for name, a := range h.applied {
		if _, ok := seen[name]; ok {
			continue
		}
		if h.unload(ctx, name, a) {
			delete(h.applied, name)
			changes++
		}
	}
	h.report(ctx)
	return changes, nil
}

// heartbeat 上报心跳并检测实例标识冲突。失败只记日志。
func (h *Host) heartbeat(ctx context.Context) {
	conflict, err := h.store.Heartbeat(ctx, HostInfo{
		InstanceID: h.instance, Group: h.group, BootID: h.bootID, Isolation: h.m.Isolation(),
		SignatureRequired: h.signatureRequired, Seen: h.seen,
	})
	if err != nil {
		h.log.WarnContext(ctx, "plugin host heartbeat failed", "error", err)
		return
	}
	h.seen = true
	if conflict {
		// 两个进程共用一个标识时，它们上报的状态与发现结果会互相覆盖，管理面看到的是混在一起的假象。
		// 插件本身照常工作，但必须改配置（plugin.instance_id）让每个实例的标识不同。
		h.log.ErrorContext(ctx, "plugin instance id is used by another live process: set a distinct plugin.instance_id for each instance",
			"instance", h.instance)
	}
	h.conflict = conflict
}

// discover 扫描本机插件目录并上报发现的文件。失败只记日志：不影响已登记插件的加载。
func (h *Host) discover(ctx context.Context) {
	found, err := h.scanner.scan()
	if err != nil {
		h.log.WarnContext(ctx, "plugin directory scan failed", "dir", h.sourceDir, "error", err)
		return
	}
	now := h.now()
	if !h.foundAt.IsZero() && now.Sub(h.foundAt) < reportRefresh && slices.EqualFunc(found, h.found, Discovery.equal) {
		return // 与上次写入的一样，且写入时间还新
	}
	if err := h.store.ReportDiscoveries(ctx, h.instance, h.group, found); err != nil {
		h.log.WarnContext(ctx, "plugin discovery report failed", "error", err)
		h.foundAt = time.Time{}
		return
	}
	h.found, h.foundAt = found, now
}

// apply 把一个包对齐到期望状态，返回生效的变更数。
func (h *Host) apply(ctx context.Context, d *Bundle) int {
	a := h.applied[d.Name]
	if a != nil && a.id != d.ID {
		// 同名的包被删掉又重建过：按新包处理。
		if !h.unload(ctx, d.Name, a) {
			return 0
		}
		delete(h.applied, d.Name)
		a = nil
	}
	if a == nil {
		// 首次见到：重启序号以当前值为基线（之前的重启请求与本实例无关）；管理器里的新包缺省是启用的。
		a = &applied{id: d.ID, enabled: true, restartSeq: d.RestartSeq}
		h.applied[d.Name] = a
	}
	changes := 0
	now := h.now()
	a.disabled = !d.Enabled

	// 停用的包不加载：加载要拉起进程核对清单，等于运行它的代码，而停用的意思正是「别运行它」。
	// 已经加载的先停掉；停用期间登记表里的规格变更、重启请求都不处理，启用时再按当时的规格加载。
	if !d.Enabled {
		if a.revision != 0 && a.enabled {
			if err := h.m.Disable(ctx, d.Name); err != nil {
				h.log.WarnContext(ctx, "plugin bundle disable failed", "bundle", d.Name, "error", err)
				return changes
			}
			changes++
		}
		a.enabled, a.restartSeq = false, d.RestartSeq
		a.failedRevision, a.failures, a.retryAt, a.lastErr = 0, 0, time.Time{}, ""
		a.names = nil
		return changes
	}

	// 一、规格。失败的版本按退避重试；登记表换了新版本则立即再试。
	if a.revision != d.Revision && (a.failedRevision != d.Revision || !now.Before(a.retryAt)) {
		names, err := h.load(ctx, d)
		if err != nil {
			if a.failedRevision != d.Revision {
				a.failedRevision, a.failures = d.Revision, 0
			}
			a.failures++
			a.retryAt = now.Add(min(loadRetryBase<<min(a.failures-1, 10), loadRetryMax))
			a.lastErr = err.Error()
			h.log.WarnContext(ctx, "plugin bundle load failed", "bundle", d.Name, "version", d.Version, "revision", d.Revision,
				"keeping_revision", a.revision, "retry_at", a.retryAt, "error", err)
		} else {
			h.log.InfoContext(ctx, "plugin bundle applied", "bundle", d.Name, "version", d.Version, "revision", d.Revision)
			if a.revision == 0 {
				a.enabled = true // 第一次进管理器的包本来就是启用的，不用再调 Enable
			}
			a.revision, a.version, a.loadedNames = d.Revision, d.Version, names
			a.failedRevision, a.failures, a.retryAt, a.lastErr = 0, 0, time.Time{}, ""
			changes++
		}
	}
	if a.revision == 0 {
		return changes // 还没有成功加载过：谈不上启用与重启
	}

	// 二、启用。只在状态变化时操作：Enable 会清掉隔离状态，不能每轮都调。
	if !a.enabled {
		if err := h.m.Enable(ctx, d.Name); err != nil {
			h.log.WarnContext(ctx, "plugin bundle enable failed", "bundle", d.Name, "error", err)
			return changes
		}
		a.enabled = true
		changes++
	}
	a.names = a.loadedNames

	// 三、重启。每个序号只执行一次：重启失败（新进程起不来）时旧进程照常服务，再试也是同样的结果。
	if a.restartSeq != d.RestartSeq {
		a.restartSeq = d.RestartSeq
		if err := h.m.Restart(ctx, d.Name); err != nil {
			a.lastErr = "restart failed: " + err.Error()
			h.log.WarnContext(ctx, "plugin bundle restart failed", "bundle", d.Name, "error", err)
		} else {
			a.lastErr = ""
			changes++
		}
	}
	return changes
}

// load 按期望状态加载（或热替换）一个包。
func (h *Host) load(ctx context.Context, d *Bundle) ([]string, error) {
	// 登记表有约束，这里再核一遍：文件名不能带路径，逃不出插件目录。
	if !FileNamePattern.MatchString(d.FileName) || filepath.Base(d.FileName) != d.FileName {
		return nil, fmt.Errorf("pluginhost: invalid file name %q", d.FileName)
	}
	// 登记信息本身要是一份合法的清单，之后拿它与进程握手时自报的清单逐项核对。
	want := &Manifest{Bundle: d.Name, Group: h.group, Version: d.Version, Plugins: d.Items}
	if err := want.Validate(); err != nil {
		return nil, fmt.Errorf("pluginhost: registry entry is not a valid manifest: %w", err)
	}
	if err := d.Limits.Validate(); err != nil {
		return nil, err
	}
	limits := d.Limits.WithDefaults(h.defaults)
	names := make([]string, len(d.Items))
	for i, item := range d.Items {
		names[i] = item.Name
	}
	slices.Sort(names)
	return names, h.m.Load(ctx, host.Spec{
		Name: d.Name, Version: d.Version,
		Path: filepath.Join(h.sourceDir, d.FileName), SHA256: d.SHA256,
		// 签名覆盖可执行文件与清单：这里用登记信息重建清单，登记表里的版本、插件、展示名、资源类型
		// 只要有一项与签名时不同，就验不过。
		Signature: d.Signature, SignedContext: want.Canonical(),
		Plugins: names,
		// 加载时就拉起进程核对：登记信息与程序不符的版本根本不会生效，已有的版本原样保留。
		Probe:  true,
		Verify: func(hs plugin.Handshake) error { return verifyHandshake(want, names, hs) },
		Limits: host.Limits{
			MemoryBytes: limits.MemoryMB << 20,
			CPUs:        limits.CPUs,
			PIDs:        limits.PIDs,
		},
		MaxConcurrency:   limits.MaxConcurrency,
		CallTimeout:      limits.CallTimeout(),
		IdleTimeout:      time.Duration(limits.IdleTimeoutS) * time.Second,
		MaxResponseBytes: limits.MaxResponseMB << 20,
	})
}

// verifyHandshake 核对进程握手时自报的内容：必须带清单，清单与登记信息在规格上完全一致，
// 进程实际注册的插件也恰好是清单里的那些（不多不少）。
func verifyHandshake(want *Manifest, names []string, hs plugin.Handshake) error {
	if len(hs.Meta) == 0 {
		return errors.New("plugin does not describe itself (Serve must be called with WithMeta(pluginhost.Manifest{...}))")
	}
	got, err := DecodeManifest(hs.Meta)
	if err != nil {
		return fmt.Errorf("self-reported manifest: %w", err)
	}
	if diff := want.Diff(got); diff != "" {
		return fmt.Errorf("registry does not match the binary (registry vs binary) — %s", diff)
	}
	if !slices.Equal(hs.Plugins, names) {
		return fmt.Errorf("binary serves plugins %v but its manifest declares %v", hs.Plugins, names)
	}
	return nil
}

// unload 卸载一个包；返回它是否已经不在管理器里。
func (h *Host) unload(ctx context.Context, name string, a *applied) bool {
	if a.revision == 0 {
		return true // 从未加载成功过
	}
	if err := h.m.Unload(ctx, name); err != nil && !errors.Is(err, plugin.ErrNotFound) {
		h.log.WarnContext(ctx, "plugin bundle unload failed", "bundle", name, "error", err)
		return false
	}
	h.log.InfoContext(ctx, "plugin bundle removed", "bundle", name)
	return true
}

// sameState 两条状态是否相同。内存占用不算：它每次采样都在变，随 reportRefresh 的定期重写带上即可。
func sameState(x, y InstanceState) bool {
	x.MemoryBytes, y.MemoryBytes = 0, 0
	return x == y
}

// reportRefresh 内容没变时多久重写一次状态行与发现行：只为刷新上报时间（管理面按 2 分钟判断在线）。
// 没有变化就不写：否则每个实例每轮都把全部行改写一遍，纯属给数据库添负担。
const reportRefresh = 45 * time.Second

// report 上报本实例的实际状态（内容有变化，或距上次写入超过 reportRefresh 时才写）。失败只记日志：下一轮重试。
func (h *Host) report(ctx context.Context) {
	status := make(map[string]host.Status)
	for _, s := range h.m.Status() {
		status[s.Name] = s
	}
	states := make([]InstanceState, 0, len(h.applied))
	for name, a := range h.applied {
		st := InstanceState{BundleID: a.id, Revision: a.revision, Version: a.version, State: StateFailed, LastError: a.lastErr}
		switch s, ok := status[name]; {
		case ok && a.revision != 0:
			st.State, st.PID, st.Starts, st.MemoryBytes = s.State, s.PID, s.Starts, s.MemoryBytes
			if st.LastError == "" {
				st.LastError = s.LastError
			}
		case a.disabled:
			st.State = host.StateDisabled // 登记表里停用、从没加载过的包：不是失败
		}
		states = append(states, st)
	}
	slices.SortFunc(states, func(x, y InstanceState) int { return strings.Compare(x.BundleID, y.BundleID) })
	now := h.now()
	if h.statesAt.IsZero() || now.Sub(h.statesAt) >= reportRefresh || !slices.EqualFunc(states, h.states, sameState) {
		if err := h.store.Report(ctx, h.instance, h.group, h.m.Isolation(), states); err != nil {
			h.log.WarnContext(ctx, "plugin state report failed", "error", err)
			h.statesAt = time.Time{}
			return
		}
		h.states, h.statesAt = states, now
	}
}
