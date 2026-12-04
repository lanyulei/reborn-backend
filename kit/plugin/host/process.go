package host

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/lanyulei/reborn/backend/kit/plugin"
	"github.com/lanyulei/reborn/backend/kit/plugin/internal/protocol"
)

const (
	// maxOutputLine 插件输出的单行上限（握手行也受它约束）；超出的部分丢弃。
	maxOutputLine = 64 << 10
	// maxOutputLinesPerSecond 每个输出流每秒写进宿主日志的行数上限；超出的丢弃并计数。
	maxOutputLinesPerSecond = 100
	// pipeDrainWait 进程退出后等待输出管道读完的时长：正常情况下进程一退出管道即 EOF；
	// 若有脱离了进程组的后代仍握着写端，读取到此为止。
	pipeDrainWait = 2 * time.Second
	// maxSocketPath unix socket 路径的保守上限（macOS 为 104 字节，Linux 为 108）。
	maxSocketPath = 100
)

// process 一个存活过的插件包进程。字段在 startProcess 返回前写定，之后只读；例外是原子字段，
// 以及 waitErr（exited 关闭之后可读）。
type process struct {
	m    *Manager
	b    *bundle
	spec Spec

	pid       int
	runDir    string
	cg        *cgroup
	stdin     *os.File // 写端：关闭即通知插件优雅退出
	outR      *os.File
	errR      *os.File
	transport *http.Transport
	client    *http.Client
	startedAt time.Time
	// sem 并发上限：发调用前占一个位置。
	sem chan struct{}

	exited  chan struct{} // 进程退出、清理开始之后关闭
	waitErr error

	// active 已取得本进程、尚未返回的调用数。只在 bundle.mu 下、且 bundle.proc 指向本进程时增加，
	// 所以进程从 bundle 上摘下之后它只减不增。
	active atomic.Int64
	// timeouts 连续超时的调用数；任何一次收到响应即清零。
	timeouts atomic.Int32
	// expected 退出是宿主主动要求的（停止、替换、空闲回收），不计为崩溃。
	expected atomic.Bool
	// reason 宿主杀死它的原因（内存超限、无响应）；空表示不是宿主杀的。
	reason atomic.Pointer[string]
	// redactor 需要在本进程的输出与错误信息里脱敏的值。
	redactor redactor
	// rss 最近一次采样的常驻内存（字节）。
	rss atomic.Int64
}

// startProcess 拉起 spec 的进程并完成握手。调用方已经占了一个进程名额（Manager.live）：
// 失败时名额在这里（或在进程退出的清理里）归还，调用方不再处理。
func (m *Manager) startProcess(b *bundle, spec Spec, bin string) (*process, error) {
	p := &process{
		m: m, b: b, spec: spec,
		sem:       make(chan struct{}, spec.MaxConcurrency),
		exited:    make(chan struct{}),
		startedAt: time.Now(),
	}
	var files []*os.File // 失败时要关闭的文件
	fail := func(err error) (*process, error) {
		for _, f := range files {
			_ = f.Close()
		}
		if p.runDir != "" {
			_ = os.RemoveAll(p.runDir)
		}
		p.cg.remove()
		m.live.Add(-1)
		return nil, err
	}

	runDir, err := os.MkdirTemp(m.runDir, "p")
	if err != nil {
		return fail(fmt.Errorf("create run dir: %w", err))
	}
	p.runDir = runDir
	sock := filepath.Join(runDir, "s")
	// 监听 socket 由宿主创建、把描述符交给插件：插件不需要自己选路径，宿主也不用轮询它何时就绪
	// （握手之前发起的连接停在内核的等待队列里）。
	ln, err := net.ListenUnix("unix", &net.UnixAddr{Name: sock, Net: "unix"})
	if err != nil {
		return fail(fmt.Errorf("listen: %w", err))
	}
	ln.SetUnlinkOnClose(false)
	lf, err := ln.File()
	_ = ln.Close()
	if err != nil {
		return fail(fmt.Errorf("listener file: %w", err))
	}
	files = append(files, lf)
	var pipes [3][2]*os.File // 标准输入、标准输出、标准错误；[0] 读端，[1] 写端
	for i := range pipes {
		r, w, err := os.Pipe()
		if err != nil {
			return fail(fmt.Errorf("pipe: %w", err))
		}
		pipes[i] = [2]*os.File{r, w}
		files = append(files, r, w)
	}
	if m.isolation == IsolationCgroup {
		name := spec.Name + "-" + strconv.FormatUint(m.seq.Add(1), 10)
		if p.cg, err = newCgroup(m.cgroupParent, name, spec.Limits); err != nil {
			return fail(err)
		}
	}

	// bin 是管理器私有目录里核对过摘要（与签名）的副本。
	cmd := exec.Command(bin)
	cmd.Dir = runDir
	cmd.Env = processEnv(spec, runDir)
	cmd.Stdin, cmd.Stdout, cmd.Stderr = pipes[0][0], pipes[1][1], pipes[2][1]
	cmd.ExtraFiles = []*os.File{lf}
	cmd.SysProcAttr = sysProcAttr(p.cg)
	p.stdin, p.outR, p.errR = pipes[0][1], pipes[1][0], pipes[2][0]
	p.transport = &http.Transport{
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			var d net.Dialer
			return d.DialContext(ctx, "unix", sock)
		},
		MaxIdleConns:           spec.MaxConcurrency,
		MaxIdleConnsPerHost:    spec.MaxConcurrency,
		IdleConnTimeout:        time.Minute,
		DisableCompression:     true,
		MaxResponseHeaderBytes: 16 << 10,
	}
	p.client = &http.Client{Transport: p.transport}

	started := make(chan error, 1)
	m.wg.Add(1)
	// 启动并等待进程退出的 goroutine：启动失败立即结束，否则进程退出并清理完即结束。
	// 两件事必须在同一个锁定了 OS 线程的 goroutine 里：Linux 的 Pdeathsig 在「创建子进程的线程」
	// 退出时触发，线程得活到子进程退出为止（见 sysProcAttr）。
	go func() {
		defer m.wg.Done()
		runtime.LockOSThread()
		defer runtime.UnlockOSThread()
		if err := cmd.Start(); err != nil {
			started <- err
			return
		}
		p.pid = cmd.Process.Pid
		started <- nil
		p.waitErr = cmd.Wait()
		p.afterExit()
	}()
	if err := <-started; err != nil {
		return fail(fmt.Errorf("start: %w", err))
	}
	// 进程已经存在：从这里起，名额与各项资源都由 afterExit 归还。交给子进程的那几端在本进程关闭。
	_ = lf.Close()
	_ = pipes[0][0].Close()
	_ = pipes[1][1].Close()
	_ = pipes[2][1].Close()

	first := make(chan []byte, 1)
	m.wg.Add(2)
	go p.pump(p.outR, "stdout", first)
	go p.pump(p.errR, "stderr", nil)

	if err := p.awaitHandshake(first); err != nil {
		p.expected.Store(true) // 启动失败由调用方记账，退出清理里不再重复计
		p.kill("")
		<-p.exited
		return nil, err
	}
	return p, nil
}

// processEnv 插件进程的完整环境：不继承宿主的任何环境变量。
func processEnv(spec Spec, runDir string) []string {
	env := []string{
		protocol.EnvMagic + "=" + protocol.MagicValue,
		protocol.EnvProtocol + "=" + strconv.Itoa(protocol.Version),
		protocol.EnvMaxRequest + "=" + strconv.FormatInt(spec.MaxRequestBytes, 10),
		"HOME=" + runDir,
		"TMPDIR=" + runDir,
		// 对 Go 插件的软约束：并行度不超过 CPU 上限；堆逼近内存上限之前就加紧回收，而不是直接撞线被杀。
		"GOMAXPROCS=" + strconv.Itoa(max(int(math.Ceil(spec.Limits.CPUs)), 1)),
		"GOMEMLIMIT=" + strconv.FormatInt(spec.Limits.MemoryBytes/10*9, 10),
	}
	return append(env, spec.Env...)
}

// awaitHandshake 等待并核对握手行。
func (p *process) awaitHandshake(first <-chan []byte) error {
	t := time.NewTimer(p.spec.StartTimeout)
	defer t.Stop()
	var line []byte
	select {
	case l, ok := <-first:
		if !ok {
			return errors.New("process exited before handshake")
		}
		line = l
	case <-t.C:
		return fmt.Errorf("no handshake within %s", p.spec.StartTimeout)
	}
	var hs protocol.Handshake
	if err := json.Unmarshal(line, &hs); err != nil {
		return errors.New("malformed handshake")
	}
	if hs.Protocol != protocol.Version {
		return fmt.Errorf("plugin speaks protocol %d, host speaks %d", hs.Protocol, protocol.Version)
	}
	for _, name := range p.spec.Plugins {
		if !slices.Contains(hs.Plugins, name) {
			return fmt.Errorf("binary does not provide declared plugin %q", name)
		}
	}
	if p.spec.Verify != nil {
		provided := slices.Clone(hs.Plugins)
		slices.Sort(provided)
		if err := p.spec.Verify(plugin.Handshake{Plugins: provided, Meta: hs.Meta}); err != nil {
			return fmt.Errorf("handshake rejected: %w", err)
		}
	}
	return nil
}

// pump 把插件的一个输出流逐行写进宿主日志，直到流结束；first 非 nil 时第一行送进 first 而不写日志。
// 结束时关闭 first 与读端。单行有长度上限、每秒有行数上限：插件刷日志不会拖垮宿主的日志链路。
func (p *process) pump(r *os.File, stream string, first chan<- []byte) {
	defer p.m.wg.Done()
	defer func() { _ = r.Close() }()
	defer func() {
		if first != nil {
			close(first) // 流在握手行之前就结束了
		}
	}()
	br := bufio.NewReaderSize(r, maxOutputLine)
	var (
		window  time.Time
		lines   int
		dropped int
	)
	for {
		line, more, err := br.ReadLine()
		for more && err == nil {
			_, more, err = br.ReadLine() // 超长行：丢弃余下部分
		}
		if err != nil {
			return
		}
		if first != nil {
			first <- bytes.Clone(line)
			close(first)
			first = nil
			continue
		}
		if now := time.Now(); now.Sub(window) >= time.Second {
			if dropped > 0 {
				p.m.log.Warn("plugin output dropped", "bundle", p.spec.Name, "pid", p.pid, "stream", stream, "lines", dropped)
			}
			window, lines, dropped = now, 0, 0
		}
		if lines++; lines > maxOutputLinesPerSecond {
			dropped++
			continue
		}
		p.m.log.Info("plugin output", "bundle", p.spec.Name, "pid", p.pid, "stream", stream, "line", p.redactor.redact(string(line)))
	}
}

// afterExit 进程退出后的清理，在等待它的 goroutine 里执行一次。
func (p *process) afterExit() {
	// 清掉进程组与 cgroup 里残留的后代。
	_ = syscall.Kill(-p.pid, syscall.SIGKILL)
	p.cg.kill()
	oom := p.cg.oomKilled()
	deadline := time.Now().Add(pipeDrainWait)
	_ = p.outR.SetReadDeadline(deadline)
	_ = p.errR.SetReadDeadline(deadline)
	_ = p.stdin.Close()
	p.transport.CloseIdleConnections()

	reason := ""
	if r := p.reason.Load(); r != nil {
		reason = *r
	} else if oom {
		reason = "memory limit exceeded (killed by kernel)"
	}
	expected := p.expected.Load()
	p.b.onExit(p, reason)
	p.m.live.Add(-1)
	close(p.exited)

	attrs := []any{"bundle", p.spec.Name, "version", p.spec.Version, "pid", p.pid, "uptime", time.Since(p.startedAt).Round(time.Millisecond)}
	if expected {
		p.m.log.Info("plugin process stopped", attrs...)
	} else {
		p.m.log.Warn("plugin process crashed", append(attrs, "reason", reason, "error", p.waitErr)...)
	}
	_ = os.RemoveAll(p.runDir)
	p.cg.remove()
}

// alive 进程是否尚未退出。
func (p *process) alive() bool {
	select {
	case <-p.exited:
		return false
	default:
		return true
	}
}

// kill 立即杀死进程（连同进程组与 cgroup 里的后代）。reason 非空时记为宿主杀死它的原因。
func (p *process) kill(reason string) {
	if reason != "" {
		p.reason.CompareAndSwap(nil, &reason)
	}
	if !p.alive() {
		return
	}
	_ = syscall.Kill(-p.pid, syscall.SIGKILL)
	p.cg.kill()
}

// retire 让一个已经从 bundle 上摘下的进程退场：等在途调用结束（至多 drain，或 ctx 结束），
// 然后要求它优雅退出，grace 之后强杀。返回时进程已退出。
func (p *process) retire(ctx context.Context) {
	p.expected.Store(true)
	pol := p.m.pol
	deadline := time.NewTimer(min(p.spec.CallTimeout, pol.maxDrain))
	defer deadline.Stop()
	tick := time.NewTicker(5 * time.Millisecond)
	defer tick.Stop()
drain:
	for p.active.Load() > 0 {
		select {
		case <-p.exited:
			return
		case <-ctx.Done():
			break drain
		case <-deadline.C:
			break drain
		case <-tick.C:
		}
	}
	if !p.alive() {
		return
	}
	// 先关掉宿主这边的空闲连接：连接池里建好却没用过的连接，在插件看来不算空闲，会让它的优雅关闭一直等。
	p.transport.CloseIdleConnections()
	_ = p.stdin.Close()
	_ = syscall.Kill(-p.pid, syscall.SIGTERM)
	grace := time.NewTimer(pol.stopGrace)
	defer grace.Stop()
	select {
	case <-p.exited:
		return
	case <-ctx.Done():
	case <-grace.C:
	}
	p.kill("")
	<-p.exited
}

// call 发一次调用。调用方已经持有本进程（active 已加一）。
func (p *process) call(ctx context.Context, name, method string, req []byte) ([]byte, error) {
	select {
	case p.sem <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	defer func() { <-p.sem }()
	// 调用里的敏感值（WithSecrets）：在这个进程的输出与它返回的错误信息里脱敏。
	defer p.redactor.hold(plugin.Secrets(ctx))()

	cctx, cancel := context.WithTimeout(ctx, p.spec.CallTimeout)
	defer cancel()
	hreq, err := http.NewRequestWithContext(cctx, http.MethodPost, "http://plugin"+protocol.CallPath+name+"/"+method, bytes.NewReader(req))
	if err != nil {
		return nil, err
	}
	resp, err := p.client.Do(hreq)
	if err != nil {
		return nil, p.transportError(ctx, name, err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(resp.Body, p.spec.MaxResponseBytes+1))
	if err != nil {
		return nil, p.transportError(ctx, name, err)
	}
	p.timeouts.Store(0)
	if int64(len(body)) > p.spec.MaxResponseBytes {
		return nil, fmt.Errorf("%w: response from %s", plugin.ErrTooLarge, name)
	}
	if resp.Header.Get(protocol.HeaderError) != "" {
		pe := new(plugin.Error)
		if err := json.Unmarshal(body, pe); err != nil {
			return nil, fmt.Errorf("%w: malformed error from %s", plugin.ErrUnavailable, name)
		}
		switch {
		case resp.StatusCode == http.StatusNotFound && pe.Code == plugin.CodeNotFound:
			return nil, fmt.Errorf("%w: %s", plugin.ErrNotFound, name)
		case resp.StatusCode == http.StatusRequestEntityTooLarge && pe.Code == plugin.CodeTooLarge:
			return nil, fmt.Errorf("%w: request to %s", plugin.ErrTooLarge, name)
		}
		pe.Message = p.redactor.redact(pe.Message)
		return nil, pe
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("%w: %s answered status %d", plugin.ErrUnavailable, name, resp.StatusCode)
	}
	return body, nil
}

// transportError 把传输层的失败归类。ctx 是调用方的 ctx（不含 CallTimeout）。
func (p *process) transportError(ctx context.Context, name string, err error) error {
	if cerr := ctx.Err(); cerr != nil {
		return cerr // 调用方自己取消或超时：不算插件的问题
	}
	if errors.Is(err, context.DeadlineExceeded) {
		// 超过 CallTimeout。连续多次都这样就按卡死处理：杀掉，下次调用时重新拉起。
		if p.timeouts.Add(1) >= p.m.pol.hangThreshold {
			p.kill("unresponsive: consecutive call timeouts")
		}
		return fmt.Errorf("%w: %s after %s", plugin.ErrTimeout, name, p.spec.CallTimeout)
	}
	return fmt.Errorf("%w: %s: %v", plugin.ErrUnavailable, name, err)
}
