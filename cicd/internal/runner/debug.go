package runner

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"sync"
	"syscall"
	"time"

	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"

	"github.com/coder/websocket"
	"github.com/creack/pty"
)

// 调试终端（kit/cicdcontract/debug.go）的节点侧：失败作业（docker 执行器）的工作区在节点上保留 DebugRetention，期间引擎
// 经心跳应答下发待接入的会话，节点经 RunnerPathDebugAttach 连到引擎，在作业镜像里 docker run 一个交互 shell（pty）挂上
// 保留的工作区，把 pty 输出 / 输入与引擎转发的帧对接。调试容器与步骤容器同样加固，但不注入任何任务凭据与变量：
// 环境只有 REBORN_DEBUG=1 与 TERM，docker CLI 用节点级 DOCKER_CONFIG（没有作业的登录态）。

const (
	// labelDebug 调试容器的标签（停机 / 清理时只认调试容器，不碰在途作业的容器）。
	labelDebug = "reborn.cicd.debug"
	// debugSeenTTL 心跳里见过的会话 ID 记多久（引擎只下发 status = 1 的会话，接入后不再出现；这里防同一轮重复接入）。
	debugSeenTTL = 10 * time.Minute
	// debugSweepEvery 保留期到期清理的周期。
	debugSweepEvery = time.Minute
	// debugDialTimeout 接入引擎的超时；debugWriteTimeout 向引擎写一帧的超时。
	debugDialTimeout  = 30 * time.Second
	debugWriteTimeout = 10 * time.Second
	// debugKillGrace 关闭会话时先 SIGHUP 再 SIGKILL 的间隔。
	debugKillGrace = 5 * time.Second
	// debugStopWait 停机时等在途会话收尾的上限。
	debugStopWait = 15 * time.Second
	// debugReadBuf pty 单次读入上限（一帧 = 类型字节 + 载荷 ≤ DebugMaxFrameSize）。
	debugReadBuf = 32 << 10
	// debugShell 容器里的登录命令：有 bash 用 bash，否则 sh。
	debugShell = "command -v bash >/dev/null 2>&1 && exec bash || exec sh"
)

// retainedWorkspace 一个保留中的工作区。
type retainedWorkspace struct {
	jobID   string
	dir     string
	image   string
	workdir string
	until   time.Time
	// cpuMillis / memoryMiB 作业声明的资源上限（0 = 没声明）：调试容器沿用，不比它调试的那条作业占得更多。
	cpuMillis int32
	memoryMiB int32
}

// debugDialer 接入一条调试会话（client.dialDebug）。
type debugDialer func(ctx context.Context, sessionID string) (*websocket.Conn, int, error)

// debugKeeper 工作区保留表 + 会话接入；一个节点一个。
type debugKeeper struct {
	cfg  *Config
	log  *slog.Logger
	dock *docker
	dial debugDialer

	mu       sync.Mutex
	items    map[string]retainedWorkspace // 作业 ID → 保留的工作区
	seen     map[string]time.Time         // 会话 ID → 首次见到
	sessions map[string]*debugSession     // 会话 ID → 在途会话
	wg       sync.WaitGroup
}

func newDebugKeeper(cfg *Config, logger *slog.Logger, dock *docker, dial debugDialer) *debugKeeper {
	return &debugKeeper{cfg: cfg, log: logger, dock: dock, dial: dial, items: map[string]retainedWorkspace{}, seen: map[string]time.Time{}, sessions: map[string]*debugSession{}}
}

// retain 登记一个保留的工作区（同一作业再次登记覆盖）。
func (k *debugKeeper) retain(w retainedWorkspace) {
	k.mu.Lock()
	k.items[w.jobID] = w
	k.mu.Unlock()
}

// lookup 作业的保留工作区。
func (k *debugKeeper) lookup(jobID string) (retainedWorkspace, bool) {
	k.mu.Lock()
	defer k.mu.Unlock()
	w, ok := k.items[jobID]
	return w, ok
}

// run 到期清理循环，直到 ctx 取消。
func (k *debugKeeper) run(ctx context.Context) {
	t := time.NewTicker(debugSweepEvery)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			k.sweep(ctx)
		}
	}
}

// sweep 删掉到期且没有会话在用的工作区（容器里 root 写的文件须经容器删，见 removeDir）。
func (k *debugKeeper) sweep(ctx context.Context) {
	now := time.Now()
	k.mu.Lock()
	busy := map[string]bool{}
	for _, s := range k.sessions {
		busy[s.ref.JobID] = true
	}
	var expired []retainedWorkspace
	for id, w := range k.items {
		if !w.until.After(now) && !busy[id] {
			expired = append(expired, w)
			delete(k.items, id)
		}
	}
	for id, at := range k.seen {
		if now.Sub(at) > debugSeenTTL {
			delete(k.seen, id)
		}
	}
	k.mu.Unlock()
	for _, w := range expired {
		rctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
		if err := removeDir(rctx, k.dock, k.cfg.DefaultImage, k.cfg.RunnerID, w.jobID, w.dir); err != nil {
			k.log.Error("remove retained job workspace failed", "job_id", w.jobID, "error", err)
		} else {
			k.log.Info("retained job workspace expired and removed", "job_id", w.jobID)
		}
		cancel()
	}
}

// notice 心跳应答里待接入的会话：没见过的各起一个接入协程。
func (k *debugKeeper) notice(ctx context.Context, refs []cc.DebugSessionRef) {
	for _, ref := range refs {
		k.mu.Lock()
		_, dup := k.seen[ref.ID]
		if !dup {
			k.seen[ref.ID] = time.Now()
			k.wg.Add(1)
		}
		k.mu.Unlock()
		if dup {
			continue
		}
		go func(ref cc.DebugSessionRef) {
			defer k.wg.Done()
			k.attach(ctx, ref)
		}(ref)
	}
}

// stopAll 停机：在途会话以 shutdown 结束（等收尾至多 debugStopWait），再按标签强删残留的调试容器。
func (k *debugKeeper) stopAll() {
	k.mu.Lock()
	sessions := make([]*debugSession, 0, len(k.sessions))
	for _, s := range k.sessions {
		sessions = append(sessions, s)
	}
	k.mu.Unlock()
	for _, s := range sessions {
		s.end(cc.DebugEndShutdown)
	}
	done := make(chan struct{})
	go func() {
		k.wg.Wait()
		close(done)
	}()
	waitDone(done, debugStopWait)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	for _, id := range k.dock.listByLabels(ctx, labelRunner+"="+k.cfg.RunnerID, labelDebug) {
		k.dock.rm(ctx, id)
	}
}

// attach 接入一条会话并跑到结束。
func (k *debugKeeper) attach(ctx context.Context, ref cc.DebugSessionRef) {
	log := k.log.With("session_id", ref.ID, "job_id", ref.JobID)
	dctx, cancel := context.WithTimeout(ctx, debugDialTimeout)
	conn, status, err := k.dial(dctx, ref.ID)
	cancel()
	if err != nil {
		log.Warn("debug session attach failed", "status", status, "error", err)
		return
	}
	conn.SetReadLimit(cc.DebugMaxFrameSize + 16)
	s := &debugSession{k: k, ref: ref, conn: conn, log: log, done: make(chan struct{})}
	k.mu.Lock()
	k.sessions[ref.ID] = s
	k.mu.Unlock()
	defer func() {
		k.mu.Lock()
		delete(k.sessions, ref.ID)
		k.mu.Unlock()
		_ = conn.CloseNow()
	}()
	s.serve(ctx)
}

// debugSession 一条在途会话：引擎连接 + pty 下的 docker run。
type debugSession struct {
	k    *debugKeeper
	ref  cc.DebugSessionRef
	conn *websocket.Conn
	log  *slog.Logger
	wmu  sync.Mutex

	done    chan struct{}
	endOnce sync.Once
	mu      sync.Mutex
	reason  string
	// fromEngine 结束原因来自引擎的 closed 帧（不必再回发）。
	fromEngine bool
}

func (s *debugSession) end(reason string) {
	s.endOnce.Do(func() {
		s.mu.Lock()
		s.reason = reason
		s.mu.Unlock()
		close(s.done)
	})
}

// write 向引擎写一帧（串行、限时）。
func (s *debugSession) write(frame []byte) error {
	s.wmu.Lock()
	defer s.wmu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), debugWriteTimeout)
	defer cancel()
	return s.conn.Write(ctx, websocket.MessageBinary, frame)
}

func (s *debugSession) writeStatus(st cc.DebugStatus) error {
	payload, _ := json.Marshal(st)
	return s.write(append([]byte{cc.DebugFrameStatus}, payload...))
}

// serve 工作区在则起容器并泵帧到结束；不在则告知 workspace_gone。
func (s *debugSession) serve(ctx context.Context) {
	w, ok := s.k.lookup(s.ref.JobID)
	if !ok || !dirExists(w.dir) {
		s.log.Info("debug session refused: workspace is gone")
		_ = s.writeStatus(cc.DebugStatus{State: cc.DebugStateClosed, Reason: cc.DebugEndWorkspaceGone, Message: "工作区已清理"})
		_ = s.conn.Close(websocket.StatusNormalClosure, cc.DebugEndWorkspaceGone)
		return
	}
	name := "reborn-debug-" + shortID(s.ref.ID)
	network := "bridge"
	if s.k.cfg.NetworkMode == "host" {
		network = "host"
	}
	args := []string{
		"run", "--rm", "--interactive", "--tty", "--pull", "never", "--name", name,
		"--label", labelJob + "=" + s.ref.JobID, "--label", labelRunner + "=" + s.k.cfg.RunnerID, "--label", labelDebug + "=" + s.ref.ID,
		"--cap-drop", "ALL", "--security-opt", "no-new-privileges", "--pids-limit", "1024", "--network", network,
		"--volume", w.dir + ":" + workspaceMount, "--workdir", w.workdir,
		"--env", "REBORN_DEBUG=1", "--env", "TERM=xterm-256color",
	}
	if w.cpuMillis > 0 {
		args = append(args, "--cpus", fmt.Sprintf("%.2f", float64(w.cpuMillis)/1000))
	}
	if w.memoryMiB > 0 {
		args = append(args, "--memory", fmt.Sprintf("%dm", w.memoryMiB))
	}
	args = append(args, w.image, "sh", "-c", debugShell)
	cmd := exec.Command(s.k.dock.bin, args...) //nolint:gosec // 参数来自配置与契约校验过的作业 / 会话 ID
	cmd.Env = s.k.dock.env(nil)
	tty, err := pty.StartWithSize(cmd, &pty.Winsize{Rows: 24, Cols: 80})
	if err != nil {
		s.log.Error("start debug container failed", "error", err)
		_ = s.writeStatus(cc.DebugStatus{State: cc.DebugStateClosed, Reason: cc.DebugEndError, Message: "启动调试容器失败"})
		_ = s.conn.Close(websocket.StatusNormalClosure, cc.DebugEndError)
		return
	}
	s.log.Info("debug container started", "image", w.image, "container", name)
	if err := s.writeStatus(cc.DebugStatus{State: cc.DebugReady, SessionID: s.ref.ID}); err != nil {
		s.end(cc.DebugEndError)
	}

	exited := make(chan struct{})
	go func() {
		_ = cmd.Wait()
		close(exited)
	}()
	go s.pumpOutput(tty)
	go s.pumpInput(ctx, tty)
	backstop := time.NewTimer(min(cc.DebugMaxDuration, time.Until(w.until)))
	defer backstop.Stop()
	select {
	case <-s.done:
	case <-exited:
		s.end(cc.DebugEndContainerExit)
	case <-backstop.C:
		s.end(cc.DebugEndMaxDuration)
	case <-ctx.Done():
		s.end(cc.DebugEndShutdown)
	}

	// 收尾：先让 shell 收到挂断，不退就杀；docker CLI 被杀后容器可能还在，按名强删；再告知引擎。
	s.mu.Lock()
	reason, fromEngine := s.reason, s.fromEngine
	s.mu.Unlock()
	select {
	case <-exited:
	default:
		_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGHUP)
		if !waitDone(exited, debugKillGrace) {
			_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
			waitDone(exited, debugKillGrace)
		}
	}
	_ = tty.Close()
	rmCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	s.k.dock.rm(rmCtx, name)
	cancel()
	if !fromEngine {
		_ = s.writeStatus(cc.DebugStatus{State: cc.DebugStateClosed, Reason: reason})
	}
	_ = s.conn.Close(websocket.StatusNormalClosure, reason)
	s.log.Info("debug session closed", "reason", reason)
}

// pumpOutput pty → 输出帧；读失败（shell 退出后 pty 关闭）即结束。
func (s *debugSession) pumpOutput(tty *os.File) {
	buf := make([]byte, debugReadBuf)
	for {
		n, err := tty.Read(buf)
		if n > 0 {
			if werr := s.write(append([]byte{cc.DebugFrameOutput}, buf[:n]...)); werr != nil {
				s.end(cc.DebugEndError)
				return
			}
		}
		if err != nil {
			s.end(cc.DebugEndContainerExit)
			return
		}
	}
}

// pumpInput 引擎帧 → pty：输入写入、窗口大小调整、closed 结束会话；心跳忽略。连接断开按 error 结束。
func (s *debugSession) pumpInput(ctx context.Context, tty *os.File) {
	for {
		_, data, err := s.conn.Read(ctx)
		if err != nil {
			reason := cc.DebugEndError
			if websocket.CloseStatus(err) == websocket.StatusNormalClosure || errors.Is(err, context.Canceled) {
				reason = cc.DebugEndClientClose
			}
			s.end(reason)
			return
		}
		if len(data) == 0 {
			continue
		}
		switch data[0] {
		case cc.DebugFrameInput:
			if _, err := tty.Write(data[1:]); err != nil {
				s.end(cc.DebugEndContainerExit)
				return
			}
		case cc.DebugFrameResize:
			var rs cc.DebugResize
			if json.Unmarshal(data[1:], &rs) == nil && rs.Cols > 0 && rs.Rows > 0 {
				_ = pty.Setsize(tty, &pty.Winsize{Rows: rs.Rows, Cols: rs.Cols})
			}
		case cc.DebugFrameStatus:
			var st cc.DebugStatus
			if json.Unmarshal(data[1:], &st) == nil && st.State == cc.DebugStateClosed {
				s.mu.Lock()
				s.fromEngine = true
				s.mu.Unlock()
				reason := st.Reason
				if reason == "" {
					reason = cc.DebugEndClientClose
				}
				s.end(reason)
				return
			}
		}
	}
}
