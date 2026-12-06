package biz

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
)

// 调试终端（kit/cicdcontract/debug.go）：引擎只做执行节点腿与 core 腿的桥接与落账。节点腿经 RunnerPathDebugAttach
// 到达（repo.Attach 置为 attached 并登记本实例地址），core 腿经 InternalDebugPath 到达（置为 open），之后帧原样转发：
// 节点 → core 的输出帧计 bytes_out 并录制，core → 节点的输入帧计 bytes_in；空闲 / 总时长 / 任一腿断开 / 停机都结束会话，
// 向仍在的那条腿发 closed 状态帧后关闭两条连接并落账。桥接表只在进程内：core 按 engine_addr 连到接入节点的那个实例。

const (
	// debugWriteTimeout 向一条腿写一帧的超时；debugFinishTimeout 结束时落账与通知的独立超时。
	debugWriteTimeout  = 10 * time.Second
	debugFinishTimeout = 5 * time.Second
	// debugPingInterval 引擎向两条腿发心跳帧的周期（中间设备不掐空闲连接）；debugIdleCheck 空闲判定的检查周期。
	debugPingInterval      = 20 * time.Second
	debugIdleCheckInterval = 15 * time.Second
	// debugPendingFrames / debugPendingBytes core 腿到达前暂存节点帧（ready、shell 提示符）的上限。
	debugPendingFrames = 256
	debugPendingBytes  = 1 << 20
	// debugWarnEvery 待接入查询失败的告警间隔（心跳每几秒一次，库表未就绪时不刷屏）。
	debugWarnEvery = time.Minute
	// debugCloseNormal WebSocket 正常关闭状态码。
	debugCloseNormal = 1000
)

// 契约时限（测试里缩短）。
var (
	debugAttachWait  = cc.DebugAttachWait
	debugIdleTimeout = cc.DebugIdleTimeout
	debugIdleCheck   = debugIdleCheckInterval
	debugMaxDuration = cc.DebugMaxDuration
)

// DebugSession 一条调试会话（cicd_debug_session 的引擎可见部分）。
type DebugSession struct {
	ID        string
	JobID     string
	RunID     string
	ProjectID string
	UserID    string
}

// DebugRepo 调试会话的落账（cicd_debug_session / cicd_debug_record）。
type DebugRepo interface {
	// PendingForRunner 等该节点接入的会话（status = 1 且签发不超过 DebugPendingTTL）。
	PendingForRunner(ctx context.Context, runnerID string) ([]cc.DebugSessionRef, error)
	// Attach 节点接入：status 1 → 2，登记 engine_addr 与 start_time；会话不存在 / 不属于该节点 / 不在待接入态返回 ErrNotFound。
	Attach(ctx context.Context, id, runnerID, engineAddr string) (*DebugSession, error)
	// Open core 接入：status 2 → 3；返回是否改到了行。
	Open(ctx context.Context, id string) (bool, error)
	// Touch 回写 touch_time（清扫据此判断桥接的引擎实例是否还活着）。
	Touch(ctx context.Context, id string) error
	// Close 结束：status → 4，写 end_time / end_reason / bytes_*；已结束的行不动。
	Close(ctx context.Context, id, reason string, bytesIn, bytesOut int64) error
	// Record 追加一块录制（data 为空时只更新 truncated 标记）。
	Record(ctx context.Context, id string, seq int, data []byte, truncated bool) error
	// Sweep 清扫：待接入超时 → closed(detach_timeout)；桥接实例失联（touch_time 落后 3 个周期）→ closed(error)。返回条数。
	Sweep(ctx context.Context) (int, error)
}

// DebugConn 一条腿的连接（service 层以 WebSocket 实现）：Read 返回一整帧，Close 发关闭帧（code 为 WebSocket 状态码）。
type DebugConn interface {
	Read(ctx context.Context) ([]byte, error)
	Write(ctx context.Context, frame []byte) error
	Close(code int, reason string) error
}

// DebugOptions 调试终端用例的参数。
type DebugOptions struct {
	// EngineAddr core 访问本实例的地址（登记到 cicd_debug_session.engine_addr）。
	EngineAddr string
}

// DebugUsecase 调试终端的桥接中枢：进程内的会话桥接表 + 落账。
type DebugUsecase struct {
	repo DebugRepo
	log  *slog.Logger
	addr string

	mu      sync.Mutex
	bridges map[string]*DebugBridge
	stopCtx context.Context
	stop    context.CancelFunc
	warnAt  atomic.Int64
}

// NewDebugUsecase new a DebugUsecase.
func NewDebugUsecase(repo DebugRepo, o DebugOptions, logger *slog.Logger) *DebugUsecase {
	ctx, cancel := context.WithCancel(context.Background())
	return &DebugUsecase{repo: repo, log: logger, addr: o.EngineAddr, bridges: map[string]*DebugBridge{}, stopCtx: ctx, stop: cancel}
}

// Shutdown 停机：在途会话全部以 shutdown 结束（幂等）。
func (uc *DebugUsecase) Shutdown() { uc.stop() }

// Pending 等该节点接入的会话；查询失败只告警（限频）并返回空——心跳不能因此失败。
func (uc *DebugUsecase) Pending(ctx context.Context, runnerID string) []cc.DebugSessionRef {
	refs, err := uc.repo.PendingForRunner(ctx, runnerID)
	if err != nil {
		now := time.Now().UnixNano()
		if last := uc.warnAt.Load(); now-last > int64(debugWarnEvery) && uc.warnAt.CompareAndSwap(last, now) {
			uc.log.WarnContext(ctx, "list pending debug sessions failed", "runner_id", runnerID, "error", err)
		}
		return nil
	}
	return refs
}

// Sweep 清扫（后台循环）。
func (uc *DebugUsecase) Sweep(ctx context.Context) (int, error) { return uc.repo.Sweep(ctx) }

// AttachRunner 节点腿到达：落账为 attached 并登记桥接。之后调用方升级连接并 ServeRunner；升级失败则 AbortRunner。
// 会话不存在 / 不属于该节点 / 不在待接入态返回 ErrNotFound。
func (uc *DebugUsecase) AttachRunner(ctx context.Context, r *Runner, sessionID string) (*DebugBridge, error) {
	sess, err := uc.repo.Attach(ctx, sessionID, r.ID, uc.addr)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return nil, err
		}
		return nil, fmt.Errorf("attach debug session: %w", err)
	}
	b := &DebugBridge{
		uc: uc, sess: sess, runnerID: r.ID, started: time.Now(),
		coreCh: make(chan DebugConn, 1), done: make(chan struct{}), finished: make(chan struct{}),
	}
	uc.mu.Lock()
	if _, dup := uc.bridges[sessionID]; dup {
		uc.mu.Unlock()
		uc.closeRow(sess.ID, cc.DebugEndError, 0, 0)
		return nil, fmt.Errorf("%w: debug session %s is already bridged", ErrInvalidRequest, sessionID)
	}
	uc.bridges[sessionID] = b
	uc.mu.Unlock()
	uc.log.InfoContext(ctx, "debug session attached by runner", "session_id", sess.ID, "job_id", sess.JobID, "runner_id", r.ID)
	return b, nil
}

// AbortRunner 节点腿接入后连接升级失败：撤销桥接并落账为 error。
func (uc *DebugUsecase) AbortRunner(b *DebugBridge) {
	uc.unregister(b)
	uc.closeRow(b.sess.ID, cc.DebugEndError, 0, 0)
}

// ServeRunner 跑节点腿：等 core 腿（至多 DebugAttachWait）、泵帧直到会话结束，再落账。阻塞到会话结束。
func (uc *DebugUsecase) ServeRunner(ctx context.Context, b *DebugBridge, conn DebugConn) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	defer uc.finish(b)
	b.setLeg(&b.runner, conn)
	go func() {
		select {
		case <-uc.stopCtx.Done():
			b.end(cc.DebugEndShutdown)
		case <-b.done:
		}
	}()
	fromRunner, runnerErr := b.readLoop(ctx, conn)
	core, pending, ok := b.awaitCore(fromRunner, runnerErr)
	if !ok {
		return
	}
	b.setLeg(&b.core, core)
	opened, err := uc.repo.Open(ctx, b.sess.ID)
	if err != nil || !opened {
		if err != nil {
			uc.log.ErrorContext(ctx, "open debug session failed", "session_id", b.sess.ID, "error", err)
		}
		b.end(cc.DebugEndError)
		return
	}
	uc.log.InfoContext(ctx, "debug session open", "session_id", b.sess.ID, "job_id", b.sess.JobID)
	b.touchActivity()
	for _, f := range pending {
		if !b.fromRunner(f) {
			return
		}
	}
	fromCore, coreErr := b.readLoop(ctx, core)
	b.pump(ctx, fromRunner, runnerErr, fromCore, coreErr)
}

// LookupCore core 腿到达前查桥接：没有（节点未接入、已结束或在别的实例上）返回 ErrNotFound；已有 core 腿返回 ErrInvalidRequest。
func (uc *DebugUsecase) LookupCore(sessionID string) (*DebugBridge, error) {
	uc.mu.Lock()
	b, ok := uc.bridges[sessionID]
	uc.mu.Unlock()
	if !ok {
		return nil, ErrNotFound
	}
	if b.coreClaimed.Load() {
		return nil, fmt.Errorf("%w: debug session %s already has a core leg", ErrInvalidRequest, sessionID)
	}
	return b, nil
}

// ServeCore 跑 core 腿：把连接交给节点腿的泵，阻塞到会话结束（含落账与通知）。ctx 取消 = core 断开。
func (uc *DebugUsecase) ServeCore(ctx context.Context, b *DebugBridge, conn DebugConn) error {
	if !b.coreClaimed.CompareAndSwap(false, true) {
		return fmt.Errorf("%w: debug session %s already has a core leg", ErrInvalidRequest, b.sess.ID)
	}
	b.coreCh <- conn
	select {
	case <-b.finished:
	case <-ctx.Done():
		b.end(cc.DebugEndClientClose)
		<-b.finished
	}
	// 节点腿在 core 到达前就结束了（接入等待超时正好撞上）：桥接没有接手这条连接，由这里告知结果。
	if b.leg(&b.core) == nil {
		fctx, cancel := context.WithTimeout(context.Background(), debugFinishTimeout)
		defer cancel()
		_ = conn.Write(fctx, debugStatusFrame(cc.DebugStatus{State: cc.DebugStateClosed, Reason: b.reason()}))
		_ = conn.Close(debugCloseNormal, b.reason())
	}
	return nil
}

// finish 会话结束后的收尾：撤销桥接、通知仍在的腿、关连接、落录制与结束。
func (uc *DebugUsecase) finish(b *DebugBridge) {
	b.end(cc.DebugEndError) // 泵因异常路径退出时的兜底原因；已结束的不覆盖
	uc.unregister(b)
	reason := b.reason()
	fctx, cancel := context.WithTimeout(context.Background(), debugFinishTimeout)
	defer cancel()
	status := debugStatusFrame(cc.DebugStatus{State: cc.DebugStateClosed, Reason: reason})
	for _, l := range []*debugLeg{b.leg(&b.runner), b.leg(&b.core)} {
		if l == nil {
			continue
		}
		if !l.told.Load() {
			_ = l.write(fctx, status)
		}
		_ = l.conn.Close(debugCloseNormal, reason)
	}
	b.rec.flush(fctx, uc, b.sess.ID)
	uc.closeRow(b.sess.ID, reason, b.bytesIn.Load(), b.bytesOut.Load())
	uc.log.Info("debug session closed", "session_id", b.sess.ID, "job_id", b.sess.JobID, "runner_id", b.runnerID, "reason", reason,
		"bytes_in", b.bytesIn.Load(), "bytes_out", b.bytesOut.Load(), "duration", time.Since(b.started).Round(time.Second))
	close(b.finished)
}

func (uc *DebugUsecase) unregister(b *DebugBridge) {
	uc.mu.Lock()
	if uc.bridges[b.sess.ID] == b {
		delete(uc.bridges, b.sess.ID)
	}
	uc.mu.Unlock()
}

func (uc *DebugUsecase) closeRow(id, reason string, in, out int64) {
	ctx, cancel := context.WithTimeout(context.Background(), debugFinishTimeout)
	defer cancel()
	if err := uc.repo.Close(ctx, id, reason, in, out); err != nil {
		uc.log.Error("close debug session failed", "session_id", id, "error", err)
	}
}

// ---------------------------------------------------------------------------
// 桥接
// ---------------------------------------------------------------------------

// DebugBridge 一条会话的两条腿。
type DebugBridge struct {
	uc       *DebugUsecase
	sess     *DebugSession
	runnerID string
	started  time.Time

	coreCh      chan DebugConn
	coreClaimed atomic.Bool
	done        chan struct{} // 会话结束（原因已定）
	finished    chan struct{} // 收尾完成（通知、关连接、落账）
	endOnce     sync.Once

	mu         sync.Mutex
	endReason  string
	runner     *debugLeg
	core       *debugLeg
	bytesIn    atomic.Int64
	bytesOut   atomic.Int64
	lastActive atomic.Int64
	rec        debugRecorder
}

// debugLeg 一条腿：写串行化；told = 已经收到过 closed 状态帧（结束时不再重复通知）。
type debugLeg struct {
	conn DebugConn
	wmu  sync.Mutex
	told atomic.Bool
}

func (l *debugLeg) write(ctx context.Context, frame []byte) error {
	l.wmu.Lock()
	defer l.wmu.Unlock()
	wctx, cancel := context.WithTimeout(ctx, debugWriteTimeout)
	defer cancel()
	return l.conn.Write(wctx, frame)
}

func (b *DebugBridge) setLeg(slot **debugLeg, conn DebugConn) {
	b.mu.Lock()
	*slot = &debugLeg{conn: conn}
	b.mu.Unlock()
}

func (b *DebugBridge) leg(slot **debugLeg) *debugLeg {
	b.mu.Lock()
	defer b.mu.Unlock()
	return *slot
}

// end 定下结束原因（第一次有效）。
func (b *DebugBridge) end(reason string) {
	b.endOnce.Do(func() {
		b.mu.Lock()
		b.endReason = reason
		b.mu.Unlock()
		close(b.done)
	})
}

func (b *DebugBridge) reason() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.endReason
}

func (b *DebugBridge) touchActivity() { b.lastActive.Store(time.Now().UnixNano()) }

// readLoop 持续读一条腿的帧：帧进 frames，读失败（含连接关闭）进 errs 后退出。
func (b *DebugBridge) readLoop(ctx context.Context, conn DebugConn) (frames <-chan []byte, errs <-chan error) {
	fc, ec := make(chan []byte, 64), make(chan error, 1)
	go func() {
		for {
			f, err := conn.Read(ctx)
			if err != nil {
				ec <- err
				return
			}
			select {
			case fc <- f:
			case <-b.done:
				return
			}
		}
	}()
	return fc, ec
}

// awaitCore 等 core 腿到达（至多 DebugAttachWait），期间暂存节点发来的帧；节点先发了 closed 或断开则会话随之结束。
func (b *DebugBridge) awaitCore(fromRunner <-chan []byte, runnerErr <-chan error) (core DebugConn, pending [][]byte, ok bool) {
	timer := time.NewTimer(debugAttachWait)
	defer timer.Stop()
	size := 0
	for {
		select {
		case core = <-b.coreCh:
			return core, pending, true
		case f := <-fromRunner:
			if len(f) == 0 {
				continue
			}
			if f[0] == cc.DebugFrameStatus {
				if st, ok := decodeDebugStatus(f[1:]); ok && st.State == cc.DebugStateClosed {
					b.end(endReasonOf(st.Reason))
					return nil, nil, false
				}
			}
			if size += len(f); size > debugPendingBytes || len(pending) >= debugPendingFrames {
				b.end(cc.DebugEndError)
				return nil, nil, false
			}
			pending = append(pending, f)
		case err := <-runnerErr:
			b.uc.log.Debug("debug runner leg closed before core attached", "session_id", b.sess.ID, "error", err)
			b.end(cc.DebugEndError)
			return nil, nil, false
		case <-timer.C:
			b.end(cc.DebugEndDetachTimeout)
			return nil, nil, false
		case <-b.done:
			return nil, nil, false
		}
	}
}

// pump 两条腿都在：转发直到结束。
func (b *DebugBridge) pump(ctx context.Context, fromRunner <-chan []byte, runnerErr <-chan error, fromCore <-chan []byte, coreErr <-chan error) {
	idle := time.NewTicker(debugIdleCheck)
	defer idle.Stop()
	touch := time.NewTicker(cc.DebugTouchInterval)
	defer touch.Stop()
	ping := time.NewTicker(debugPingInterval)
	defer ping.Stop()
	maxTimer := time.NewTimer(time.Until(b.started.Add(debugMaxDuration)))
	defer maxTimer.Stop()
	pingFrame := []byte{cc.DebugFramePing}
	for {
		select {
		case <-b.done:
			return
		case f := <-fromRunner:
			if !b.fromRunner(f) {
				return
			}
		case f := <-fromCore:
			if !b.fromCore(f) {
				return
			}
		case err := <-runnerErr:
			b.uc.log.Debug("debug runner leg closed", "session_id", b.sess.ID, "error", err)
			b.end(cc.DebugEndError)
			return
		case err := <-coreErr:
			b.uc.log.Debug("debug core leg closed", "session_id", b.sess.ID, "error", err)
			b.end(cc.DebugEndClientClose)
			return
		case <-idle.C:
			if time.Since(time.Unix(0, b.lastActive.Load())) > debugIdleTimeout {
				b.end(cc.DebugEndIdleTimeout)
				return
			}
		case <-maxTimer.C:
			b.end(cc.DebugEndMaxDuration)
			return
		case <-touch.C:
			tctx, cancel := context.WithTimeout(ctx, debugFinishTimeout)
			if err := b.uc.repo.Touch(tctx, b.sess.ID); err != nil {
				b.uc.log.WarnContext(ctx, "touch debug session failed", "session_id", b.sess.ID, "error", err)
			}
			cancel()
		case <-ping.C:
			_ = b.leg(&b.runner).write(ctx, pingFrame)
			_ = b.leg(&b.core).write(ctx, pingFrame)
		}
	}
}

// fromRunner 处理节点发来的一帧：输出帧计数并录制后转发；状态帧原样转发，closed 则结束；心跳帧丢弃。返回会话是否继续。
func (b *DebugBridge) fromRunner(f []byte) bool {
	if len(f) == 0 {
		return true
	}
	if len(f) > cc.DebugMaxFrameSize+1 {
		b.end(cc.DebugEndError)
		return false
	}
	switch f[0] {
	case cc.DebugFramePing:
		return true
	case cc.DebugFrameOutput:
		b.bytesOut.Add(int64(len(f) - 1))
		b.touchActivity()
		b.rec.append(context.Background(), b.uc, b.sess.ID, f[1:])
	case cc.DebugFrameStatus:
		if st, ok := decodeDebugStatus(f[1:]); ok && st.State == cc.DebugStateClosed {
			core := b.leg(&b.core)
			if core.write(context.Background(), f) == nil {
				core.told.Store(true)
			}
			b.leg(&b.runner).told.Store(true)
			b.end(endReasonOf(st.Reason))
			return false
		}
	}
	if err := b.leg(&b.core).write(context.Background(), f); err != nil {
		b.end(cc.DebugEndClientClose)
		return false
	}
	return true
}

// fromCore 处理 core 发来的一帧：输入帧计数后转发；窗口大小原样转发；心跳帧丢弃；其余类型丢弃。
func (b *DebugBridge) fromCore(f []byte) bool {
	if len(f) == 0 {
		return true
	}
	if len(f) > cc.DebugMaxFrameSize+1 {
		b.end(cc.DebugEndError)
		return false
	}
	switch f[0] {
	case cc.DebugFrameInput:
		b.bytesIn.Add(int64(len(f) - 1))
		b.touchActivity()
	case cc.DebugFrameResize:
	default:
		return true
	}
	if err := b.leg(&b.runner).write(context.Background(), f); err != nil {
		b.end(cc.DebugEndError)
		return false
	}
	return true
}

// endReasonOf 节点上报的结束原因：空的按 container_exit。
func endReasonOf(reason string) string {
	if reason == "" {
		return cc.DebugEndContainerExit
	}
	return reason
}

// ---------------------------------------------------------------------------
// 录制
// ---------------------------------------------------------------------------

// debugRecorder 输出录制：攒满 DebugRecordChunk 落一块，总量到 DebugRecordMax 后只记截断。只在泵协程里使用。
type debugRecorder struct {
	buf       []byte
	seq       int
	total     int64
	truncated bool
	dirty     bool // 有过录制或截断，结束时要落账
}

func (r *debugRecorder) append(ctx context.Context, uc *DebugUsecase, id string, data []byte) {
	if r.truncated || len(data) == 0 {
		return
	}
	if room := cc.DebugRecordMax - r.total; int64(len(data)) > room {
		data = data[:room]
		r.truncated = true
	}
	r.total += int64(len(data))
	r.buf = append(r.buf, data...)
	r.dirty = true
	for len(r.buf) >= cc.DebugRecordChunk {
		chunk := append([]byte(nil), r.buf[:cc.DebugRecordChunk]...)
		r.buf = r.buf[cc.DebugRecordChunk:]
		r.write(ctx, uc, id, chunk, false)
	}
}

// flush 结束时落下剩余内容与截断标记。
func (r *debugRecorder) flush(ctx context.Context, uc *DebugUsecase, id string) {
	if !r.dirty {
		return
	}
	r.write(ctx, uc, id, r.buf, r.truncated)
	r.buf = nil
}

func (r *debugRecorder) write(ctx context.Context, uc *DebugUsecase, id string, chunk []byte, truncated bool) {
	r.seq++
	wctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), debugFinishTimeout)
	defer cancel()
	if err := uc.repo.Record(wctx, id, r.seq, chunk, truncated); err != nil {
		uc.log.Error("write debug record failed", "session_id", id, "seq", r.seq, "error", err)
	}
}

// ---------------------------------------------------------------------------
// 帧
// ---------------------------------------------------------------------------

// debugStatusFrame 编码一帧状态通知。
func debugStatusFrame(st cc.DebugStatus) []byte {
	payload, _ := json.Marshal(st)
	return append([]byte{cc.DebugFrameStatus}, payload...)
}

func decodeDebugStatus(payload []byte) (cc.DebugStatus, bool) {
	var st cc.DebugStatus
	if err := json.Unmarshal(payload, &st); err != nil {
		return st, false
	}
	return st, true
}
