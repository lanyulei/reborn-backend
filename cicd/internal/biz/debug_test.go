package biz

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
)

// memDebugRepo 内存版会话表：只记最后一次状态变化与录制。
type memDebugRepo struct {
	mu       sync.Mutex
	status   int32
	reason   string
	in, out  int64
	records  [][]byte
	truncate bool
}

func (m *memDebugRepo) PendingForRunner(context.Context, string) ([]cc.DebugSessionRef, error) {
	return nil, nil
}

func (m *memDebugRepo) Attach(_ context.Context, id, runnerID, _ string) (*DebugSession, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.status != cc.DebugPending {
		return nil, ErrNotFound
	}
	m.status = cc.DebugAttached
	return &DebugSession{ID: id, JobID: "job", RunID: "run", ProjectID: "p", UserID: "u"}, nil
}

func (m *memDebugRepo) Open(context.Context, string) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.status != cc.DebugAttached {
		return false, nil
	}
	m.status = cc.DebugOpen
	return true, nil
}

func (m *memDebugRepo) Touch(context.Context, string) error { return nil }

func (m *memDebugRepo) Close(_ context.Context, _, reason string, in, out int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.status < cc.DebugClosed {
		m.status, m.reason, m.in, m.out = cc.DebugClosed, reason, in, out
	}
	return nil
}

func (m *memDebugRepo) Record(_ context.Context, _ string, _ int, data []byte, truncated bool) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(data) > 0 {
		m.records = append(m.records, data)
	}
	m.truncate = m.truncate || truncated
	return nil
}

func (m *memDebugRepo) Sweep(context.Context) (int, error) { return 0, nil }

func (m *memDebugRepo) snapshot() (int32, string, int64, int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.status, m.reason, m.in, m.out
}

// fakeConn 一条腿：peer 经 send 往引擎发帧，引擎写出的帧从 recv 读。
type fakeConn struct {
	send   chan []byte
	recv   chan []byte
	closed chan struct{}
	once   sync.Once
}

func newFakeConn() *fakeConn {
	return &fakeConn{send: make(chan []byte, 64), recv: make(chan []byte, 64), closed: make(chan struct{})}
}

func (c *fakeConn) Read(ctx context.Context) ([]byte, error) {
	select {
	case f := <-c.send:
		return f, nil
	case <-c.closed:
		return nil, io.EOF
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (c *fakeConn) Write(ctx context.Context, frame []byte) error {
	select {
	case <-c.closed:
		return io.ErrClosedPipe
	default:
	}
	select {
	case c.recv <- frame:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (c *fakeConn) Close(int, string) error {
	c.once.Do(func() { close(c.closed) })
	return nil
}

// expect 等一帧并返回；超时即失败。
func (c *fakeConn) expect(t *testing.T, what string) []byte {
	t.Helper()
	select {
	case f := <-c.recv:
		return f
	case <-time.After(3 * time.Second):
		t.Fatalf("timeout waiting for %s", what)
		return nil
	}
}

// expectClosed 读帧直到遇到 closed 状态帧并校验原因（中途的心跳 / 其它帧跳过）。
func (c *fakeConn) expectClosed(t *testing.T, reason string) {
	t.Helper()
	for {
		f := c.expect(t, "closed status "+reason)
		if f[0] != cc.DebugFrameStatus {
			continue
		}
		var st cc.DebugStatus
		if err := json.Unmarshal(f[1:], &st); err != nil {
			t.Fatalf("bad status frame: %v", err)
		}
		if st.State != cc.DebugStateClosed {
			continue
		}
		if st.Reason != reason {
			t.Fatalf("closed reason = %q, want %q", st.Reason, reason)
		}
		return
	}
}

const testSessionID = "01a2490d-31cf-7c06-b524-f9bf52165ffb"

func newTestDebug(t *testing.T) (*DebugUsecase, *memDebugRepo) {
	t.Helper()
	repo := &memDebugRepo{status: cc.DebugPending}
	uc := NewDebugUsecase(repo, DebugOptions{EngineAddr: "http://engine:8080"}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	return uc, repo
}

func waitFor(t *testing.T, done <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatalf("timeout waiting for %s", what)
	}
}

func TestDebugBridgePumpsAndSettles(t *testing.T) {
	uc, repo := newTestDebug(t)
	runner := &Runner{ID: "runner-1"}
	b, err := uc.AttachRunner(context.Background(), runner, testSessionID)
	if err != nil {
		t.Fatalf("AttachRunner: %v", err)
	}
	if _, err := uc.AttachRunner(context.Background(), runner, testSessionID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("second attach err = %v, want ErrNotFound", err)
	}
	rc, cc1 := newFakeConn(), newFakeConn()
	runnerDone := make(chan struct{})
	go func() {
		defer close(runnerDone)
		uc.ServeRunner(context.Background(), b, rc)
	}()
	// 节点先发 ready：core 到达前的帧要暂存并随后送达。
	rc.send <- debugStatusFrame(cc.DebugStatus{State: cc.DebugReady, SessionID: testSessionID})

	cb, err := uc.LookupCore(testSessionID)
	if err != nil {
		t.Fatalf("LookupCore: %v", err)
	}
	coreDone := make(chan struct{})
	go func() {
		defer close(coreDone)
		_ = uc.ServeCore(context.Background(), cb, cc1)
	}()
	if f := cc1.expect(t, "ready"); f[0] != cc.DebugFrameStatus {
		t.Fatalf("first core frame type = %d, want status", f[0])
	}
	if _, err := uc.LookupCore(testSessionID); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("second core lookup err = %v, want ErrInvalidRequest", err)
	}

	rc.send <- append([]byte{cc.DebugFrameOutput}, "hello"...)
	if f := cc1.expect(t, "output"); string(f[1:]) != "hello" {
		t.Fatalf("core got %q", f)
	}
	cc1.send <- append([]byte{cc.DebugFrameInput}, "ls\n"...)
	cc1.send <- []byte{cc.DebugFramePing} // 心跳不转发、不计数
	if f := rc.expect(t, "input"); f[0] != cc.DebugFrameInput || string(f[1:]) != "ls\n" {
		t.Fatalf("runner got %q", f)
	}
	rc.send <- debugStatusFrame(cc.DebugStatus{State: cc.DebugStateClosed, Reason: cc.DebugEndContainerExit})
	cc1.expectClosed(t, cc.DebugEndContainerExit)
	waitFor(t, runnerDone, "runner leg")
	waitFor(t, coreDone, "core leg")

	status, reason, in, out := repo.snapshot()
	if status != cc.DebugClosed || reason != cc.DebugEndContainerExit || in != 3 || out != 5 {
		t.Fatalf("row = %d %q in=%d out=%d", status, reason, in, out)
	}
	if len(repo.records) != 1 || string(repo.records[0]) != "hello" || repo.truncate {
		t.Fatalf("records = %q truncated=%v", repo.records, repo.truncate)
	}
	if _, err := uc.LookupCore(testSessionID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("bridge still registered: %v", err)
	}
}

func TestDebugBridgeAttachTimeout(t *testing.T) {
	old := debugAttachWait
	debugAttachWait = 50 * time.Millisecond
	t.Cleanup(func() { debugAttachWait = old })
	uc, repo := newTestDebug(t)
	b, err := uc.AttachRunner(context.Background(), &Runner{ID: "runner-1"}, testSessionID)
	if err != nil {
		t.Fatalf("AttachRunner: %v", err)
	}
	rc := newFakeConn()
	uc.ServeRunner(context.Background(), b, rc)
	rc.expectClosed(t, cc.DebugEndDetachTimeout)
	if status, reason, _, _ := repo.snapshot(); status != cc.DebugClosed || reason != cc.DebugEndDetachTimeout {
		t.Fatalf("row = %d %q", status, reason)
	}
}

func TestDebugBridgeIdleTimeout(t *testing.T) {
	oldIdle, oldCheck := debugIdleTimeout, debugIdleCheck
	debugIdleTimeout, debugIdleCheck = 50*time.Millisecond, 10*time.Millisecond
	t.Cleanup(func() { debugIdleTimeout, debugIdleCheck = oldIdle, oldCheck })
	uc, repo := newTestDebug(t)
	b, err := uc.AttachRunner(context.Background(), &Runner{ID: "runner-1"}, testSessionID)
	if err != nil {
		t.Fatalf("AttachRunner: %v", err)
	}
	rc, cc1 := newFakeConn(), newFakeConn()
	go uc.ServeRunner(context.Background(), b, rc)
	cb, err := uc.LookupCore(testSessionID)
	if err != nil {
		t.Fatalf("LookupCore: %v", err)
	}
	coreDone := make(chan struct{})
	go func() {
		defer close(coreDone)
		_ = uc.ServeCore(context.Background(), cb, cc1)
	}()
	rc.expectClosed(t, cc.DebugEndIdleTimeout)
	cc1.expectClosed(t, cc.DebugEndIdleTimeout)
	waitFor(t, coreDone, "core leg")
	if status, reason, _, _ := repo.snapshot(); status != cc.DebugClosed || reason != cc.DebugEndIdleTimeout {
		t.Fatalf("row = %d %q", status, reason)
	}
}

func TestDebugBridgeShutdown(t *testing.T) {
	uc, repo := newTestDebug(t)
	b, err := uc.AttachRunner(context.Background(), &Runner{ID: "runner-1"}, testSessionID)
	if err != nil {
		t.Fatalf("AttachRunner: %v", err)
	}
	rc := newFakeConn()
	done := make(chan struct{})
	go func() {
		defer close(done)
		uc.ServeRunner(context.Background(), b, rc)
	}()
	uc.Shutdown()
	rc.expectClosed(t, cc.DebugEndShutdown)
	waitFor(t, done, "runner leg")
	if _, reason, _, _ := repo.snapshot(); reason != cc.DebugEndShutdown {
		t.Fatalf("reason = %q", reason)
	}
}
