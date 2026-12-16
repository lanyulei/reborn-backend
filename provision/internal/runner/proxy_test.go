package runner

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	pc "github.com/lanyulei/reborn/backend/kit/provisioncontract"
)

func newTestProxy(t *testing.T, eng *fakeEngine, writable bool) (*stateProxy, *atomic.Int32) {
	t.Helper()
	c, err := newClient(&Config{EngineURL: eng.srv.URL, Token: testToken})
	if err != nil {
		t.Fatal(err)
	}
	var lost atomic.Int32
	secret, err := newProxySecret()
	if err != nil {
		t.Fatal(err)
	}
	p, err := newStateProxy(context.Background(), proxyOptions{
		eng: c, id: lease{runID: testRunID, token: testLease, fence: 7}, secret: secret, writable: writable,
		listen: "127.0.0.1", advertise: "127.0.0.1", attempts: 3, wait: time.Millisecond,
		onLost: func() { lost.Add(1) }, log: slog.New(slog.DiscardHandler),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.close)
	return p, &lost
}

func do(t *testing.T, method, url string, body string) (int, string) {
	t.Helper()
	req, err := http.NewRequestWithContext(context.Background(), method, url, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	data, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(data)
}

// 读：引擎 200 → 200 原文；引擎 204（从未写过）→ 404，这是执行器唯一能看到「没有状态」的情形。
func TestProxyRead(t *testing.T) {
	eng := newFakeEngine(t)
	p, _ := newTestProxy(t, eng, true)
	if code, _ := do(t, http.MethodGet, p.address(), ""); code != http.StatusNotFound {
		t.Fatalf("engine 204 must become 404, got %d", code)
	}
	eng.set(func(e *fakeEngine) { e.state = []byte(`{"serial":3}`) })
	if code, body := do(t, http.MethodGet, p.address(), ""); code != http.StatusOK || body != `{"serial":3}` {
		t.Fatalf("got %d %q", code, body)
	}
	if eng.snapshot().badAuth != 0 {
		t.Fatal("proxy did not send the bearer token and the run / lease / fence headers")
	}
}

// 读不到绝不当作空：引擎的任何错误、引擎不可达，一律 500，绝不是 404。
func TestProxyReadErrorsNeverBecomeNotFound(t *testing.T) {
	for _, status := range []int{400, 401, 403, 404, 409, 422, 500, 502, 503} {
		eng := newFakeEngine(t)
		eng.set(func(e *fakeEngine) { e.stateGetStatus = status; e.state = []byte(`{"serial":3}`) })
		p, lost := newTestProxy(t, eng, true)
		if code, _ := do(t, http.MethodGet, p.address(), ""); code != http.StatusInternalServerError {
			t.Fatalf("engine %d must become 500, got %d", status, code)
		}
		if got := lost.Load() == 1; got != (status == 409) {
			t.Fatalf("engine %d: lease-lost callback fired = %v", status, got)
		}
	}
	// 引擎答 200 却没有内容：同样不是「没有状态」。
	eng := newFakeEngine(t)
	eng.set(func(e *fakeEngine) { e.state = []byte{} })
	p, _ := newTestProxy(t, eng, true)
	if code, _ := do(t, http.MethodGet, p.address(), ""); code != http.StatusInternalServerError {
		t.Fatalf("empty 200 must become 500, got %d", code)
	}
	// 引擎不可达。
	eng = newFakeEngine(t)
	p, _ = newTestProxy(t, eng, true)
	eng.srv.Close()
	if code, _ := do(t, http.MethodGet, p.address(), ""); code != http.StatusInternalServerError {
		t.Fatalf("unreachable engine must become 500, got %d", code)
	}
}

func TestProxyWrite(t *testing.T) {
	eng := newFakeEngine(t)
	p, _ := newTestProxy(t, eng, true)
	if code, _ := do(t, http.MethodPost, p.address()+"?ID=lock-id", `{"serial":1}`); code != http.StatusOK {
		t.Fatalf("got %d", code)
	}
	if snap := eng.snapshot(); string(snap.state) != `{"serial":1}` || snap.badAuth != 0 {
		t.Fatalf("state = %q, badAuth = %d", snap.state, snap.badAuth)
	}
	if p.unsavedState() != nil {
		t.Fatal("a successful write must not leave an unsaved state")
	}
}

// 只读的运行类型：写入在本机拒绝，不打到引擎。
func TestProxyWriteForbiddenForReadOnlyRuns(t *testing.T) {
	for _, kind := range []string{pc.RunPlan, pc.RunCheck} {
		eng := newFakeEngine(t)
		p, _ := newTestProxy(t, eng, pc.RunWritesState(kind))
		if code, _ := do(t, http.MethodPost, p.address(), `{"serial":1}`); code != http.StatusForbidden {
			t.Fatalf("%s: got %d", kind, code)
		}
		if snap := eng.snapshot(); snap.statePosts != 0 || snap.state != nil {
			t.Fatalf("%s: the engine was called", kind)
		}
		if p.unsavedState() != nil {
			t.Fatalf("%s: a refused write must not be kept as unsaved state", kind)
		}
	}
}

// 写不进引擎：给执行器 500，并记下这份状态（只留最新一份）；之后写成功即清空。
func TestProxyUnsavedState(t *testing.T) {
	cases := []struct {
		status    int
		posts     int // 打到引擎的次数：409 / 422 不重试，其余试满
		leaseLost bool
	}{
		{409, 1, true}, {422, 1, false}, {500, 3, false}, {503, 3, false},
	}
	for _, c := range cases {
		eng := newFakeEngine(t)
		eng.set(func(e *fakeEngine) { e.statePostStatus = c.status })
		p, lost := newTestProxy(t, eng, true)
		if code, _ := do(t, http.MethodPost, p.address(), `{"serial":1}`); code != http.StatusInternalServerError {
			t.Fatalf("engine %d: got %d", c.status, code)
		}
		if got := eng.snapshot().statePosts; got != c.posts {
			t.Fatalf("engine %d: %d attempts, want %d", c.status, got, c.posts)
		}
		if got := lost.Load() == 1; got != c.leaseLost {
			t.Fatalf("engine %d: lease-lost callback fired = %v", c.status, got)
		}
		if code, _ := do(t, http.MethodPost, p.address(), `{"serial":2}`); code != http.StatusInternalServerError {
			t.Fatalf("engine %d: got %d", c.status, code)
		}
		if string(p.unsavedState()) != `{"serial":2}` {
			t.Fatalf("engine %d: unsaved = %q, want the latest body", c.status, p.unsavedState())
		}
		eng.set(func(e *fakeEngine) { e.statePostStatus = 0 })
		if code, _ := do(t, http.MethodPost, p.address(), `{"serial":3}`); code != http.StatusOK {
			t.Fatalf("got %d", code)
		}
		if p.unsavedState() != nil {
			t.Fatalf("engine %d: unsaved state must be cleared by a later successful write", c.status)
		}
	}
}

func TestProxyWriteTooLarge(t *testing.T) {
	eng := newFakeEngine(t)
	p, _ := newTestProxy(t, eng, true)
	req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, p.address(), bytes.NewReader(make([]byte, pc.MaxStateBytes+1)))
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusInternalServerError || eng.snapshot().statePosts != 0 || p.unsavedState() != nil {
		t.Fatalf("status = %d, posts = %d", resp.StatusCode, eng.snapshot().statePosts)
	}
}

// 加锁 / 解锁在本机答应，不打到引擎。
func TestProxyLockUnlockLocal(t *testing.T) {
	eng := newFakeEngine(t)
	p, _ := newTestProxy(t, eng, false)
	before := eng.snapshot()
	for _, m := range []string{methodLock, methodUnlock} {
		if code, _ := do(t, m, p.address(), `{"ID":"x","Operation":"OperationTypeApply"}`); code != http.StatusOK {
			t.Fatalf("%s: got %d", m, code)
		}
	}
	after := eng.snapshot()
	if after.stateGets != before.stateGets || after.statePosts != before.statePosts {
		t.Fatal("lock / unlock must not reach the engine")
	}
	if code, _ := do(t, http.MethodDelete, p.address(), ""); code != http.StatusMethodNotAllowed {
		t.Fatalf("DELETE: got %d", code)
	}
}

// 地址带 128 位随机路径：不知道它的进程用不了转发口——而且拒绝用的是 403，不是协议里表示「没有状态」的 404。
func TestProxyRequiresSecretPath(t *testing.T) {
	eng := newFakeEngine(t)
	eng.set(func(e *fakeEngine) { e.state = []byte(`{"serial":3}`) })
	p, _ := newTestProxy(t, eng, true)
	q, _ := newTestProxy(t, eng, true)
	if p.path == q.path || len(p.path) != len("/")+32+len("/state") {
		t.Fatalf("paths: %q %q", p.path, q.path)
	}
	base := p.address()[:strings.Index(p.address(), p.path)]
	for _, path := range []string{"/", "/state", "/" + strings.Repeat("0", 32) + "/state", q.path, p.path + "/", p.path + "x"} {
		for _, m := range []string{http.MethodGet, http.MethodPost, methodLock} {
			if code, _ := do(t, m, base+path, `{}`); code != http.StatusForbidden {
				t.Fatalf("%s %s: got %d, want 403", m, path, code)
			}
		}
	}
	if snap := eng.snapshot(); snap.stateGets != 0 || snap.statePosts != 0 {
		t.Fatal("requests with a wrong path reached the engine")
	}
}
