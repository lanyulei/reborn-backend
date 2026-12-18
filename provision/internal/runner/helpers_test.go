package runner

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	pc "github.com/lanyulei/reborn/backend/kit/provisioncontract"
)

const (
	testToken   = "0193a1b2-0000-7000-8000-000000000001." + testSecret
	testSecret  = "s3cr3t-runner-token-value-0123456789abcdef"
	testRunID   = "0193a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5b"
	testLease   = "lease-token-0123456789"
	builtinProv = "terraform.io/builtin/terraform"
)

// ---------------------------------------------------------------------------
// 假引擎：内存里实现节点协议（含状态存储）
// ---------------------------------------------------------------------------

type fakeEngine struct {
	t   *testing.T
	srv *httptest.Server

	mu         sync.Mutex
	tasks      []*pc.Task
	claims     int
	heartbeats []pc.HeartbeatRequest
	reports    int
	logs       map[int64]string
	events     map[int64]pc.ProgressEvent
	finishes   []pc.FinishRequest
	// finishAttempts 收到的结束请求数（含被拒绝的）。
	finishAttempts int
	state          []byte
	stateGets      int
	statePosts     int
	pending        [][]byte
	badAuth        int

	// 行为开关（0 = 正常）。
	reportStatus    int
	reportStop      bool
	noAck           bool
	finishStatus    int
	stateGetStatus  int
	statePostStatus int
	pendingStatus   int
	statePostDelay  time.Duration
	statePostsBegun int
	// reportGate 非 nil 时，上报请求在应答之前等它关闭（模拟一次很慢的上报）；reportsBegun 是已到达的上报数。
	reportGate   chan struct{}
	reportsBegun int
	// pendingAtFinish 第一次结束上报被接受时，已收到的未采纳状态份数。
	pendingAtFinish int

	finished chan pc.FinishRequest
}

func newFakeEngine(t *testing.T) *fakeEngine {
	t.Helper()
	e := &fakeEngine{t: t, logs: map[int64]string{}, events: map[int64]pc.ProgressEvent{}, finished: make(chan pc.FinishRequest, 16)}
	e.srv = httptest.NewServer(e)
	t.Cleanup(e.srv.Close)
	return e
}

func (e *fakeEngine) set(fn func(e *fakeEngine)) {
	e.mu.Lock()
	defer e.mu.Unlock()
	fn(e)
}

func (e *fakeEngine) push(task *pc.Task) {
	e.set(func(e *fakeEngine) { e.tasks = append(e.tasks, task) })
}

func (e *fakeEngine) logText() string {
	e.mu.Lock()
	defer e.mu.Unlock()
	var b strings.Builder
	for seq := int64(1); ; seq++ {
		c, ok := e.logs[seq]
		if !ok {
			break
		}
		b.WriteString(c)
	}
	return b.String()
}

func (e *fakeEngine) eventList() []pc.ProgressEvent {
	e.mu.Lock()
	defer e.mu.Unlock()
	var out []pc.ProgressEvent
	for seq := int64(1); ; seq++ {
		ev, ok := e.events[seq]
		if !ok {
			break
		}
		out = append(out, ev)
	}
	return out
}

func (e *fakeEngine) snapshot() fakeEngine {
	e.mu.Lock()
	defer e.mu.Unlock()
	return fakeEngine{
		claims: e.claims, heartbeats: append([]pc.HeartbeatRequest(nil), e.heartbeats...), reports: e.reports,
		finishAttempts: e.finishAttempts,
		finishes:       append([]pc.FinishRequest(nil), e.finishes...), state: e.state, stateGets: e.stateGets,
		statePosts: e.statePosts, statePostsBegun: e.statePostsBegun, pending: append([][]byte(nil), e.pending...), badAuth: e.badAuth,
		reportsBegun: e.reportsBegun, pendingAtFinish: e.pendingAtFinish,
	}
}

// waitFinish 等一次结束上报。
func (e *fakeEngine) waitFinish(t *testing.T, d time.Duration) pc.FinishRequest {
	t.Helper()
	select {
	case f := <-e.finished:
		return f
	case <-time.After(d):
		t.Fatalf("no finish report within %s; log so far:\n%s", d, e.logText())
		return pc.FinishRequest{}
	}
}

func (e *fakeEngine) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	if r.URL.Path == pc.RunnerPathState && r.Method == http.MethodPost {
		e.mu.Lock()
		e.statePostsBegun++
		delay := e.statePostDelay
		e.mu.Unlock()
		time.Sleep(delay)
	}
	if r.URL.Path == pc.RunnerPathReport {
		e.mu.Lock()
		e.reportsBegun++
		gate := e.reportGate
		e.mu.Unlock()
		if gate != nil {
			<-gate
		}
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if r.Header.Get("Authorization") != "Bearer "+testToken {
		e.badAuth++
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	reply := func(v any) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(v)
	}
	switch r.URL.Path {
	case pc.RunnerPathHeartbeat:
		var req pc.HeartbeatRequest
		_ = json.Unmarshal(body, &req)
		e.heartbeats = append(e.heartbeats, req)
		reply(pc.HeartbeatResponse{Enabled: true})
	case pc.RunnerPathClaim:
		e.claims++
		var resp pc.ClaimResponse
		if len(e.tasks) > 0 {
			resp.Task, e.tasks = e.tasks[0], e.tasks[1:]
		}
		reply(resp)
	case pc.RunnerPathReport:
		e.reports++
		if e.reportStatus != 0 {
			w.WriteHeader(e.reportStatus)
			return
		}
		var req pc.ReportRequest
		_ = json.Unmarshal(body, &req)
		if len(req.Chunks) > pc.MaxLogChunks || len(req.Events) > pc.MaxEvents {
			e.t.Errorf("report exceeds limits: %d chunks, %d events", len(req.Chunks), len(req.Events))
		}
		resp := pc.ReportResponse{Stop: e.reportStop}
		if !e.noAck {
			for _, c := range req.Chunks {
				if len(c.Content) > pc.MaxLogChunkBytes {
					e.t.Errorf("chunk %d exceeds the size limit", c.Seq)
				}
				e.logs[c.Seq] = c.Content
			}
			for _, ev := range req.Events {
				e.events[ev.Seq] = ev
			}
		}
		for {
			if _, ok := e.logs[resp.AckSeq+1]; !ok {
				break
			}
			resp.AckSeq++
		}
		for {
			if _, ok := e.events[resp.AckEventSeq+1]; !ok {
				break
			}
			resp.AckEventSeq++
		}
		reply(resp)
	case pc.RunnerPathFinish:
		e.finishAttempts++
		if e.finishStatus != 0 {
			w.WriteHeader(e.finishStatus)
			return
		}
		var req pc.FinishRequest
		_ = json.Unmarshal(body, &req)
		if len(e.finishes) == 0 {
			e.pendingAtFinish = len(e.pending)
		}
		e.finishes = append(e.finishes, req)
		e.finished <- req
		w.WriteHeader(http.StatusOK)
	case pc.RunnerPathState, pc.RunnerPathPendingState:
		if r.Header.Get(pc.HeaderRunID) == "" || r.Header.Get(pc.HeaderLeaseToken) != testLease || r.Header.Get(pc.HeaderFenceToken) != "7" {
			e.badAuth++
			w.WriteHeader(http.StatusConflict)
			return
		}
		if r.URL.Path == pc.RunnerPathPendingState {
			if e.pendingStatus != 0 {
				w.WriteHeader(e.pendingStatus)
				return
			}
			e.pending = append(e.pending, body)
			w.WriteHeader(http.StatusOK)
			return
		}
		if r.Method == http.MethodGet {
			e.stateGets++
			switch {
			case e.stateGetStatus != 0:
				w.WriteHeader(e.stateGetStatus)
			case e.state == nil:
				w.WriteHeader(pc.StateStatusEmpty)
			default:
				_, _ = w.Write(e.state)
			}
			return
		}
		e.statePosts++
		if e.statePostStatus != 0 {
			w.WriteHeader(e.statePostStatus)
			return
		}
		e.state = body
		w.WriteHeader(http.StatusOK)
	default:
		w.WriteHeader(http.StatusNotFound)
	}
}

// ---------------------------------------------------------------------------
// 假时钟
// ---------------------------------------------------------------------------

type fakeClock struct {
	mu      sync.Mutex
	now     time.Time
	waiters []fakeWaiter
}

type fakeWaiter struct {
	at time.Time
	ch chan time.Time
}

func newFakeClock() *fakeClock { return &fakeClock{now: time.Unix(1_700_000_000, 0)} }

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) After(d time.Duration) <-chan time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	ch := make(chan time.Time, 1)
	if d <= 0 {
		ch <- c.now
		return ch
	}
	c.waiters = append(c.waiters, fakeWaiter{at: c.now.Add(d), ch: ch})
	return ch
}

// Advance 把时钟拨快 d，并唤醒到期的等待者。
func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	kept := c.waiters[:0]
	for _, w := range c.waiters {
		if !w.at.After(c.now) {
			w.ch <- c.now
			continue
		}
		kept = append(kept, w)
	}
	c.waiters = kept
	c.mu.Unlock()
}

// pump 持续拨快时钟直到 stop 关闭（让依赖假时钟的重试 / 收尾走完）。
func (c *fakeClock) pump(stop <-chan struct{}, step time.Duration) {
	for {
		select {
		case <-stop:
			return
		case <-time.After(2 * time.Millisecond):
			c.Advance(step)
		}
	}
}

// ---------------------------------------------------------------------------
// 假执行器：一个 shell 脚本，行为由模块目录里的文件决定
// ---------------------------------------------------------------------------

// fakeExecutor 脚本约定（工作目录是模块目录）：
//   - 每次调用把参数记进 ../calls。
//   - init：打印一行；有 init_sleep 则先睡这么多秒；有 init_hang 则挂起到收到 INT（打印一行，以 1 退出）。
//     挂起前写 ../hanging。
//     有 init_fail_with_waivers 且豁免的覆盖文件在，以 1 退出。
//   - validate：豁免的覆盖文件在时以 validate_exit 的内容为退出码（缺省 0）。
//   - plan -refresh-only：以 refresh_exit 的内容为退出码（缺省 0）。
//   - plan：写 ../tfplan，以 plan_exit 的内容为退出码（缺省 2）。
//   - show：refresh 计划输出 drift.json，其余输出 show.json。
//   - apply：逐行输出 apply.jsonl；有 apply_stubborn 则不理会 INT、一直挂起（只能强杀）；
//     有 apply_hang 则挂起到收到 INT（打印一行，以 1 退出）；
//     有 apply_errored_state 则把它复制为 errored.tfstate；以 apply_exit 的内容为退出码（缺省 0）。
const fakeExecutor = `#!/bin/sh
echo "$*" >> ../calls
code() { if [ -f "$1" ]; then cat "$1"; else echo "$2"; fi; }
# 一开始就装好处理函数：没有处理函数时，shell 会把「前台子进程正常结束期间到达的 INT」丢掉。
trap 'echo "executor got INT"; exit 1' INT
hang() {
  echo started > ../hanging
  while :; do sleep 0.05; done
}
case "$1" in
init)
  echo "init: HOME=$HOME secret=$CLOUD_SECRET"
  if [ -f init_sleep ]; then sleep "$(cat init_sleep)"; fi
  if [ -f init_hang ]; then hang; fi
  if [ -f init_fail_with_waivers ] && [ -f zz_reborn_waivers_override.tf ]; then echo "Missing resource to override" >&2; exit 1; fi
  exit 0 ;;
validate)
  if [ -f zz_reborn_waivers_override.tf ]; then exit "$(code validate_exit 0)"; fi
  exit 0 ;;
plan)
  for a in "$@"; do
    if [ "$a" = "-refresh-only" ]; then echo refresh > ../refresh.tfplan; exit "$(code refresh_exit 0)"; fi
  done
  printf 'PLANFILE' > ../tfplan
  echo "plan error detail" >&2
  exit "$(code plan_exit 2)" ;;
show)
  case "$4" in
  *refresh*) cat drift.json ;;
  *) cat show.json ;;
  esac
  exit 0 ;;
apply)
  if [ -f apply.jsonl ]; then cat apply.jsonl; fi
  if [ -f apply_errored_state ]; then cp apply_errored_state errored.tfstate; fi
  if [ -f apply_stubborn ]; then trap '' INT; hang; fi
  if [ -f apply_hang ]; then hang; fi
  exit "$(code apply_exit 0)" ;;
esac
exit 3
`

// writeFakeExecutor 把假执行器写到临时目录，返回路径。
func writeFakeExecutor(t *testing.T) string {
	t.Helper()
	name := filepath.Join(t.TempDir(), "fake-executor")
	if err := os.WriteFile(name, []byte(fakeExecutor), 0o700); err != nil { //nolint:gosec // 测试脚本需要可执行
		t.Fatal(err)
	}
	return name
}

// ---------------------------------------------------------------------------
// 装配
// ---------------------------------------------------------------------------

type testLogs struct {
	mu  sync.Mutex
	buf strings.Builder
}

func (l *testLogs) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

func (l *testLogs) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.String()
}

// testRig 一套测试装配：假引擎 + 子进程沙箱的节点。
type testRig struct {
	eng  *fakeEngine
	r    *Runner
	logs *testLogs
	work string
}

// shortWorkDir 短路径的工作目录（macOS 的 t.TempDir 路径很长，且在 /var 下是符号链接）。
func shortWorkDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "rbp-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

func newRig(t *testing.T, executor string, mutate func(c *Config)) *testRig {
	t.Helper()
	eng := newFakeEngine(t)
	logs := &testLogs{}
	cfg := Config{
		EngineURL: eng.srv.URL, Token: testToken, WorkDir: shortWorkDir(t), ExecutorPath: executor,
		AllowNoContainer: true, PollInterval: 10 * time.Millisecond, HeartbeatInterval: 20 * time.Millisecond,
		StopGrace: 5 * time.Second, DrainTimeout: 20 * time.Second, Hostname: "test-host",
	}
	if mutate != nil {
		mutate(&cfg)
	}
	r, err := New(cfg, "v-test", slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
	if err != nil {
		t.Fatal(err)
	}
	r.tn.retryBase, r.tn.retryMax = 5*time.Millisecond, 20*time.Millisecond
	r.tn.finalizeSlack = 3 * time.Second
	r.tn.flushTimeout, r.tn.finishTimeout, r.tn.pendingTimeout = 2*time.Second, 2*time.Second, 300*time.Millisecond
	return &testRig{eng: eng, r: r, logs: logs, work: r.cfg.WorkDir}
}

// newTask 构造任务（摘要按文件算好）。
func newTask(kind string, files map[string]string) *pc.Task {
	return &pc.Task{
		RunID: testRunID, LeaseToken: testLease, LeaseSeconds: 60, FenceToken: 7, DeadlineSeconds: 3600,
		Kind: kind, StackID: "stack-1", Files: files, FilesSHA256: pc.FilesDigest(files),
		Variables:        map[string]json.RawMessage{"plain": json.RawMessage(`"one"`)},
		Env:              map[string]string{"CLOUD_SECRET": "cloud-secret-value-xyz"},
		AllowedProviders: []string{builtinProv},
	}
}

// session 为任务建一个会话（不经领取循环）。
func (g *testRig) session(t *testing.T, task *pc.Task) (*session, context.CancelFunc) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	s, err := newSession(g.r.deps, task, ctx.Done())
	if err != nil {
		t.Fatal(err)
	}
	return s, cancel
}

// runSession 跑完一个会话并返回结束上报。
func (g *testRig) runSession(t *testing.T, task *pc.Task) pc.FinishRequest {
	t.Helper()
	s, _ := g.session(t, task)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s.run(ctx)
	return g.eng.waitFinish(t, 5*time.Second)
}

func readTestdata(t *testing.T, name string) []byte {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("testdata", name))
	if err != nil {
		t.Fatal(err)
	}
	return data
}

// waitFloor 是按条件等待的最短上限：条件一满足就返回，放宽上限不拖慢通过的用例，
// 只避免机器负载高（-race 全量并行）时把慢当成失败。
const waitFloor = 30 * time.Second

// waitFor 轮询直到 cond 为真；上限不低于 waitFloor。
func waitFor(t *testing.T, d time.Duration, what string, cond func() bool) {
	t.Helper()
	d = max(d, waitFloor)
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func exists(name string) bool {
	_, err := os.Stat(name)
	return err == nil
}

func itoa(n int) string { return strconv.Itoa(n) }
