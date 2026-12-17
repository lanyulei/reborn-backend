package service_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lanyulei/reborn/backend/kit/provisioncontract"
	"github.com/lanyulei/reborn/backend/provision/internal/biz"
	"github.com/lanyulei/reborn/backend/provision/internal/biztest"
	"github.com/lanyulei/reborn/backend/provision/internal/service"
)

const (
	runnerID  = "018f0000-0000-7000-8000-0000000000aa"
	accountID = "018f0000-0000-7000-8000-0000000000c1"
	stackID   = "018f0000-0000-7000-8000-0000000000d1"
	tplVerID  = "018f0000-0000-7000-8000-0000000000e1"
	revID     = "018f0000-0000-7000-8000-0000000000f1"
	planID    = "018f0000-0000-7000-8000-000000000a01"
	lineage   = "5f0c2b1e-4c1f-0f5e-9a55-0f8a3b9f6a11"

	secretEnv = "write-key-SECRET-7f3a"
	secretVar = "p@ss-SECRET-91bc"
)

func runID(n int) string { return fmt.Sprintf("018f0000-0000-7000-8000-%012d", n) }

// syncBuffer 并发安全的日志缓冲。
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// blockingStates 让 Snapshot 停在闸里（并发闸测试用）。
type blockingStates struct {
	*biztest.Store
	entered chan struct{}
	release chan struct{}
}

func (b *blockingStates) Snapshot(ctx context.Context, id string) (*biz.StateContext, error) {
	if b.entered != nil {
		b.entered <- struct{}{}
		<-b.release
	}
	return b.Store.Snapshot(ctx, id)
}

// env 一台内存引擎，经真实的 HTTP 路由访问。
type env struct {
	t      *testing.T
	store  *biztest.Store
	states *blockingStates
	cipher *biztest.Cipher
	logs   *syncBuffer
	srv    *httptest.Server
	token  string
	files  map[string]string

	// connsMu / conns 正在处理请求的连接（ConnState：读到了请求字节、还没应答完）。并发闸的测试据此知道
	// 补进去的请求已经到了服务端。
	connsMu sync.Mutex
	conns   map[net.Conn]bool
}

// busy 当前正在处理请求的连接数。
func (e *env) busy() int {
	e.connsMu.Lock()
	defer e.connsMu.Unlock()
	return len(e.conns)
}

func newEnv(t *testing.T) *env {
	t.Helper()
	e := &env{t: t, store: biztest.NewStore(), cipher: biztest.NewCipher(), logs: &syncBuffer{}}
	e.states = &blockingStates{Store: e.store}
	logger := slog.New(slog.NewTextHandler(e.logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	obs := biztest.NewObserver()
	uc := biz.NewRunnerUsecase(biz.RunnerDeps{Runners: e.store, Queue: e.store, Progress: e.store, Cipher: e.cipher, Obs: obs, Logger: logger})
	states := biz.NewStateUsecase(e.states, e.store, e.store, e.cipher, obs, logger)
	svc := service.NewRunnerService(uc, states, logger)
	mux := http.NewServeMux()
	for path, h := range svc.Routes() {
		mux.HandleFunc(path, h)
	}
	e.srv = httptest.NewUnstartedServer(mux)
	e.conns = map[net.Conn]bool{}
	e.srv.Config.ConnState = func(c net.Conn, state http.ConnState) {
		e.connsMu.Lock()
		defer e.connsMu.Unlock()
		switch state {
		case http.StateActive:
			e.conns[c] = true
		case http.StateIdle, http.StateClosed, http.StateHijacked:
			delete(e.conns, c)
		}
	}
	e.srv.Start()
	t.Cleanup(e.srv.Close)

	token, hash, err := provisioncontract.NewRunnerToken(runnerID)
	if err != nil {
		t.Fatal(err)
	}
	e.token = token
	e.store.AddRunner(biztest.RunnerRow{Runner: biz.Runner{ID: runnerID, Enabled: true, TokenHash: hash, Contract: provisioncontract.ContractVersion}})
	e.store.AddAccount(biztest.AccountRow{ID: accountID, Account: biz.Account{
		MaxConcurrency: 3,
		ReadEnv:        e.seal(`{"CLOUD_KEY":"read-key"}`),
		WriteEnv:       e.seal(`{"CLOUD_KEY":"` + secretEnv + `"}`),
	}})
	e.files = map[string]string{"main.tf": `resource "terraform_data" "a" {}`}
	e.setTemplate()
	e.store.AddRevision(revID, biz.Revision{
		TemplateVersionID: tplVerID, Variables: []byte(`{}`), SecretVariables: e.seal(`{"db_password":"` + secretVar + `"}`), Refs: []byte(`[]`),
	})
	e.store.AddStack(biztest.StackRow{ID: stackID})
	return e
}

func (e *env) setTemplate() {
	raw, _ := json.Marshal(e.files)
	e.store.AddTemplate(tplVerID, biz.TemplateVersion{
		Files: raw, FilesSHA256: provisioncontract.FilesDigest(e.files), Providers: []byte(`["terraform.io/builtin/terraform"]`),
	})
}

func (e *env) seal(plain string) []byte {
	out, err := e.cipher.Seal(plain)
	if err != nil {
		e.t.Fatal(err)
	}
	return out
}

func sha(raw []byte) string {
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

// queue 排一条运行；执行类同时登记计划（变更集 = 地址、动作成对给出）。
func (e *env) queue(n int, kind string, pairs ...string) string {
	e.t.Helper()
	id := runID(n)
	r := biztest.RunRow{QueuedRun: biz.QueuedRun{
		ID: id, StackID: stackID, AccountID: accountID, RevisionID: revID, Kind: kind, TimeoutS: 600,
		BaseSerial: e.store.Stack(stackID).StateSerial,
	}}
	if kind == provisioncontract.RunApply {
		r.PlanID = planID
		cs := &provisioncontract.ChangeSet{}
		for i := 0; i+1 < len(pairs); i += 2 {
			cs.Resources = append(cs.Resources, provisioncontract.ResourceChange{Address: pairs[i], Type: "terraform_data", Action: pairs[i+1]})
		}
		if err := cs.Normalize(); err != nil {
			e.t.Fatal(err)
		}
		digest, _ := cs.Digest()
		raw, _ := json.Marshal(cs)
		e.store.AddPlan(biztest.PlanRow{
			PlanMaterial: biz.PlanMaterial{ID: planID, Status: provisioncontract.PlanApplying, ApplyRunID: id, ChangeSetDigest: digest},
			RunID:        runID(900), ChangeSet: raw,
		}, e.planBlob())
		r.BaseSerial = e.store.Stack(stackID).StateSerial
	}
	e.store.AddRun(r)
	e.store.UpdateStack(stackID, func(st *biztest.StackRow) { st.ActiveRunID = id })
	return id
}

// planBlob 经真实的协议产出一份计划文件（内容 PLANFILE）：排一条计划类运行、领取、带着计划文件结束。
func (e *env) planBlob() *biz.Blob {
	e.t.Helper()
	id := e.queue(900, provisioncontract.RunPlan)
	task := e.claim()
	if task == nil || task.RunID != id {
		e.t.Fatalf("plan run not claimed: %+v", task)
	}
	cs := &provisioncontract.ChangeSet{}
	digest, _ := cs.Digest()
	file := []byte("PLANFILE")
	code, body := e.post(provisioncontract.RunnerPathFinish, provisioncontract.FinishRequest{
		RunID: task.RunID, LeaseToken: task.LeaseToken, Outcome: provisioncontract.OutcomeOK,
		ChangeSet: cs, ChangeSetDigest: digest, PlanFile: file, PlanFileSHA256: sha(file),
	})
	if code != http.StatusOK {
		e.t.Fatalf("finish plan run: %d %s", code, body)
	}
	e.store.UpdateStack(stackID, func(st *biztest.StackRow) { st.ActiveRunID = "" })
	return e.store.PlanFile(id)
}

// call 发一个请求，返回状态码与应答体。
func (e *env) call(method, path string, body []byte, hdr map[string]string) (int, []byte) {
	e.t.Helper()
	req, err := http.NewRequestWithContext(context.Background(), method, e.srv.URL+path, bytes.NewReader(body))
	if err != nil {
		e.t.Fatal(err)
	}
	if _, ok := hdr["Authorization"]; !ok {
		req.Header.Set("Authorization", "Bearer "+e.token)
	}
	for k, v := range hdr {
		if v != "" {
			req.Header.Set(k, v)
		}
	}
	resp, err := http.DefaultClient.Do(req) //nolint:gosec // G704：测试只请求本进程的 httptest 服务
	if err != nil {
		e.t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	out, err := io.ReadAll(resp.Body)
	if err != nil {
		e.t.Fatal(err)
	}
	return resp.StatusCode, out
}

func (e *env) post(path string, in any) (int, []byte) {
	e.t.Helper()
	raw, _ := json.Marshal(in)
	return e.call(http.MethodPost, path, raw, nil)
}

func (e *env) claim() *provisioncontract.Task {
	e.t.Helper()
	code, body := e.call(http.MethodPost, provisioncontract.RunnerPathClaim, nil, nil)
	if code != http.StatusOK {
		e.t.Fatalf("claim: %d %s", code, body)
	}
	var out provisioncontract.ClaimResponse
	if err := json.Unmarshal(body, &out); err != nil {
		e.t.Fatal(err)
	}
	return out.Task
}

func stateHeaders(task *provisioncontract.Task) map[string]string {
	return map[string]string{
		provisioncontract.HeaderRunID:      task.RunID,
		provisioncontract.HeaderLeaseToken: task.LeaseToken,
		provisioncontract.HeaderFenceToken: strconv.FormatInt(task.FenceToken, 10),
	}
}

func (e *env) finish(task *provisioncontract.Task, outcome string) {
	e.t.Helper()
	if code, body := e.post(provisioncontract.RunnerPathFinish, provisioncontract.FinishRequest{RunID: task.RunID, LeaseToken: task.LeaseToken, Outcome: outcome}); code != http.StatusOK {
		e.t.Fatalf("finish: %d %s", code, body)
	}
	e.store.UpdateStack(stackID, func(st *biztest.StackRow) { st.ActiveRunID = "" })
}

func stateJSON(serial int64, names ...string) []byte {
	var b strings.Builder
	fmt.Fprintf(&b, `{"version":4,"serial":%d,"lineage":%q,"outputs":{},"resources":[`, serial, lineage)
	for i, n := range names {
		if i > 0 {
			b.WriteByte(',')
		}
		fmt.Fprintf(&b, `{"mode":"managed","type":"terraform_data","name":%q,"provider":"provider[\"terraform.io/builtin/terraform\"]","instances":[{"attributes":{"id":"id-%s"}}]}`, n, n)
	}
	b.WriteString(`]}`)
	return []byte(b.String())
}

func TestFullFlow(t *testing.T) {
	e := newEnv(t)
	id := e.queue(1, provisioncontract.RunApply, "terraform_data.a", provisioncontract.ActionCreate)

	code, body := e.post(provisioncontract.RunnerPathHeartbeat, provisioncontract.HeartbeatRequest{
		AgentVersion: "test", Hostname: "node", Capacity: 2, ContractVersion: provisioncontract.ContractVersion,
	})
	if code != http.StatusOK || !strings.Contains(string(body), `"enabled":true`) {
		t.Fatalf("heartbeat: %d %s", code, body)
	}
	task := e.claim()
	if task == nil || task.RunID != id || task.Env["CLOUD_KEY"] != secretEnv || string(task.Variables["db_password"]) != `"`+secretVar+`"` ||
		task.Plan == nil || string(task.Plan.File) != "PLANFILE" {
		t.Fatalf("task = %+v", task)
	}
	if e.claim() != nil {
		t.Fatal("second claim must return no task")
	}

	code, body = e.post(provisioncontract.RunnerPathReport, provisioncontract.ReportRequest{
		RunID: task.RunID, LeaseToken: task.LeaseToken, Chunks: []provisioncontract.LogChunk{{Seq: 1, Content: "hello"}},
	})
	if code != http.StatusOK || !strings.Contains(string(body), `"ack_seq":1`) {
		t.Fatalf("report: %d %s", code, body)
	}

	hdr := stateHeaders(task)
	// 新栈：204，没有应答体。
	if code, body = e.call(http.MethodGet, provisioncontract.RunnerPathState, nil, hdr); code != http.StatusNoContent || len(body) != 0 {
		t.Fatalf("state GET on a fresh stack: %d %q", code, body)
	}
	want := stateJSON(1, "a")
	if code, body = e.call(http.MethodPost, provisioncontract.RunnerPathState, want, hdr); code != http.StatusOK {
		t.Fatalf("state POST: %d %s", code, body)
	}
	if code, body = e.call(http.MethodGet, provisioncontract.RunnerPathState, nil, hdr); code != http.StatusOK || !bytes.Equal(body, want) {
		t.Fatalf("state GET: %d %q", code, body)
	}
	e.finish(task, provisioncontract.OutcomeOK)
	if run := e.store.Run(id); run.Status != provisioncontract.RunSucceeded {
		t.Fatalf("run = %s", run.Status)
	}
	// 结束之后：围栏失效。
	if code, _ = e.call(http.MethodPost, provisioncontract.RunnerPathState, stateJSON(2, "a"), hdr); code != http.StatusConflict {
		t.Fatalf("state POST after finish: %d, want 409", code)
	}
	if code, _ = e.call(http.MethodGet, provisioncontract.RunnerPathState, nil, hdr); code != http.StatusConflict {
		t.Fatalf("state GET after finish: %d, want 409", code)
	}
	// 此时节点改传未采纳状态（不带围栏头也收）。
	delete(hdr, provisioncontract.HeaderFenceToken)
	if code, body = e.call(http.MethodPost, provisioncontract.RunnerPathPendingState, stateJSON(2, "a", "b"), hdr); code != http.StatusOK {
		t.Fatalf("pending state: %d %s", code, body)
	}
	if rows := e.store.PendingRows(); len(rows) != 1 || rows[0].ExecutorSerial != 2 {
		t.Fatalf("pending rows = %+v", rows)
	}

	// 凭据、敏感变量、令牌、状态与计划文件都不进日志。
	logs := e.logs.String()
	_, secret, _ := provisioncontract.ParseRunnerToken(e.token)
	for _, s := range []string{secretEnv, secretVar, secret, task.LeaseToken, "PLANFILE", "id-a", "hello"} {
		if strings.Contains(logs, s) {
			t.Errorf("log leaks %q", s)
		}
	}
	if !strings.Contains(logs, "state version written") {
		t.Fatalf("expected engine logs, got: %s", logs)
	}
}

func TestEveryRouteRequiresBearer(t *testing.T) {
	e := newEnv(t)
	other, _, _ := provisioncontract.NewRunnerToken(runnerID)
	for _, path := range []string{
		provisioncontract.RunnerPathHeartbeat, provisioncontract.RunnerPathClaim, provisioncontract.RunnerPathReport,
		provisioncontract.RunnerPathFinish, provisioncontract.RunnerPathState, provisioncontract.RunnerPathPendingState,
	} {
		for name, auth := range map[string]string{"none": "", "basic": "Basic abc", "garbage": "Bearer nope", "wrong secret": "Bearer " + other} {
			methods := []string{http.MethodPost}
			if path == provisioncontract.RunnerPathState {
				methods = append(methods, http.MethodGet)
			}
			for _, m := range methods {
				code, body := e.call(m, path, []byte(`{}`), map[string]string{"Authorization": auth})
				if code != http.StatusUnauthorized {
					t.Errorf("%s %s (%s): %d %s, want 401", m, path, name, code, body)
				}
			}
		}
	}
}

func TestMethodNotAllowed(t *testing.T) {
	e := newEnv(t)
	for path, method := range map[string]string{
		provisioncontract.RunnerPathHeartbeat:    http.MethodGet,
		provisioncontract.RunnerPathClaim:        http.MethodGet,
		provisioncontract.RunnerPathFinish:       http.MethodPut,
		provisioncontract.RunnerPathState:        http.MethodDelete,
		provisioncontract.RunnerPathPendingState: http.MethodGet,
	} {
		if code, _ := e.call(method, path, nil, nil); code != http.StatusMethodNotAllowed {
			t.Errorf("%s %s: %d, want 405", method, path, code)
		}
	}
	// 状态后端不实现执行器的加锁 / 解锁。
	for _, m := range []string{"LOCK", "UNLOCK"} {
		if code, _ := e.call(m, provisioncontract.RunnerPathState, nil, nil); code != http.StatusMethodNotAllowed {
			t.Errorf("%s state: %d, want 405", m, code)
		}
	}
}

func TestDisabledRunner(t *testing.T) {
	e := newEnv(t)
	e.queue(1, provisioncontract.RunCheck)
	row := e.store.RunnerRow(runnerID)
	row.Enabled = false
	e.store.AddRunner(row)
	if code, body := e.call(http.MethodPost, provisioncontract.RunnerPathClaim, nil, nil); code != http.StatusForbidden {
		t.Fatalf("claim by a disabled runner: %d %s, want 403", code, body)
	}
	code, body := e.post(provisioncontract.RunnerPathHeartbeat, provisioncontract.HeartbeatRequest{ContractVersion: 1})
	if code != http.StatusOK || !strings.Contains(string(body), `"enabled":false`) {
		t.Fatalf("heartbeat of a disabled runner: %d %s", code, body)
	}
}

func TestBadRequests(t *testing.T) {
	e := newEnv(t)
	e.queue(1, provisioncontract.RunApply, "terraform_data.a", provisioncontract.ActionCreate)
	task := e.claim()
	hdr := stateHeaders(task)

	cases := []struct {
		name   string
		method string
		path   string
		body   []byte
		hdr    map[string]string
		want   int
	}{
		{"heartbeat malformed json", http.MethodPost, provisioncontract.RunnerPathHeartbeat, []byte(`{`), nil, 400},
		{"report malformed json", http.MethodPost, provisioncontract.RunnerPathReport, []byte(`[]`), nil, 400},
		{"report without run", http.MethodPost, provisioncontract.RunnerPathReport, []byte(`{}`), nil, 400},
		{
			"finish unknown outcome", http.MethodPost, provisioncontract.RunnerPathFinish,
			[]byte(`{"run_id":"` + task.RunID + `","lease_token":"` + task.LeaseToken + `","outcome":"maybe"}`), nil, 400,
		},
		{
			"report wrong lease", http.MethodPost, provisioncontract.RunnerPathReport,
			[]byte(`{"run_id":"` + task.RunID + `","lease_token":"deadbeef"}`), nil, 409,
		},
		{
			"heartbeat body too large", http.MethodPost, provisioncontract.RunnerPathHeartbeat,
			[]byte(`{"hostname":"` + strings.Repeat("x", 70<<10) + `"}`), nil, 413,
		},
		{"claim body too large", http.MethodPost, provisioncontract.RunnerPathClaim, bytes.Repeat([]byte("x"), 70<<10), nil, 413},
		{"state without headers", http.MethodGet, provisioncontract.RunnerPathState, nil, nil, 400},
		{"state bad fence header", http.MethodGet, provisioncontract.RunnerPathState, nil, map[string]string{
			provisioncontract.HeaderRunID: task.RunID, provisioncontract.HeaderLeaseToken: task.LeaseToken, provisioncontract.HeaderFenceToken: "abc",
		}, 400},
		{"state stale fence", http.MethodPost, provisioncontract.RunnerPathState, stateJSON(1, "a"), map[string]string{
			provisioncontract.HeaderRunID: task.RunID, provisioncontract.HeaderLeaseToken: task.LeaseToken, provisioncontract.HeaderFenceToken: "7",
		}, 409},
		{"state garbage", http.MethodPost, provisioncontract.RunnerPathState, []byte("garbage"), hdr, 422},
		{"state empty", http.MethodPost, provisioncontract.RunnerPathState, nil, hdr, 422},
		{"state unexplained resource", http.MethodPost, provisioncontract.RunnerPathState, stateJSON(1, "a", "ghost"), hdr, 422},
		{"state too large", http.MethodPost, provisioncontract.RunnerPathState, make([]byte, provisioncontract.MaxStateBytes+1), hdr, 422},
		{"pending too large", http.MethodPost, provisioncontract.RunnerPathPendingState, make([]byte, provisioncontract.MaxStateBytes+1), hdr, 413},
		{"pending empty", http.MethodPost, provisioncontract.RunnerPathPendingState, nil, hdr, 400},
		{"pending without headers", http.MethodPost, provisioncontract.RunnerPathPendingState, []byte("x"), nil, 400},
	}
	for _, c := range cases {
		code, body := e.call(c.method, c.path, c.body, c.hdr)
		if code != c.want {
			t.Errorf("%s: %d %s, want %d", c.name, code, body, c.want)
		}
	}
	if st := e.store.Stack(stackID); st.StateSerial != 0 {
		t.Fatal("a rejected request wrote state")
	}
}

// 读不到绝不当空：栈有状态而读不出来时应答 500，绝不是 204，应答体也不带内部原因。
func TestStateGetCorruptionIs500(t *testing.T) {
	for name, corrupt := range map[string]func(e *env){
		"version missing": func(e *env) { e.store.DropVersion(stackID, 1) },
		"content corrupt": func(e *env) {
			e.store.CorruptVersion(stackID, 1, func(v *biztest.VersionRow) { v.Content[len(v.Content)-1] ^= 0xff })
		},
		"digest mismatch": func(e *env) {
			e.store.CorruptVersion(stackID, 1, func(v *biztest.VersionRow) { v.SHA256 = sha([]byte("x")) })
		},
	} {
		e := newEnv(t)
		e.queue(1, provisioncontract.RunApply, "terraform_data.a", provisioncontract.ActionCreate)
		task := e.claim()
		if code, body := e.call(http.MethodPost, provisioncontract.RunnerPathState, stateJSON(1, "a"), stateHeaders(task)); code != 200 {
			t.Fatalf("%s: seed: %d %s", name, code, body)
		}
		corrupt(e)
		code, body := e.call(http.MethodGet, provisioncontract.RunnerPathState, nil, stateHeaders(task))
		if code != http.StatusInternalServerError {
			t.Errorf("%s: state GET = %d %s, want 500", name, code, body)
		}
		if string(bytes.TrimSpace(body)) != `{"error":"internal error"}` {
			t.Errorf("%s: 500 body leaks detail: %s", name, body)
		}
	}
	// 数据库故障同理。
	e := newEnv(t)
	e.queue(1, provisioncontract.RunCheck)
	task := e.claim()
	e.store.SetErr(fmt.Errorf("db down"))
	if code, _ := e.call(http.MethodGet, provisioncontract.RunnerPathState, nil, stateHeaders(task)); code != http.StatusInternalServerError {
		t.Fatalf("state GET with the store down = %d, want 500", code)
	}
}

// 同一节点的大请求：在途 4 个、排队 8 个，再多即 429。
func TestHeavyGate(t *testing.T) {
	e := newEnv(t)
	e.queue(1, provisioncontract.RunCheck)
	task := e.claim()
	hdr := stateHeaders(task)
	e.states.entered = make(chan struct{}, 64)
	e.states.release = make(chan struct{})
	// 断言失败时也要让停在闸里的请求退出，否则 httptest.Server.Close 会一直等这些连接（整个包卡到超时）。
	var once sync.Once
	release := func() { once.Do(func() { close(e.states.release) }) }
	t.Cleanup(release)

	const inflight, queued = 4, 8
	var (
		wg       sync.WaitGroup
		mu       sync.Mutex
		passed   int
		rejected int
	)
	send := func() {
		wg.Add(1)
		go func() {
			defer wg.Done()
			code, _ := e.call(http.MethodGet, provisioncontract.RunnerPathState, nil, hdr)
			mu.Lock()
			defer mu.Unlock()
			switch code {
			case http.StatusNoContent:
				passed++
			case http.StatusTooManyRequests:
				rejected++
			default:
				t.Errorf("gated request = %d", code)
			}
		}()
	}
	// full 等在途与排队的请求都到了服务端（每个请求一条连接，正在处理中）。
	busy := func() {
		t.Helper()
		deadline := time.Now().Add(10 * time.Second)
		for e.busy() < inflight+queued {
			if time.Now().After(deadline) {
				t.Fatal("requests did not reach the server")
			}
			time.Sleep(5 * time.Millisecond)
		}
	}
	for range inflight + queued {
		send()
	}
	for range inflight {
		select {
		case <-e.states.entered:
		case <-time.After(10 * time.Second):
			t.Fatal("requests did not reach the handler")
		}
	}
	// 等排队的 8 个都进了闸：此后再来的一律 429。探测请求带短超时——闸未满时它会排进去，超时即退出、让出位置；
	// 它也可能抢在某个排队请求前面（那个请求就拿到 429 退出），所以每探测掉一个就补一个排队请求。
	deadline := time.Now().Add(10 * time.Second)
	for {
		busy()
		if e.probe(hdr) == http.StatusTooManyRequests {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("gate never filled")
		}
		send()
	}
	// 小请求不过闸。
	if code, _ := e.post(provisioncontract.RunnerPathReport, provisioncontract.ReportRequest{RunID: task.RunID, LeaseToken: task.LeaseToken}); code != http.StatusOK {
		t.Fatalf("report while the gate is full: %d", code)
	}
	release()
	wg.Wait()
	if passed < inflight {
		t.Fatalf("only %d gated requests were served, want at least the %d in flight (rejected %d)", passed, inflight, rejected)
	}
}

// probe 带 200ms 超时读一次状态；超时返回 0。
func (e *env) probe(hdr map[string]string) int {
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, e.srv.URL+provisioncontract.RunnerPathState, nil)
	if err != nil {
		e.t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+e.token)
	for k, v := range hdr {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0
	}
	defer func() { _ = resp.Body.Close() }()
	return resp.StatusCode
}
