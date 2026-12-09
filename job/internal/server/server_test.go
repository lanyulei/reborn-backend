package server

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/lanyulei/reborn/backend/job/internal/biz"
	"github.com/lanyulei/reborn/backend/job/internal/biztest"
	"github.com/lanyulei/reborn/backend/job/internal/conf"
	"github.com/lanyulei/reborn/backend/job/internal/service"
	"github.com/lanyulei/reborn/backend/job/internal/worker"
	"github.com/lanyulei/reborn/backend/kit/httpx"
	"github.com/lanyulei/reborn/backend/kit/jobcontract"
	"github.com/lanyulei/reborn/backend/kit/kitconf"
	"github.com/lanyulei/reborn/backend/kit/throttle"

	"github.com/go-kratos/kratos/v3/transport"
	"google.golang.org/protobuf/types/known/durationpb"
)

func TestNewRoles(t *testing.T) {
	t.Setenv("SERVER_ROLES", "")
	must := func(c *conf.Server) conf.Roles {
		t.Helper()
		roles, err := conf.NewRoles(c)
		if err != nil {
			t.Fatalf("NewRoles() error = %v", err)
		}
		return roles
	}
	all := must(&conf.Server{})
	if !all.Has(conf.RoleEngine) || !all.Has(conf.RoleRunner) || len(all.List(conf.AllRoles...)) != 2 {
		t.Fatalf("empty config must enable all roles: %v", all.List(conf.AllRoles...))
	}
	if nilConf := must(nil); len(nilConf.List(conf.AllRoles...)) != 2 {
		t.Fatalf("nil config must enable all roles: %v", nilConf.List(conf.AllRoles...))
	}
	only := must(&conf.Server{Roles: []string{" Runner "}})
	if only.Has("engine") || !only.Has("runner") {
		t.Fatalf("roles = %v", only.List(conf.AllRoles...))
	}
	if _, err := conf.NewRoles(&conf.Server{Roles: []string{"runner", "bogus"}}); err == nil {
		t.Fatal("unknown role must fail assembly instead of being silently dropped")
	}
	t.Setenv("SERVER_ROLES", "engine")
	env := must(&conf.Server{Roles: []string{"runner"}})
	if !env.Has("engine") || env.Has("runner") {
		t.Fatalf("env must take precedence: %v", env.List(conf.AllRoles...))
	}
	t.Setenv("SERVER_ROLES", "runner, engine")
	if got := must(nil).List(conf.AllRoles...); !slices.Equal(got, []string{"engine", "runner"}) {
		t.Fatalf("list order = %v", got)
	}
}

func testLogger() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

type pinger struct{ err error }

func (p pinger) Ping() error { return p.err }

func do(t *testing.T, method, url, token string) (int, string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, method, url, strings.NewReader("{}"))
	if err != nil {
		t.Fatal(err)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(body)
}

func TestHTTPServerHealthAndMetrics(t *testing.T) {
	metrics, cleanup, err := NewMetrics()
	if err != nil {
		t.Fatal(err)
	}
	defer cleanup()
	ctx := context.Background()
	metrics.Record(ctx, "lease-sweep", 3, nil)
	metrics.Record(ctx, "log-purge", 0, errors.New("boom"))
	metrics.ObserveCall(ctx, biz.OpClaim, biz.ResultEmpty)
	metrics.AddExecutions(ctx, biz.EventLeaseExpired, 2)

	p := &pinger{}
	ts := httptest.NewServer(NewHTTPServer(&conf.Server{Http: &kitconf.HTTP{Timeout: durationpb.New(time.Second)}}, testLogger(), p))
	defer ts.Close()
	if code, body := do(t, http.MethodGet, ts.URL+"/healthz", ""); code != http.StatusOK || body != "ok" {
		t.Fatalf("healthz = %d %q", code, body)
	}
	// 数据库不可达：503，应答里没有驱动的错误原文（该接口不鉴权）。
	p.err = errors.New(`failed to connect to host=db.internal user=job_engine database=reborn: password authentication failed`)
	code, body := do(t, http.MethodGet, ts.URL+"/healthz", "")
	if code != http.StatusServiceUnavailable || strings.TrimSpace(body) != "database unreachable" {
		t.Fatalf("healthz with a dead database = %d %q", code, body)
	}
	code, body = do(t, http.MethodGet, ts.URL+"/metrics", "")
	if code != http.StatusOK {
		t.Fatalf("metrics = %d", code)
	}
	for _, want := range []string{
		`job_loop_runs_total{loop="lease-sweep",`, `job_loop_items_total{loop="lease-sweep",`, `result="error"`,
		`job_runner_api_requests_total{`, `op="claim"`, `result="empty"`, `job_executions_total{event="lease_expired",`,
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("metrics lack %q", want)
		}
	}
	// 协议接口不在健康检查 / 指标监听上。
	if code, _ := do(t, http.MethodPost, ts.URL+jobcontract.RunnerPathClaim, ""); code != http.StatusNotFound {
		t.Fatalf("runner api on the health listener = %d, want 404", code)
	}
}

func newService(t *testing.T) (*service.RunnerService, *biz.RunnerUsecase, *biz.HousekeepUsecase, string) {
	t.Helper()
	store, obs := biztest.NewStore(), biztest.NewObserver()
	const id = "018f0000-0000-7000-8000-0000000000aa"
	token, hash, err := jobcontract.NewRunnerToken(id)
	if err != nil {
		t.Fatal(err)
	}
	store.AddRunner(biz.Runner{ID: id, Enabled: true, TokenHash: hash})
	uc := biz.NewRunnerUsecase(store, store, store, store, store, &biztest.Opener{}, obs, testLogger())
	return service.NewRunnerService(uc, testLogger()), uc, biz.NewHousekeepUsecase(store, obs, testLogger()), token
}

func TestRunnerAPIServer(t *testing.T) {
	svc, _, _, token := newService(t)
	engine := conf.Roles{conf.RoleEngine: {}}
	srv, err := NewRunnerAPIServer(engine, &conf.Server{Runner: &conf.Server_RunnerAPI{Addr: "127.0.0.1:0", AllowPlaintext: true}}, svc, testLogger(), httpx.NewAuthFailureWindow())
	if err != nil {
		t.Fatal(err)
	}
	if srv.ReadHeaderTimeout <= 0 || srv.ReadTimeout <= 0 || srv.WriteTimeout <= 0 || srv.IdleTimeout <= 0 {
		t.Fatalf("server timeouts not hardened: %+v", srv.Server.Server)
	}
	ts := httptest.NewServer(srv)
	defer ts.Close()
	if code, body := do(t, http.MethodPost, ts.URL+jobcontract.RunnerPathClaim, token); code != http.StatusOK || strings.TrimSpace(body) != "{}" {
		t.Fatalf("claim = %d %q", code, body)
	}
	if code, body := do(t, http.MethodPost, ts.URL+jobcontract.RunnerPathHeartbeat, token); code != http.StatusOK || !strings.Contains(body, `"enabled":true`) {
		t.Fatalf("heartbeat = %d %q", code, body)
	}
	if code, _ := do(t, http.MethodPost, ts.URL+jobcontract.RunnerPathClaim, "bad"); code != http.StatusUnauthorized {
		t.Fatalf("bad token = %d", code)
	}
	// 协议监听上没有健康检查与指标。
	for _, path := range []string{"/healthz", "/metrics"} {
		if code, _ := do(t, http.MethodGet, ts.URL+path, ""); code != http.StatusNotFound {
			t.Fatalf("%s on the runner api listener = %d, want 404", path, code)
		}
	}

	// 证书与私钥必须成对；文件不存在即装配失败。
	if _, err := NewRunnerAPIServer(engine, &conf.Server{Runner: &conf.Server_RunnerAPI{CertFile: "/x/cert.pem"}}, svc, testLogger(), httpx.NewAuthFailureWindow()); err == nil {
		t.Fatal("cert without key must be rejected")
	}
	if _, err := NewRunnerAPIServer(engine, &conf.Server{Runner: &conf.Server_RunnerAPI{CertFile: "/x/cert.pem", KeyFile: "/x/key.pem"}}, svc, testLogger(), httpx.NewAuthFailureWindow()); err == nil {
		t.Fatal("missing certificate files must be rejected")
	}
	// 未启用 engine 角色：不构造监听（也不读证书）。
	none, err := NewRunnerAPIServer(conf.Roles{conf.RoleRunner: {}}, &conf.Server{Runner: &conf.Server_RunnerAPI{CertFile: "/x/cert.pem"}}, svc, testLogger(), httpx.NewAuthFailureWindow())
	if err != nil || none != nil {
		t.Fatalf("runner-only role: %v %v", none, err)
	}
}

func TestNewServersAndRunnerByRole(t *testing.T) {
	svc, uc, house, token := newService(t)
	engine, runnerOnly := conf.Roles{conf.RoleEngine: {}}, conf.Roles{conf.RoleRunner: {}}
	both := conf.Roles{conf.RoleEngine: {}, conf.RoleRunner: {}}
	hs := NewHTTPServer(&conf.Server{}, testLogger(), pinger{})
	api, err := NewRunnerAPIServer(engine, &conf.Server{Runner: &conf.Server_RunnerAPI{AllowPlaintext: true}}, svc, testLogger(), httpx.NewAuthFailureWindow())
	if err != nil {
		t.Fatal(err)
	}
	set, err := worker.NewSet(&conf.Engine{}, uc, house, nil, worker.BusRelay{}, nil, testLogger())
	if err != nil {
		t.Fatal(err)
	}
	if len(set.Engine) != 2 {
		t.Fatalf("engine loops = %d", len(set.Engine))
	}

	// 纯引擎：不需要任何 runner 配置。
	rn, err := NewRunner(engine, &conf.Runner{}, "v", testLogger())
	if err != nil || rn != nil {
		t.Fatalf("engine-only must not build a runner: %v %v", rn, err)
	}
	if got := NewServers(engine, testLogger(), hs, api, set, nil); len(got) != 4 {
		t.Fatalf("engine servers = %d, want http + runner api + 2 loops", len(got))
	}

	// 纯执行节点：只凭 runner 配置即可装配；配置不全则装配失败，且错误里没有令牌。
	if _, err := NewRunner(runnerOnly, &conf.Runner{Token: token}, "v", testLogger()); err == nil || strings.Contains(err.Error(), token) {
		t.Fatalf("incomplete runner config: %v", err)
	}
	rn, err = NewRunner(runnerOnly, &conf.Runner{EngineUrl: "http://127.0.0.1:8051", Token: token, WorkDir: "/tmp/reborn-job-test"}, "v", testLogger())
	if err != nil || rn == nil {
		t.Fatalf("runner: %v %v", rn, err)
	}
	got := NewServers(runnerOnly, testLogger(), hs, nil, set, rn)
	if len(got) != 2 || got[1] != transport.Server(rn) {
		t.Fatalf("runner servers = %d, want http + runner", len(got))
	}

	// 两种角色同进程：协议监听排在执行节点之后关闭。
	got = NewServers(both, testLogger(), hs, api, set, rn)
	if len(got) != 5 {
		t.Fatalf("both servers = %d", len(got))
	}
	if u, ok := got[1].(interface{ Unwrap() transport.Server }); !ok || u.Unwrap() != transport.Server(api) {
		t.Fatalf("runner api must be wrapped to stop after the runner, got %T", got[1])
	}
}

// 执行节点协议监听的接入令牌失败限量：同一来源（节点 ID + 来源地址，见 runnerSourceKey）连续 20 次令牌无效后，
// 第 21 次 429（即使令牌正确）；节点被停用的 403 不计失败；窗口过后恢复。
func TestRunnerAPIAuthFailureLimit(t *testing.T) {
	svc, _, _, token := newService(t)
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	window := throttle.NewWindow(throttle.WindowOptions{Per: httpx.AuthFailureWindow, MaxFailures: httpx.AuthFailureLimit, Now: func() time.Time { return now }})
	srv, err := NewRunnerAPIServer(conf.Roles{conf.RoleEngine: {}}, &conf.Server{Runner: &conf.Server_RunnerAPI{Addr: "127.0.0.1:0", AllowPlaintext: true}}, svc, testLogger(), window)
	if err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(srv)
	defer ts.Close()
	// 同一节点 ID、错误的密钥（令牌被重置后旧令牌的形态）。
	id, _, _ := jobcontract.ParseRunnerToken(token)
	stale := id + "." + strings.Repeat("x", 43)
	for i := range httpx.AuthFailureLimit {
		if code, _ := do(t, http.MethodPost, ts.URL+jobcontract.RunnerPathHeartbeat, stale); code != http.StatusUnauthorized {
			t.Fatalf("failure %d: status %d, want 401", i+1, code)
		}
	}
	if code, body := do(t, http.MethodPost, ts.URL+jobcontract.RunnerPathHeartbeat, token); code != http.StatusTooManyRequests || !strings.Contains(body, "RATELIMIT") {
		t.Fatalf("21st request: status %d %q, want 429 RATELIMIT even with the right token", code, body)
	}
	now = now.Add(httpx.AuthFailureWindow)
	if code, _ := do(t, http.MethodPost, ts.URL+jobcontract.RunnerPathHeartbeat, token); code != http.StatusOK {
		t.Fatalf("after the window: status %d, want 200", code)
	}
}

// 运行节点端口不得经 DefaultServeMux 回退暴露 pprof 或任何未注册路径。
func TestRunnerAPIDoesNotFallBackToDefaultMux(t *testing.T) {
	svc, _, _, _ := newService(t)
	srv, err := NewRunnerAPIServer(conf.Roles{conf.RoleEngine: {}}, &conf.Server{Runner: &conf.Server_RunnerAPI{Addr: "127.0.0.1:0", AllowPlaintext: true}}, svc, testLogger(), httpx.NewAuthFailureWindow())
	if err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(srv)
	defer ts.Close()
	for _, path := range []string{"/debug/pprof/", "/debug/pprof/heap", "/nope"} {
		resp, err := http.Get(ts.URL + path)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusNotFound {
			t.Fatalf("GET %s = %d, want 404", path, resp.StatusCode)
		}
	}
}

// 认证失败按节点计而不是按来源地址：同一出口地址（NAT）后面的两个节点，其中一个令牌被重置后狂刷 401，另一个照常工作；
// 被刷的节点自己（即使换回正确令牌）被封；解析不出节点 ID 的垃圾令牌按来源地址计，也不连坐持有效令牌的节点。
func TestRunnerAPIAuthFailureKeyedByNode(t *testing.T) {
	store, obs := biztest.NewStore(), biztest.NewObserver()
	const idA, idB = "018f0000-0000-7000-8000-0000000000a1", "018f0000-0000-7000-8000-0000000000b2"
	tokenA, hashA, err := jobcontract.NewRunnerToken(idA)
	if err != nil {
		t.Fatal(err)
	}
	tokenB, hashB, err := jobcontract.NewRunnerToken(idB)
	if err != nil {
		t.Fatal(err)
	}
	store.AddRunner(biz.Runner{ID: idA, Enabled: true, TokenHash: hashA})
	store.AddRunner(biz.Runner{ID: idB, Enabled: true, TokenHash: hashB})
	svc := service.NewRunnerService(biz.NewRunnerUsecase(store, store, store, store, store, &biztest.Opener{}, obs, testLogger()), testLogger())
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	window := throttle.NewWindow(throttle.WindowOptions{Per: httpx.AuthFailureWindow, MaxFailures: httpx.AuthFailureLimit, Now: func() time.Time { return now }})
	srv, err := NewRunnerAPIServer(conf.Roles{conf.RoleEngine: {}}, &conf.Server{Runner: &conf.Server_RunnerAPI{Addr: "127.0.0.1:0", AllowPlaintext: true}}, svc, testLogger(), window)
	if err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(srv)
	defer ts.Close()
	// 节点 A 的令牌被重置：旧令牌形态仍合法（能解析出 A 的 ID），密钥不对 → 401 × 20。
	staleA := idA + "." + strings.Repeat("x", 43)
	for i := range httpx.AuthFailureLimit {
		if code, _ := do(t, http.MethodPost, ts.URL+jobcontract.RunnerPathHeartbeat, staleA); code != http.StatusUnauthorized {
			t.Fatalf("stale token %d: status %d, want 401", i+1, code)
		}
	}
	if code, _ := do(t, http.MethodPost, ts.URL+jobcontract.RunnerPathHeartbeat, tokenA); code != http.StatusTooManyRequests {
		t.Fatalf("node A after 20 failures: status %d, want 429 even with the right token", code)
	}
	if code, _ := do(t, http.MethodPost, ts.URL+jobcontract.RunnerPathHeartbeat, tokenB); code != http.StatusOK {
		t.Fatalf("node B from the same address must not be throttled: status %d", code)
	}
	// 解析不出节点 ID 的令牌按来源地址计：刷满之后同地址的无令牌 / 垃圾令牌请求被封，但 B 的有效令牌仍按 node:B 计、不受影响。
	for i := range httpx.AuthFailureLimit {
		if code, _ := do(t, http.MethodPost, ts.URL+jobcontract.RunnerPathHeartbeat, "garbage"); code != http.StatusUnauthorized {
			t.Fatalf("garbage token %d: status %d, want 401", i+1, code)
		}
	}
	if code, _ := do(t, http.MethodPost, ts.URL+jobcontract.RunnerPathHeartbeat, "garbage"); code != http.StatusTooManyRequests {
		t.Fatalf("ip-keyed source after 20 failures: status %d, want 429", code)
	}
	if code, _ := do(t, http.MethodPost, ts.URL+jobcontract.RunnerPathHeartbeat, tokenB); code != http.StatusOK {
		t.Fatalf("node B must still pass while the bare address is throttled: status %d", code)
	}
	now = now.Add(httpx.AuthFailureWindow)
	if code, _ := do(t, http.MethodPost, ts.URL+jobcontract.RunnerPathHeartbeat, tokenA); code != http.StatusOK {
		t.Fatalf("node A after the window: status %d, want 200", code)
	}
	// 伪造的节点 ID（形态合法但不存在）不给单独的桶：同一地址轮换伪造 ID 刷 401，全部落在该地址的共用桶里——第 21 次起
	// 429，窗口的表里也不会每个伪造 ID 多出一个键；真实节点 B 仍不受影响。
	keysBefore := window.Keys()
	for i := range httpx.AuthFailureLimit {
		fake := fmt.Sprintf("018f0000-0000-7000-8000-%012x.%s", i+1, strings.Repeat("x", 43))
		if code, _ := do(t, http.MethodPost, ts.URL+jobcontract.RunnerPathHeartbeat, fake); code != http.StatusUnauthorized {
			t.Fatalf("fake id %d: status %d, want 401", i+1, code)
		}
	}
	if code, _ := do(t, http.MethodPost, ts.URL+jobcontract.RunnerPathHeartbeat, "018f0000-0000-7000-8000-ffffffffffff."+strings.Repeat("x", 43)); code != http.StatusTooManyRequests {
		t.Fatalf("rotating fake ids after 20 failures: status %d, want 429 (shared address bucket)", code)
	}
	if got := window.Keys(); got > keysBefore+1 {
		t.Fatalf("window keys grew from %d to %d: fake ids must not get their own buckets", keysBefore, got)
	}
	if code, _ := do(t, http.MethodPost, ts.URL+jobcontract.RunnerPathHeartbeat, tokenB); code != http.StatusOK {
		t.Fatalf("node B must still pass while fake ids are throttled: status %d", code)
	}
}

func TestRunnerSourceKey(t *testing.T) {
	t.Parallel()
	const id = "018f0000-0000-7000-8000-0000000000a1"
	const unknown = "018f0000-0000-7000-8000-0000000000ff"
	known := func(_ context.Context, got string) bool { return got == id }
	key := runnerSourceKey(known)
	req := httptest.NewRequest(http.MethodPost, "/x", nil)
	req.RemoteAddr = "203.0.113.9:4000"
	if got := key(req); got != "203.0.113.9" {
		t.Fatalf("no token: key = %q, want the source address", got)
	}
	req.Header.Set("Authorization", "Bearer not-a-token")
	if got := key(req); got != "203.0.113.9" {
		t.Fatalf("unparsable token: key = %q, want the source address", got)
	}
	req.Header.Set("Authorization", "bearer "+unknown+"."+strings.Repeat("s", 43))
	if got := key(req); got != "203.0.113.9" {
		t.Fatalf("unknown runner id: key = %q, want the source address", got)
	}
	req.Header.Set("Authorization", "bearer "+id+"."+strings.Repeat("s", 43))
	if got := key(req); got != "node:"+id+"@203.0.113.9" {
		t.Fatalf("runner token: key = %q", got)
	}
	if got := runnerSourceKey(nil)(req); got != "203.0.113.9" {
		t.Fatalf("without a lookup: key = %q, want the source address", got)
	}
	req.RemoteAddr = ""
	if got := key(req); got != "node:"+id {
		t.Fatalf("runner token without address: key = %q", got)
	}
}
