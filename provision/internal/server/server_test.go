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

	"github.com/lanyulei/reborn/backend/kit/httpx"
	"github.com/lanyulei/reborn/backend/kit/kitconf"
	"github.com/lanyulei/reborn/backend/kit/provisioncontract"
	"github.com/lanyulei/reborn/backend/kit/throttle"
	"github.com/lanyulei/reborn/backend/provision/internal/biz"
	"github.com/lanyulei/reborn/backend/provision/internal/biztest"
	"github.com/lanyulei/reborn/backend/provision/internal/conf"
	"github.com/lanyulei/reborn/backend/provision/internal/service"
	"github.com/lanyulei/reborn/backend/provision/internal/worker"

	"google.golang.org/protobuf/types/known/durationpb"
)

const testRunnerID = "018f0000-0000-7000-8000-0000000000aa"

func testLogger() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

type pinger struct{ err error }

func (p *pinger) Ping() error { return p.err }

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

type parts struct {
	store    *biztest.Store
	svc      *service.RunnerService
	uc       *biz.RunnerUsecase
	states   *biz.StateUsecase
	restores *biz.RestoreUsecase
	house    *biz.HousekeepUsecase
	token    string
}

func newParts(t *testing.T) *parts {
	t.Helper()
	store, obs, cipher := biztest.NewStore(), biztest.NewObserver(), biztest.NewCipher()
	token, hash, err := provisioncontract.NewRunnerToken(testRunnerID)
	if err != nil {
		t.Fatal(err)
	}
	store.AddRunner(biztest.RunnerRow{Runner: biz.Runner{ID: testRunnerID, Enabled: true, TokenHash: hash}})
	p := &parts{store: store, token: token}
	p.uc = biz.NewRunnerUsecase(biz.RunnerDeps{Runners: store, Queue: store, Progress: store, Cipher: cipher, Obs: obs, Logger: testLogger()})
	p.states = biz.NewStateUsecase(store, store, store, cipher, obs, testLogger())
	p.restores = biz.NewRestoreUsecase(store, cipher, obs, testLogger())
	p.house = biz.NewHousekeepUsecase(store, store, obs, testLogger())
	p.svc = service.NewRunnerService(p.uc, p.states, testLogger())
	return p
}

func engineRoles() conf.Roles { return conf.Roles{conf.RoleEngine: {}} }

func plaintext() *conf.Server {
	return &conf.Server{Runner: &conf.Server_RunnerAPI{Addr: "127.0.0.1:0", AllowPlaintext: true}}
}

func TestNewRoles(t *testing.T) {
	t.Setenv("SERVER_ROLES", "")
	all, err := conf.NewRoles(&conf.Server{})
	if err != nil || !all.Has(conf.RoleEngine) || !all.Has(conf.RoleRunner) {
		t.Fatalf("empty config must enable all roles: %v %v", all, err)
	}
	if _, err := conf.NewRoles(&conf.Server{Roles: []string{"engine", "bogus"}}); err == nil {
		t.Fatal("unknown role must fail assembly instead of being silently dropped")
	}
	t.Setenv("SERVER_ROLES", "engine")
	env, err := conf.NewRoles(&conf.Server{Roles: []string{"runner"}})
	if err != nil || !env.Has("engine") || env.Has("runner") {
		t.Fatalf("env must take precedence: %v %v", env, err)
	}
	// AllRoles 每次返回新的切片：调用方改不到包内状态。
	a := conf.AllRoles()
	a[0] = "x"
	if got := conf.AllRoles(); !slices.Equal(got, []string{conf.RoleEngine, conf.RoleRunner}) {
		t.Fatalf("AllRoles = %v", got)
	}
}

func TestHTTPServerHealthAndMetrics(t *testing.T) {
	metrics, cleanup, err := NewMetrics()
	if err != nil {
		t.Fatal(err)
	}
	defer cleanup()
	ctx := context.Background()
	metrics.Record(ctx, "lease-sweep", 3, nil)
	metrics.ObserveCall(ctx, biz.OpClaim, biz.ResultEmpty)
	metrics.AddRuns(ctx, biz.EventLeaseExpired, 2)

	p := &pinger{}
	internal, err := service.NewInternalService(&conf.Server{}, nil, nil, nil, testLogger())
	if err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(NewHTTPServer(conf.Roles{}, &conf.Server{Http: &kitconf.HTTP{Timeout: durationpb.New(time.Second)}}, testLogger(), p, internal))
	defer ts.Close()
	if code, body := do(t, http.MethodGet, ts.URL+"/healthz", ""); code != http.StatusOK || body != "ok" {
		t.Fatalf("healthz = %d %q", code, body)
	}
	// 数据库不可达：503，应答里没有驱动的错误原文（该接口不鉴权）。
	p.err = errors.New(`failed to connect to host=db.internal user=provision_engine: password authentication failed`)
	code, body := do(t, http.MethodGet, ts.URL+"/healthz", "")
	if code != http.StatusServiceUnavailable || strings.Contains(body, "db.internal") || strings.Contains(body, "password") {
		t.Fatalf("healthz with a dead database = %d %q", code, body)
	}
	code, body = do(t, http.MethodGet, ts.URL+"/metrics", "")
	if code != http.StatusOK {
		t.Fatalf("metrics = %d", code)
	}
	for _, want := range []string{
		`provision_loop_runs_total{loop="lease-sweep",`, `provision_runner_api_requests_total{`, `op="claim"`, `result="empty"`,
		`provision_runs_total{event="lease_expired",`,
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("metrics lack %q", want)
		}
	}
	// 协议接口不在健康检查 / 指标监听上。
	if code, _ := do(t, http.MethodPost, ts.URL+provisioncontract.RunnerPathClaim, ""); code != http.StatusNotFound {
		t.Fatalf("runner api on the health listener = %d, want 404", code)
	}
}

// core 用的内部接口挂在健康检查 / 指标监听上：engine 角色才注册；没有配置密钥时 503（功能停用），配置了密钥而没有
// 身份头时 401。非 engine 角色不注册（404）。
func TestHTTPServerInternalRoutes(t *testing.T) {
	cfg := &conf.Server{Http: &kitconf.HTTP{Timeout: durationpb.New(time.Second)}}
	internal, err := service.NewInternalService(cfg, nil, nil, nil, testLogger())
	if err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(NewHTTPServer(engineRoles(), cfg, testLogger(), &pinger{}, internal))
	defer ts.Close()
	if code, _ := do(t, http.MethodPost, ts.URL+provisioncontract.InternalOptionsPath, "{}"); code != http.StatusServiceUnavailable {
		t.Fatalf("internal endpoint without a key = %d, want 503", code)
	}
	cfg = &conf.Server{Http: &kitconf.HTTP{Timeout: durationpb.New(time.Second)}, InternalKey: strings.Repeat("k", 32)}
	internal, err = service.NewInternalService(cfg, nil, nil, nil, testLogger())
	if err != nil {
		t.Fatal(err)
	}
	ts.Close()
	ts = httptest.NewServer(NewHTTPServer(engineRoles(), cfg, testLogger(), &pinger{}, internal))
	defer ts.Close()
	if code, _ := do(t, http.MethodPost, ts.URL+provisioncontract.InternalOptionsPath, "{}"); code != http.StatusUnauthorized {
		t.Fatalf("internal endpoint without identity = %d, want 401", code)
	}
	if code, _ := do(t, http.MethodGet, ts.URL+provisioncontract.RunnerPathClaim, ""); code != http.StatusNotFound {
		t.Fatalf("runner api on the health listener = %d, want 404", code)
	}
	// 非 engine 角色：内部接口不注册。
	ts.Close()
	ts = httptest.NewServer(NewHTTPServer(conf.Roles{conf.RoleRunner: {}}, cfg, testLogger(), &pinger{}, internal))
	defer ts.Close()
	if code, _ := do(t, http.MethodPost, ts.URL+provisioncontract.InternalOptionsPath, "{}"); code != http.StatusNotFound {
		t.Fatalf("internal endpoint on a runner-only process = %d, want 404", code)
	}
}

func TestRunnerAPIServer(t *testing.T) {
	p := newParts(t)
	srv, err := NewRunnerAPIServer(engineRoles(), plaintext(), p.svc, testLogger(), httpx.NewAuthFailureWindow())
	if err != nil {
		t.Fatal(err)
	}
	if srv.ReadHeaderTimeout <= 0 || srv.ReadTimeout <= 0 || srv.WriteTimeout <= 0 || srv.IdleTimeout <= 0 {
		t.Fatalf("server timeouts not hardened: %+v", srv.Server.Server)
	}
	ts := httptest.NewServer(srv)
	defer ts.Close()
	if code, body := do(t, http.MethodPost, ts.URL+provisioncontract.RunnerPathHeartbeat, p.token); code != http.StatusOK || !strings.Contains(body, `"enabled":true`) {
		t.Fatalf("heartbeat = %d %q", code, body)
	}
	if code, body := do(t, http.MethodPost, ts.URL+provisioncontract.RunnerPathClaim, p.token); code != http.StatusOK || strings.TrimSpace(body) != "{}" {
		t.Fatalf("claim = %d %q", code, body)
	}
	// 六个路径都注册了，且都要令牌。
	for _, path := range []string{
		provisioncontract.RunnerPathHeartbeat, provisioncontract.RunnerPathClaim, provisioncontract.RunnerPathReport,
		provisioncontract.RunnerPathFinish, provisioncontract.RunnerPathState, provisioncontract.RunnerPathPendingState,
	} {
		if code, _ := do(t, http.MethodPost, ts.URL+path, ""); code != http.StatusUnauthorized {
			t.Fatalf("%s without a token = %d, want 401", path, code)
		}
	}
	// 协议监听上没有健康检查、指标，也不回退到 DefaultServeMux（kit/httpx import 了 net/http/pprof）。
	for _, path := range []string{"/healthz", "/metrics", "/debug/pprof/", "/debug/pprof/heap", "/"} {
		if code, _ := do(t, http.MethodGet, ts.URL+path, p.token); code != http.StatusNotFound {
			t.Fatalf("%s on the runner api listener = %d, want 404", path, code)
		}
	}
}

func TestRunnerAPIServerRefusesUnsafeListeners(t *testing.T) {
	p := newParts(t)
	window := httpx.NewAuthFailureWindow()
	// 没有证书又没显式放开明文：装配失败。
	for name, c := range map[string]*conf.Server{
		"nil config":         nil,
		"no tls":             {Runner: &conf.Server_RunnerAPI{Addr: "127.0.0.1:0"}},
		"cert without key":   {Runner: &conf.Server_RunnerAPI{CertFile: "/x/cert.pem", AllowPlaintext: true}},
		"key without cert":   {Runner: &conf.Server_RunnerAPI{KeyFile: "/x/key.pem", AllowPlaintext: true}},
		"missing cert files": {Runner: &conf.Server_RunnerAPI{CertFile: "/x/cert.pem", KeyFile: "/x/key.pem"}},
	} {
		if srv, err := NewRunnerAPIServer(engineRoles(), c, p.svc, testLogger(), window); err == nil || srv != nil {
			t.Errorf("%s: must be refused, got %v %v", name, srv, err)
		}
	}
	// 未启用 engine 角色：不构造监听（也不读证书）。
	none, err := NewRunnerAPIServer(conf.Roles{conf.RoleRunner: {}}, &conf.Server{Runner: &conf.Server_RunnerAPI{CertFile: "/x/cert.pem"}}, p.svc, testLogger(), window)
	if err != nil || none != nil {
		t.Fatalf("runner-only role: %v %v", none, err)
	}
}

func TestNewServersAndRunnerByRole(t *testing.T) {
	p := newParts(t)
	internal, err := service.NewInternalService(&conf.Server{}, nil, nil, nil, testLogger())
	if err != nil {
		t.Fatal(err)
	}
	hs := NewHTTPServer(engineRoles(), &conf.Server{}, testLogger(), &pinger{}, internal)
	api, err := NewRunnerAPIServer(engineRoles(), plaintext(), p.svc, testLogger(), httpx.NewAuthFailureWindow())
	if err != nil {
		t.Fatal(err)
	}
	audits := biztest.NewAuditStore()
	set := worker.NewSet(&conf.Engine{}, worker.Usecases{
		Runners: p.uc, States: p.states, Restores: p.restores, Housekeep: p.house,
		Audit: biz.NewAuditUsecase(audits, audits, audits, biztest.NewCipher(), testLogger()),
	}, nil, nil, testLogger())

	// 纯引擎：不需要任何 runner 配置。
	rn, err := NewRunner(engineRoles(), nil, "v", testLogger())
	if err != nil || rn != nil {
		t.Fatalf("engine-only must not build a runner: %v %v", rn, err)
	}
	if d, err := StopTimeout(engineRoles(), nil); err != nil || d != 0 {
		t.Fatalf("engine-only stop timeout: %v %v", d, err)
	}
	if got := NewServers(engineRoles(), testLogger(), hs, api, set, nil); len(got) != 2+len(set.Engine) {
		t.Fatalf("engine servers = %d, want http + runner api + %d loops", len(got), len(set.Engine))
	}
	// 未启用 engine：只有健康检查监听，循环不启动。
	if got := NewServers(conf.Roles{}, testLogger(), hs, nil, set, nil); len(got) != 1 {
		t.Fatalf("no-role servers = %d", len(got))
	}

	// runner 角色：配置不全时启动失败，且错误里不带令牌；配置齐全时构造成功并给出停机总时限。
	both := conf.Roles{conf.RoleEngine: {}, conf.RoleRunner: {}}
	if rn, err := NewRunner(both, &conf.Runner{EngineUrl: "http://127.0.0.1:8101", Token: p.token}, "v", testLogger()); err == nil || rn != nil || strings.Contains(err.Error(), p.token) {
		t.Fatalf("incomplete runner config must fail without leaking the token: %v %v", rn, err)
	}
	rc := &conf.Runner{EngineUrl: "http://127.0.0.1:8101", Token: p.token, Workdir: t.TempDir(), AllowNoContainer: true, ExecutorPath: "/bin/sh"}
	rn, err = NewRunner(both, rc, "v", testLogger())
	if err != nil || rn == nil {
		t.Fatalf("NewRunner: %v", err)
	}
	if d, err := StopTimeout(both, rc); err != nil || d <= 0 {
		t.Fatalf("runner stop timeout: %v %v", d, err)
	}
	if got := NewServers(both, testLogger(), hs, api, set, rn); len(got) != 3+len(set.Engine) {
		t.Fatalf("both-role servers = %d", len(got))
	}
	// 从未启动的节点：Wait 立即返回，不会卡住协议监听的关闭。
	rn.Wait(t.Context())
}

// 接入令牌失败限量：同一来源连续 20 次令牌无效后，第 21 次 429（即使令牌正确）；窗口过后恢复。
func TestRunnerAPIAuthFailureLimit(t *testing.T) {
	p := newParts(t)
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	window := throttle.NewWindow(throttle.WindowOptions{Per: httpx.AuthFailureWindow, MaxFailures: httpx.AuthFailureLimit, Now: func() time.Time { return now }})
	srv, err := NewRunnerAPIServer(engineRoles(), plaintext(), p.svc, testLogger(), window)
	if err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(srv)
	defer ts.Close()
	stale := testRunnerID + "." + strings.Repeat("x", 43)
	for i := range httpx.AuthFailureLimit {
		if code, _ := do(t, http.MethodPost, ts.URL+provisioncontract.RunnerPathHeartbeat, stale); code != http.StatusUnauthorized {
			t.Fatalf("failure %d: status %d, want 401", i+1, code)
		}
	}
	if code, _ := do(t, http.MethodPost, ts.URL+provisioncontract.RunnerPathHeartbeat, p.token); code != http.StatusTooManyRequests {
		t.Fatalf("21st request: status %d, want 429 even with the right token", code)
	}
	now = now.Add(httpx.AuthFailureWindow)
	if code, _ := do(t, http.MethodPost, ts.URL+provisioncontract.RunnerPathHeartbeat, p.token); code != http.StatusOK {
		t.Fatalf("after the window: status %d", code)
	}
	// 节点被停用的 403 不计失败。
	row := p.store.RunnerRow(testRunnerID)
	row.Enabled = false
	p.store.AddRunner(row)
	for range httpx.AuthFailureLimit + 5 {
		if code, _ := do(t, http.MethodPost, ts.URL+provisioncontract.RunnerPathClaim, p.token); code != http.StatusForbidden {
			t.Fatalf("disabled runner: status %d, want 403 every time", code)
		}
	}
}

func TestRunnerSourceKey(t *testing.T) {
	known := func(_ context.Context, id string) bool { return id == testRunnerID }
	key := runnerSourceKey(known)
	req := func(auth string) *http.Request {
		r := httptest.NewRequest(http.MethodPost, "/", nil)
		r.RemoteAddr = "10.0.0.9:5555"
		if auth != "" {
			r.Header.Set("Authorization", auth)
		}
		return r
	}
	token, _, _ := provisioncontract.NewRunnerToken(testRunnerID)
	forged, _, _ := provisioncontract.NewRunnerToken("018f0000-0000-7000-8000-00000000ffff")
	if got := key(req("Bearer " + token)); got != "node:"+testRunnerID+"@10.0.0.9" {
		t.Fatalf("known runner key = %q", got)
	}
	// 不存在的节点 ID、无令牌、格式不对：一律按来源地址计，伪造 ID 换不来额度。
	for _, auth := range []string{"Bearer " + forged, "", "Basic x", "Bearer garbage"} {
		if got := key(req(auth)); got != "10.0.0.9" {
			t.Fatalf("key for %q = %q, want the peer address", auth, got)
		}
	}
}

// 未认证的请求换不来无限的查库：同一来源查出「不存在」达到上限之后，这一分钟内不再为它查库；已确认存在的
// 节点 ID 走本地缓存，既不查库也不受这个上限影响。
func TestRunnerSourceKeyBoundsLookups(t *testing.T) {
	var lookups int
	known := func(_ context.Context, id string) bool {
		lookups++
		return id == testRunnerID
	}
	key := runnerSourceKey(known)
	req := func(remote, id string) *http.Request {
		r := httptest.NewRequest(http.MethodPost, "/", nil)
		r.RemoteAddr = remote
		token, _, _ := provisioncontract.NewRunnerToken(id)
		r.Header.Set("Authorization", "Bearer "+token)
		return r
	}
	const peer, want = "10.0.0.9:5555", "node:" + testRunnerID + "@10.0.0.9"
	if got := key(req(peer, testRunnerID)); got != want || lookups != 1 {
		t.Fatalf("first request of a real runner: key %q after %d lookups", got, lookups)
	}
	if got := key(req(peer, testRunnerID)); got != want || lookups != 1 {
		t.Fatalf("a confirmed runner must not be looked up again: key %q after %d lookups", got, lookups)
	}
	forged := func(i int) string { return fmt.Sprintf("018f0000-0000-7000-8000-%012d", i) }
	for i := range 3 * httpx.AuthFailureLimit {
		if got := key(req(peer, forged(i))); got != "10.0.0.9" {
			t.Fatalf("forged id %d: key %q, want the peer address", i, got)
		}
	}
	if lookups != 1+httpx.AuthFailureLimit {
		t.Fatalf("lookups = %d, want the real one plus at most %d for forged ids", lookups, httpx.AuthFailureLimit)
	}
	// 同一出口上的真节点不受影响（走缓存）。
	if got := key(req(peer, testRunnerID)); got != want {
		t.Fatalf("real runner behind the same address: key %q", got)
	}
	// 别的来源有自己的额度。
	before := lookups
	if got := key(req("10.0.0.10:5555", forged(999))); got != "10.0.0.10" || lookups != before+1 {
		t.Fatalf("another source: key %q, lookups %d → %d", got, before, lookups)
	}
}
