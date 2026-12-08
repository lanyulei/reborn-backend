package server

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/system"
	"github.com/lanyulei/reborn/backend/core/internal/conf"
	service "github.com/lanyulei/reborn/backend/core/internal/service/system"
	"github.com/lanyulei/reborn/backend/core/internal/testfake"
	"github.com/lanyulei/reborn/backend/core/migrations"
	"github.com/lanyulei/reborn/backend/kit/kitconf"
)

// statusOverviewJSON 系统状态总览应答的断言子集（protojson camelCase；int64 编码为字符串）。
type statusOverviewJSON struct {
	Components []struct{ Name, State, Reason string } `json:"components"`
	Features   []struct{ Name, State, Reason string } `json:"features"`
	Onboarding []struct {
		Key     string `json:"key"`
		Done    bool   `json:"done"`
		Unknown bool   `json:"unknown"`
	} `json:"onboarding"`
	Schema struct {
		State         string `json:"state"`
		DBVersion     string `json:"dbVersion"`
		BinaryVersion string `json:"binaryVersion"`
		Pending       int    `json:"pending"`
		Dirty         bool   `json:"dirty"`
	} `json:"schema"`
	ForcePasswordChange bool `json:"forcePasswordChange"`
}

// 系统状态总览 e2e：超管可读、应答形状稳定；普通用户缺省 403，授了权限码才可读；底层错误原文不出现在应答里。
func TestHTTPServer_SystemStatusOverview(t *testing.T) {
	t.Parallel()
	svc := newTestServices(t)
	probe := &testfake.StatusProbe{
		BusConfigured: true,
		BusErr:        context.DeadlineExceeded,
		Facts: map[string]bool{
			biz.OnboardingAdminPasswordChanged: true, biz.OnboardingUsersCreated: true, biz.OnboardingDeptCreated: false,
			biz.FactMonitorEngineLive: true, biz.FactK8sPlaneLive: false, biz.FactPgvectorInstalled: true,
		},
		Schema: migrations.Evaluate(2, false, true),
		AI:     biz.AIPlaneState{Configured: true, Reachable: true},
	}
	gate, err := biz.NewPasswordChangeGate(&conf.Security{}, svc.store)
	if err != nil {
		t.Fatalf("NewPasswordChangeGate() error = %v", err)
	}
	services := svc.services()
	services.System.Status = service.NewSystemStatusService(biz.NewStatusUsecase(biz.StatusDeps{
		Infra: probe, Facts: probe, AI: probe, Gate: gate,
		Settings: biz.StatusSettings{K8sConfigured: true, EmbeddingConfigured: true},
		Logger:   testLogger(),
	}))
	srv := NewHTTPServer(&conf.Server{Http: &kitconf.HTTP{}}, testLogger(), services, svc.signer, svc.authz, AllRoles(), nil, nil, nil, nil)
	ts := httptest.NewServer(srv)
	t.Cleanup(ts.Close)
	const path = "/api/v1/system/status/overview"
	admin := testBearer(t, svc.signer, e2eActorID)

	if code, _ := doRequest(t, http.MethodGet, ts.URL+path, ""); code != http.StatusUnauthorized {
		t.Fatalf("anonymous: status = %d, want 401", code)
	}
	code, body := doRequestWithToken(t, http.MethodGet, ts.URL+path, admin, "")
	if code != http.StatusOK {
		t.Fatalf("admin: status = %d body = %q", code, body)
	}
	var got statusOverviewJSON
	if err := json.Unmarshal([]byte(body), &got); err != nil {
		t.Fatalf("decode %q: %v", body, err)
	}
	if len(got.Components) != 8 || len(got.Features) != 3 || len(got.Onboarding) != 9 {
		t.Fatalf("shape = %d components / %d features / %d onboarding items, want 8 / 3 / 9; body %q",
			len(got.Components), len(got.Features), len(got.Onboarding), body)
	}
	states := map[string]string{}
	for _, c := range got.Components {
		states[c.Name] = c.State + "/" + c.Reason
	}
	for name, want := range map[string]string{
		"database": "ok/", "event_bus": "down/disconnected", "notify": "unknown/no_probe", "monitor": "ok/",
		"k8s": "down/no_live_instance", "ai": "ok/",
	} {
		if states[name] != want {
			t.Errorf("component %s = %q, want %q", name, states[name], want)
		}
	}
	if got.Features[0].Name != "llm" || got.Features[0].State != "disabled" || got.Features[0].Reason != "model_not_configured" {
		t.Errorf("llm feature = %+v", got.Features[0])
	}
	if got.Onboarding[0].Key != "admin_password_changed" || !got.Onboarding[0].Done || got.Onboarding[2].Done || !got.Onboarding[3].Unknown {
		t.Errorf("onboarding = %+v", got.Onboarding)
	}
	if got.Schema.State != "behind" || got.Schema.DBVersion != "2" || got.Schema.Pending == 0 || got.ForcePasswordChange {
		t.Errorf("schema = %+v force = %v", got.Schema, got.ForcePasswordChange)
	}
	if strings.Contains(body, "deadline") {
		t.Errorf("the response leaks an underlying error text: %q", body)
	}

	// 普通用户：缺省无权；角色授了 system.status.get_overview 才可读。
	zoe := createUser(t, ts, admin, "zoe")
	zoeBearer := testBearer(t, svc.signer, zoe.Id)
	if code, body := doRequestWithToken(t, http.MethodGet, ts.URL+path, zoeBearer, ""); code != http.StatusForbidden || !strings.Contains(body, "PERMISSION_DENIED") {
		t.Fatalf("ungranted user: status = %d body = %q, want 403 PERMISSION_DENIED", code, body)
	}
	role := createRole(t, ts, admin, "状态查看", "status_viewer")
	if code, body := doRequestWithToken(t, http.MethodPut, ts.URL+"/api/v1/system/role/"+role.Id+"/permission", admin,
		`{"menus":["system.status"],"apis":["system.status.get_overview"]}`); code != http.StatusOK {
		t.Fatalf("grant: status = %d body = %q", code, body)
	}
	if code, body := doRequestWithToken(t, http.MethodPut, ts.URL+"/api/v1/system/user/"+zoe.Id+"/role", admin, `{"roleIds":["`+role.Id+`"]}`); code != http.StatusOK {
		t.Fatalf("bind role: status = %d body = %q", code, body)
	}
	if code, body := doRequestWithToken(t, http.MethodGet, ts.URL+path, zoeBearer, ""); code != http.StatusOK {
		t.Fatalf("granted user: status = %d body = %q, want 200", code, body)
	}
}

// schemaPingStub 同时实现 Pinger 与 SchemaHealth 的探活桩。
type schemaPingStub struct{ warning string }

func (schemaPingStub) Ping(context.Context) error { return nil }

func (p schemaPingStub) SchemaWarning(context.Context) string { return p.warning }

// /healthz：结构版本不一致只多报一行，仍是 200；一致时正文与原来逐字节相同。
func TestHealthzReportsSchemaWithoutFailing(t *testing.T) {
	t.Parallel()
	svc := newTestServices(t)
	for _, c := range []struct{ warning, want string }{
		{"", "ok"},
		{"behind by 2 (database 140, binary 142)", "ok\nschema: behind by 2 (database 140, binary 142)"},
	} {
		srv := NewHTTPServer(&conf.Server{Http: &kitconf.HTTP{}}, testLogger(), svc.services(), svc.signer, svc.authz, AllRoles(), schemaPingStub{warning: c.warning}, nil, nil, nil)
		ts := httptest.NewServer(srv)
		code, body := doRequest(t, http.MethodGet, ts.URL+"/healthz", "")
		ts.Close()
		if code != http.StatusOK || body != c.want {
			t.Fatalf("/healthz with schema warning %q = %d %q, want 200 %q", c.warning, code, body, c.want)
		}
	}
}
