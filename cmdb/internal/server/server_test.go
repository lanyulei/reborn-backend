package server

import (
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/lanyulei/reborn/backend/cmdb/internal/conf"
	"github.com/lanyulei/reborn/backend/kit/httpx"
	"github.com/lanyulei/reborn/backend/kit/kitconf"
)

func TestNewRoles(t *testing.T) {
	t.Setenv("SERVER_ROLES", "")
	must := func(c *conf.Sync) Roles {
		t.Helper()
		roles, err := NewRoles(&conf.Server{}, c, testLogger())
		if err != nil {
			t.Fatalf("NewRoles() error = %v", err)
		}
		return roles
	}
	all := must(&conf.Sync{})
	if !all.Has(RoleScheduler) || !all.Has(RoleWorker) || !all.Has(RoleWebhook) || len(all.List(allRoles...)) != 3 {
		t.Fatalf("empty config must enable all roles: %v", all.List(allRoles...))
	}
	if nilConf := must(nil); len(nilConf.List(allRoles...)) != 3 {
		t.Fatalf("nil config must enable all roles: %v", nilConf.List(allRoles...))
	}
	// 旧键 sync.roles 仍被读取；新键 server.roles 优先。
	only := must(&conf.Sync{Roles: []string{" Worker "}})
	if only.Has("scheduler") || !only.Has("worker") {
		t.Fatalf("roles = %v", only.List(allRoles...))
	}
	if roles, err := NewRoles(&conf.Server{Roles: []string{"scheduler"}}, &conf.Sync{Roles: []string{"worker"}}, testLogger()); err != nil || !roles.Has("scheduler") || roles.Has("worker") {
		t.Fatalf("server.roles must win over sync.roles: %v, %v", roles, err)
	}
	if _, err := NewRoles(&conf.Server{}, &conf.Sync{Roles: []string{"worker", "bogus"}}, testLogger()); err == nil {
		t.Fatal("unknown role must fail assembly instead of being silently dropped")
	}
	t.Setenv("SERVER_ROLES", "scheduler")
	env := must(&conf.Sync{Roles: []string{"worker"}})
	if !env.Has("scheduler") || env.Has("worker") {
		t.Fatalf("env must take precedence: %v", env.List(allRoles...))
	}
	t.Setenv("SERVER_ROLES", "worker, scheduler")
	if got := must(nil).List(allRoles...); !slices.Equal(got, []string{"scheduler", "worker"}) {
		t.Fatalf("list order = %v", got)
	}
}

func testLogger() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

type pinger struct{ err error }

func (p pinger) Ping() error { return p.err }

func TestHTTPServer_Healthz(t *testing.T) {
	t.Parallel()
	srv := NewHTTPServer(&conf.Server{Http: &kitconf.HTTP{}}, Roles{}, testLogger(), pinger{}, nil, httpx.NewAuthFailureWindow())
	ts := httptest.NewServer(srv)
	defer ts.Close()
	resp, err := http.Get(ts.URL + "/healthz")
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("healthz = %d", resp.StatusCode)
	}
	resp, err = http.Get(ts.URL + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("metrics = %d", resp.StatusCode)
	}
	bad := NewHTTPServer(&conf.Server{Http: &kitconf.HTTP{}}, Roles{}, testLogger(), pinger{err: http.ErrServerClosed}, nil, httpx.NewAuthFailureWindow())
	ts2 := httptest.NewServer(bad)
	defer ts2.Close()
	resp, err = http.Get(ts2.URL + "/healthz")
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("unhealthy = %d", resp.StatusCode)
	}
}

// /healthz 不鉴权：数据库连接错误（带主机 / 用户 / 库名）只进日志，响应是固定文案。
func TestHTTPServer_HealthzDoesNotEchoDatabaseError(t *testing.T) {
	t.Parallel()
	dbErr := errors.New(`failed to connect to "host=10.1.2.3 user=cmdb_sync database=reborn": dial tcp 10.1.2.3:5432: connect: connection refused`)
	srv := NewHTTPServer(&conf.Server{Http: &kitconf.HTTP{}}, Roles{}, testLogger(), pinger{err: dbErr}, nil, httpx.NewAuthFailureWindow())
	ts := httptest.NewServer(srv)
	defer ts.Close()
	resp, err := http.Get(ts.URL + "/healthz")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("unhealthy = %d", resp.StatusCode)
	}
	if got := strings.TrimSpace(string(body)); got != "database unreachable" {
		t.Fatalf("healthz body must be a fixed message, got %q", got)
	}
}
