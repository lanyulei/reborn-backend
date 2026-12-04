package core

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lanyulei/reborn/backend/ai/internal/conf"
	"github.com/lanyulei/reborn/backend/ai/internal/service/identity"
	"github.com/lanyulei/reborn/backend/kit/aicontract"
	"github.com/lanyulei/reborn/backend/kit/planeid"
)

const testKey = "0123456789abcdef0123456789abcdef"

// fakeCore 假的 core：校验身份头（Service=ai），按路由回答。
func fakeCore(t *testing.T, catalogHits *atomic.Int32) *httptest.Server {
	t.Helper()
	mux := http.NewServeMux()
	verifier := planeid.NewVerifier(planeid.KeyringOf([]byte(testKey)))
	verify := func(w http.ResponseWriter, r *http.Request) bool {
		var id planeid.Identity
		if err := verifier.Verify(r, &id); err != nil || id.Service != aicontract.ServiceAI || id.UserID != "" {
			w.WriteHeader(http.StatusUnauthorized)
			_ = json.NewEncoder(w).Encode(aicontract.ErrorBody{Code: 401, Reason: aicontract.ReasonIdentity, Message: "bad identity"})
			return false
		}
		return true
	}
	mux.HandleFunc(aicontract.PlaneToolCatalogPath, func(w http.ResponseWriter, r *http.Request) {
		if !verify(w, r) {
			return
		}
		catalogHits.Add(1)
		if r.Header.Get("If-None-Match") == `"v1"` {
			w.WriteHeader(http.StatusNotModified)
			return
		}
		w.Header().Set("ETag", `"v1"`)
		_ = json.NewEncoder(w).Encode(aicontract.ToolCatalog{Version: "v1", Tools: []aicontract.ToolSpec{
			{Name: "UserService_ListUsers", Operation: "/system.v1.UserService/ListUsers", Code: "c1", HTTPMethod: "GET", PathTemplate: "/api/v1/system/user", InputSchema: json.RawMessage(`{}`)},
			{Name: "UserService_CreateUser", Operation: "/system.v1.UserService/CreateUser", Code: "c2", HTTPMethod: "POST", PathTemplate: "/api/v1/system/user", InputSchema: json.RawMessage(`{}`)},
		}})
	})
	mux.HandleFunc(aicontract.PlaneActorPath, func(w http.ResponseWriter, r *http.Request) {
		if !verify(w, r) {
			return
		}
		var req aicontract.ActorRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		switch req.UserID {
		case "bot":
			_ = json.NewEncoder(w).Encode(aicontract.ActorResponse{Exists: true, Username: "bot", Enabled: true, AllowedTools: []string{"UserService_ListUsers", "Unknown_Tool"}, HasMenu: req.Menu == "assistant"})
		case "admin":
			_ = json.NewEncoder(w).Encode(aicontract.ActorResponse{Exists: true, Username: "root", IsAdmin: true, HasMenu: req.Menu != ""})
		default:
			_ = json.NewEncoder(w).Encode(aicontract.ActorResponse{})
		}
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv
}

func newClient(t *testing.T, addr, key string) *Client {
	t.Helper()
	c, err := NewClient(&conf.Plane{CoreAddr: addr, InternalKey: key}, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestClient_CatalogAndPermissions(t *testing.T) {
	var hits atomic.Int32
	core := fakeCore(t, &hits)
	c := newClient(t, core.URL, testKey)
	ctx := context.Background()
	if c.Version() != "" || len(c.Catalog()) != 0 {
		t.Fatal("catalog must be empty before the first refresh")
	}
	if changed, err := c.Refresh(ctx); err != nil || !changed || c.Version() != "v1" || len(c.Catalog()) != 2 {
		t.Fatalf("refresh = %v, %v, version %q", changed, err, c.Version())
	}
	if changed, err := c.Refresh(ctx); err != nil || changed {
		t.Fatalf("conditional refresh = %v, %v", changed, err)
	}
	if hits.Load() != 2 {
		t.Fatalf("catalog hits = %d", hits.Load())
	}
	// 请求信封里的可用工具优先（名字 → code，目录外的忽略），不问 core。
	rctx := identity.WithRequest(ctx, &identity.Request{Identity: planeid.Identity{UserID: "u1"}, HasAllowed: true, AllowedTools: []string{"UserService_ListUsers", "Nope"}, CatalogVersion: "v1", Actor: &aicontract.Actor{Username: "alice"}})
	codes, err := c.EffectiveOperations(rctx, "u1")
	if err != nil || strings.Join(codes, ",") != "c1" {
		t.Fatalf("effective from envelope = %v, %v", codes, err)
	}
	if u, _, admin, err := c.DescribeActor(rctx, "u1"); err != nil || u != "alice" || admin {
		t.Fatalf("actor from envelope = %q %v %v", u, admin, err)
	}
	if hits.Load() != 2 {
		t.Fatal("envelope path must not call core")
	}
	// 信封里没有：问 core。
	codes, err = c.EffectiveOperations(ctx, "bot")
	if err != nil || strings.Join(codes, ",") != "c1" {
		t.Fatalf("effective from core = %v, %v", codes, err)
	}
	if _, _, _, err := c.DescribeActor(ctx, "ghost"); err == nil {
		t.Fatal("missing actor must be an error")
	}
	if _, _, err := c.DescribeContext(ctx, "bot", "incident", "i1"); err == nil {
		t.Fatal("context without an envelope must be unsupported")
	}
}

func TestClient_LookupCache(t *testing.T) {
	var hits atomic.Int32
	core := fakeCore(t, &hits)
	var actorHits atomic.Int32
	counting := http.NewServeMux()
	counting.HandleFunc(aicontract.PlaneActorPath, func(w http.ResponseWriter, r *http.Request) {
		actorHits.Add(1)
		http.DefaultTransport.(*http.Transport).CloseIdleConnections()
		r2 := r.Clone(r.Context())
		r2.URL.Scheme, r2.URL.Host, r2.RequestURI = "http", strings.TrimPrefix(core.URL, "http://"), ""
		resp, err := http.DefaultTransport.RoundTrip(r2)
		if err != nil {
			t.Error(err)
			return
		}
		defer func() { _ = resp.Body.Close() }()
		w.WriteHeader(resp.StatusCode)
		buf := make([]byte, 64<<10)
		n, _ := resp.Body.Read(buf)
		_, _ = w.Write(buf[:n])
	})
	proxy := httptest.NewServer(counting)
	t.Cleanup(proxy.Close)
	c := newClient(t, proxy.URL, testKey)
	ctx := context.Background()
	for range 3 {
		if u, _, _, err := c.DescribeActor(ctx, "bot"); err != nil || u != "bot" {
			t.Fatalf("DescribeActor = %q, %v", u, err)
		}
	}
	if actorHits.Load() != 1 {
		t.Fatalf("actor lookups hit core %d times, want 1 (cached)", actorHits.Load())
	}
	c.actors.now = func() time.Time { return time.Now().Add(lookupTTL + time.Second) }
	if _, _, _, err := c.DescribeActor(ctx, "bot"); err != nil {
		t.Fatal(err)
	}
	if actorHits.Load() != 2 {
		t.Fatalf("expired entry must be re-fetched, hits = %d", actorHits.Load())
	}
}

func TestClient_Unavailable(t *testing.T) {
	// 密钥缺失：每次调用都是 503（不阻断启动）。
	c := newClient(t, "http://127.0.0.1:1", "")
	if _, err := c.Refresh(context.Background()); !IsUnavailable(err) {
		t.Fatalf("no key = %v", err)
	}
	// core 连不上：503。
	c = newClient(t, "http://127.0.0.1:1", testKey)
	if _, _, _, err := c.DescribeActor(context.Background(), "a"); !IsUnavailable(err) {
		t.Fatalf("unreachable = %v", err)
	}
	// 坏地址：装配失败。
	if _, err := NewClient(&conf.Plane{CoreAddr: "ftp://x", InternalKey: testKey}, slog.New(slog.DiscardHandler)); err == nil {
		t.Fatal("bad address must fail")
	}
}
