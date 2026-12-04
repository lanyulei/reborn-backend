package server

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/lanyulei/reborn/backend/kit/httpx"
	"github.com/lanyulei/reborn/backend/kit/throttle"
	"github.com/lanyulei/reborn/backend/notify/internal/biz"

	khttp "github.com/go-kratos/kratos/v3/transport/http"
)

type snapshotRepoStub struct{ snap *biz.Snapshot }

func (s *snapshotRepoStub) LoadVersions(context.Context) (biz.ConfigVersions, error) {
	return s.snap.Versions, nil
}

func (s *snapshotRepoStub) LoadSnapshot(context.Context) (*biz.Snapshot, error) { return s.snap, nil }

type bucketSyncStub struct{}

func (bucketSyncStub) SyncBuckets(context.Context, []*biz.Channel) error { return nil }

// ingress 入口的认证失败限量：同一来源连续 20 次验签失败后，第 21 次 429 RATELIMIT（不再进入 HMAC 中间件）；
// 别的来源不受影响；窗口过后恢复为 401。
func TestIngressAuthFailureLimit(t *testing.T) {
	t.Parallel()
	cache := biz.NewConfigCache(&snapshotRepoStub{snap: biz.NewSnapshot(biz.ConfigVersions{}, nil, nil, nil, nil, nil, time.Now())}, bucketSyncStub{}, testLogger())
	if err := cache.Load(context.Background()); err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	window := throttle.NewWindow(throttle.WindowOptions{Per: httpx.AuthFailureWindow, MaxFailures: httpx.AuthFailureLimit, Now: func() time.Time { return now }})
	srv := khttp.NewServer(khttp.Filter(ingressAuthFailureFilter(window)), khttp.Middleware(hmacMiddleware(biz.NewProducerAuth(cache, nil))))
	srv.Route("/").POST("/ingress/v1/events", func(ctx khttp.Context) error {
		h := ctx.Middleware(func(context.Context, any) (any, error) { return map[string]string{"ok": "1"}, nil })
		out, err := h(ctx, struct{}{})
		if err != nil {
			return err
		}
		return ctx.Result(http.StatusOK, out)
	})
	ts := httptest.NewServer(srv)
	defer ts.Close()

	post := func(remote string) int {
		t.Helper()
		req, _ := http.NewRequest(http.MethodPost, ts.URL+"/ingress/v1/events", strings.NewReader(`{}`))
		req.Header.Set("Authorization", "Reborn-HMAC bogus")
		req.Header.Set("X-Forwarded-For", remote) // 不被信任：来源仍是对端地址，这里只用来区分日志
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = resp.Body.Close() }()
		_, _ = io.Copy(io.Discard, resp.Body)
		return resp.StatusCode
	}
	for i := range httpx.AuthFailureLimit {
		if code := post("a"); code != http.StatusUnauthorized {
			t.Fatalf("failure %d: status %d, want 401", i+1, code)
		}
	}
	if code := post("a"); code != http.StatusTooManyRequests {
		t.Fatalf("21st request: status %d, want 429", code)
	}
	now = now.Add(httpx.AuthFailureWindow)
	if code := post("a"); code != http.StatusUnauthorized {
		t.Fatalf("after the window: status %d, want 401", code)
	}
}
