package server

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/lanyulei/reborn/backend/kit/httpx"
	"github.com/lanyulei/reborn/backend/kit/throttle"
	"github.com/lanyulei/reborn/backend/notify/internal/biz"
	"github.com/lanyulei/reborn/backend/notify/pkg/ingressauth"

	khttp "github.com/go-kratos/kratos/v3/transport/http"
)

type snapshotRepoStub struct{ snap *biz.Snapshot }

func (s *snapshotRepoStub) LoadVersions(context.Context) (biz.ConfigVersions, error) {
	return s.snap.Versions, nil
}

func (s *snapshotRepoStub) LoadSnapshot(context.Context) (*biz.Snapshot, error) { return s.snap, nil }

type bucketSyncStub struct{}

func (bucketSyncStub) SyncBuckets(context.Context, []*biz.Channel) error { return nil }

const limitToken = "npt_limit_secret"

// limitServer 挂了认证失败窗口与 HMAC 中间件的 ingress：生产者 p-a / p-b 已登记，时钟可拨。
func limitServer(t *testing.T, trusted []string) (post func(remote, producer, token string) int, window *throttle.Window, advance func(time.Duration)) {
	t.Helper()
	producers := []*biz.Producer{
		{ID: "p-a", BizID: "monitor", Enabled: true, TokenHash: ingressauth.DeriveKey(limitToken)},
		{ID: "p-b", BizID: "monitor", Enabled: true, TokenHash: ingressauth.DeriveKey(limitToken)},
	}
	cache := biz.NewConfigCache(&snapshotRepoStub{snap: biz.NewSnapshot(biz.ConfigVersions{}, nil, nil, nil, nil, producers, time.Now())}, bucketSyncStub{}, testLogger())
	if err := cache.Load(context.Background()); err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	window = throttle.NewWindow(throttle.WindowOptions{Per: httpx.AuthFailureWindow, MaxFailures: httpx.AuthFailureLimit, Now: func() time.Time { return now }})
	proxies, err := parseTrustedProxies(trusted)
	if err != nil {
		t.Fatal(err)
	}
	auth := biz.NewProducerAuth(cache, nil)
	srv := khttp.NewServer(khttp.Filter(ingressAuthFailureFilter(window, proxies, auth.KnownProducer)), khttp.Middleware(hmacMiddleware(auth)))
	srv.Route("/").POST("/ingress/v1/events", func(ctx khttp.Context) error {
		h := ctx.Middleware(func(context.Context, any) (any, error) { return map[string]string{"ok": "1"}, nil })
		out, err := h(ctx, struct{}{})
		if err != nil {
			return err
		}
		return ctx.Result(http.StatusOK, out)
	})
	ts := httptest.NewServer(srv)
	t.Cleanup(ts.Close)

	seq := 0
	post = func(remote, producer, token string) int {
		t.Helper()
		seq++
		// 每次请求体不同：签名不同，不会被当成重放。
		body := `{"n":` + strconv.Itoa(seq) + `}`
		req, _ := http.NewRequest(http.MethodPost, ts.URL+"/ingress/v1/events", strings.NewReader(body))
		switch {
		case producer == "":
			req.Header.Set("Authorization", "Reborn-HMAC bogus")
		default:
			req.Header.Set("Authorization", ingressauth.Header(producer, token, http.MethodPost, "/ingress/v1/events", []byte(body), time.Now()))
		}
		req.Header.Set("X-Forwarded-For", remote)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = resp.Body.Close() }()
		_, _ = io.Copy(io.Discard, resp.Body)
		return resp.StatusCode
	}
	return post, window, func(d time.Duration) { now = now.Add(d) }
}

// ingress 入口的认证失败限量：同一来源连续 20 次验签失败后，第 21 次 429 RATELIMIT（不再进入 HMAC 中间件）；
// 窗口过后恢复为 401。X-Forwarded-For 没有声明可信代理时不被采信：换着写也还是同一个来源。
func TestIngressAuthFailureLimit(t *testing.T) {
	t.Parallel()
	post, _, advance := limitServer(t, nil)
	for i := range httpx.AuthFailureLimit {
		if code := post("1.1.1."+strconv.Itoa(i), "", ""); code != http.StatusUnauthorized {
			t.Fatalf("failure %d: status %d, want 401", i+1, code)
		}
	}
	if code := post("9.9.9.9", "", ""); code != http.StatusTooManyRequests {
		t.Fatalf("21st request: status %d, want 429", code)
	}
	advance(httpx.AuthFailureWindow)
	if code := post("9.9.9.9", "", ""); code != http.StatusUnauthorized {
		t.Fatalf("after the window: status %d, want 401", code)
	}
}

// 同一出口后面的生产者互不连坐：p-b 令牌配错被封，p-a 的正常请求照常受理；p-b 自己的额度与原先相同
// （20 次 / 分钟），封了以后拿对令牌也要等窗口过去。
func TestIngressAuthFailureLimit_PerProducer(t *testing.T) {
	t.Parallel()
	post, _, advance := limitServer(t, nil)
	for i := range httpx.AuthFailureLimit {
		if code := post("", "p-b", "npt_wrong"); code != http.StatusUnauthorized {
			t.Fatalf("p-b failure %d: status %d, want 401", i+1, code)
		}
	}
	if code := post("", "p-b", "npt_wrong"); code != http.StatusTooManyRequests {
		t.Fatalf("p-b 21st request: status %d, want 429", code)
	}
	if code := post("", "p-b", limitToken); code != http.StatusTooManyRequests {
		t.Fatalf("p-b with the right token inside the window: status %d, want 429", code)
	}
	if code := post("", "p-a", limitToken); code != http.StatusOK {
		t.Fatalf("p-a must not be blocked by p-b's failures: status %d, want 200", code)
	}
	// 解析不出来的头落在地址的共用桶里，同样不受 p-b 影响、也不影响 p-a。
	if code := post("", "", ""); code != http.StatusUnauthorized {
		t.Fatalf("shared bucket: status %d, want 401", code)
	}
	advance(httpx.AuthFailureWindow)
	if code := post("", "p-b", limitToken); code != http.StatusOK {
		t.Fatalf("p-b after the window: status %d, want 200", code)
	}
}

// 轮换伪造的生产者 ID 换不来新额度：不存在的 ID 与解析不出来的头共用该地址的一个桶，总共 20 次；
// 窗口表里一个地址至多「生产者数 + 1」个键；已登记的生产者不受影响。
func TestIngressAuthFailureLimit_RotatingIDs(t *testing.T) {
	t.Parallel()
	post, window, _ := limitServer(t, nil)
	passed := 0
	for i := range 5 * httpx.AuthFailureLimit {
		switch code := post("", "fake-"+strconv.Itoa(i), "npt_wrong"); code {
		case http.StatusUnauthorized:
			passed++
		case http.StatusTooManyRequests:
		default:
			t.Fatalf("fake id %d: status %d", i, code)
		}
	}
	if passed != httpx.AuthFailureLimit {
		t.Fatalf("attempts that reached the verifier = %d, want the ceiling %d", passed, httpx.AuthFailureLimit)
	}
	if code := post("", "", ""); code != http.StatusTooManyRequests {
		t.Fatalf("unparseable header shares the bucket: status %d, want 429", code)
	}
	if code := post("", "p-a", limitToken); code != http.StatusOK {
		t.Fatalf("p-a behind the same address: status %d, want 200", code)
	}
	if code := post("", "p-b", "npt_wrong"); code != http.StatusUnauthorized {
		t.Fatalf("p-b: status %d, want 401", code)
	}
	if n := window.Keys(); n != 3 {
		t.Fatalf("window keys = %d, want 3 (shared bucket + two producers)", n)
	}
}

// 声明了可信代理：来源取代理追加的最后一跳，不同客户端地址各有各的桶（连共用桶也分开）。
func TestIngressAuthFailureLimit_TrustedProxy(t *testing.T) {
	t.Parallel()
	post, _, _ := limitServer(t, []string{"127.0.0.1, ::1"})
	for range httpx.AuthFailureLimit {
		post("6.6.6.6", "", "")
	}
	if code := post("6.6.6.6", "", ""); code != http.StatusTooManyRequests {
		t.Fatalf("client 6.6.6.6: status %d, want 429", code)
	}
	if code := post("7.7.7.7", "", ""); code != http.StatusUnauthorized {
		t.Fatalf("another client behind the proxy: status %d, want 401", code)
	}
}

func TestParseTrustedProxies(t *testing.T) {
	t.Parallel()
	got, err := parseTrustedProxies([]string{"10.1.0.0/16, 192.168.1.9 ,", "", "::1"})
	if err != nil || len(got) != 3 || got[0].String() != "10.1.0.0/16" || got[1].String() != "192.168.1.9/32" || got[2].String() != "::1/128" {
		t.Fatalf("parseTrustedProxies() = %v, %v", got, err)
	}
	if got, err := parseTrustedProxies([]string{""}); err != nil || len(got) != 0 {
		t.Fatalf("parseTrustedProxies(empty) = %v, %v; want no trusted proxies", got, err)
	}
	if _, err := parseTrustedProxies([]string{"10.1.0.0/16,nope"}); err == nil {
		t.Fatal("a malformed entry must be reported")
	}
}
