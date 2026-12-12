package server

import (
	"context"
	"errors"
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

const (
	cbChannel = "018f3e1a-0a01-7000-8000-0000000000b1"
	cbToken   = "callback-token-0123456789abcdef"
)

type cbReceiptRepo struct {
	calls int
	err   error
}

func (r *cbReceiptRepo) Record(context.Context, string, biz.Receipt, biz.ReceiptPlan) (biz.ReceiptOutcome, error) {
	r.calls++
	return biz.ReceiptOutcome{Recorded: true}, r.err
}

// cbParser 请求体是 "bad" 时报格式错，否则产出一条回执；应答体带上供应商名。
type cbParser struct{}

func (cbParser) ParseCallback(provider string, body []byte) ([]biz.Receipt, []byte, error) {
	if string(body) == "bad" {
		return nil, nil, errors.New("not a callback")
	}
	return []biz.Receipt{{DispatchID: "018f3e1a-0a0a-7000-8000-000000000001", Kind: 1, Result: 1}}, []byte(`{"reply":"` + provider + `"}`), nil
}

// callbackServer 挂了回调入口与其认证失败窗口的监听（与 NewHTTPServer 的装配方式相同），时钟可拨。
func callbackServer(t *testing.T) (do func(method, path, body string) (int, string), repo *cbReceiptRepo, advance func(time.Duration)) {
	t.Helper()
	channels := []*biz.Channel{
		{
			ID: cbChannel, BizID: "default", Type: biz.ChannelTypeVoice, Enabled: true, SignSecret: cbToken,
			Telecom: &biz.TelecomConfig{Provider: "aliyun", AccessKeyID: "ak", TemplateCode: "TTS_1", CountryCode: "86", PlayTimes: 2},
		},
		{
			ID: "018f3e1a-0a01-7000-8000-0000000000b2", BizID: "default", Type: biz.ChannelTypeVoice, Enabled: true, SignSecret: cbToken,
			Telecom: &biz.TelecomConfig{Provider: "tencent", AccessKeyID: "ak", Region: "ap-guangzhou", AppID: "1", TemplateCode: "1", CountryCode: "86", PlayTimes: 2},
		},
	}
	cache := biz.NewConfigCache(&snapshotRepoStub{snap: biz.NewSnapshot(biz.ConfigVersions{}, channels, nil, nil, nil, nil, time.Now())}, bucketSyncStub{}, testLogger())
	if err := cache.Load(context.Background()); err != nil {
		t.Fatal(err)
	}
	repo = &cbReceiptRepo{}
	uc := biz.NewReceiptUsecase(cache, repo, cbParser{}, testLogger())
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	window := throttle.NewWindow(throttle.WindowOptions{Per: httpx.AuthFailureWindow, MaxFailures: httpx.AuthFailureLimit, Now: func() time.Time { return now }})
	srv := khttp.NewServer(khttp.Filter(callbackFailureFilter(window, nil)),
		khttp.NotFoundHandler(http.NotFoundHandler()), khttp.MethodNotAllowedHandler(http.NotFoundHandler()))
	srv.HandlePrefix(callbackPrefix, voiceCallbackHandler(uc, testLogger()))
	srv.HandleFunc("/other", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusForbidden) })
	ts := httptest.NewServer(srv)
	t.Cleanup(ts.Close)
	do = func(method, path, body string) (int, string) {
		t.Helper()
		req, err := http.NewRequest(method, ts.URL+path, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = resp.Body.Close() }()
		raw, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(raw)
	}
	return do, repo, func(d time.Duration) { now = now.Add(d) }
}

func cbPath(provider, channel, token string) string {
	return callbackPrefix + provider + "/" + channel + "/" + token
}

func TestVoiceCallback_Success(t *testing.T) {
	t.Parallel()
	do, repo, _ := callbackServer(t)
	code, body := do(http.MethodPost, cbPath("aliyun", cbChannel, cbToken), "[]")
	if code != http.StatusOK || body != `{"reply":"aliyun"}` || repo.calls != 1 {
		t.Fatalf("aliyun: %d %q calls=%d", code, body, repo.calls)
	}
	code, body = do(http.MethodPost, cbPath("tencent", "018f3e1a-0a01-7000-8000-0000000000b2", cbToken), "{}")
	if code != http.StatusOK || body != `{"reply":"tencent"}` || repo.calls != 2 {
		t.Fatalf("tencent: %d %q calls=%d", code, body, repo.calls)
	}
}

func TestVoiceCallback_RoutingAndErrors(t *testing.T) {
	t.Parallel()
	do, repo, _ := callbackServer(t)
	notFound := []struct{ method, path string }{
		{http.MethodGet, cbPath("aliyun", cbChannel, cbToken)},
		{http.MethodPut, cbPath("aliyun", cbChannel, cbToken)},
		{http.MethodPost, callbackPrefix},
		{http.MethodPost, callbackPrefix + "aliyun"},
		{http.MethodPost, callbackPrefix + "aliyun/" + cbChannel},
		{http.MethodPost, callbackPrefix + "aliyun/" + cbChannel + "/"},
		{http.MethodPost, cbPath("aliyun", cbChannel, cbToken) + "/extra"},
		{http.MethodPost, callbackPrefix + "/" + cbChannel + "/" + cbToken},
	}
	for _, c := range notFound {
		if code, body := do(c.method, c.path, "[]"); code != http.StatusNotFound || strings.Contains(body, cbToken) {
			t.Errorf("%s %s: %d %q, want 404", c.method, c.path, code, body)
		}
	}
	if repo.calls != 0 {
		t.Fatalf("calls = %d", repo.calls)
	}
	if code, _ := do(http.MethodPost, cbPath("aliyun", cbChannel, cbToken), "bad"); code != http.StatusBadRequest {
		t.Fatalf("malformed body: %d", code)
	}
	if code, _ := do(http.MethodPost, cbPath("aliyun", cbChannel, cbToken), strings.Repeat("x", callbackBodyLimit+1)); code != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized body: %d", code)
	}
	// 落库出错 → 5xx（供应商会重推），应答里不带内部错误。
	repo.err = errors.New("pg: connection refused to 10.0.0.5")
	code, body := do(http.MethodPost, cbPath("aliyun", cbChannel, cbToken), "[]")
	if code != http.StatusServiceUnavailable || strings.Contains(body, "10.0.0.5") {
		t.Fatalf("repo failure: %d %q", code, body)
	}
}

// 认证失败一律 403、同一个应答；同一来源连续失败 20 次后 429，窗口过后恢复；429 期间正确的令牌也进不来。
func TestVoiceCallback_AuthFailureLimit(t *testing.T) {
	t.Parallel()
	do, repo, advance := callbackServer(t)
	denied := []string{
		cbPath("aliyun", cbChannel, "wrong-token-0123456789abcdefgh"),
		cbPath("aliyun", "018f3e1a-0a01-7000-8000-0000000000ff", cbToken),
		cbPath("tencent", cbChannel, cbToken),
		cbPath("twilio", cbChannel, cbToken),
	}
	var first string
	for i := range httpx.AuthFailureLimit {
		code, body := do(http.MethodPost, denied[i%len(denied)], "[]")
		if code != http.StatusForbidden {
			t.Fatalf("failure %d: status %d, want 403", i+1, code)
		}
		if first == "" {
			first = body
		} else if body != first {
			t.Fatalf("denied responses must be identical: %q vs %q", first, body)
		}
	}
	// 别的路径上的 403 不计入、也不受这份窗口限制。
	if code, _ := do(http.MethodGet, "/other", ""); code != http.StatusForbidden {
		t.Fatalf("/other: %d", code)
	}
	if code, _ := do(http.MethodPost, cbPath("aliyun", cbChannel, cbToken), "[]"); code != http.StatusTooManyRequests {
		t.Fatalf("after %d failures: status %d, want 429", httpx.AuthFailureLimit, code)
	}
	if repo.calls != 0 {
		t.Fatalf("calls = %d", repo.calls)
	}
	advance(httpx.AuthFailureWindow)
	if code, _ := do(http.MethodPost, cbPath("aliyun", cbChannel, cbToken), "[]"); code != http.StatusOK || repo.calls != 1 {
		t.Fatalf("after the window: status %d calls=%d", code, repo.calls)
	}
}
