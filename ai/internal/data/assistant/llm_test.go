package data

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	biz "github.com/lanyulei/reborn/backend/ai/internal/biz/assistant"
	"github.com/lanyulei/reborn/backend/ai/internal/conf"
	"github.com/lanyulei/reborn/backend/kit/netguard"
)

func newTestChatModel(url string) *ChatModelClient {
	return NewChatModel(&conf.LLM{BaseUrl: url, ApiKey: "k", Model: "m"}, netguard.Policy{})
}

func userRequest() biz.ChatRequest {
	return biz.ChatRequest{Messages: []*biz.Message{{Role: biz.RoleUser, Content: "hi"}}}
}

const sseChunk = `data: {"id":"1","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"role":"assistant","content":"你好"},"finish_reason":null}]}` + "\n\n"

// 上游发出首个分片后不再出数据：空闲看门狗中止请求并报模型不可用，而不是挂到整轮超时。
func TestChatModel_StreamIdleTimeout(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, sseChunk)
		w.(http.Flusher).Flush()
		select {
		case <-r.Context().Done():
		case <-release:
		}
	}))
	t.Cleanup(func() { close(release); ts.Close() })
	m := newTestChatModel(ts.URL)
	m.idleTimeout = 200 * time.Millisecond

	started := time.Now()
	_, err := m.Stream(context.Background(), userRequest(), func(biz.Delta) error { return nil })
	var rejected *rejectedError
	if !errors.Is(err, biz.ErrLLMUnavailable) || errors.As(err, &rejected) {
		t.Fatalf("Stream() error = %v, want ErrLLMUnavailable", err)
	}
	if elapsed := time.Since(started); elapsed > 5*time.Second {
		t.Fatalf("Stream() returned after %v, idle watchdog did not fire", elapsed)
	}
}

// 端点不认识 stream_options：去掉后重试一次成功，此后不再携带。
func TestChatModel_StreamOptionsFallback(t *testing.T) {
	t.Parallel()
	var withOptions, total atomic.Int32
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		total.Add(1)
		if strings.Contains(string(body), "stream_options") {
			withOptions.Add(1)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusBadRequest)
			_, _ = io.WriteString(w, `{"error":{"message":"unknown field stream_options","type":"invalid_request_error"}}`)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, sseChunk+"data: [DONE]\n\n")
	}))
	t.Cleanup(ts.Close)
	m := newTestChatModel(ts.URL)

	for i := range 2 {
		out, err := m.Stream(context.Background(), userRequest(), func(biz.Delta) error { return nil })
		if err != nil || out.Content != "你好" {
			t.Fatalf("Stream() #%d = %+v, %v", i+1, out, err)
		}
	}
	if withOptions.Load() != 1 || total.Load() != 3 {
		t.Fatalf("requests with stream_options = %d, total = %d; want 1 and 3", withOptions.Load(), total.Load())
	}
}

// 请求本身被拒绝（4xx）与上游故障（5xx）分开归类。
func TestChatModel_ErrorClassification(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		status   int
		rejected bool
	}{
		{http.StatusBadRequest, true},
		{http.StatusTooManyRequests, false},
		{http.StatusUnauthorized, false},
		{http.StatusBadGateway, false},
	} {
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(tc.status)
			_, _ = io.WriteString(w, `{"error":{"message":"x","type":"t"}}`)
		}))
		m := newTestChatModel(ts.URL)
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		_, err := m.Stream(ctx, userRequest(), func(biz.Delta) error { return nil })
		cancel()
		ts.Close()
		if !errors.Is(err, biz.ErrLLMUnavailable) {
			t.Fatalf("status %d: error = %v, want a model error", tc.status, err)
		}
		var rejected *rejectedError
		if got := errors.As(err, &rejected); got != tc.rejected {
			t.Fatalf("status %d: rejected = %v, want %v (err = %v)", tc.status, got, tc.rejected, err)
		}
	}
}

// modelServer 一个假的模型端点：记下收到的模型名与密钥；status 非 0 时按该状态码失败。
type modelServer struct {
	*httptest.Server
	models atomic.Value // []string
	keys   atomic.Value // []string
	status atomic.Int32
	hits   atomic.Int32
}

func newModelServer(t *testing.T) *modelServer {
	t.Helper()
	s := &modelServer{}
	s.models.Store([]string{})
	s.keys.Store([]string{})
	s.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.hits.Add(1)
		body, _ := io.ReadAll(r.Body)
		var req struct {
			Model string `json:"model"`
		}
		_ = json.Unmarshal(body, &req)
		s.models.Store(append(s.models.Load().([]string), req.Model))
		s.keys.Store(append(s.keys.Load().([]string), r.Header.Get("Authorization")))
		if code := int(s.status.Load()); code != 0 {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(code)
			_, _ = io.WriteString(w, `{"error":{"message":"nope","type":"server_error"}}`)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, sseChunk+"data: [DONE]\n\n")
	}))
	t.Cleanup(s.Close)
	return s
}

func (s *modelServer) lastModel() string {
	m := s.models.Load().([]string)
	if len(m) == 0 {
		return ""
	}
	return m[len(m)-1]
}

func (s *modelServer) lastKey() string {
	k := s.keys.Load().([]string)
	if len(k) == 0 {
		return ""
	}
	return k[len(k)-1]
}

func tierRequest(tier string) biz.ChatRequest {
	req := userRequest()
	req.Tier = tier
	return req
}

// 档位路由：各档走各自的接入点（可以是另一家：地址与密钥都独立）；没配的档位回落缺省；独立接入留空的地址 / 密钥沿用缺省。
func TestChatModel_TierEndpoints(t *testing.T) {
	t.Parallel()
	main, other := newModelServer(t), newModelServer(t)
	m := NewChatModel(&conf.LLM{
		BaseUrl: main.URL, ApiKey: "k-main", Model: "base",
		Fast:   &conf.ModelEndpoint{Model: "small"},                                      // 同一家
		Strong: &conf.ModelEndpoint{BaseUrl: other.URL, ApiKey: "k-other", Model: "big"}, // 另一家
	}, netguard.Policy{})
	noop := func(biz.Delta) error { return nil }
	ctx := context.Background()

	out, err := m.Stream(ctx, tierRequest(""), noop)
	if err != nil || out.Model != "base" || main.lastModel() != "base" || main.lastKey() != "Bearer k-main" {
		t.Fatalf("default tier: %+v, %v (server saw %q)", out, err, main.lastModel())
	}
	out, err = m.Stream(ctx, tierRequest(biz.TierFast), noop)
	if err != nil || out.Model != "small" || main.lastModel() != "small" || main.lastKey() != "Bearer k-main" {
		t.Fatalf("fast tier: %+v, %v", out, err)
	}
	out, err = m.Stream(ctx, tierRequest(biz.TierStrong), noop)
	if err != nil || out.Model != "big" || other.lastModel() != "big" || other.lastKey() != "Bearer k-other" || main.hits.Load() != 2 {
		t.Fatalf("strong tier must hit the other provider: %+v, %v", out, err)
	}
	// 没配强档：回落缺省；fast_model（同端点的旧写法）仍然有效，独立的 fast 配置优先于它。
	legacy := NewChatModel(&conf.LLM{BaseUrl: main.URL, ApiKey: "k", Model: "base", FastModel: "legacy-small"}, netguard.Policy{})
	if legacy.ModelFor(biz.TierStrong) != "base" || legacy.ModelFor(biz.TierFast) != "legacy-small" || legacy.ModelFor("") != "base" {
		t.Fatalf("legacy tiers = %q %q", legacy.ModelFor(biz.TierStrong), legacy.ModelFor(biz.TierFast))
	}
	both := NewChatModel(&conf.LLM{BaseUrl: main.URL, ApiKey: "k", Model: "base", FastModel: "legacy-small", Fast: &conf.ModelEndpoint{Model: "new-small"}}, netguard.Policy{})
	if both.ModelFor(biz.TierFast) != "new-small" {
		t.Fatalf("llm.fast must win over fast_model, got %q", both.ModelFor(biz.TierFast))
	}
}

// 备用模型：主接入点不可用（5xx）时改走备用并成功；主接入点熔断打开后不再去碰它；请求被拒绝（4xx）不换备用。
func TestChatModel_FallbackEndpoint(t *testing.T) {
	t.Parallel()
	main, backup := newModelServer(t), newModelServer(t)
	m := NewChatModel(&conf.LLM{
		BaseUrl: main.URL, ApiKey: "k", Model: "base",
		Fallback: &conf.ModelEndpoint{BaseUrl: backup.URL, ApiKey: "k-backup", Model: "spare"},
	}, netguard.Policy{})
	noop := func(biz.Delta) error { return nil }
	ctx := context.Background()

	main.status.Store(http.StatusServiceUnavailable)
	for i := range 6 {
		out, err := m.Stream(ctx, userRequest(), noop)
		if err != nil || out.Model != "spare" || out.Content != "你好" {
			t.Fatalf("#%d: fallback must answer: %+v, %v", i, out, err)
		}
	}
	if m.fallbacks.Load() != 6 || backup.lastKey() != "Bearer k-backup" {
		t.Fatalf("fallbacks = %d", m.fallbacks.Load())
	}
	// 连续失败 5 次后主接入点熔断：第 6 次起不再请求它（SDK 自带一次重试，所以前 5 次各打 2 下）。
	hitsWhileOpen := main.hits.Load()
	if _, err := m.Stream(ctx, userRequest(), noop); err != nil {
		t.Fatal(err)
	}
	if main.hits.Load() != hitsWhileOpen {
		t.Fatalf("an open breaker must short-circuit the primary endpoint: %d → %d", hitsWhileOpen, main.hits.Load())
	}

	// 请求被拒绝（400）：是这条请求的问题，不换备用。
	rejecting, spare := newModelServer(t), newModelServer(t)
	rejecting.status.Store(http.StatusBadRequest)
	m2 := NewChatModel(&conf.LLM{
		BaseUrl: rejecting.URL, ApiKey: "k", Model: "base", Fallback: &conf.ModelEndpoint{BaseUrl: spare.URL, Model: "spare"},
	}, netguard.Policy{})
	_, err := m2.Stream(ctx, userRequest(), noop)
	var rejected *rejectedError
	if !errors.As(err, &rejected) || spare.hits.Load() != 0 {
		t.Fatalf("rejected requests must not fall back: %v (spare hits %d)", err, spare.hits.Load())
	}

	// 主备都不行：报模型不可用。
	main2, backup2 := newModelServer(t), newModelServer(t)
	main2.status.Store(http.StatusBadGateway)
	backup2.status.Store(http.StatusBadGateway)
	m3 := NewChatModel(&conf.LLM{
		BaseUrl: main2.URL, ApiKey: "k", Model: "base", Fallback: &conf.ModelEndpoint{BaseUrl: backup2.URL, Model: "spare"},
	}, netguard.Policy{})
	if _, err := m3.Stream(ctx, userRequest(), noop); !errors.Is(err, biz.ErrLLMUnavailable) || backup2.hits.Load() == 0 {
		t.Fatalf("both down: %v", err)
	}
}

// 已经有输出推给调用方之后的失败不换备用：重来会让用户看到两段开头。
func TestChatModel_NoFallbackAfterOutput(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	main := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, sseChunk)
		w.(http.Flusher).Flush()
		select {
		case <-r.Context().Done():
		case <-release:
		}
	}))
	t.Cleanup(func() { close(release); main.Close() })
	backup := newModelServer(t)
	m := NewChatModel(&conf.LLM{
		BaseUrl: main.URL, ApiKey: "k", Model: "base", Fallback: &conf.ModelEndpoint{BaseUrl: backup.URL, Model: "spare"},
	}, netguard.Policy{})
	m.idleTimeout = 200 * time.Millisecond
	var got strings.Builder
	_, err := m.Stream(context.Background(), userRequest(), func(d biz.Delta) error { got.WriteString(d.Text); return nil })
	if !errors.Is(err, biz.ErrLLMUnavailable) || backup.hits.Load() != 0 || got.String() != "你好" {
		t.Fatalf("err = %v, backup hits = %d, output = %q", err, backup.hits.Load(), got.String())
	}
}

// 工具入参结构的缓存按原文核对：同名工具的结构变了（目录刷新、MCP 同步）之后，下发给模型的是新结构而不是缓存里的旧的。
func TestChatModel_ToolSchemaCacheFollowsCatalogChanges(t *testing.T) {
	t.Parallel()
	m := newTestChatModel("http://127.0.0.1:1")
	props := func(schema string) map[string]any {
		out := m.schema(biz.ToolSpec{Name: "T_Get", InputSchema: json.RawMessage(schema)})
		p, _ := out["properties"].(map[string]any)
		return p
	}
	if p := props(`{"type":"object","properties":{"name":{"type":"string"}}}`); p["name"] == nil {
		t.Fatalf("first schema = %v", p)
	}
	if p := props(`{"type":"object","properties":{"id":{"type":"string"}}}`); p["id"] == nil || p["name"] != nil {
		t.Fatalf("a changed schema must replace the cached one, got %v", p)
	}
	if p := props(`not json`); len(p) != 0 {
		t.Fatalf("an unparsable schema falls back to an empty object, got %v", p)
	}
}
