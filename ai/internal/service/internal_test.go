package service

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	bizagent "github.com/lanyulei/reborn/backend/ai/internal/biz/agent"
	bizassistant "github.com/lanyulei/reborn/backend/ai/internal/biz/assistant"
	agentservice "github.com/lanyulei/reborn/backend/ai/internal/service/agent"
	assistantservice "github.com/lanyulei/reborn/backend/ai/internal/service/assistant"
	"github.com/lanyulei/reborn/backend/ai/internal/service/identity"
	assistantv1 "github.com/lanyulei/reborn/backend/core/api/assistant/v1"
	"github.com/lanyulei/reborn/backend/kit/aicontract"
	"github.com/lanyulei/reborn/backend/kit/planeid"
)

var testKey = InternalKey(strings.Repeat("k", planeid.MinInternalKeyBytes))

// newTestInternal 只登记一个一元操作与一个流式操作（直接操作登记表），不依赖数据库。
func newTestInternal() (*InternalService, *identity.Request) {
	var captured *identity.Request
	s := &InternalService{key: testKey, unary: map[string]unaryHandler{}, streams: map[string]streamHandler{}, log: slog.New(slog.DiscardHandler)}
	register(s, assistantv1.OperationAssistantServiceListConversations, func(ctx context.Context, req *assistantv1.ListConversationsRequest) (*assistantv1.ListConversationsResponse, error) {
		captured = identity.FromContext(ctx)
		if _, err := identity.UserIDFromContext(ctx); err != nil {
			return nil, err
		}
		return &assistantv1.ListConversationsResponse{Total: req.GetPage()}, nil
	})
	registerStream(s, assistantv1.OperationAssistantChatServiceChat, func(ctx context.Context, req *assistantv1.ChatRequest, emit func(bizassistant.Event) error) error {
		captured = identity.FromContext(ctx)
		if req.GetContent() == "busy" {
			return bizassistant.ErrRunBusy
		}
		_ = emit(bizassistant.Event{Type: bizassistant.EventTextDelta, Payload: map[string]string{"text": req.GetContent()}})
		return emit(bizassistant.Event{Type: bizassistant.EventDone, Payload: bizassistant.DonePayload{Status: bizassistant.DoneCompleted}})
	})
	return s, captured
}

func serve(s *InternalService) *httptest.Server {
	mux := http.NewServeMux()
	s.Register(func(prefix string, h http.Handler) { mux.Handle(prefix, h) }, func(path string, h http.Handler) { mux.Handle(path, h) })
	return httptest.NewServer(KeepConnContext(mux))
}

func post(t *testing.T, url string, id *planeid.Identity, body any) *http.Response {
	t.Helper()
	raw, _ := json.Marshal(body)
	req, _ := http.NewRequest(http.MethodPost, url, strings.NewReader(string(raw)))
	if id != nil {
		id.IssuedAt = time.Now().Unix()
		if err := planeid.Sign(req.Header, []byte(testKey), *id); err != nil {
			t.Fatal(err)
		}
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	return resp
}

func TestInternal_IdentityAndDispatch(t *testing.T) {
	s, _ := newTestInternal()
	ts := serve(s)
	defer ts.Close()
	env := aicontract.Envelope{Request: json.RawMessage(`{"page":7,"pageSize":10}`)}
	// 无身份 401；服务身份（没有用户）调用户接口 401；未知操作 404。
	if resp := post(t, ts.URL+aicontract.InternalOpPath+"assistant.v1.AssistantService/ListConversations", nil, env); resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("no identity = %d", resp.StatusCode)
	}
	if resp := post(t, ts.URL+aicontract.InternalOpPath+"assistant.v1.AssistantService/ListConversations", &planeid.Identity{Service: "core"}, env); resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("service identity on a user op = %d", resp.StatusCode)
	}
	if resp := post(t, ts.URL+aicontract.InternalOpPath+"assistant.v1.AssistantService/Nope", &planeid.Identity{UserID: "u1"}, env); resp.StatusCode != http.StatusNotFound {
		t.Fatalf("unknown op = %d", resp.StatusCode)
	}
	resp := post(t, ts.URL+aicontract.InternalOpPath+"assistant.v1.AssistantService/ListConversations", &planeid.Identity{UserID: "u1", Service: "core"}, env)
	raw, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(raw), `"total":"7"`) {
		t.Fatalf("dispatch = %d %s", resp.StatusCode, raw)
	}
	// 畸形请求 400（错误体是 kratos 形态）。
	resp = post(t, ts.URL+aicontract.InternalOpPath+"assistant.v1.AssistantService/ListConversations", &planeid.Identity{UserID: "u1"}, aicontract.Envelope{Request: json.RawMessage(`{"page":"x"}`)})
	raw, _ = io.ReadAll(resp.Body)
	var body aicontract.ErrorBody
	if resp.StatusCode != http.StatusBadRequest || json.Unmarshal(raw, &body) != nil || body.Reason != aicontract.ReasonInvalidArgument {
		t.Fatalf("malformed = %d %s", resp.StatusCode, raw)
	}
}

func TestInternal_StreamAndPreflightError(t *testing.T) {
	s, _ := newTestInternal()
	ts := serve(s)
	defer ts.Close()
	id := &planeid.Identity{UserID: "u1", Service: "core"}
	// 轮次开始前的失败：普通错误响应（409 + reason）。
	resp := post(t, ts.URL+aicontract.InternalStreamPath+"assistant.v1.AssistantChatService/Chat", id, aicontract.Envelope{Request: json.RawMessage(`{"content":"busy"}`)})
	raw, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusConflict || !strings.Contains(string(raw), "ASSISTANT_RUN_BUSY") {
		t.Fatalf("preflight error = %d %s", resp.StatusCode, raw)
	}
	// 正常：SSE 两个事件。
	resp = post(t, ts.URL+aicontract.InternalStreamPath+"assistant.v1.AssistantChatService/Chat", id, aicontract.Envelope{Request: json.RawMessage(`{"content":"hi"}`), Delegated: "tok", AllowedTools: []string{"A_B"}})
	raw, _ = io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK || !strings.HasPrefix(resp.Header.Get("Content-Type"), "text/event-stream") {
		t.Fatalf("stream = %d %s", resp.StatusCode, resp.Header.Get("Content-Type"))
	}
	if got := string(raw); !strings.Contains(got, "event: text_delta\ndata: {\"text\":\"hi\"}\n\n") || !strings.HasSuffix(got, "event: done\ndata: {\"status\":\"completed\"}\n\n") {
		t.Fatalf("sse body = %q", got)
	}
}

func TestInternal_EnvelopeLimits(t *testing.T) {
	s, _ := newTestInternal()
	ts := serve(s)
	defer ts.Close()
	tools := make([]string, aicontract.MaxAllowedTools+1)
	for i := range tools {
		tools[i] = "t"
	}
	resp := post(t, ts.URL+aicontract.InternalOpPath+"assistant.v1.AssistantService/ListConversations", &planeid.Identity{UserID: "u1"}, aicontract.Envelope{Request: json.RawMessage(`{}`), AllowedTools: tools})
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("too many tools = %d", resp.StatusCode)
	}
}

// 编译期：真实的服务集合能完整登记（每个 proto 方法一个 handler）。
func TestInternal_RegistersEveryOperation(t *testing.T) {
	s := NewInternalService(testKey, assistantservice.NewAssistantService(nil), assistantservice.NewAssistantChatService(nil), agentservice.Services{Profile: agentservice.NewProfileService(nil, nil), Task: agentservice.NewTaskService(nil), Stats: agentservice.NewStatsService(nil)}, (*bizagent.CompleteUsecase)(nil), nil, slog.New(slog.DiscardHandler))
	if n := len(s.Operations()); n != 21 {
		t.Fatalf("registered %d operations, want 21: %v", n, s.Operations())
	}
}

type fixedStatus struct{ st aicontract.PlaneStatus }

func (f fixedStatus) Status(context.Context) aicontract.PlaneStatus { return f.st }

func TestInternal_Status(t *testing.T) {
	s, _ := newTestInternal()
	s.status = fixedStatus{st: aicontract.PlaneStatus{ModelEnabled: true, CatalogVersion: "v1"}}
	ts := serve(s)
	defer ts.Close()
	req, _ := http.NewRequest(http.MethodGet, ts.URL+aicontract.InternalStatusPath, nil)
	if resp, err := http.DefaultClient.Do(req); err != nil || resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("status without identity = %v %v", resp, err)
	}
	id := planeid.Identity{Service: "core", IssuedAt: time.Now().Unix()}
	req, _ = http.NewRequest(http.MethodGet, ts.URL+aicontract.InternalStatusPath, nil)
	_ = planeid.Sign(req.Header, []byte(testKey), id)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	var st aicontract.PlaneStatus
	if err := json.NewDecoder(resp.Body).Decode(&st); err != nil || resp.StatusCode != http.StatusOK || !st.ModelEnabled || st.CatalogVersion != "v1" {
		t.Fatalf("status = %d %+v %v", resp.StatusCode, st, err)
	}
}
