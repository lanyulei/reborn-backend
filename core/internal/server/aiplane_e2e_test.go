package server

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	assistantv1 "github.com/lanyulei/reborn/backend/core/api/assistant/v1"
	biz "github.com/lanyulei/reborn/backend/core/internal/biz/system"
	"github.com/lanyulei/reborn/backend/kit/aicontract"
	"github.com/lanyulei/reborn/backend/kit/planeid"

	"google.golang.org/protobuf/encoding/protojson"
)

// grantAssistantRole 给用户建一个带助手全部接口（可附加其它接口）的角色并绑定。
func grantAssistantRole(t *testing.T, ts *httptest.Server, adminBearer, userID, roleCode string, extraOps ...string) {
	t.Helper()
	role := createRole(t, ts, adminBearer, "助手-"+roleCode, roleCode)
	ops := append([]string{
		"/assistant.v1.AssistantChatService/Chat",
		"/assistant.v1.AssistantChatService/Confirm",
		"/assistant.v1.AssistantService/ListConversations",
		"/assistant.v1.AssistantService/ListMessages",
		"/assistant.v1.AssistantService/DeleteConversation",
	}, extraOps...)
	codes := make([]string, 0, len(ops))
	for _, op := range ops {
		codes = append(codes, `"`+biz.OperationCode(op)+`"`)
	}
	code, body := doRequestWithToken(t, http.MethodPut, ts.URL+"/api/v1/system/role/"+role.Id+"/permission", adminBearer,
		`{"menus":["assistant"],"apis":[`+strings.Join(codes, ",")+`]}`)
	if code != http.StatusOK {
		t.Fatalf("set role permissions: status = %d body = %s", code, body)
	}
	code, body = doRequestWithToken(t, http.MethodPut, ts.URL+"/api/v1/system/user/"+userID+"/role", adminBearer,
		`{"role_ids":["`+role.Id+`"]}`)
	if code != http.StatusOK {
		t.Fatalf("bind role: status = %d body = %s", code, body)
	}
}

// 数据面未配置（ai.addr 为空）：助手 / 智能体接口返回 503 AI_PLANE_UNAVAILABLE，其余接口不受影响。
func TestAIPlane_UnavailableWhenNotConfigured(t *testing.T) {
	t.Parallel()
	ts, svc := newTestHTTPServerWithServices(t)
	bearer := testBearer(t, svc.signer, e2eActorID)
	for _, c := range []struct{ method, path, body string }{
		{http.MethodGet, "/api/v1/assistant/conversation?page=1&page_size=10", ""},
		{http.MethodPost, "/api/v1/assistant/chat", `{"content":"hi"}`},
		{http.MethodGet, "/api/v1/agent-profile?page=1&page_size=10", ""},
	} {
		code, body := doRequestWithToken(t, c.method, ts.URL+c.path, bearer, c.body)
		if code != http.StatusServiceUnavailable || !strings.Contains(body, "AI_PLANE_UNAVAILABLE") {
			t.Fatalf("%s %s = %d %s, want 503 AI_PLANE_UNAVAILABLE", c.method, c.path, code, body)
		}
	}
	if code, _ := doRequestWithToken(t, http.MethodGet, ts.URL+"/api/v1/system/user?page=1&page_size=10", bearer, ""); code != http.StatusOK {
		t.Fatalf("unrelated route must keep working: %d", code)
	}
}

// 转发与中继：一元接口把用户身份签进身份头、响应原样解回；对话流带委托令牌与可用工具、SSE 逐事件中继；
// 委托令牌只能调工具目录内的接口，用户的访问令牌不出现在发给数据面的请求里。
func TestAIPlane_ForwardStreamAndDelegatedToken(t *testing.T) {
	t.Parallel()
	ts, svc := newTestHTTPServerWithServices(t)
	admin := testBearer(t, svc.signer, e2eActorID)
	user := createUser(t, ts, admin, "ai_user")
	grantAssistantRole(t, ts, admin, user.Id, "ai_role", "/system.v1.UserService/ListUsers")
	bearer := testBearer(t, svc.signer, user.Id)

	stubKey := []byte(strings.Repeat("k", planeid.MinInternalKeyBytes))
	var seen struct {
		identity planeid.Identity
		envelope aicontract.Envelope
		headers  http.Header
	}
	mux := http.NewServeMux()
	mux.HandleFunc(aicontract.InternalOpPath+"assistant.v1.AssistantService/ListConversations", func(w http.ResponseWriter, r *http.Request) {
		if err := planeid.Verify(r.Header, stubKey, time.Now(), &seen.identity); err != nil {
			http.Error(w, err.Error(), http.StatusUnauthorized)
			return
		}
		_ = json.NewDecoder(r.Body).Decode(&seen.envelope)
		raw, _ := protojson.Marshal(&assistantv1.ListConversationsResponse{Total: 1, Items: []*assistantv1.AssistantConversation{{Id: "c1", Title: "hello"}}})
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(raw)
	})
	mux.HandleFunc(aicontract.InternalStreamPath+"assistant.v1.AssistantChatService/Chat", func(w http.ResponseWriter, r *http.Request) {
		if err := planeid.Verify(r.Header, stubKey, time.Now(), &seen.identity); err != nil {
			http.Error(w, err.Error(), http.StatusUnauthorized)
			return
		}
		seen.headers = r.Header.Clone()
		_ = json.NewDecoder(r.Body).Decode(&seen.envelope)
		w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		f := w.(http.Flusher)
		_, _ = io.WriteString(w, "event: conversation\ndata: {\"id\":\"c1\"}\n\n")
		f.Flush()
		_, _ = io.WriteString(w, "event: text_delta\ndata: {\"text\":\"hi\"}\n\n")
		f.Flush()
		_, _ = io.WriteString(w, "event: done\ndata: {\"status\":\"completed\"}\n\n")
		f.Flush()
	})
	mux.HandleFunc(aicontract.InternalStreamPath+"assistant.v1.AssistantChatService/Confirm", func(w http.ResponseWriter, _ *http.Request) {
		writeJSONBody(w, http.StatusConflict, aicontract.ErrorBody{Code: 409, Reason: "ASSISTANT_CONFIRMATION_NOT_PENDING", Message: "no pending confirmation"})
	})
	t.Cleanup(svc.aiPlane.Serve(mux))

	// 一元转发。
	code, body := doRequestWithToken(t, http.MethodGet, ts.URL+"/api/v1/assistant/conversation?page=1&page_size=10", bearer, "")
	if code != http.StatusOK || !strings.Contains(body, `"c1"`) || !strings.Contains(body, `"hello"`) {
		t.Fatalf("list conversations = %d %s", code, body)
	}
	if seen.identity.UserID != user.Id || seen.identity.Service != aicontract.ServiceCore || seen.identity.Username != "e2e-actor" {
		t.Fatalf("identity forwarded = %+v", seen.identity)
	}
	if seen.envelope.Actor == nil || seen.envelope.Actor.Username != "ai_user" || seen.envelope.Actor.IsAdmin {
		t.Fatalf("actor forwarded = %+v", seen.envelope.Actor)
	}
	if seen.envelope.Delegated != "" || seen.envelope.CatalogVersion == "" {
		t.Fatalf("unary envelope must not carry a delegated token and must carry the catalog version: %+v", seen.envelope)
	}

	// 流式中继。
	req, _ := http.NewRequest(http.MethodPost, ts.URL+"/api/v1/assistant/chat", strings.NewReader(`{"content":"hi","conversation_id":"018f3e1a-7b1c-7cc1-9d2a-3f5e7a9b0c01"}`))
	req.Header.Set("Authorization", "Bearer "+bearer)
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK || !strings.HasPrefix(resp.Header.Get("Content-Type"), "text/event-stream") {
		raw, _ := io.ReadAll(resp.Body)
		t.Fatalf("chat = %d %s %s", resp.StatusCode, resp.Header.Get("Content-Type"), raw)
	}
	var events []string
	sc := bufio.NewScanner(resp.Body)
	for sc.Scan() {
		if line := sc.Text(); strings.HasPrefix(line, "event: ") {
			events = append(events, strings.TrimPrefix(line, "event: "))
		}
	}
	if strings.Join(events, ",") != "conversation,text_delta,done" {
		t.Fatalf("relayed events = %v", events)
	}
	// 发给数据面的请求里没有用户的访问令牌；信封里是委托令牌与可用工具。
	for k, v := range seen.headers {
		if strings.Contains(strings.Join(v, " "), bearer) {
			t.Fatalf("user access token leaked to the data plane in header %s", k)
		}
	}
	if seen.envelope.Delegated == "" || seen.envelope.Delegated == bearer {
		t.Fatalf("stream envelope must carry a fresh delegated token, got %q", seen.envelope.Delegated)
	}
	if !containsString(seen.envelope.AllowedTools, "UserService_ListUsers") || containsString(seen.envelope.AllowedTools, "UserService_CreateUser") {
		t.Fatalf("allowed tools = %v", seen.envelope.AllowedTools)
	}
	claims, err := svc.signer.ParseAccess(seen.envelope.Delegated)
	if err != nil || !claims.Delegated() || claims.Subject != user.Id || claims.ConversationID != "018f3e1a-7b1c-7cc1-9d2a-3f5e7a9b0c01" {
		t.Fatalf("delegated claims = %+v, err = %v", claims, err)
	}
	if exp := claims.ExpiresAt; exp.After(time.Now().Add(aicontract.DelegatedStreamTTL + time.Minute)) {
		t.Fatalf("delegated token lives too long: %s", exp)
	}
	// 委托令牌：目录内的接口按用户权限放行；目录外（登出、自助接口、未授权接口）一律拒绝。
	delegated := seen.envelope.Delegated
	if code, body := doRequestWithToken(t, http.MethodGet, ts.URL+"/api/v1/system/user?page=1&page_size=10", delegated, ""); code != http.StatusOK {
		t.Fatalf("delegated ListUsers = %d %s", code, body)
	}
	for _, c := range []struct{ method, path string }{
		{http.MethodPost, "/api/v1/logout"},
		{http.MethodGet, "/api/v1/me"},
		{http.MethodGet, "/api/v1/system/operations"},
		{http.MethodGet, "/api/v1/assistant/conversation?page=1&page_size=10"},
	} {
		if code, body := doRequestWithToken(t, c.method, ts.URL+c.path, delegated, ""); code != http.StatusForbidden {
			t.Fatalf("delegated %s %s = %d %s, want 403", c.method, c.path, code, body)
		}
	}
	// 数据面在轮次开始前拒绝：错误体原样还原给浏览器（状态码与 reason 不变）。
	code, body = doRequestWithToken(t, http.MethodPost, ts.URL+"/api/v1/assistant/confirm", bearer, `{"conversation_id":"018f3e1a-7b1c-7cc1-9d2a-3f5e7a9b0c01","tool_call_id":"018f3e1a-7b1c-7cc1-9d2a-3f5e7a9b0c02","approved":true}`)
	if code != http.StatusConflict || !strings.Contains(body, "ASSISTANT_CONFIRMATION_NOT_PENDING") {
		t.Fatalf("confirm = %d %s", code, body)
	}
}

// core 对数据面开放的内部接口：只认数据面的签名身份；机器令牌只给登记过的可用机器账号。
func TestAIPlane_InternalEndpoints(t *testing.T) {
	t.Parallel()
	ts, svc := newTestHTTPServerWithServices(t)
	call := func(id *planeid.Identity, method, path, body string) (int, string, http.Header) {
		t.Helper()
		req, _ := http.NewRequest(method, ts.URL+path, strings.NewReader(body))
		if id != nil {
			id.IssuedAt = time.Now().Unix()
			if err := planeid.Sign(req.Header, []byte(testAIInternalKey), *id); err != nil {
				t.Fatal(err)
			}
		}
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = resp.Body.Close() }()
		raw, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(raw), resp.Header
	}
	ai := &planeid.Identity{Service: aicontract.ServiceAI}
	// 工具目录：无身份 401；core 自己的身份不行；数据面身份 200，带 ETag，条件请求 304。
	if code, _, _ := call(nil, http.MethodGet, aicontract.PlaneToolCatalogPath, ""); code != http.StatusUnauthorized {
		t.Fatalf("catalog without identity = %d", code)
	}
	if code, _, _ := call(&planeid.Identity{Service: aicontract.ServiceCore}, http.MethodGet, aicontract.PlaneToolCatalogPath, ""); code != http.StatusUnauthorized {
		t.Fatalf("catalog with core identity = %d", code)
	}
	code, body, h := call(ai, http.MethodGet, aicontract.PlaneToolCatalogPath, "")
	var cat aicontract.ToolCatalog
	if code != http.StatusOK || json.Unmarshal([]byte(body), &cat) != nil || cat.Version == "" || len(cat.Tools) < 50 || h.Get("ETag") != `"`+cat.Version+`"` {
		t.Fatalf("catalog = %d etag=%q version=%q tools=%d", code, h.Get("ETag"), cat.Version, len(cat.Tools))
	}
	req, _ := http.NewRequest(http.MethodGet, ts.URL+aicontract.PlaneToolCatalogPath, nil)
	req.Header.Set("If-None-Match", h.Get("ETag"))
	ai.IssuedAt = time.Now().Unix()
	_ = planeid.Sign(req.Header, []byte(testAIInternalKey), *ai)
	if resp, err := http.DefaultClient.Do(req); err != nil || resp.StatusCode != http.StatusNotModified {
		t.Fatalf("conditional catalog = %v %v", resp, err)
	}
	// 账号描述：超管 / 普通用户 / 不存在。
	code, body, _ = call(ai, http.MethodPost, aicontract.PlaneActorPath, `{"userId":"`+e2eActorID+`","menu":"assistant"}`)
	var actor aicontract.ActorResponse
	if code != http.StatusOK || json.Unmarshal([]byte(body), &actor) != nil || !actor.Exists || !actor.IsAdmin || !actor.HasMenu || actor.Machine {
		t.Fatalf("actor(admin) = %d %s", code, body)
	}
	code, body, _ = call(ai, http.MethodPost, aicontract.PlaneActorPath, `{"userId":"018f3e1a-7b1c-7cc1-9d2a-3f5e7a9b9999"}`)
	if code != http.StatusOK || json.Unmarshal([]byte(body), &actor) != nil || actor.Exists {
		t.Fatalf("actor(missing) = %d %s", code, body)
	}
	// 机器令牌：人类账号 403；未登记的机器账号 403；登记后 200，令牌 sub 为机器账号；TTL 被夹到上限内。
	machine := &biz.User{ID: "018f3e1a-7b1c-7cc1-9d2a-3f5e7a9b0a11", Username: "agent-bot", Nickname: "bot", Status: biz.StatusEnabled, Kind: biz.UserKindMachine}
	if err := svc.store.CreateUser(context.Background(), machine); err != nil {
		t.Fatal(err)
	}
	if code, body, _ := call(ai, http.MethodPost, aicontract.PlaneMachineTokenPath, `{"userId":"`+e2eActorID+`","ttlSeconds":600}`); code != http.StatusForbidden {
		t.Fatalf("machine token for a human = %d %s", code, body)
	}
	if code, body, _ := call(ai, http.MethodPost, aicontract.PlaneMachineTokenPath, `{"userId":"`+machine.ID+`","ttlSeconds":600}`); code != http.StatusForbidden || !strings.Contains(body, "not registered") {
		t.Fatalf("machine token for an unregistered machine = %d %s", code, body)
	}
	svc.aiPlane.Register(machine.ID)
	code, body, _ = call(ai, http.MethodPost, aicontract.PlaneMachineTokenPath, `{"userId":"`+machine.ID+`","ttlSeconds":36000,"profileId":"p1"}`)
	var tok aicontract.MachineTokenResponse
	if code != http.StatusOK || json.Unmarshal([]byte(body), &tok) != nil || tok.Token == "" {
		t.Fatalf("machine token = %d %s", code, body)
	}
	claims, err := svc.signer.ParseAccess(tok.Token)
	if err != nil || claims.Subject != machine.ID || claims.Delegated() {
		t.Fatalf("machine claims = %+v, err = %v", claims, err)
	}
	if claims.ExpiresAt.After(time.Now().Add(36 * time.Minute)) {
		t.Fatalf("machine token ttl not clamped: %s", claims.ExpiresAt.Time)
	}
	// 同一个请求 ID 重放：拒绝。
	replay := &planeid.Identity{Service: aicontract.ServiceAI, RequestID: "req-1"}
	if code, _, _ := call(replay, http.MethodPost, aicontract.PlaneMachineTokenPath, `{"userId":"`+machine.ID+`","ttlSeconds":60}`); code != http.StatusOK {
		t.Fatalf("first request with id = %d", code)
	}
	if code, body, _ := call(replay, http.MethodPost, aicontract.PlaneMachineTokenPath, `{"userId":"`+machine.ID+`","ttlSeconds":60}`); code != http.StatusTooManyRequests {
		t.Fatalf("replayed request = %d %s", code, body)
	}
	// 显示名与故障：故障域未装配（Incidents 为空实现）时按不存在回答。
	code, body, _ = call(ai, http.MethodPost, aicontract.PlaneNamesPath, `{"ids":["`+e2eActorID+`","`+machine.ID+`"]}`)
	if code != http.StatusOK || !strings.Contains(body, `"e2e-actor"`) {
		t.Fatalf("names = %d %s", code, body)
	}
}

func containsString(list []string, v string) bool {
	for _, s := range list {
		if s == v {
			return true
		}
	}
	return false
}

func writeJSONBody(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	var buf bytes.Buffer
	_ = json.NewEncoder(&buf).Encode(v)
	_, _ = w.Write(buf.Bytes())
}
