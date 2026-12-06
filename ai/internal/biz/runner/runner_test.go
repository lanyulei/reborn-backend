package runner_test

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	bizassistant "github.com/lanyulei/reborn/backend/ai/internal/biz/assistant"
	bizcomplete "github.com/lanyulei/reborn/backend/ai/internal/biz/complete"
	"github.com/lanyulei/reborn/backend/ai/internal/biz/runner"
	"github.com/lanyulei/reborn/backend/ai/internal/testfake"
	"github.com/lanyulei/reborn/backend/kit/aicontract"

	kerrors "github.com/go-kratos/kratos/v3/errors"
)

const (
	machineUser = "018f3e1a-7b1c-7cc1-9d2a-00000000aaaa"
	agentID     = "018f3e1a-7b1c-7cc1-9d2a-00000000bbbb"
	runID       = "018f3e1a-7b1c-7cc1-9d2a-00000000cccc"
)

var catalog = bizassistant.ToolCatalog{
	{Name: "T_Read", Module: "system", Operation: "/t.v1.T/Read", Code: "t.t.read", HTTPMethod: http.MethodGet, PathTemplate: "/read", InputSchema: json.RawMessage(`{"type":"object"}`)},
	{Name: "T_Write", Module: "system", Operation: "/t.v1.T/Write", Code: "t.t.write", Write: true, HTTPMethod: http.MethodPost, PathTemplate: "/write", BodyAll: true, InputSchema: json.RawMessage(`{"type":"object"}`)},
}

// memStore 内存的 runner.Store：一条运行的状态机，断言用。
type memStore struct {
	mu           sync.Mutex
	status       string
	conv         string
	result       string
	pending      json.RawMessage
	reason       string
	usage        runner.Usage
	renewals     int
	renewResult  bool
	claims       int32
	deferred     int
	structured   json.RawMessage
	verification *bizassistant.Verification
}

func newMemStore() *memStore { return &memStore{status: "pending", renewResult: true} }

func (s *memStore) Claim(context.Context, int, time.Duration) ([]*runner.Run, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.status != "pending" || s.claims > 0 {
		return nil, nil
	}
	s.claims++
	return []*runner.Run{{ID: runID, AgentID: agentID, ConversationID: s.conv, Attempts: s.claims}}, nil
}

func (s *memStore) Done(context.Context, *runner.Run) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.status = "succeeded"
	return nil
}

func (s *memStore) Drop(_ context.Context, _ *runner.Run, reason string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.status, s.reason = "failed", reason
	return nil
}

func (s *memStore) Retry(_ context.Context, _ *runner.Run, _ time.Duration, reason string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.status, s.reason, s.claims = "pending", reason, 0
	return nil
}

func (s *memStore) Renew(context.Context, *runner.Run, time.Duration) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.renewals++
	return s.renewResult, nil
}

func (s *memStore) Bind(_ context.Context, _ *runner.Run, conv string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if conv != "" {
		s.conv = conv
	}
	s.reason = ""
	return nil
}

func (s *memStore) Wait(_ context.Context, _ *runner.Run, conv string, pending json.RawMessage, usage runner.Usage) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.status, s.conv, s.pending, s.usage = "waiting", conv, pending, usage
	return nil
}

func (s *memStore) Succeed(_ context.Context, _ *runner.Run, conv string, out runner.Outcome, usage runner.Usage) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.status, s.conv, s.result, s.usage, s.structured, s.verification = "succeeded", conv, out.Result, usage, out.Structured, out.Verification
	return nil
}

func (s *memStore) Defer(_ context.Context, _ *runner.Run, _ time.Duration) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.status, s.claims, s.deferred = "pending", 0, s.deferred+1
	return nil
}

// specSource 固定返回一份规格（可按需改）；err 非 nil 时返回错误。
type specSource struct {
	mu   sync.Mutex
	spec aicontract.AgentRunSpecResponse
	err  error
}

func (s *specSource) AgentRunSpec(context.Context, string) (*aicontract.AgentRunSpecResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return nil, s.err
	}
	cp := s.spec
	return &cp, nil
}

// usageRepo 内存用量。
type usageRepo struct {
	mu    sync.Mutex
	usage map[string]*bizcomplete.Usage
}

func (u *usageRepo) Add(_ context.Context, scope, key, period string, calls int32, prompt, completion int64) error {
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.usage == nil {
		u.usage = map[string]*bizcomplete.Usage{}
	}
	k := scope + "|" + key + "|" + period
	cur := u.usage[k]
	if cur == nil {
		cur = &bizcomplete.Usage{}
		u.usage[k] = cur
	}
	cur.Calls += calls
	cur.PromptTokens += prompt
	cur.CompletionTokens += completion
	return nil
}

func (u *usageRepo) Get(_ context.Context, scope, key, period string) (*bizcomplete.Usage, error) {
	u.mu.Lock()
	defer u.mu.Unlock()
	if cur := u.usage[scope+"|"+key+"|"+period]; cur != nil {
		cp := *cur
		return &cp, nil
	}
	return &bizcomplete.Usage{}, nil
}

type stubInvoker struct {
	mu    sync.Mutex
	calls []string
}

func (s *stubInvoker) Invoke(_ context.Context, spec bizassistant.ToolSpec, _ json.RawMessage, bearer string) (*bizassistant.InvokeResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls = append(s.calls, spec.Name+"@"+bearer)
	return &bizassistant.InvokeResult{StatusCode: 200, Body: json.RawMessage(`{"ok":true}`)}, nil
}

type actor struct{}

func (actor) DescribeActor(context.Context, string) (string, string, bool, error) {
	return "bot", "", false, nil
}

func (actor) EffectiveOperations(context.Context, string) ([]string, error) {
	return []string{"t.t.read", "t.t.write"}, nil
}

type harness struct {
	store   *memStore
	specs   *specSource
	usage   *usageRepo
	model   *testfake.ChatModel
	invoker *stubInvoker
	assist  *testfake.AssistantStore
	host    *runner.Host
}

func newHarness(t *testing.T) *harness {
	t.Helper()
	h := &harness{store: newMemStore(), usage: &usageRepo{}, model: testfake.NewChatModel(), invoker: &stubInvoker{}, assist: testfake.NewAssistantStore()}
	h.specs = &specSource{spec: aicontract.AgentRunSpecResponse{
		UserID: machineUser, Actor: aicontract.Actor{Username: "bot"}, Delegated: "tok", AgentID: agentID,
		Spec: aicontract.RunSpec{WritePolicy: aicontract.WritePolicyPropose, Instructions: "只查不改"}, Prompt: "巡检一下", TimeoutSeconds: 60,
	}}
	agent := bizassistant.NewAgentUsecase(bizassistant.AgentDeps{
		Convs: h.assist.Conversations(), Msgs: h.assist.Messages(), Calls: h.assist.ToolCalls(), Model: h.model, Invoker: h.invoker,
		Perms: actor{}, Actors: actor{}, Catalog: catalog,
		Cfg:    bizassistant.AgentConfig{Enabled: true, Timeout: time.Minute, MaxSteps: 5, MaxConcurrentRuns: 2},
		Logger: slog.New(slog.DiscardHandler),
	})
	host, err := runner.NewHost(&runner.Deps{Store: h.store, Specs: h.specs, Agent: agent, Usage: h.usage, Logger: slog.New(slog.DiscardHandler)})
	if err != nil {
		t.Fatal(err)
	}
	h.host = host
	return h
}

// 首轮：以机器账号与委托令牌执行，读工具直接跑，结论写回，会话绑定，用量计入 Agent 日预算；任务说明进系统提示。
func TestHost_FirstTurnSucceeds(t *testing.T) {
	t.Parallel()
	h := newHarness(t)
	h.model.Script(func(bizassistant.ChatRequest) (*bizassistant.Completion, error) {
		return &bizassistant.Completion{ToolCalls: []bizassistant.ToolCallRef{{ID: "c1", Name: "T_Read", Arguments: "{}"}}, PromptTokens: 10, CompletionTokens: 5}, nil
	}).Script(func(bizassistant.ChatRequest) (*bizassistant.Completion, error) {
		return &bizassistant.Completion{Content: "一切正常", FinishReason: "stop", PromptTokens: 20, CompletionTokens: 7}, nil
	})
	n, err := h.host.Run(context.Background())
	if err != nil || n != 1 {
		t.Fatalf("Run = %d, %v", n, err)
	}
	if h.store.status != "succeeded" || h.store.result != "一切正常" || h.store.conv == "" {
		t.Fatalf("store = %+v", h.store)
	}
	if h.store.usage.Steps != 2 || h.store.usage.PromptTokens != 30 || h.store.usage.CompletionTokens != 12 {
		t.Fatalf("usage = %+v", h.store.usage)
	}
	if len(h.invoker.calls) != 1 || !strings.HasSuffix(h.invoker.calls[0], "@Bearer tok") {
		t.Fatalf("invoker calls = %v", h.invoker.calls)
	}
	if sys := h.model.Requests()[0].System; !strings.Contains(sys, "只查不改") {
		t.Fatalf("instructions must be in the system prompt: %s", sys)
	}
	used, _ := h.usage.Get(context.Background(), runner.UsageScopeAgent, agentID, "d:"+time.Now().Format("2006-01-02"))
	if used.PromptTokens != 30 {
		t.Fatalf("budget usage = %+v", used)
	}
	conv := h.assist.Conversation(h.store.conv)
	if conv == nil || conv.UserID != machineUser {
		t.Fatalf("conversation must belong to the machine account: %+v", conv)
	}
}

// 写操作：挂起为 waiting（带挂起的工具）；裁决批准后续跑执行并成功；拒绝后不执行。
func TestHost_WriteWaitsForDecision(t *testing.T) {
	t.Parallel()
	h := newHarness(t)
	h.model.Script(func(bizassistant.ChatRequest) (*bizassistant.Completion, error) {
		return &bizassistant.Completion{ToolCalls: []bizassistant.ToolCallRef{{ID: "c1", Name: "T_Write", Arguments: `{"name":"x"}`}}}, nil
	})
	if _, err := h.host.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	if h.store.status != "waiting" || len(h.invoker.calls) != 0 {
		t.Fatalf("store = %+v, calls = %v", h.store, h.invoker.calls)
	}
	var pending struct {
		ID, Tool string
	}
	if err := json.Unmarshal(h.store.pending, &pending); err != nil || pending.Tool != "T_Write" || pending.ID == "" {
		t.Fatalf("pending = %s", h.store.pending)
	}
	// core 写入裁决并把运行放回队列。
	h.store.status, h.store.claims = "pending", 0
	h.specs.mu.Lock()
	h.specs.spec.ConversationID = h.store.conv
	h.specs.spec.Decision = &aicontract.AgentRunDecision{ToolCallID: pending.ID, Approved: true}
	h.specs.mu.Unlock()
	h.model.Reply("已处理")
	if _, err := h.host.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	if h.store.status != "succeeded" || len(h.invoker.calls) != 1 || h.store.result != "已处理" {
		t.Fatalf("after approval: store = %+v, calls = %v", h.store, h.invoker.calls)
	}
}

// 预算用尽：不执行、永久失败。
func TestHost_BudgetExhausted(t *testing.T) {
	t.Parallel()
	h := newHarness(t)
	h.specs.spec.DailyTokenBudget = 100
	_ = h.usage.Add(context.Background(), runner.UsageScopeAgent, agentID, "d:"+time.Now().Format("2006-01-02"), 1, 80, 30)
	if _, err := h.host.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	if h.store.status != "failed" || !strings.Contains(h.store.reason, "budget") || len(h.model.Requests()) != 0 {
		t.Fatalf("store = %+v, requests = %d", h.store, len(h.model.Requests()))
	}
}

// core 说运行已不在待处理（被取消）：不落账；Agent 停用（400）：永久失败；core 不可达（503）：重试。
func TestHost_SpecErrors(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		err    error
		status string
	}{
		{kerrors.Conflict("AGENT_RUN_STATE", "cancelled"), "pending"},
		{kerrors.BadRequest("AGENT_INVALID", "disabled"), "failed"},
		{kerrors.ServiceUnavailable("AI_PLANE_UNAVAILABLE", "down"), "pending"},
	} {
		h := newHarness(t)
		h.specs.err = tc.err
		if _, err := h.host.Run(context.Background()); err != nil {
			t.Fatal(err)
		}
		if h.store.status != tc.status {
			t.Fatalf("%v: status = %s, want %s", tc.err, h.store.status, tc.status)
		}
		if tc.status == "pending" && errors.Is(tc.err, kerrors.ServiceUnavailable("AI_PLANE_UNAVAILABLE", "down")) && h.store.reason == "" {
			t.Fatal("temporary failure must record a reason and retry")
		}
	}
}

// 助手未配置：不领取（运行留在队列）。
func TestHost_DisabledDoesNotClaim(t *testing.T) {
	t.Parallel()
	h := newHarness(t)
	agent := bizassistant.NewAgentUsecase(bizassistant.AgentDeps{Cfg: bizassistant.AgentConfig{}, Logger: slog.New(slog.DiscardHandler)})
	host, err := runner.NewHost(&runner.Deps{Store: h.store, Specs: h.specs, Agent: agent, Usage: h.usage, Logger: slog.New(slog.DiscardHandler)})
	if err != nil {
		t.Fatal(err)
	}
	if n, err := host.Run(context.Background()); err != nil || n != 0 || h.store.claims != 0 {
		t.Fatalf("disabled host must not claim: n=%d err=%v claims=%d", n, err, h.store.claims)
	}
}

// 会话忙（上一实例的会话租约未过期 / 并发名额满）是暂时的：运行推后再领、不消耗尝试次数、不算失败。
func TestHost_BusyConversationIsDeferred(t *testing.T) {
	t.Parallel()
	h := newHarness(t)
	// 先用机器账号把会话租约占住（模拟崩溃实例遗留的租约）。
	conv := &bizassistant.Conversation{ID: "018f3e1a-7b1c-7cc1-9d2a-00000000dddd", UserID: machineUser, Title: "t", CreateTime: time.Now(), UpdateTime: time.Now()}
	if err := h.assist.Conversations().Create(context.Background(), conv); err != nil {
		t.Fatal(err)
	}
	if ok, _ := h.assist.Conversations().AcquireLease(context.Background(), conv.ID, machineUser, "other-instance", time.Minute); !ok {
		t.Fatal("precondition: lease must be held")
	}
	h.store.conv = conv.ID
	h.specs.spec.ConversationID = conv.ID
	if _, err := h.host.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	if h.store.status != "pending" || h.store.deferred != 1 || h.store.reason != "" || len(h.model.Requests()) != 0 {
		t.Fatalf("busy run must be deferred, store = %+v", h.store)
	}
}

// 裁决已经应用过（批准后的某一步暂时性失败进了重试，记录里还带着旧裁决）：按中断续跑，不是永久失败。
func TestHost_StaleDecisionResumes(t *testing.T) {
	t.Parallel()
	h := newHarness(t)
	conv := &bizassistant.Conversation{ID: "018f3e1a-7b1c-7cc1-9d2a-00000000eeee", UserID: machineUser, Title: "t", CreateTime: time.Now(), UpdateTime: time.Now()}
	if err := h.assist.Conversations().Create(context.Background(), conv); err != nil {
		t.Fatal(err)
	}
	h.store.conv = conv.ID
	h.specs.spec.ConversationID = conv.ID
	h.specs.spec.Decision = &aicontract.AgentRunDecision{ToolCallID: "018f3e1a-7b1c-7cc1-9d2a-00000000ffff", Approved: true}
	h.model.Reply("接着做完了")
	if _, err := h.host.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	if h.store.status != "succeeded" || h.store.result != "接着做完了" {
		t.Fatalf("stale decision must resume the run, store = %+v", h.store)
	}
	if reqs := h.model.Requests(); len(reqs) != 1 || !strings.Contains(reqs[0].Messages[len(reqs[0].Messages)-1].Content, "被中断") {
		t.Fatalf("resume prompt expected, requests = %d", len(reqs))
	}
}

// 规格的时限长于数据面配置时以规格为准：会话租约按「min(时限, 租约窗口 2 分钟) + 余量」签发（配置缺省 1 分钟会签 75 秒，
// 规格 10 分钟签 135 秒），既不被配置截短，也不会让崩溃后的接手等上整个时限。
func TestHost_SpecTimeoutOverridesConfig(t *testing.T) {
	t.Parallel()
	h := newHarness(t)
	h.specs.spec.TimeoutSeconds = 600
	var leaseUntil time.Time
	h.model.Script(func(bizassistant.ChatRequest) (*bizassistant.Completion, error) {
		leaseUntil = h.assist.LeaseUntil(h.store.conv)
		return &bizassistant.Completion{Content: "ok"}, nil
	})
	start := time.Now()
	if _, err := h.host.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	if h.store.status != "succeeded" || leaseUntil.Before(start.Add(100*time.Second)) || leaseUntil.After(start.Add(3*time.Minute)) {
		t.Fatalf("lease must be a short renewable window, not the config timeout: until=%v (start %v) status=%s", leaseUntil, start, h.store.status)
	}
}

// 失败的轮次也记用量：模型出错前已经跑了几步，预算要算上。
func TestHost_FailedRunRecordsUsage(t *testing.T) {
	t.Parallel()
	h := newHarness(t)
	h.model.Script(func(bizassistant.ChatRequest) (*bizassistant.Completion, error) {
		return &bizassistant.Completion{ToolCalls: []bizassistant.ToolCallRef{{ID: "c1", Name: "T_Read", Arguments: `{}`}}, PromptTokens: 70, CompletionTokens: 7}, nil
	}).Script(func(bizassistant.ChatRequest) (*bizassistant.Completion, error) {
		return nil, bizassistant.ErrLLMRejected
	})
	if _, err := h.host.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	used, _ := h.usage.Get(context.Background(), runner.UsageScopeAgent, agentID, "d:"+time.Now().Format("2006-01-02"))
	if used.PromptTokens != 70 || used.CompletionTokens != 7 || used.Calls != 1 {
		t.Fatalf("usage after failure = %+v", used)
	}
}
