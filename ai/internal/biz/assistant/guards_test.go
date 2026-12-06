package biz_test

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	biz "github.com/lanyulei/reborn/backend/ai/internal/biz/assistant"
	"github.com/lanyulei/reborn/backend/kit/aicontract"
)

const guardAgent = "018f3e1a-7b1c-7cc1-9d2a-0000000000a1"

var guardCatalog = biz.ToolCatalog{
	{
		Name: "T_Read", Module: "system", Operation: "/t.v1.T/Read", Code: strings.Repeat("a", 32), HTTPMethod: http.MethodGet, PathTemplate: "/read",
		InputSchema: json.RawMessage(`{"type":"object","additionalProperties":false,"required":["id"],"properties":{"id":{"type":"string"},"pageSize":{"type":"integer"}}}`),
	},
	{
		Name: "MonitorAlertService_AckAlert", Module: "monitor", Operation: "/monitor.v1.MonitorAlertService/AckAlert", Code: strings.Repeat("c", 32), Write: true,
		HTTPMethod: http.MethodPost, PathTemplate: "/ack", BodyAll: true, InputSchema: json.RawMessage(`{"type":"object","properties":{"id":{"type":"string"}}}`),
	},
	{
		Name: "MonitorAlertService_CloseAlert", Module: "monitor", Operation: "/monitor.v1.MonitorAlertService/CloseAlert", Code: strings.Repeat("d", 32), Write: true,
		HTTPMethod: http.MethodPost, PathTemplate: "/close", BodyAll: true, InputSchema: json.RawMessage(`{"type":"object","properties":{"id":{"type":"string"}}}`),
	},
}

func guardHarness() *runHarness {
	h := newRunHarness()
	h.cfg.MaxSteps = 12
	h.cfg.StrongSteps = 8
	h.useCatalog(guardCatalog)
	return h
}

func autonomousSpec(auto ...string) *biz.RunSpec {
	return &biz.RunSpec{WritePolicy: aicontract.WritePolicyPropose, AgentID: guardAgent, AutoApprove: auto}
}

// 参数前置校验：缺必填 / 未知参数的调用不打到接口，问题原样回给模型；修正后的调用照常执行。
func TestGuard_InvalidArgumentsNeverReachTheTool(t *testing.T) {
	t.Parallel()
	h := guardHarness()
	h.model.Call("c1", "T_Read", map[string]any{}).
		Call("c2", "T_Read", map[string]any{"id": "x", "keyword": "y"}).
		Call("c3", "T_Read", map[string]any{"id": "x", "page_size": 20}).
		Reply("ok")
	if err := h.run(context.Background(), biz.RunInput{Content: "查"}); err != nil {
		t.Fatal(err)
	}
	if len(h.invoker.calls) != 1 {
		t.Fatalf("only the valid call may reach the tool, got %v", h.invoker.calls)
	}
	reqs := h.model.Requests()
	var seen []string
	for _, m := range reqs[len(reqs)-1].Messages {
		if m.Role == biz.RoleTool {
			seen = append(seen, m.Content)
		}
	}
	if len(seen) != 3 || !strings.Contains(seen[0], "缺少必填参数 id") || !strings.Contains(seen[1], "未知参数 keyword") || strings.Contains(seen[2], "error") {
		t.Fatalf("tool messages = %v", seen)
	}
	calls := h.store.AllToolCalls()
	if len(calls) != 3 || calls[0].Status != biz.ToolStatusFailed || calls[2].Status != biz.ToolStatusSucceeded {
		t.Fatalf("audit must record every attempt: %+v", calls)
	}
}

// 重复调用：同名同参的读调用成功两次后不再执行（记为 rejected，不计入连续失败）；换了参数照常执行。
func TestGuard_RepeatedReadIsBlocked(t *testing.T) {
	t.Parallel()
	h := guardHarness()
	same := map[string]any{"id": "x"}
	h.model.Call("c1", "T_Read", same).Call("c2", "T_Read", same).Call("c3", "T_Read", same).Call("c4", "T_Read", same).
		Call("c5", "T_Read", map[string]any{"id": "y"}).Reply("ok")
	if err := h.run(context.Background(), biz.RunInput{Content: "查"}); err != nil {
		t.Fatal(err)
	}
	if len(h.invoker.calls) != 3 {
		t.Fatalf("expected 2 identical + 1 different executions, got %d", len(h.invoker.calls))
	}
	calls := h.store.AllToolCalls()
	if calls[2].Status != biz.ToolStatusRejected || !strings.Contains(calls[2].Error, "完全相同的参数") || calls[3].Status != biz.ToolStatusRejected {
		t.Fatalf("third / fourth identical calls must be rejected: %+v %+v", calls[2], calls[3])
	}
	// 被拦的重复调用不是工具故障：工具没有被隐藏，后面换参数的调用成功了。
	if calls[4].Status != biz.ToolStatusSucceeded {
		t.Fatalf("a different call must still run: %+v", calls[4])
	}
}

// 写操作执行之后重复计数清零：数据可能变了，重新查询是合理的。
func TestGuard_RepeatCounterResetsAfterWrite(t *testing.T) {
	t.Parallel()
	h := guardHarness()
	same := map[string]any{"id": "x"}
	h.model.Call("c1", "T_Read", same).Call("c2", "T_Read", same).Call("w1", "MonitorAlertService_AckAlert", same).
		Call("c3", "T_Read", same).Reply("ok")
	if err := h.run(context.Background(), biz.RunInput{Content: "查", Spec: autonomousSpec("MonitorAlertService_AckAlert")}); err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(h.invoker.calls, ","); got != "T_Read,T_Read,MonitorAlertService_AckAlert,T_Read" {
		t.Fatalf("calls = %s", got)
	}
}

// 自动放行：自主运行里登记在清单内、契约认定可放行的写操作直接执行并留痕；其余写操作照常挂起。
func TestGuard_AutoApproveOnlyListedLowRiskWrites(t *testing.T) {
	t.Parallel()
	h := guardHarness()
	h.model.Call("w1", "MonitorAlertService_AckAlert", map[string]any{"id": "a1"}).Call("w2", "MonitorAlertService_CloseAlert", map[string]any{"id": "a1"})
	// CloseAlert 即使被写进清单也不放行：契约不认。
	in := biz.RunInput{Content: "处理告警", Spec: autonomousSpec("MonitorAlertService_AckAlert", "MonitorAlertService_CloseAlert")}
	if err := h.run(context.Background(), in); err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(h.invoker.calls, ","); got != "MonitorAlertService_AckAlert" {
		t.Fatalf("only the auto-approvable write may run, got %s", got)
	}
	calls := h.store.AllToolCalls()
	if !calls[0].AutoApproved || calls[0].Status != biz.ToolStatusSucceeded {
		t.Fatalf("ack must be auto-approved and executed: %+v", calls[0])
	}
	if calls[1].AutoApproved || calls[1].Status != biz.ToolStatusPending {
		t.Fatalf("close must wait for a human: %+v", calls[1])
	}
	done := h.find(biz.EventDone).Payload.(biz.DonePayload)
	if done.Status != biz.DoneAwaitingConfirmation {
		t.Fatalf("done = %+v", done)
	}
}

// 自动放行的边界：交互式对话、清单里没有、读过外部数据的运行，写操作都仍然等人。
func TestGuard_AutoApproveBoundaries(t *testing.T) {
	t.Parallel()
	ack := map[string]any{"id": "a1"}
	cases := map[string]biz.RunInput{
		"interactive": {Content: "认领", Spec: &biz.RunSpec{AutoApprove: []string{"MonitorAlertService_AckAlert"}}},
		"not listed":  {Content: "认领", Spec: autonomousSpec()},
		"confirm policy with agent": {Content: "认领", Spec: &biz.RunSpec{
			WritePolicy: aicontract.WritePolicyConfirm, AgentID: guardAgent, AutoApprove: []string{"MonitorAlertService_AckAlert"},
		}},
	}
	for name, in := range cases {
		h := guardHarness()
		h.model.Call("w1", "MonitorAlertService_AckAlert", ack)
		if err := h.run(context.Background(), in); err != nil {
			t.Fatal(err)
		}
		if len(h.invoker.calls) != 0 || h.find(biz.EventToolConfirmRequired) == nil {
			t.Fatalf("%s: the write must wait for confirmation, calls=%v", name, h.invoker.calls)
		}
	}
	// 读过外部数据：会话已污染，清单内的写操作也交给人。
	h := guardHarness()
	h.model.Call("w1", "MonitorAlertService_AckAlert", ack)
	conv := seedTaintedConversation(t, h)
	in := biz.RunInput{ConversationID: conv, Content: "认领", Spec: autonomousSpec("MonitorAlertService_AckAlert")}
	if err := h.run(context.Background(), in); err != nil {
		t.Fatal(err)
	}
	if len(h.invoker.calls) != 0 || h.find(biz.EventToolConfirmRequired) == nil {
		t.Fatalf("tainted run must not auto-approve, calls=%v", h.invoker.calls)
	}
}

// 自动放行有次数上限：超过的照常挂起。
func TestGuard_AutoApproveIsCappedPerRun(t *testing.T) {
	t.Parallel()
	h := guardHarness()
	h.cfg.MaxSteps = aicontract.AutoApproveMaxPerRun + 3
	h.rebuild(h.model)
	for i := range aicontract.AutoApproveMaxPerRun + 1 {
		h.model.Call("w"+string(rune('a'+i)), "MonitorAlertService_AckAlert", map[string]any{"id": "a" + string(rune('a'+i))})
	}
	if err := h.run(context.Background(), biz.RunInput{Content: "认领全部", Spec: autonomousSpec("MonitorAlertService_AckAlert")}); err != nil {
		t.Fatal(err)
	}
	if len(h.invoker.calls) != aicontract.AutoApproveMaxPerRun || h.find(biz.EventToolConfirmRequired) == nil {
		t.Fatalf("expected %d auto-approved writes then a pending one, got %d", aicontract.AutoApproveMaxPerRun, len(h.invoker.calls))
	}
}

// 升级强档：工具接连失败两次之后，接下来三步走强档，然后回落；回落后再出现迹象就锁定到本轮结束。
func TestGuard_EscalatesAfterConsecutiveFailures(t *testing.T) {
	t.Parallel()
	h := guardHarness()
	fail := &biz.InvokeResult{StatusCode: 500, Reason: "X", Message: "boom"}
	ok := &biz.InvokeResult{StatusCode: 200, Body: json.RawMessage(`{}`)}
	results := []*biz.InvokeResult{fail, fail, ok, ok, ok, fail, fail, ok, ok}
	h.invoker.before = func() {
		h.invoker.result = results[0]
		results = results[1:]
	}
	for i := range 9 {
		h.model.Call("c"+string(rune('a'+i)), "T_Read", map[string]any{"id": string(rune('a' + i))})
	}
	h.model.Reply("完成")
	if err := h.run(context.Background(), biz.RunInput{Content: "查"}); err != nil {
		t.Fatal(err)
	}
	var tiers []string
	for _, req := range h.model.Requests() {
		tiers = append(tiers, req.Tier)
	}
	// 步 0、1 缺省（两次失败）→ 步 2、3、4 强档（窗口）→ 步 5、6 回落（又失败两次）→ 步 7 起锁定强档。
	want := []string{"", "", biz.TierStrong, biz.TierStrong, biz.TierStrong, "", "", biz.TierStrong, biz.TierStrong, biz.TierStrong}
	if strings.Join(tiers, ",") != strings.Join(want, ",") {
		t.Fatalf("tiers = %q, want %q", tiers, want)
	}
}

// 升级有预算：强档步数用完即回落，锁定也不例外；预算为负的运行（运行规格）不升级。
func TestGuard_EscalationBudget(t *testing.T) {
	t.Parallel()
	run := func(cfgBudget, specBudget int) []string {
		h := guardHarness()
		h.cfg.StrongSteps = cfgBudget
		h.rebuild(h.model)
		h.invoker.result = &biz.InvokeResult{StatusCode: 500, Reason: "X", Message: "boom"}
		for i := range 8 {
			// 每步换一个工具参数，避免同一工具连续失败被隐藏后模型脚本对不上。
			h.model.Call("c"+string(rune('a'+i)), "T_Read", map[string]any{"id": string(rune('a' + i))})
		}
		h.model.Reply("做不到")
		in := biz.RunInput{Content: "查"}
		if specBudget != 0 {
			in.Spec = &biz.RunSpec{StrongSteps: specBudget}
		}
		if err := h.run(context.Background(), in); err != nil {
			t.Fatal(err)
		}
		var tiers []string
		for _, req := range h.model.Requests() {
			tiers = append(tiers, req.Tier)
		}
		return tiers
	}
	count := func(tiers []string) int {
		n := 0
		for _, tier := range tiers {
			if tier == biz.TierStrong {
				n++
			}
		}
		return n
	}
	if got := count(run(4, 0)); got != 4 {
		t.Fatalf("budget 4 must cap strong steps at 4, got %d", got)
	}
	if got := count(run(8, 2)); got != 2 {
		t.Fatalf("the run spec budget overrides the config, got %d", got)
	}
	if got := count(run(8, -1)); got != 0 {
		t.Fatalf("a negative budget disables escalation, got %d", got)
	}
	if got := count(run(0, 0)); got != 0 {
		t.Fatalf("no budget = no escalation, got %d", got)
	}
}

// 升级强档：步数用过七成之后升级。
func TestGuard_EscalatesWhenStepsRunLow(t *testing.T) {
	t.Parallel()
	h := guardHarness()
	h.cfg.MaxSteps = 10
	h.rebuild(h.model)
	for i := range 8 {
		h.model.Call("c"+string(rune('a'+i)), "T_Read", map[string]any{"id": string(rune('a' + i))})
	}
	h.model.Reply("ok")
	if err := h.run(context.Background(), biz.RunInput{Content: "查"}); err != nil {
		t.Fatal(err)
	}
	reqs := h.model.Requests()
	if reqs[6].Tier != "" || reqs[7].Tier != biz.TierStrong || reqs[8].Tier != biz.TierStrong {
		t.Fatalf("tiers = %q %q %q", reqs[6].Tier, reqs[7].Tier, reqs[8].Tier)
	}
}

func verifyHarness() *runHarness {
	h := guardHarness()
	h.cfg.Verify = true
	h.invoker.result = &biz.InvokeResult{StatusCode: 200, Body: json.RawMessage(`{"name":"web-01","disk":"91%"}`)}
	h.rebuild(h.model)
	return h
}

// 结论核验：自主运行的结论对照工具数据核对；全部有出处记 verified，核验走快速档且看得到工具数据与结论。
func TestVerify_SupportedConclusionIsVerified(t *testing.T) {
	t.Parallel()
	h := verifyHarness()
	h.model.Call("c1", "T_Read", map[string]any{"id": "web-01"}).Reply("web-01 磁盘 91%").Reply(`{"unsupported":[]}`)
	if err := h.run(context.Background(), biz.RunInput{Content: "巡检", Spec: autonomousSpec()}); err != nil {
		t.Fatal(err)
	}
	done := h.find(biz.EventDone).Payload.(biz.DonePayload)
	if done.Verification == nil || done.Verification.Status != biz.VerifyVerified || done.Steps != 2 {
		t.Fatalf("done = %+v", done)
	}
	reqs := h.model.Requests()
	last := reqs[len(reqs)-1]
	if last.Tier != biz.TierFast || len(last.Tools) != 0 || !strings.Contains(last.Messages[0].Content, `"disk":"91%"`) || !strings.Contains(last.Messages[0].Content, "web-01 磁盘 91%") {
		t.Fatalf("verification request = tier %q, %q", last.Tier, last.Messages[0].Content)
	}
}

// 结论核验：有找不到出处的陈述 → 回灌一次让模型改（并升级强档）；改完通过记 verified，仍不通过记 unverified 并带上问题。
func TestVerify_UnsupportedClaimsAreSentBackOnce(t *testing.T) {
	t.Parallel()
	h := verifyHarness()
	h.model.Call("c1", "T_Read", map[string]any{"id": "web-01"}).Reply("web-01 磁盘 91%，原因是日志未轮转").
		Reply(`{"unsupported":["原因是日志未轮转"]}`).Reply("web-01 磁盘 91%（原因未知）").Reply(`{"unsupported":[]}`)
	if err := h.run(context.Background(), biz.RunInput{Content: "巡检", Spec: autonomousSpec()}); err != nil {
		t.Fatal(err)
	}
	done := h.find(biz.EventDone).Payload.(biz.DonePayload)
	if done.Verification == nil || done.Verification.Status != biz.VerifyVerified {
		t.Fatalf("done = %+v", done)
	}
	reqs := h.model.Requests()
	retry := reqs[3]
	lastMsg := retry.Messages[len(retry.Messages)-1]
	if retry.Tier != biz.TierStrong || lastMsg.Role != biz.RoleUser || !strings.Contains(lastMsg.Content, "原因是日志未轮转") {
		t.Fatalf("retry request = tier %q, last message %q", retry.Tier, lastMsg.Content)
	}

	h = verifyHarness()
	h.model.Call("c1", "T_Read", map[string]any{"id": "web-01"}).Reply("a").Reply(`{"unsupported":["x"]}`).Reply("b").Reply("```json\n{\"unsupported\":[\"y\",\" \"]}\n```")
	if err := h.run(context.Background(), biz.RunInput{Content: "巡检", Spec: autonomousSpec()}); err != nil {
		t.Fatal(err)
	}
	done = h.find(biz.EventDone).Payload.(biz.DonePayload)
	if done.Verification == nil || done.Verification.Status != biz.VerifyUnverified || len(done.Verification.Issues) != 1 || done.Verification.Issues[0] != "y" {
		t.Fatalf("done = %+v", done.Verification)
	}
}

// 结论核验的适用范围：核验本身没做成记 skipped 不阻断；交互式对话、没有工具数据的运行、关了开关都不核验。
func TestVerify_ScopeAndFailureModes(t *testing.T) {
	t.Parallel()
	h := verifyHarness()
	h.model.Call("c1", "T_Read", map[string]any{"id": "web-01"}).Reply("结论").Reply("我觉得没问题")
	if err := h.run(context.Background(), biz.RunInput{Content: "巡检", Spec: autonomousSpec()}); err != nil {
		t.Fatal(err)
	}
	if v := h.find(biz.EventDone).Payload.(biz.DonePayload).Verification; v == nil || v.Status != biz.VerifySkipped {
		t.Fatalf("non-JSON verifier output must be skipped: %+v", v)
	}

	h = verifyHarness() // 交互式
	h.model.Call("c1", "T_Read", map[string]any{"id": "web-01"}).Reply("结论")
	if err := h.run(context.Background(), biz.RunInput{Content: "查"}); err != nil {
		t.Fatal(err)
	}
	if v := h.find(biz.EventDone).Payload.(biz.DonePayload).Verification; v != nil || len(h.model.Requests()) != 2 {
		t.Fatalf("interactive runs are not verified: %+v", v)
	}

	h = verifyHarness() // 没有工具数据
	h.model.Reply("无事发生")
	if err := h.run(context.Background(), biz.RunInput{Content: "巡检", Spec: autonomousSpec()}); err != nil {
		t.Fatal(err)
	}
	if v := h.find(biz.EventDone).Payload.(biz.DonePayload).Verification; v != nil || len(h.model.Requests()) != 1 {
		t.Fatalf("nothing to verify against: %+v", v)
	}

	h = verifyHarness() // 关了开关
	h.cfg.Verify = false
	h.rebuild(h.model)
	h.model.Call("c1", "T_Read", map[string]any{"id": "web-01"}).Reply("结论")
	if err := h.run(context.Background(), biz.RunInput{Content: "巡检", Spec: autonomousSpec()}); err != nil {
		t.Fatal(err)
	}
	if v := h.find(biz.EventDone).Payload.(biz.DonePayload).Verification; v != nil {
		t.Fatalf("disabled: %+v", v)
	}
}

// seedTaintedConversation 建一个已标记「读过外部数据」的会话，返回其 ID。
func seedTaintedConversation(t *testing.T, h *runHarness) string {
	t.Helper()
	const id = "018f3e1a-7b1c-7cc1-9d2a-0000000000c9"
	ctx := context.Background()
	if err := h.store.Conversations().Create(ctx, &biz.Conversation{ID: id, UserID: runUser, Title: "t"}); err != nil {
		t.Fatal(err)
	}
	if err := h.store.Conversations().MarkTainted(ctx, id); err != nil {
		t.Fatal(err)
	}
	return id
}

// 系统提示带本轮开始的时刻（含星期与时区偏移），一轮之内各步保持不变。
func TestRun_SystemPromptCarriesCurrentTime(t *testing.T) {
	t.Parallel()
	h := guardHarness()
	h.model.Call("c1", "T_Read", map[string]any{"id": "1"}).Reply("ok")
	if err := h.run(context.Background(), biz.RunInput{Content: "今晚有什么安排"}); err != nil {
		t.Fatal(err)
	}
	reqs := h.model.Requests()
	today := time.Now().Format("2006-01-02")
	if !strings.Contains(reqs[0].System, "当前时间："+today) || !strings.Contains(reqs[0].System, "UTC") || !strings.Contains(reqs[0].System, "周") {
		t.Fatalf("system prompt must carry the current time: %q", reqs[0].System[len(reqs[0].System)-120:])
	}
	if reqs[0].System != reqs[1].System {
		t.Fatal("the time line must stay constant within a run")
	}
}

// 空回答：模型既没调工具也没给内容时提醒一次；再空就照常结束（不无限提醒）。
func TestRun_EmptyAnswerIsNudgedOnce(t *testing.T) {
	t.Parallel()
	h := guardHarness()
	h.model.Call("c1", "T_Read", map[string]any{"id": "1"}).Reply("").Reply("查到了")
	if err := h.run(context.Background(), biz.RunInput{Content: "查"}); err != nil {
		t.Fatal(err)
	}
	reqs := h.model.Requests()
	last := reqs[len(reqs)-1].Messages
	if len(reqs) != 3 || last[len(last)-1].Role != biz.RoleUser || !strings.Contains(last[len(last)-1].Content, "没有给出任何回答内容") {
		t.Fatalf("an empty answer must be nudged once: %d requests", len(reqs))
	}
	h = guardHarness()
	h.model.Reply("").Reply("")
	if err := h.run(context.Background(), biz.RunInput{Content: "查"}); err != nil {
		t.Fatal(err)
	}
	if done := h.find(biz.EventDone).Payload.(biz.DonePayload); done.Status != biz.DoneCompleted || len(h.model.Requests()) != 2 {
		t.Fatalf("a second empty answer ends the turn: %+v after %d requests", done, len(h.model.Requests()))
	}
}
