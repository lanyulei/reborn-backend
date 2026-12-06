package biz_test

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	biz "github.com/lanyulei/reborn/backend/ai/internal/biz/assistant"
	"github.com/lanyulei/reborn/backend/kit/aicontract"
)

// 计划清单：模型用 update_plan 列计划 → 推送 plan 事件、持久化到会话、之后每次请求的系统提示末尾都带清单；下一轮从会话恢复。
func TestPlan_PersistsAndRendersInSystemPrompt(t *testing.T) {
	t.Parallel()
	h := newRunHarness()
	h.model.Call("p1", biz.UpdatePlanName, map[string]any{"steps": []map[string]string{{"title": "查资源", "status": "doing"}, {"title": "汇总", "status": "todo"}}}).
		Reply("开始")
	if err := h.run(context.Background(), biz.RunInput{Content: "做个巡检"}); err != nil {
		t.Fatal(err)
	}
	plan := h.find(biz.EventPlan)
	if plan == nil || len(plan.Payload.(biz.PlanPayload).Steps) != 2 {
		t.Fatalf("plan event = %+v", plan)
	}
	convID := h.conversationID(t)
	if conv := h.store.Conversation(convID); len(conv.Plan) == 0 || !strings.Contains(string(conv.Plan), "查资源") {
		t.Fatalf("plan must persist on the conversation: %s", conv.Plan)
	}
	reqs := h.model.Requests()
	if !strings.Contains(reqs[1].System, "当前计划清单") || !strings.Contains(reqs[1].System, "[>] 1. 查资源") {
		t.Fatalf("system prompt must carry the plan: %s", reqs[1].System)
	}
	// 下一轮：清单从会话恢复，首个请求就带着。
	h.model.Reply("继续")
	if err := h.run(context.Background(), biz.RunInput{ConversationID: convID, Content: "继续"}); err != nil {
		t.Fatal(err)
	}
	reqs = h.model.Requests()
	if !strings.Contains(reqs[len(reqs)-1].System, "[ ] 2. 汇总") {
		t.Fatalf("plan must be restored on the next turn: %s", reqs[len(reqs)-1].System)
	}
}

// 大结果外置：超长工具输出只回灌预览与 tool_call_id，完整内容存审计记录；模型用 read_result 分页读取。
func TestReadResult_PagesThroughExternalizedOutput(t *testing.T) {
	t.Parallel()
	h := newRunHarness()
	big := `{"items":"` + strings.Repeat("x", 40<<10) + `"}`
	h.invoker.result = &biz.InvokeResult{StatusCode: 200, Body: json.RawMessage(big)}
	h.model.Call("c1", "T_Read", map[string]any{})
	h.model.Script(func(req biz.ChatRequest) (*biz.Completion, error) {
		// 从预览里取 tool_call_id，再读一段。
		var preview struct {
			ToolCallID string `json:"tool_call_id"`
			Truncated  bool   `json:"truncated"`
			TotalBytes int    `json:"total_bytes"`
		}
		last := req.Messages[len(req.Messages)-1]
		if err := json.Unmarshal([]byte(last.Content), &preview); err != nil || !preview.Truncated || preview.ToolCallID == "" || preview.TotalBytes <= 32<<10 {
			t.Errorf("expected externalized preview, got %.200s", last.Content)
		}
		args, _ := json.Marshal(map[string]any{"tool_call_id": preview.ToolCallID, "offset": 10, "limit": 100})
		return &biz.Completion{ToolCalls: []biz.ToolCallRef{{ID: "c2", Name: biz.ReadResultName, Arguments: string(args)}}}, nil
	}).Reply("读完了")
	if err := h.run(context.Background(), biz.RunInput{Content: "查一下"}); err != nil {
		t.Fatal(err)
	}
	var page struct {
		Data       string `json:"data"`
		NextOffset int    `json:"next_offset"`
		EOF        bool   `json:"eof"`
	}
	if err := json.Unmarshal([]byte(h.lastToolMessage(t).Content), &page); err != nil || len(page.Data) != 100 || page.NextOffset != 110 || page.EOF {
		t.Fatalf("read_result page = %s (%v)", h.lastToolMessage(t).Content, err)
	}
}

// 错误恢复：同一工具连续失败 3 次后本轮隐藏；再按名调用按失败回灌，不再执行。
func TestRecovery_HidesToolAfterRepeatedFailures(t *testing.T) {
	t.Parallel()
	h := newRunHarness()
	h.invoker.result = &biz.InvokeResult{StatusCode: 500, Reason: "INTERNAL", Message: "boom"}
	for i := 1; i <= 4; i++ {
		h.model.Call("c"+string(rune('0'+i)), "T_Read", map[string]any{})
	}
	h.model.Reply("放弃")
	h.cfg.MaxSteps = 10
	h.rebuild(h.model)
	if err := h.run(context.Background(), biz.RunInput{Content: "查"}); err != nil {
		t.Fatal(err)
	}
	if len(h.invoker.calls) != 3 {
		t.Fatalf("tool must stop being executed after 3 failures, calls = %d", len(h.invoker.calls))
	}
	reqs := h.model.Requests()
	for _, tl := range reqs[len(reqs)-1].Tools {
		if tl.Name == "T_Read" {
			t.Fatal("hidden tool must not be offered any more")
		}
	}
	if !strings.Contains(h.lastToolMessage(t).Content, "不再提供") {
		t.Fatalf("model must be told the tool is hidden: %s", h.lastToolMessage(t).Content)
	}
}

// 执行说明：写操作挂起前用快速档模型生成一句说明，随 tool_confirm_required 事件与审计记录带出。
func TestIntent_SummarizedBeforeConfirmation(t *testing.T) {
	t.Parallel()
	h := newRunHarness()
	h.cfg.IntentSummary = true
	h.rebuild(h.model)
	h.model.Call("c1", "T_Write", map[string]any{"name": "x"})
	h.model.Script(func(req biz.ChatRequest) (*biz.Completion, error) {
		if req.Tier != biz.TierFast || len(req.Tools) != 0 {
			t.Errorf("intent summary must use the fast tier without tools: tier=%q tools=%d", req.Tier, len(req.Tools))
		}
		return &biz.Completion{Content: "将新建名为 x 的对象，依据是用户的要求"}, nil
	})
	if err := h.run(context.Background(), biz.RunInput{Content: "新建 x"}); err != nil {
		t.Fatal(err)
	}
	confirm := h.find(biz.EventToolConfirmRequired)
	if confirm == nil || confirm.Payload.(biz.ToolCallPayload).Intent != "将新建名为 x 的对象，依据是用户的要求" {
		t.Fatalf("confirm payload = %+v", confirm)
	}
}

// 结构化结论：自主运行加载了带 output_schema 的技能后，回答不符合 schema 先重试一次，符合后随 done 带出。
func TestStructured_OutputValidatedAgainstSkillSchema(t *testing.T) {
	t.Parallel()
	h := newRunHarness()
	h.skills.Put(biz.Skill{
		SkillSummary: biz.SkillSummary{Name: "patrol", Title: "巡检", Description: "日常巡检"},
		Body:         "按步骤巡检", Version: 1,
		OutputSchema: json.RawMessage(`{"type":"object","properties":{"findings":{"type":"array"},"severity":{"type":"string","enum":["ok","warn","error"]}},"required":["findings","severity"]}`),
	})
	h.model.Call("s1", biz.LoadSkillName, map[string]any{"name": "patrol"}).
		Reply("一切正常").
		Reply(`{"findings":[],"severity":"ok"}`)
	spec := &biz.RunSpec{WritePolicy: aicontract.WritePolicyPropose, AgentID: "018f3e1a-0000-7000-8000-00000000a001"}
	if err := h.run(context.Background(), biz.RunInput{Content: "巡检", Spec: spec}); err != nil {
		t.Fatal(err)
	}
	done := h.find(biz.EventDone).Payload.(biz.DonePayload)
	if done.Status != biz.DoneCompleted || !strings.Contains(string(done.Structured), `"severity":"ok"`) {
		t.Fatalf("done = %+v", done)
	}
	reqs := h.model.Requests()
	if !strings.Contains(reqs[2].Messages[len(reqs[2].Messages)-1].Content, "不符合要求的 JSON Schema") {
		t.Fatalf("model must be asked to fix the output: %s", reqs[2].Messages[len(reqs[2].Messages)-1].Content)
	}
	if !strings.Contains(reqs[1].System, "<output_schema>") {
		t.Fatal("system prompt must carry the schema after the skill is loaded")
	}
	// 交互式对话加载同一技能不校验（schema 只约束自主运行）。
	h2 := newRunHarness()
	h2.skills.Put(biz.Skill{SkillSummary: biz.SkillSummary{Name: "patrol", Title: "巡检", Description: "日常巡检"}, Body: "b", Version: 1, OutputSchema: json.RawMessage(`{"type":"object"}`)})
	h2.model.Call("s1", biz.LoadSkillName, map[string]any{"name": "patrol"}).Reply("随便说说")
	if err := h2.run(context.Background(), biz.RunInput{Content: "巡检"}); err != nil {
		t.Fatal(err)
	}
	if done := h2.find(biz.EventDone).Payload.(biz.DonePayload); done.Status != biz.DoneCompleted || len(done.Structured) != 0 {
		t.Fatalf("interactive run must not enforce schema: %+v", done)
	}
}

// 轮次度量：每轮结束记一行（种类、步数、工具计数、写操作裁决）；反馈只能评本人会话的轮次。
func TestTurn_RecordedAndFeedback(t *testing.T) {
	t.Parallel()
	h := newRunHarness()
	h.model.Call("c1", "T_Read", map[string]any{}).Call("c2", "T_Write", map[string]any{"name": "x"})
	if err := h.run(context.Background(), biz.RunInput{Content: "查并改"}); err != nil {
		t.Fatal(err)
	}
	turn := h.turns.Last()
	if turn == nil || turn.Kind != biz.TurnKindChat || turn.Steps != 2 || turn.ToolCalls != 1 || turn.Status != biz.DoneAwaitingConfirmation {
		t.Fatalf("turn = %+v", turn)
	}
	done := h.find(biz.EventDone).Payload.(biz.DonePayload)
	if done.TurnID != turn.ID {
		t.Fatalf("done.turnId = %q, turn = %q", done.TurnID, turn.ID)
	}
	callID := h.find(biz.EventToolConfirmRequired).Payload.(biz.ToolCallPayload).ID
	h.model.Reply("改好了")
	if err := h.run(context.Background(), biz.RunInput{ConversationID: h.conversationID(t), Confirm: &biz.Confirmation{ToolCallID: callID, Approved: true, Note: "只改这一个"}}); err != nil {
		t.Fatal(err)
	}
	turn = h.turns.Last()
	if turn.Kind != biz.TurnKindConfirm || turn.WritesApproved != 1 {
		t.Fatalf("confirm turn = %+v", turn)
	}
	// 裁决备注进入对话。
	reqs := h.model.Requests()
	found := false
	for _, m := range reqs[len(reqs)-1].Messages {
		if m.Role == biz.RoleUser && strings.Contains(m.Content, "审批人备注：只改这一个") {
			found = true
		}
	}
	if !found {
		t.Fatal("decision note must reach the model as a user message")
	}
	uc := biz.NewConversationUsecase(h.store.Conversations(), h.store.Messages(), h.store.ToolCalls(), h.turns)
	if err := uc.Feedback(context.Background(), runUser, turn.ID, 1, "有用"); err != nil {
		t.Fatal(err)
	}
	if err := uc.Feedback(context.Background(), "someone-else", turn.ID, -1, ""); err == nil {
		t.Fatal("feedback from another user must be rejected")
	}
	if err := uc.Feedback(context.Background(), runUser, turn.ID, 5, ""); err == nil {
		t.Fatal("invalid score must be rejected")
	}
}

// 子代理走快速档模型。
func TestSubagent_UsesFastTier(t *testing.T) {
	t.Parallel()
	h := newRunHarness()
	h.model.Call("p1", biz.RunSubagentName, map[string]any{"task": "查"}).Reply("子结论").Reply("父结论")
	if err := h.run(context.Background(), biz.RunInput{Content: "统计"}); err != nil {
		t.Fatal(err)
	}
	reqs := h.model.Requests()
	if reqs[0].Tier != "" || reqs[1].Tier != biz.TierFast {
		t.Fatalf("tiers = %q / %q", reqs[0].Tier, reqs[1].Tier)
	}
}
