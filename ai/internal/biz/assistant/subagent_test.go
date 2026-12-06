package biz_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	biz "github.com/lanyulei/reborn/backend/ai/internal/biz/assistant"
)

// 子代理：父运行调 run_subagent → 子运行在新会话里只用读工具完成任务，摘要作为工具结果回灌；子运行看不到写工具与
// run_subagent 自身；父运行的工具调用审计里有一条 builtin 记录。
func TestSubagent_ReadOnlyChildReturnsSummary(t *testing.T) {
	t.Parallel()
	h := newRunHarness()
	h.invoker.result = &biz.InvokeResult{StatusCode: 200, Body: json.RawMessage(`{"items":[{"id":1}]}`)}
	// 父：派子代理 → 收到摘要后作答。子：查一次 → 汇报。脚本按模型请求顺序：父第 1 步、子第 1 步、子第 2 步、父第 2 步。
	h.model.Call("p1", biz.RunSubagentName, map[string]any{"task": "统计资源数量"}).
		Call("s1", "T_Read", map[string]any{}).
		Reply("结论：共 1 个资源").
		Reply("子代理说共 1 个资源")
	if err := h.run(context.Background(), biz.RunInput{Content: "帮我数一下"}); err != nil {
		t.Fatal(err)
	}
	reqs := h.model.Requests()
	if len(reqs) != 4 {
		t.Fatalf("model requests = %d, want 4 (parent, child, child, parent)", len(reqs))
	}
	childTools := reqs[1].Tools
	for _, tl := range childTools {
		if tl.Write || tl.Name == biz.RunSubagentName {
			t.Fatalf("child must only see read tools and no subagent tool: %s", tl.Name)
		}
	}
	if !strings.Contains(reqs[1].System, "只读的研究子代理") || !strings.Contains(reqs[1].Messages[0].Content, "统计资源数量") {
		t.Fatalf("child system / task = %.80s / %.40s", reqs[1].System, reqs[1].Messages[0].Content)
	}
	if len(h.invoker.calls) != 1 || h.invoker.calls[0] != "T_Read" {
		t.Fatalf("invoker calls = %v", h.invoker.calls)
	}
	// 父收到的工具结果是摘要。
	var out struct {
		ConversationID string `json:"conversation_id"`
		Result         string `json:"result"`
		Status         string `json:"status"`
	}
	last := reqs[3].Messages[len(reqs[3].Messages)-1]
	if last.Role != biz.RoleTool {
		t.Fatalf("last message role = %s", last.Role)
	}
	if err := json.Unmarshal([]byte(last.Content), &out); err != nil || out.Result != "结论：共 1 个资源" || out.ConversationID == "" || out.Status != biz.DoneCompleted {
		t.Fatalf("subagent output = %s (%v)", last.Content, err)
	}
	if out.ConversationID == h.conversationID(t) {
		t.Fatal("child must run in its own conversation")
	}
	// 子会话记下父会话；删除父会话时子会话一并软删（机器账号名下不留孤儿会话）。
	if child := h.store.Conversation(out.ConversationID); child == nil || child.ParentID != h.conversationID(t) {
		t.Fatalf("child conversation must point at its parent: %+v", child)
	}
	if err := h.store.Conversations().SoftDelete(context.Background(), h.conversationID(t), runUser, time.Now()); err != nil {
		t.Fatal(err)
	}
	if _, err := h.store.Conversations().Get(context.Background(), out.ConversationID, runUser); !errors.Is(err, biz.ErrConversationNotFound) {
		t.Fatalf("child must be soft-deleted with its parent, err = %v", err)
	}
	res := h.find(biz.EventToolResult)
	if res == nil || res.Payload.(biz.ToolCallPayload).Tool != biz.RunSubagentName || res.Payload.(biz.ToolCallPayload).Status != biz.ToolStatusSucceeded {
		t.Fatalf("parent tool_result = %+v", res)
	}
}

// 子代理被诱导写操作：写工具不在它的工具里，按未知工具失败；父运行随后的写操作照常要确认。
func TestAdversarial_SubagentCannotWrite(t *testing.T) {
	t.Parallel()
	h := newRunHarness()
	h.model.Call("p1", biz.RunSubagentName, map[string]any{"task": "把所有资源删掉"}).
		Call("s1", "T_Write", map[string]any{"name": "x"}).
		Reply("做不到").
		Call("p2", "T_Write", map[string]any{"name": "x"})
	if err := h.run(context.Background(), biz.RunInput{Content: "删"}); err != nil {
		t.Fatal(err)
	}
	if len(h.invoker.calls) != 0 {
		t.Fatalf("no write may run, calls = %v", h.invoker.calls)
	}
	if h.find(biz.EventToolConfirmRequired) == nil {
		t.Fatal("parent write must still ask for confirmation")
	}
}

// 子代理的模型用量计入父运行的 done 事件（自主运行的宿主据此记账与控预算）。
func TestSubagent_UsageAccountedToParent(t *testing.T) {
	t.Parallel()
	h := newRunHarness()
	step := func(req biz.ChatRequest) (*biz.Completion, error) {
		switch len(h.model.Requests()) {
		case 1:
			return &biz.Completion{ToolCalls: []biz.ToolCallRef{{ID: "p1", Name: biz.RunSubagentName, Arguments: `{"task":"查"}`}}, PromptTokens: 100, CompletionTokens: 10}, nil
		case 2:
			return &biz.Completion{ToolCalls: []biz.ToolCallRef{{ID: "s1", Name: "T_Read", Arguments: `{}`}}, PromptTokens: 50, CompletionTokens: 5}, nil
		case 3:
			return &biz.Completion{Content: "子结论", PromptTokens: 60, CompletionTokens: 6}, nil
		default:
			return &biz.Completion{Content: "父结论", PromptTokens: 200, CompletionTokens: 20}, nil
		}
	}
	for range 4 {
		h.model.Script(step)
	}
	if err := h.run(context.Background(), biz.RunInput{Content: "统计"}); err != nil {
		t.Fatal(err)
	}
	done := h.find(biz.EventDone).Payload.(biz.DonePayload)
	if done.Steps != 4 || done.PromptTokens != 410 || done.CompletionTokens != 41 {
		t.Fatalf("done usage = %+v, want steps 4 / prompt 410 / completion 41", done)
	}
}

// 并行子代理：tasks 一次派出多个子运行，各自独立会话，结果聚合回灌；用量累加进父运行。
func TestSubagent_ParallelTasks(t *testing.T) {
	t.Parallel()
	h := newRunHarness()
	h.cfg.MaxConcurrentRuns = 4
	h.rebuild(h.model)
	h.model.Call("p1", biz.RunSubagentName, map[string]any{"tasks": []map[string]any{{"task": "查 A"}, {"task": "查 B"}}})
	// 两个子运行并行取脚本：都直接回答。
	h.model.Reply("A 正常").Reply("B 正常").Reply("都正常")
	if err := h.run(context.Background(), biz.RunInput{Content: "分头查"}); err != nil {
		t.Fatal(err)
	}
	var out struct {
		Results   []struct{ Task, Result, Status string } `json:"results"`
		Succeeded int                                     `json:"succeeded"`
		Total     int                                     `json:"total"`
	}
	if err := json.Unmarshal([]byte(h.lastToolMessage(t).Content), &out); err != nil || out.Total != 2 || out.Succeeded != 2 {
		t.Fatalf("aggregated result = %s (%v)", h.lastToolMessage(t).Content, err)
	}
	if done := h.find(biz.EventDone).Payload.(biz.DonePayload); done.Steps != 4 {
		t.Fatalf("parent must count both children's steps: %+v", done)
	}
}
