//go:build integration

package data

import (
	"context"
	"errors"
	"testing"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/agent"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	"github.com/lanyulei/reborn/backend/kit/aicontract"
	"github.com/lanyulei/reborn/backend/kit/operator"
	"github.com/lanyulei/reborn/backend/kit/txrun"
)

// Agent 定义 / 触发器 / 运行仓储：建定义、触发器归属校验、定时领取（到期 + 启用 + Agent 启用）、故障触发冷却（事务内）、
// 运行去重、裁决 / 取消的条件更新、软删级联（触发器停用、运行取消）。
func TestIntegration_AgentRunRepos(t *testing.T) {
	d := newIntegrationAgentData(t)
	ctx := operator.WithID(context.Background(), testOperatorID)
	if _, err := d.Pool.Exec(ctx, "TRUNCATE TABLE agent_run, agent_trigger, agent_definition, assistant_conversation"); err != nil {
		t.Fatal(err)
	}
	defs, triggers, runs := NewDefinitionRepo(d), NewTriggerRepo(d), NewRunRepo(d)
	const (
		agentID = "018f3e1a-0000-7000-8000-00000000a001"
		userID  = "018f3e1a-0000-7000-8000-00000000c001"
	)
	def := &biz.Definition{ID: agentID, Name: "patrol", Title: "巡检", UserID: userID, Tools: []string{"T_Read"}, MCPServers: []string{}, WritePolicy: "propose", MaxSteps: 10, RunTimeoutSeconds: 120}
	if err := defs.Create(ctx, def); err != nil {
		t.Fatal(err)
	}
	if err := defs.Create(ctx, &biz.Definition{ID: "018f3e1a-0000-7000-8000-00000000a002", Name: "patrol", Title: "x", UserID: userID, WritePolicy: "propose", MaxSteps: 1, RunTimeoutSeconds: 60}); !errors.Is(err, biz.ErrAgentNameExists) {
		t.Fatalf("duplicate error = %v", err)
	}
	got, err := defs.Get(ctx, agentID)
	if err != nil || got.Enabled || got.Skills != nil || len(got.Tools) != 1 || got.CreateUser != testOperatorID {
		t.Fatalf("Get = %+v, %v", got, err)
	}
	// 启用 + 限定技能为空集。
	err = defs.Mutate(ctx, agentID, func(cur *biz.Definition) (*biz.DefinitionMutation, error) {
		next := *cur
		next.Enabled, next.Skills = true, []string{}
		return &biz.DefinitionMutation{Next: &next}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if got, _ = defs.Get(ctx, agentID); !got.Enabled || got.Skills == nil || len(got.Skills) != 0 {
		t.Fatalf("after mutate = %+v", got)
	}

	// 触发器：所属 Agent 不存在 → 404。
	if err := triggers.Create(ctx, &biz.Trigger{ID: "018f3e1a-0000-7000-8000-00000000dd01", AgentID: "018f3e1a-0000-7000-8000-00000000a009", Name: "x", Kind: "manual", Prompt: "p"}); !errors.Is(err, biz.ErrAgentNotFound) {
		t.Fatalf("trigger for missing agent error = %v", err)
	}
	past := time.Now().Add(-time.Minute)
	sched := &biz.Trigger{ID: "018f3e1a-0000-7000-8000-00000000d001", AgentID: agentID, Name: "hourly", Kind: biz.TriggerSchedule, Prompt: "巡检", Cron: "0 * * * *", NextTime: &past, Enabled: true}
	if err := triggers.Create(ctx, sched); err != nil {
		t.Fatal(err)
	}
	inc := &biz.Trigger{ID: "018f3e1a-0000-7000-8000-00000000d002", AgentID: agentID, Name: "inc", Kind: biz.TriggerIncident, Prompt: "{{.Title}}", Severities: []int32{1}, CooldownSeconds: 3600, Enabled: true}
	if err := triggers.Create(ctx, inc); err != nil {
		t.Fatal(err)
	}
	if prompt, _ := triggers.ManualPrompt(ctx, agentID); prompt != "" {
		t.Fatalf("no manual trigger yet, got %q", prompt)
	}
	if list, _ := triggers.ListByAgent(ctx, agentID); len(list) != 2 || len(list[1].Severities) != 1 {
		t.Fatalf("ListByAgent = %+v", list)
	}

	// 定时领取：到期的入队一次并推进；第二次没有到期的。
	next := time.Now().Add(time.Hour)
	n, err := triggers.FireDue(ctx, 10, func(due *biz.DueSchedule) (*biz.ScheduleFire, error) {
		if due.AgentName != "patrol" || due.Trigger.ID != sched.ID {
			t.Fatalf("due = %+v", due)
		}
		return &biz.ScheduleFire{TriggerID: due.Trigger.ID, NextTime: next, Run: &biz.Run{ID: "018f3e1a-0000-7000-8000-00000000e001", AgentID: agentID, TriggerID: sched.ID, Kind: biz.TriggerSchedule, Prompt: "巡检", DedupKey: "schedule:x:1"}}, nil
	})
	if err != nil || n != 1 {
		t.Fatalf("FireDue = %d, %v", n, err)
	}
	if n, _ := triggers.FireDue(ctx, 10, func(*biz.DueSchedule) (*biz.ScheduleFire, error) { t.Fatal("nothing due"); return nil, nil }); n != 0 {
		t.Fatalf("second FireDue = %d", n)
	}
	// 去重：同键再入队不插入。
	if created, err := runs.Create(ctx, &biz.Run{ID: "018f3e1a-0000-7000-8000-00000000e002", AgentID: agentID, Kind: biz.TriggerSchedule, Prompt: "x", DedupKey: "schedule:x:1"}); err != nil || created {
		t.Fatalf("dedup insert = %v, %v", created, err)
	}

	// 故障触发（事务内）：列出启用的、冷却判定。
	txm := basedata.NewTxManager(d)
	err = txm.WithinTx(ctx, func(tx txrun.Tx) error {
		list, err := triggers.ListIncidentTriggersTx(ctx, tx)
		if err != nil || len(list) != 1 || list[0].Trigger.ID != inc.ID || list[0].AgentName != "patrol" {
			return errors.New("incident triggers mismatch")
		}
		ok, err := triggers.TryFireTx(ctx, tx, inc.ID, time.Hour)
		if err != nil || !ok {
			return errors.New("first fire must pass")
		}
		if ok, _ := triggers.TryFireTx(ctx, tx, inc.ID, time.Hour); ok {
			return errors.New("second fire within cooldown must be rejected")
		}
		created, err := runs.CreateTx(ctx, tx, &biz.Run{ID: "018f3e1a-0000-7000-8000-00000000e003", AgentID: agentID, TriggerID: inc.ID, Kind: biz.TriggerIncident, Prompt: "故障", AnchorType: "incident", AnchorID: "i1", DedupKey: "incident:i1:" + inc.ID})
		if err != nil || !created {
			return errors.New("incident run insert failed")
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	// 裁决：须 waiting 且挂起工具一致；取消：未结束的。
	run, err := runs.Get(ctx, "018f3e1a-0000-7000-8000-00000000e003")
	if err != nil || run.AgentName != "patrol" || run.Status != biz.RunPending || run.Running {
		t.Fatalf("Get run = %+v, %v", run, err)
	}
	if ok, _ := runs.Decide(ctx, run.ID, aicontract.AgentRunDecision{ToolCallID: "018f3e1a-0000-7000-8000-00000000f001", Approved: true}, testOperatorID); ok {
		t.Fatal("decide on pending must fail")
	}
	if _, err := d.Pool.Exec(ctx, `UPDATE agent_run SET status = 'waiting', pending_tool = '{"id":"018f3e1a-0000-7000-8000-00000000f001","tool":"T_Write"}' WHERE id = $1`, run.ID); err != nil {
		t.Fatal(err)
	}
	if ok, _ := runs.Decide(ctx, run.ID, aicontract.AgentRunDecision{ToolCallID: "018f3e1a-0000-7000-8000-00000000f002", Approved: true}, testOperatorID); ok {
		t.Fatal("decide with another tool call must fail")
	}
	ok, err := runs.Decide(ctx, run.ID, aicontract.AgentRunDecision{ToolCallID: "018f3e1a-0000-7000-8000-00000000f001", Approved: false, Note: "改天再做"}, testOperatorID)
	if err != nil || !ok {
		t.Fatalf("Decide = %v, %v", ok, err)
	}
	if run, _ = runs.Get(ctx, run.ID); run.Status != biz.RunPending || run.DecidedBy != testOperatorID || len(run.Decision) == 0 || run.DecideTime == nil {
		t.Fatalf("after decide = %+v", run)
	}
	list, total, err := runs.List(ctx, biz.RunFilter{AgentID: agentID, Status: biz.RunPending}, 1, 10)
	if err != nil || total != 2 || len(list) != 2 {
		t.Fatalf("List = %d, %v", total, err)
	}
	// 清理：结束超过保留期的运行删除，承载它的会话软删（未结束的不动）。
	const convID = "018f3e1a-0000-7000-8000-00000000cc01"
	if _, err := d.Pool.Exec(ctx, `INSERT INTO assistant_conversation (id, user_id, title) VALUES ($1, $2, 'run')`, convID, userID); err != nil {
		t.Fatal(err)
	}
	if _, err := d.Pool.Exec(ctx,
		`INSERT INTO agent_run (id, agent_id, kind, status, prompt, conversation_id, finish_time) VALUES ($1, $2, 'manual', 'succeeded', 'old', $3, now() - interval '100 days')`,
		"018f3e1a-0000-7000-8000-00000000e009", agentID, convID); err != nil {
		t.Fatal(err)
	}
	const childConvID = "018f3e1a-0000-7000-8000-00000000cc02"
	if _, err := d.Pool.Exec(ctx, `INSERT INTO assistant_conversation (id, user_id, parent_id, title) VALUES ($1, $2, $3, 'sub')`, childConvID, userID, convID); err != nil {
		t.Fatal(err)
	}
	if n, err := runs.PurgeFinished(ctx, 90*24*time.Hour, 100); err != nil || n != 1 {
		t.Fatalf("PurgeFinished = %d, %v", n, err)
	}
	var convDeleted, childDeleted bool
	if err := d.Pool.QueryRow(ctx, "SELECT delete_time IS NOT NULL FROM assistant_conversation WHERE id = $1", convID).Scan(&convDeleted); err != nil || !convDeleted {
		t.Fatalf("purged run's conversation must be soft-deleted: %v %v", convDeleted, err)
	}
	if err := d.Pool.QueryRow(ctx, "SELECT delete_time IS NOT NULL FROM assistant_conversation WHERE id = $1", childConvID).Scan(&childDeleted); err != nil || !childDeleted {
		t.Fatalf("purged run's subagent conversation must be soft-deleted: %v %v", childDeleted, err)
	}
	if owner, err := runs.ConversationOwner(ctx, convID); err != nil || owner != userID {
		t.Fatalf("ConversationOwner = %q, %v", owner, err)
	}
	if _, total, _ = runs.List(ctx, biz.RunFilter{AgentID: agentID}, 1, 10); total != 2 {
		t.Fatalf("open runs must survive purge, total = %d", total)
	}
	// 停用即排空：排队 / 挂起中的运行全部取消。
	err = defs.Mutate(ctx, agentID, func(cur *biz.Definition) (*biz.DefinitionMutation, error) {
		next := *cur
		next.Enabled = false
		return &biz.DefinitionMutation{Next: &next}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, total, _ = runs.List(ctx, biz.RunFilter{AgentID: agentID, Status: biz.RunCancelled}, 1, 10); total != 2 {
		t.Fatalf("disabling must cancel open runs, cancelled = %d", total)
	}
	if run, _ = runs.Get(ctx, run.ID); run.LastError != "agent disabled" {
		t.Fatalf("cancel reason = %q", run.LastError)
	}
	// 再启用后重新入队一条，供下面的软删断言。
	err = defs.Mutate(ctx, agentID, func(cur *biz.Definition) (*biz.DefinitionMutation, error) {
		next := *cur
		next.Enabled = true
		return &biz.DefinitionMutation{Next: &next}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	run = &biz.Run{ID: "018f3e1a-0000-7000-8000-00000000e004", AgentID: agentID, Kind: biz.TriggerManual, Status: biz.RunPending, Prompt: "again"}
	if _, err := runs.Create(ctx, run); err != nil {
		t.Fatal(err)
	}
	// 软删 Agent：触发器停用、运行取消。
	if err := defs.SoftDelete(ctx, agentID); err != nil {
		t.Fatal(err)
	}
	if _, err := defs.Get(ctx, agentID); !errors.Is(err, biz.ErrAgentNotFound) {
		t.Fatalf("deleted Get error = %v", err)
	}
	if list, _ := triggers.ListByAgent(ctx, agentID); list[0].Enabled || list[1].Enabled {
		t.Fatalf("triggers must be disabled: %+v", list)
	}
	if run, _ = runs.Get(ctx, run.ID); run.Status != biz.RunCancelled {
		t.Fatalf("run must be cancelled: %+v", run)
	}
	if ok, _ := runs.Cancel(ctx, run.ID); ok {
		t.Fatal("cancel twice must fail")
	}
	if err := triggers.Delete(ctx, inc.ID); err != nil {
		t.Fatal(err)
	}
	if err := triggers.Delete(ctx, inc.ID); !errors.Is(err, biz.ErrTriggerNotFound) {
		t.Fatalf("double delete error = %v", err)
	}
}

// 洞察聚合：工具统计（含失败后立即重试）与轮次统计（含反馈）按窗口聚合；裁决备注随 decision 落库。
func TestIntegration_Insight(t *testing.T) {
	d := newIntegrationAgentData(t)
	ctx := context.Background()
	if _, err := d.Pool.Exec(ctx, "TRUNCATE TABLE assistant_tool_call, assistant_turn"); err != nil {
		t.Fatal(err)
	}
	const (
		conv = "018f3e1a-0000-7000-8000-00000000c101"
		user = "018f3e1a-0000-7000-8000-00000000c001"
		msg  = "018f3e1a-0000-7000-8000-00000000c201"
	)
	rows := []struct {
		id, tool, status string
		write            bool
		offset           string
	}{
		{"018f3e1a-0000-7000-8000-00000000c301", "T_Read", "failed", false, "1 second"},
		{"018f3e1a-0000-7000-8000-00000000c302", "T_Read", "succeeded", false, "2 seconds"},
		{"018f3e1a-0000-7000-8000-00000000c303", "T_Write", "rejected", true, "3 seconds"},
		{"018f3e1a-0000-7000-8000-00000000c304", "T_Read", "succeeded", false, "4 seconds"},
	}
	for _, r := range rows {
		if _, err := d.Pool.Exec(ctx,
			`INSERT INTO assistant_tool_call (id, conversation_id, message_id, user_id, call_id, tool_name, title, operation, operation_code, write, input, status, duration_ms, create_time)
			 VALUES ($1::uuid, $2::uuid, $3::uuid, $4::uuid, $1::text, $5::text, $5::text, '/t', 'c', $6, '{}', $7, 10, now() - interval '1 hour' + $8::interval)`,
			r.id, conv, msg, user, r.tool, r.write, r.status, r.offset); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := d.Pool.Exec(ctx,
		`INSERT INTO assistant_turn (id, conversation_id, user_id, kind, model, status, steps, prompt_tokens, completion_tokens, duration_ms, tool_calls, feedback)
		 VALUES ('018f3e1a-0000-7000-8000-00000000c401', $1, $2, 'chat', 'm1', 'completed', 3, 100, 20, 1500, 2, 1),
		        ('018f3e1a-0000-7000-8000-00000000c402', $1, $2, 'agent', 'm1', 'failed', 5, 300, 40, 9000, 4, NULL)`, conv, user); err != nil {
		t.Fatal(err)
	}
	repo := NewInsightRepo(d)
	since := time.Now().Add(-24 * time.Hour)
	tools, err := repo.ToolStats(ctx, since, 10)
	if err != nil || len(tools) != 2 {
		t.Fatalf("ToolStats = %+v, %v", tools, err)
	}
	if tools[0].ToolName != "T_Read" || tools[0].Calls != 3 || tools[0].Failed != 1 || tools[0].Succeeded != 2 || tools[0].RetryAfterFailure != 1 {
		t.Fatalf("T_Read stat = %+v", tools[0])
	}
	if tools[1].ToolName != "T_Write" || !tools[1].Write || tools[1].Rejected != 1 {
		t.Fatalf("T_Write stat = %+v", tools[1])
	}
	kinds, models, err := repo.TurnStats(ctx, since)
	if err != nil || len(kinds) != 2 || len(models) != 1 {
		t.Fatalf("TurnStats = %+v / %+v, %v", kinds, models, err)
	}
	if kinds[0].Kind != "agent" || kinds[0].Failed != 1 || kinds[1].Kind != "chat" || kinds[1].FeedbackUp != 1 || kinds[1].PromptTokens != 100 {
		t.Fatalf("kinds = %+v", kinds)
	}
	if models[0].Model != "m1" || models[0].Turns != 2 || models[0].PromptTokens != 400 {
		t.Fatalf("models = %+v", models)
	}
}
