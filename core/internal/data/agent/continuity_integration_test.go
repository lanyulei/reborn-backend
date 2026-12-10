//go:build integration

package data

import (
	"context"
	"testing"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/agent"
	"github.com/lanyulei/reborn/backend/kit/operator"
)

// 持续性的落库：跟进事项的到点领取与三种处置、一条链至多一条待触发、停用 Agent 即取消；接力触发器的过滤条件与边、
// 上游成功运行的键集翻页（带污染标记）；结论写回的领取即标记；按模型的效果统计与评测候选。
func TestIntegration_AgentContinuity(t *testing.T) {
	d := newIntegrationAgentData(t)
	ctx := operator.WithID(context.Background(), testOperatorID)
	if _, err := d.Pool.Exec(ctx, "TRUNCATE TABLE agent_followup, agent_run, agent_trigger, agent_definition, assistant_turn, assistant_conversation CASCADE"); err != nil {
		t.Fatal(err)
	}
	defs, triggers, runs, followups := NewDefinitionRepo(d), NewTriggerRepo(d), NewRunRepo(d), NewFollowupRepo(d)
	const (
		upID   = "018f3e1a-0000-7000-8000-00000000a201"
		downID = "018f3e1a-0000-7000-8000-00000000a202"
		userID = "018f3e1a-0000-7000-8000-00000000c201"
		rootID = "018f3e1a-0000-7000-8000-00000000f201"
		convID = "018f3e1a-0000-7000-8000-00000000e201"
	)
	for _, def := range []*biz.Definition{
		{ID: upID, Name: "triage", Title: "初判", UserID: userID, WritePolicy: "propose", MaxSteps: 10, RunTimeoutSeconds: 120, MaxFollowups: 3, PostResult: true, StrongSteps: -1},
		{ID: downID, Name: "context", Title: "背景", UserID: userID, WritePolicy: "propose", MaxSteps: 10, RunTimeoutSeconds: 120},
	} {
		if err := defs.Create(ctx, def); err != nil {
			t.Fatal(err)
		}
		if err := defs.Mutate(ctx, def.ID, func(cur *biz.Definition) (*biz.DefinitionMutation, error) {
			next := *cur
			next.Enabled = true
			return &biz.DefinitionMutation{Next: &next}, nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	if got, _ := defs.Get(ctx, upID); got.MaxFollowups != 3 || !got.PostResult || got.StrongSteps != -1 {
		t.Fatalf("definition settings must round-trip: %+v", got)
	}

	// ---- 一次成功的运行（带锚点、会话已污染）----
	if _, err := d.Pool.Exec(ctx, "INSERT INTO assistant_conversation (id, user_id, title, tainted, untrusted) VALUES ($1, $2, 't', true, true)", convID, userID); err != nil {
		t.Fatal(err)
	}
	root := &biz.Run{ID: rootID, AgentID: upID, Kind: biz.TriggerManual, Prompt: "初判 alt-1", AnchorType: "incident", AnchorID: "i1"}
	if _, err := runs.Create(ctx, root); err != nil {
		t.Fatal(err)
	}
	// 缺省不带「输入不可信」标记（存量与普通运行）。
	if got, err := runs.Get(ctx, rootID); err != nil || got.InputUntrusted || got.InputTainted {
		t.Fatalf("a plain run must not be marked: %+v, %v", got, err)
	}
	if _, err := d.Pool.Exec(ctx,
		`UPDATE agent_run SET status = 'succeeded', result = '建议升级', result_json = '{"suggested_level":"escalate"}', verify_status = 'verified',
		   conversation_id = $2, finish_time = now(), update_time = now() WHERE id = $1`, rootID, convID); err != nil {
		t.Fatal(err)
	}

	// ---- 跟进事项 ----
	seed := func(id string, seq int, due time.Duration) {
		t.Helper()
		if _, err := d.Pool.Exec(ctx,
			`INSERT INTO agent_followup (id, agent_id, run_id, root_run_id, seq, anchor_type, anchor_id, note, due_time)
			 VALUES ($1, $2, $3, $3, $4, 'incident', 'i1', '复查', now() + make_interval(secs => $5::float8))`, id, upID, rootID, seq, due.Seconds()); err != nil {
			t.Fatal(err)
		}
	}
	const f1 = "018f3e1a-0000-7000-8000-00000000b201"
	seed(f1, 1, -time.Minute)
	if _, err := d.Pool.Exec(ctx,
		`INSERT INTO agent_followup (id, agent_id, run_id, root_run_id, seq, note, due_time) VALUES ('018f3e1a-0000-7000-8000-00000000b202', $1, $2, $2, 2, 'x', now())`,
		upID, rootID); err == nil {
		t.Fatal("a chain may hold only one pending follow-up")
	}
	var seen *biz.DueFollowup
	n, err := followups.FireDue(ctx, 10, func(due *biz.DueFollowup) (*biz.FollowupOutcome, error) {
		seen = due
		return &biz.FollowupOutcome{Postpone: time.Hour}, nil
	})
	if err != nil || n != 0 || seen == nil {
		t.Fatalf("postpone: n=%d err=%v", n, err)
	}
	if !seen.AgentEnabled || seen.MaxFollowups != 3 || seen.OriginStatus != biz.RunSucceeded || seen.OriginResult != "建议升级" || !seen.OriginTainted || !seen.OriginUntrusted ||
		seen.RootPrompt != "初判 alt-1" || seen.RootCreateTime.IsZero() || seen.Followup.AgentName != "triage" {
		t.Fatalf("due context = %+v", seen)
	}
	if n, _ = followups.FireDue(ctx, 10, func(*biz.DueFollowup) (*biz.FollowupOutcome, error) {
		t.Fatal("a postponed follow-up is not due")
		return nil, nil
	}); n != 0 {
		t.Fatal("nothing is due after postponing")
	}
	if _, err := d.Pool.Exec(ctx, "UPDATE agent_followup SET due_time = now() - interval '1 minute' WHERE id = $1", f1); err != nil {
		t.Fatal(err)
	}
	const followRun = "018f3e1a-0000-7000-8000-00000000f202"
	n, err = followups.FireDue(ctx, 10, func(due *biz.DueFollowup) (*biz.FollowupOutcome, error) {
		return &biz.FollowupOutcome{Run: &biz.Run{
			ID: followRun, AgentID: upID, Kind: biz.TriggerFollowup, Prompt: "跟进", AnchorType: "incident", AnchorID: "i1", DedupKey: "followup:" + due.Followup.ID,
			RootRunID: rootID, FollowupSeq: 1, SourceRunID: rootID, InputTainted: true, InputUntrusted: true,
		}}, nil
	})
	if err != nil || n != 1 {
		t.Fatalf("fire: n=%d err=%v", n, err)
	}
	fired, _ := followups.Get(ctx, f1)
	run, err := runs.Get(ctx, followRun)
	if err != nil || fired.Status != biz.FollowupFired || fired.FiredRunID != followRun || run.Kind != biz.TriggerFollowup || run.RootRunID != rootID ||
		run.FollowupSeq != 1 || run.SourceRunID != rootID || !run.InputTainted || !run.InputUntrusted {
		t.Fatalf("fired follow-up = %+v, run = %+v, %v", fired, run, err)
	}
	// 关闭、人工取消、停用即取消。
	const f2, f3 = "018f3e1a-0000-7000-8000-00000000b203", "018f3e1a-0000-7000-8000-00000000b204"
	seed(f2, 2, -time.Minute)
	if _, err = followups.FireDue(ctx, 10, func(*biz.DueFollowup) (*biz.FollowupOutcome, error) {
		return &biz.FollowupOutcome{Status: biz.FollowupExpired, Reason: "too late"}, nil
	}); err != nil {
		t.Fatal(err)
	}
	if got, _ := followups.Get(ctx, f2); got.Status != biz.FollowupExpired || got.CloseReason != "too late" {
		t.Fatalf("closed follow-up = %+v", got)
	}
	seed(f3, 3, time.Hour)
	if ok, _ := followups.Cancel(ctx, f2, "x"); ok {
		t.Fatal("only pending follow-ups can be cancelled")
	}
	items, total, err := followups.List(ctx, biz.FollowupFilter{AgentID: upID, Status: biz.FollowupPending}, 1, 10)
	if err != nil || total != 1 || items[0].ID != f3 {
		t.Fatalf("List = %+v, %d, %v", items, total, err)
	}
	if err := defs.Mutate(ctx, upID, func(cur *biz.Definition) (*biz.DefinitionMutation, error) {
		next := *cur
		next.Enabled = false
		return &biz.DefinitionMutation{Next: &next}, nil
	}); err != nil {
		t.Fatal(err)
	}
	if got, _ := followups.Get(ctx, f3); got.Status != biz.FollowupCancelled || got.CloseReason != "agent disabled" {
		t.Fatalf("disabling the agent must cancel its pending follow-ups: %+v", got)
	}

	// ---- 接力：触发器的过滤条件与边、上游运行的键集翻页 ----
	const trigID = "018f3e1a-0000-7000-8000-00000000d201"
	trig := &biz.Trigger{
		ID: trigID, AgentID: downID, Name: "升级时收集背景", Kind: biz.TriggerAgent, Prompt: "收集", CooldownSeconds: 60, Enabled: true,
		SourceAgentID: upID, Match: map[string]string{"suggested_level": "escalate"}, RequireVerified: true,
	}
	if err := triggers.Create(ctx, trig); err != nil {
		t.Fatal(err)
	}
	got, err := triggers.Get(ctx, trigID)
	if err != nil || got.SourceAgentID != upID || got.Match["suggested_level"] != "escalate" || !got.RequireVerified {
		t.Fatalf("chain trigger must round-trip: %+v, %v", got, err)
	}
	edges, err := triggers.AgentEdges(ctx, "")
	if err != nil || len(edges) != 1 || edges[0].Source != upID || edges[0].Target != downID {
		t.Fatalf("edges = %+v, %v", edges, err)
	}
	if edges, _ = triggers.AgentEdges(ctx, trigID); len(edges) != 0 {
		t.Fatalf("the excluded trigger must not contribute an edge: %+v", edges)
	}
	finishedRuns, err := runs.FinishedAfter(ctx, upID, biz.FeedCursor{Time: time.Now().Add(-time.Hour)}, 10)
	if err != nil || len(finishedRuns) != 1 {
		t.Fatalf("FinishedAfter = %+v, %v", finishedRuns, err)
	}
	fr := finishedRuns[0]
	if fr.ID != rootID || fr.AgentName != "triage" || fr.Result != "建议升级" || string(fr.ResultJSON) == "" || fr.VerifyStatus != "verified" || !fr.Tainted || !fr.Untrusted || fr.AnchorID != "i1" {
		t.Fatalf("finished run = %+v", fr)
	}
	if rest, _ := runs.FinishedAfter(ctx, upID, biz.FeedCursor{Time: fr.FinishTime, ID: fr.ID}, 10); len(rest) != 0 {
		t.Fatalf("the cursor row itself must be excluded: %+v", rest)
	}
	n, err = triggers.FireFeed(ctx, biz.TriggerAgent, 10, func(ft *biz.FeedTrigger) (*biz.FeedFire, error) {
		if ft.Trigger.SourceAgentID != upID || ft.Trigger.Match["suggested_level"] != "escalate" {
			t.Errorf("claimed chain trigger = %+v", ft.Trigger)
		}
		return &biz.FeedFire{Cursor: biz.FeedCursor{Time: time.Now()}}, nil
	})
	if err != nil || n != 0 {
		t.Fatalf("chain triggers are claimed by the feed loop: n=%d err=%v", n, err)
	}

	// ---- 结论写回：领取即标记，只领开了写回的 Agent、有锚点、成功的 ----
	claimed, err := runs.ClaimAnchorPosts(ctx, time.Hour, 10)
	if err != nil || len(claimed) != 1 || claimed[0].ID != rootID || claimed[0].Result != "建议升级" {
		t.Fatalf("ClaimAnchorPosts = %+v, %v", claimed, err)
	}
	if again, _ := runs.ClaimAnchorPosts(ctx, time.Hour, 10); len(again) != 0 {
		t.Fatalf("a posted run must not be claimed twice: %+v", again)
	}
	if got, _ := runs.Get(ctx, rootID); !got.AnchorPosted {
		t.Fatal("anchor_posted must be set")
	}

	// ---- 洞察：按模型的效果、评测候选 ----
	turn := func(id, kind, model, status string, feedback any, extra string) {
		t.Helper()
		if _, err := d.Pool.Exec(ctx,
			`INSERT INTO assistant_turn (id, conversation_id, user_id, agent_id, kind, model, status, steps, prompt_tokens, completion_tokens, duration_ms,
			   tool_calls, tool_failures, writes_approved, writes_rejected, compacted, feedback`+extra+`)
			 VALUES ($1, $2, $3, CASE WHEN $4 = 'agent' THEN $8::uuid END, $4, $5, $6, 4, 100, 20, 1000, 3, 1, 0, 0, false, $7`+valuesFor(extra)+`)`,
			id, convID, userID, kind, model, status, feedback, upID); err != nil {
			t.Fatal(err)
		}
	}
	turn("018f3e1a-0000-7000-8000-000000001201", "chat", "small", "completed", 1, "")
	turn("018f3e1a-0000-7000-8000-000000001202", "chat", "small", "completed", -1, "")
	turn("018f3e1a-0000-7000-8000-000000001203", "agent", "big", "completed", nil, ", strong_steps, fallback_steps, guard_blocks, verify_status")
	turn("018f3e1a-0000-7000-8000-000000001204", "chat", "small", "failed", nil, "")
	turn("018f3e1a-0000-7000-8000-000000001205", "subagent", "small", "failed", nil, "")
	insight := NewInsightRepo(d)
	_, models, err := insight.TurnStats(ctx, time.Now().Add(-time.Hour))
	if err != nil || len(models) != 2 {
		t.Fatalf("model stats = %+v, %v", models, err)
	}
	small, big := models[0], models[1]
	if small.Model != "small" || small.Turns != 4 || small.Completed != 2 || small.Failed != 2 || small.FeedbackUp != 1 || small.FeedbackDown != 1 || small.Steps != 16 || small.ToolFailures != 4 {
		t.Fatalf("small = %+v", small)
	}
	if big.Model != "big" || big.Escalated != 1 || big.Fallback != 1 || big.GuardBlocks != 2 || big.Unverified != 1 {
		t.Fatalf("big = %+v", big)
	}
	candidates, err := insight.EvalCandidates(ctx, time.Now().Add(-time.Hour), 10)
	if err != nil || len(candidates) != 3 {
		t.Fatalf("candidates = %+v, %v", candidates, err)
	}
	byID := map[string]biz.EvalCandidate{}
	for _, c := range candidates {
		byID[c.TurnID] = c
	}
	agentTurn := byID["018f3e1a-0000-7000-8000-000000001203"]
	if len(agentTurn.Reasons) != 1 || agentTurn.Reasons[0] != biz.CandidateUnverified || agentTurn.AgentName != "triage" || agentTurn.RunID == "" {
		t.Fatalf("agent candidate = %+v", agentTurn)
	}
	if c := byID["018f3e1a-0000-7000-8000-000000001202"]; len(c.Reasons) != 1 || c.Reasons[0] != biz.CandidateFeedbackDown || c.RunID != "" {
		t.Fatalf("chat candidate = %+v", c)
	}
	if _, ok := byID["018f3e1a-0000-7000-8000-000000001205"]; ok {
		t.Fatal("subagent turns are not candidates")
	}
}

// valuesFor 给带模型层度量列的种子行补上取值。
func valuesFor(extra string) string {
	if extra == "" {
		return ""
	}
	return ", 3, 1, 2, 'unverified'"
}
