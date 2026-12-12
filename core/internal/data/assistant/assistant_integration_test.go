//go:build integration

package data

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/lanyulei/reborn/backend/core/internal/conf"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	"github.com/lanyulei/reborn/backend/kit/dbx/dbtest"
	"github.com/lanyulei/reborn/backend/kit/kitconf"
	"github.com/lanyulei/reborn/backend/kit/txrun"
)

// newIntegrationData 真实连接池（库名须含 test，见 kit/dbx/dbtest）；各用例自己清要用的表。
func newIntegrationData(t *testing.T) *basedata.Data {
	t.Helper()
	d, cleanup, err := basedata.NewData(&conf.Data{Database: &kitconf.Database{Source: dbtest.DSN(t)}})
	if err != nil {
		t.Fatalf("NewData() error = %v", err)
	}
	t.Cleanup(cleanup)
	return d
}

// 度量聚合：工具统计（含失败后立即重试）与轮次统计（含反馈）按窗口聚合。
func TestIntegration_Metrics(t *testing.T) {
	d := newIntegrationData(t)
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
	repo := NewMetricsRepo(d)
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

// 按模型的效果与「结果不理想」的轮次：升级 / 备用 / 护栏 / 核验计数；候选只带元数据与来源标识，子代理的轮次不列。
func TestIntegration_ModelStatsAndFlaggedTurns(t *testing.T) {
	d := newIntegrationData(t)
	ctx := context.Background()
	if _, err := d.Pool.Exec(ctx, "TRUNCATE TABLE assistant_tool_call, assistant_turn"); err != nil {
		t.Fatal(err)
	}
	const (
		conv   = "018f3e1a-0000-7000-8000-00000000e201"
		user   = "018f3e1a-0000-7000-8000-00000000c001"
		origin = "018f3e1a-0000-7000-8000-00000000a201"
	)
	// plain 是只有基础计数的轮次；rich 另带升级 / 备用 / 护栏 / 核验四列。自主运行的轮次带来源标识。
	turn := func(id, kind, model, status string, feedback any, rich bool) {
		t.Helper()
		strong, fallback, guard, verify := 0, 0, 0, ""
		if rich {
			strong, fallback, guard, verify = 3, 1, 2, "unverified"
		}
		if _, err := d.Pool.Exec(ctx,
			`INSERT INTO assistant_turn (id, conversation_id, user_id, origin_id, kind, model, status, steps, prompt_tokens, completion_tokens, duration_ms,
			   tool_calls, tool_failures, writes_approved, writes_rejected, compacted, feedback, strong_steps, fallback_steps, guard_blocks, verify_status)
			 VALUES ($1, $2, $3, CASE WHEN $4 = 'agent' THEN $8::uuid END, $4, $5, $6, 4, 100, 20, 1000, 3, 1, 0, 0, false, $7, $9, $10, $11, $12)`,
			id, conv, user, kind, model, status, feedback, origin, strong, fallback, guard, verify); err != nil {
			t.Fatal(err)
		}
	}
	turn("018f3e1a-0000-7000-8000-000000001201", "chat", "small", "completed", 1, false)
	turn("018f3e1a-0000-7000-8000-000000001202", "chat", "small", "completed", -1, false)
	turn("018f3e1a-0000-7000-8000-000000001203", "agent", "big", "completed", nil, true)
	turn("018f3e1a-0000-7000-8000-000000001204", "chat", "small", "failed", nil, false)
	turn("018f3e1a-0000-7000-8000-000000001205", "subagent", "small", "failed", nil, false)
	repo := NewMetricsRepo(d)
	since := time.Now().Add(-time.Hour)
	_, models, err := repo.TurnStats(ctx, since)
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
	flagged, err := repo.FlaggedTurns(ctx, since, 10)
	if err != nil || len(flagged) != 3 {
		t.Fatalf("flagged = %+v, %v", flagged, err)
	}
	byID := map[string]int{}
	for i, f := range flagged {
		byID[f.TurnID] = i + 1
	}
	if i := byID["018f3e1a-0000-7000-8000-000000001203"]; i == 0 {
		t.Fatal("unverified agent turn must be flagged")
	} else if f := flagged[i-1]; !f.Unverified || f.FeedbackDown || f.Failed || f.WriteRejected || f.OriginID != origin || f.ConversationID != conv || f.Kind != "agent" || f.UserID != user {
		t.Fatalf("agent turn = %+v", f)
	}
	if i := byID["018f3e1a-0000-7000-8000-000000001202"]; i == 0 {
		t.Fatal("thumbs-down chat turn must be flagged")
	} else if f := flagged[i-1]; !f.FeedbackDown || f.Unverified || f.OriginID != "" {
		t.Fatalf("chat turn = %+v", f)
	}
	if i := byID["018f3e1a-0000-7000-8000-000000001204"]; i == 0 || !flagged[i-1].Failed {
		t.Fatalf("failed chat turn must be flagged: %+v", flagged)
	}
	if byID["018f3e1a-0000-7000-8000-000000001205"] != 0 {
		t.Fatal("subagent turns are not flagged")
	}
	if limited, err := repo.FlaggedTurns(ctx, since, 1); err != nil || len(limited) != 1 {
		t.Fatalf("limit = %+v, %v", limited, err)
	}
}

// 会话的 core 侧访问：归属（不存在为空串、软删后仍可查）；事务内软删连同子会话，已删的不动，事务回滚则不生效。
func TestIntegration_Conversations(t *testing.T) {
	d := newIntegrationData(t)
	ctx := context.Background()
	if _, err := d.Pool.Exec(ctx, "TRUNCATE TABLE assistant_conversation"); err != nil {
		t.Fatal(err)
	}
	const (
		user   = "018f3e1a-0000-7000-8000-00000000c001"
		parent = "018f3e1a-0000-7000-8000-00000000cc01"
		child  = "018f3e1a-0000-7000-8000-00000000cc02"
		other  = "018f3e1a-0000-7000-8000-00000000cc03"
		gone   = "018f3e1a-0000-7000-8000-00000000cc04"
	)
	if _, err := d.Pool.Exec(ctx,
		`INSERT INTO assistant_conversation (id, user_id, parent_id, title, delete_time) VALUES
		   ($1, $5, NULL, 'run', NULL), ($2, $5, $1, 'sub', NULL), ($3, $5, NULL, 'other', NULL), ($4, $5, NULL, 'gone', now() - interval '1 day')`,
		parent, child, other, gone, user); err != nil {
		t.Fatal(err)
	}
	repo, txm := NewConversationRepo(d), basedata.NewTxManager(d)
	if owner, err := repo.Owner(ctx, parent); err != nil || owner != user {
		t.Fatalf("Owner = %q, %v", owner, err)
	}
	if owner, err := repo.Owner(ctx, "018f3e1a-0000-7000-8000-00000000ccff"); err != nil || owner != "" {
		t.Fatalf("Owner of a missing conversation = %q, %v", owner, err)
	}
	deleted := func(id string) (ok bool, at time.Time) {
		t.Helper()
		var ts *time.Time
		if err := d.Pool.QueryRow(ctx, "SELECT delete_time FROM assistant_conversation WHERE id = $1", id).Scan(&ts); err != nil {
			t.Fatal(err)
		}
		if ts == nil {
			return false, time.Time{}
		}
		return true, *ts
	}
	_, goneAt := deleted(gone)
	// 回滚：软删不生效。
	rollback := errors.New("rollback")
	err := txm.WithinTx(ctx, func(tx txrun.Tx) error {
		if err := repo.DiscardTx(ctx, tx, []string{parent}); err != nil {
			return err
		}
		return rollback
	})
	if !errors.Is(err, rollback) {
		t.Fatalf("WithinTx error = %v", err)
	}
	if ok, _ := deleted(parent); ok {
		t.Fatal("a rolled back discard must not delete the conversation")
	}
	// 提交：父会话与子会话软删，别的会话不动，已删的保持原删除时间；空列表不执行。
	err = txm.WithinTx(ctx, func(tx txrun.Tx) error {
		if err := repo.DiscardTx(ctx, tx, nil); err != nil {
			return err
		}
		return repo.DiscardTx(ctx, tx, []string{parent, gone})
	})
	if err != nil {
		t.Fatal(err)
	}
	if ok, _ := deleted(parent); !ok {
		t.Fatal("discarded conversation must be soft-deleted")
	}
	if ok, _ := deleted(child); !ok {
		t.Fatal("child conversations of a discarded conversation must be soft-deleted")
	}
	if ok, _ := deleted(other); ok {
		t.Fatal("unrelated conversations must survive")
	}
	if _, at := deleted(gone); !at.Equal(goneAt) {
		t.Fatalf("an already deleted conversation must keep its delete_time: %v -> %v", goneAt, at)
	}
	// 软删后归属仍可查（保留期内消息仍按归属读取）。
	if owner, err := repo.Owner(ctx, parent); err != nil || owner != user {
		t.Fatalf("Owner after discard = %q, %v", owner, err)
	}
}
