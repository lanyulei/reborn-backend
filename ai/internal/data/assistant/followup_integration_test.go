//go:build integration

package data

import (
	"context"
	"errors"
	"testing"
	"time"

	biz "github.com/lanyulei/reborn/backend/ai/internal/biz/assistant"
)

// 跟进事项的登记：只在来源运行仍在执行时插入（取消 / 结束的运行登记不进去）；一条跟进链至多一条待触发的；锚点拆成类型与 ID。
func TestIntegration_FollowupStore(t *testing.T) {
	d := newIntegrationData(t)
	ctx := context.Background()
	if _, err := d.Pool.Exec(ctx, "TRUNCATE TABLE agent_followup, agent_run, agent_trigger, agent_definition CASCADE"); err != nil {
		t.Fatal(err)
	}
	const (
		agentID = "018f3e1a-0000-7000-8000-00000000a301"
		runID   = "018f3e1a-0000-7000-8000-00000000f301"
		doneID  = "018f3e1a-0000-7000-8000-00000000f302"
	)
	if _, err := d.Pool.Exec(ctx,
		`INSERT INTO agent_definition (id, name, title, user_id, write_policy, max_steps, run_timeout_seconds, enabled)
		 VALUES ($1, 'follow', '跟进', '018f3e1a-0000-7000-8000-00000000c301', 'propose', 10, 120, true)`, agentID); err != nil {
		t.Fatal(err)
	}
	for id, status := range map[string]string{runID: "pending", doneID: "cancelled"} {
		if _, err := d.Pool.Exec(ctx, "INSERT INTO agent_run (id, agent_id, kind, status, prompt) VALUES ($1, $2, 'manual', $3, 'p')", id, agentID, status); err != nil {
			t.Fatal(err)
		}
	}
	store := NewFollowupStore(d)
	due := time.Now().Add(time.Hour)
	entry := biz.FollowupEntry{
		ID: "018f3e1a-0000-7000-8000-00000000b301", AgentID: agentID, RunID: runID, RootRunID: runID, Seq: 1, Anchor: "incident:i1", Note: "复查", DueTime: due,
	}
	if err := store.Schedule(ctx, entry); err != nil {
		t.Fatal(err)
	}
	var anchorType, anchorID, status string
	var seq int
	if err := d.Pool.QueryRow(ctx, "SELECT anchor_type, anchor_id, status, seq FROM agent_followup WHERE id = $1", entry.ID).Scan(&anchorType, &anchorID, &status, &seq); err != nil ||
		anchorType != "incident" || anchorID != "i1" || status != "pending" || seq != 1 {
		t.Fatalf("row = %s %s %s %d, %v", anchorType, anchorID, status, seq, err)
	}
	dup := entry
	dup.ID = "018f3e1a-0000-7000-8000-00000000b302"
	if err := store.Schedule(ctx, dup); !errors.Is(err, biz.ErrFollowupExists) {
		t.Fatalf("a second pending follow-up on the same chain error = %v", err)
	}
	gone := entry
	gone.ID, gone.RunID, gone.RootRunID = "018f3e1a-0000-7000-8000-00000000b303", doneID, doneID
	if err := store.Schedule(ctx, gone); err == nil || errors.Is(err, biz.ErrFollowupExists) {
		t.Fatalf("a run that is no longer running cannot schedule a follow-up, got %v", err)
	}
	wrongAgent := entry
	wrongAgent.ID, wrongAgent.AgentID, wrongAgent.RootRunID = "018f3e1a-0000-7000-8000-00000000b304", "018f3e1a-0000-7000-8000-00000000a399", doneID
	if err := store.Schedule(ctx, wrongAgent); err == nil {
		t.Fatal("the run must belong to the agent")
	}
}
