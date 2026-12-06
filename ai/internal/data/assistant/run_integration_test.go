//go:build integration

package data

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	biz "github.com/lanyulei/reborn/backend/ai/internal/biz/assistant"
	"github.com/lanyulei/reborn/backend/ai/internal/biz/runner"
)

// 运行队列存储：领取（租约、SKIP LOCKED）、绑定会话、挂起、续租围栏、成功落账；状态不是 pending 的写入不落。
func TestIntegration_RunStore(t *testing.T) {
	d := newIntegrationData(t)
	ctx := context.Background()
	if _, err := d.Pool.Exec(ctx, "TRUNCATE TABLE agent_run, agent_trigger, agent_definition"); err != nil {
		t.Fatal(err)
	}
	const (
		agentID = "018f3e1a-0000-7000-8000-00000000a001"
		runA    = "018f3e1a-0000-7000-8000-00000000b001"
		runB    = "018f3e1a-0000-7000-8000-00000000b002"
		user    = "018f3e1a-0000-7000-8000-00000000c001"
	)
	if _, err := d.Pool.Exec(ctx, `INSERT INTO agent_definition (id, name, title, user_id) VALUES ($1, 'bot', 'Bot', $2)`, agentID, user); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{runA, runB} {
		if _, err := d.Pool.Exec(ctx, `INSERT INTO agent_run (id, agent_id, kind, prompt) VALUES ($1, $2, 'manual', 'go')`, id, agentID); err != nil {
			t.Fatal(err)
		}
	}
	store := NewRunStore(d)
	claimed, err := store.Claim(ctx, 1, time.Minute)
	if err != nil || len(claimed) != 1 || claimed[0].Attempts != 1 {
		t.Fatalf("Claim = %+v, %v", claimed, err)
	}
	run := claimed[0]
	// 租约内再领：只剩另一条。
	more, _ := store.Claim(ctx, 5, time.Minute)
	if len(more) != 1 || more[0].ID == run.ID {
		t.Fatalf("second claim = %+v", more)
	}
	if err := store.Bind(ctx, run, "018f3e1a-0000-7000-8000-00000000d001"); err != nil {
		t.Fatal(err)
	}
	ok, err := store.Renew(ctx, run, time.Minute)
	if err != nil || !ok {
		t.Fatalf("Renew = %v, %v", ok, err)
	}
	pending := json.RawMessage(`{"id":"018f3e1a-0000-7000-8000-00000000e001","tool":"T_Write","title":"写"}`)
	if err := store.Wait(ctx, run, "", pending, runner.Usage{Steps: 2, PromptTokens: 10, CompletionTokens: 3}); err != nil {
		t.Fatal(err)
	}
	var status, conv string
	var steps int32
	if err := d.Pool.QueryRow(ctx, "SELECT status, conversation_id::text, steps FROM agent_run WHERE id = $1", run.ID).Scan(&status, &conv, &steps); err != nil {
		t.Fatal(err)
	}
	if status != "waiting" || conv != "018f3e1a-0000-7000-8000-00000000d001" || steps != 2 {
		t.Fatalf("after wait: status=%s conv=%s steps=%d", status, conv, steps)
	}
	// 不再 pending：续租与成功落账都不落。
	if ok, _ := store.Renew(ctx, run, time.Minute); ok {
		t.Fatal("renew must fail once the run left pending")
	}
	if err := store.Succeed(ctx, run, "", runner.Outcome{Result: "done"}, runner.Usage{}); err != nil {
		t.Fatal(err)
	}
	if err := d.Pool.QueryRow(ctx, "SELECT status FROM agent_run WHERE id = $1", run.ID).Scan(&status); err != nil || status != "waiting" {
		t.Fatalf("fenced succeed must not land: %s %v", status, err)
	}
	// core 裁决后回到 pending：重新领取（attempts +1），成功落账带累计用量与结束时间。
	if _, err := d.Pool.Exec(ctx, "UPDATE agent_run SET status = 'pending', next_time = now(), decision = '{\"toolCallId\":\"x\",\"approved\":true}' WHERE id = $1", run.ID); err != nil {
		t.Fatal(err)
	}
	again, err := store.Claim(ctx, 5, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	var mine *runner.Run
	for _, r := range again {
		if r.ID == run.ID {
			mine = r
		}
	}
	if mine == nil || mine.Attempts != 2 || mine.ConversationID == "" {
		t.Fatalf("reclaim = %+v", again)
	}
	if err := store.Succeed(ctx, mine, "", runner.Outcome{
		Result: "全部完成", Structured: json.RawMessage(`{"ok":true}`),
		Verification: &biz.Verification{Status: biz.VerifyUnverified, Issues: []string{"原因是日志未轮转"}},
	}, runner.Usage{Steps: 1, PromptTokens: 5, CompletionTokens: 2}); err != nil {
		t.Fatal(err)
	}
	var result string
	var prompt int64
	var finish *time.Time
	if err := d.Pool.QueryRow(ctx, "SELECT status, result, prompt_tokens, finish_time, decision IS NULL FROM agent_run WHERE id = $1", run.ID).Scan(&status, &result, &prompt, &finish, new(bool)); err != nil {
		t.Fatal(err)
	}
	if status != "succeeded" || result != "全部完成" || prompt != 15 || finish == nil {
		t.Fatalf("after succeed: status=%s result=%s prompt=%d finish=%v", status, result, prompt, finish)
	}
	var verifyStatus, verifyIssues string
	if err := d.Pool.QueryRow(ctx, "SELECT verify_status, verify_issues::text FROM agent_run WHERE id = $1", run.ID).Scan(&verifyStatus, &verifyIssues); err != nil {
		t.Fatal(err)
	}
	if verifyStatus != "unverified" || !strings.Contains(verifyIssues, "日志未轮转") {
		t.Fatalf("verification must be stored: %s %s", verifyStatus, verifyIssues)
	}
	// 放弃：failed 带原因。
	other := more[0]
	if err := store.Drop(ctx, other, "budget"); err != nil {
		t.Fatal(err)
	}
	var reason string
	if err := d.Pool.QueryRow(ctx, "SELECT status, last_error FROM agent_run WHERE id = $1", other.ID).Scan(&status, &reason); err != nil || status != "failed" || reason != "budget" {
		t.Fatalf("after drop: %s %s %v", status, reason, err)
	}
}
