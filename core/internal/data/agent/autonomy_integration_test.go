//go:build integration

package data

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/agent"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	"github.com/lanyulei/reborn/backend/kit/aicontract"
	"github.com/lanyulei/reborn/backend/kit/operator"
	"github.com/lanyulei/reborn/backend/kit/txrun"
)

// 自主闭环的落库：定义的自动放行清单与通知设置往返；事件流触发器在一个事务里推进游标并入队（去重、记触发时间、
// fire 出错的跳过且不回滚别的）；运行通知按「状态变了且没通知过」领取，裁决后再次挂起重新通知，失败计数与放弃。
func TestIntegration_AgentAutonomy(t *testing.T) {
	d := newIntegrationAgentData(t)
	ctx := operator.WithID(context.Background(), testOperatorID)
	if _, err := d.Pool.Exec(ctx, "TRUNCATE TABLE agent_run, agent_trigger, agent_definition, assistant_conversation"); err != nil {
		t.Fatal(err)
	}
	defs, triggers, runs := NewDefinitionRepo(d), NewTriggerRepo(d), NewRunRepo(d)
	txs := basedata.NewTxManager(d)
	const (
		agentID = "018f3e1a-0000-7000-8000-00000000a101"
		userID  = "018f3e1a-0000-7000-8000-00000000c101"
		notify  = "018f3e1a-0000-7000-8000-00000000c102"
		ack     = "MonitorAlertService_AckAlert"
	)
	def := &biz.Definition{
		ID: agentID, Name: "triage", Title: "初判", UserID: userID, Tools: []string{"T_Read", ack}, MCPServers: []string{}, WritePolicy: "propose",
		MaxSteps: 10, RunTimeoutSeconds: 120, AutoTools: []string{ack}, NotifyUserIDs: []string{notify}, NotifyEvents: []string{biz.RunFailed, biz.RunWaiting},
	}
	if err := defs.Create(ctx, def); err != nil {
		t.Fatal(err)
	}
	got, err := defs.Get(ctx, agentID)
	if err != nil || !slices.Equal(got.AutoTools, []string{ack}) || !slices.Equal(got.NotifyUserIDs, []string{notify}) || !slices.Equal(got.NotifyEvents, []string{biz.RunFailed, biz.RunWaiting}) {
		t.Fatalf("Get = %+v, %v", got, err)
	}
	err = defs.Mutate(ctx, agentID, func(cur *biz.Definition) (*biz.DefinitionMutation, error) {
		next := *cur
		next.Enabled, next.AutoTools, next.NotifyEvents = true, []string{}, []string{biz.RunSucceeded}
		return &biz.DefinitionMutation{Next: &next}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if got, _ = defs.Get(ctx, agentID); len(got.AutoTools) != 0 || !slices.Equal(got.NotifyEvents, []string{biz.RunSucceeded}) || !got.Enabled {
		t.Fatalf("after mutate = %+v", got)
	}

	// ---- 事件流触发器 ----
	const (
		trigA = "018f3e1a-0000-7000-8000-00000000d101"
		trigB = "018f3e1a-0000-7000-8000-00000000d102"
		evt1  = "018f3e1a-0000-7000-8000-00000000e101"
	)
	for _, id := range []string{trigA, trigB} {
		if err := triggers.Create(ctx, &biz.Trigger{ID: id, AgentID: agentID, Name: id[len(id)-4:], Kind: biz.TriggerAlert, Prompt: "p", CooldownSeconds: 60, Enabled: true}); err != nil {
			t.Fatal(err)
		}
	}
	// 另一种类型与停用的触发器不被领取。
	if err := triggers.Create(ctx, &biz.Trigger{ID: "018f3e1a-0000-7000-8000-00000000d103", AgentID: agentID, Name: "t", Kind: biz.TriggerTicket, Prompt: "p", CooldownSeconds: 60, Enabled: true}); err != nil {
		t.Fatal(err)
	}
	if err := triggers.Create(ctx, &biz.Trigger{ID: "018f3e1a-0000-7000-8000-00000000d104", AgentID: agentID, Name: "off", Kind: biz.TriggerAlert, Prompt: "p", CooldownSeconds: 60}); err != nil {
		t.Fatal(err)
	}
	pos := time.Now().Add(-time.Minute).Truncate(time.Microsecond)
	seen := 0
	n, err := triggers.FireFeed(ctx, biz.TriggerAlert, 10, func(ft *biz.FeedTrigger) (*biz.FeedFire, error) {
		seen++
		if ft.Cursor != nil || ft.AgentName != "triage" {
			t.Errorf("first claim: cursor %v agent %q", ft.Cursor, ft.AgentName)
		}
		return &biz.FeedFire{Cursor: biz.FeedCursor{Time: pos}}, nil
	})
	if err != nil || n != 0 || seen != 2 {
		t.Fatalf("positioning: n=%d seen=%d err=%v", n, seen, err)
	}
	evTime := time.Now().Truncate(time.Microsecond)
	n, err = triggers.FireFeed(ctx, biz.TriggerAlert, 10, func(ft *biz.FeedTrigger) (*biz.FeedFire, error) {
		if ft.Cursor == nil || !ft.Cursor.Time.Equal(pos) || ft.Cursor.ID != "" {
			t.Errorf("cursor must round-trip: %+v", ft.Cursor)
		}
		if ft.Trigger.ID == trigB {
			return nil, errors.New("feed down")
		}
		return &biz.FeedFire{
			Cursor: biz.FeedCursor{Time: evTime, ID: evt1},
			Run: &biz.Run{
				ID: "018f3e1a-0000-7000-8000-00000000f101", AgentID: agentID, TriggerID: trigA, Kind: biz.TriggerAlert, Prompt: "初判",
				AnchorType: "alert", AnchorID: evt1, DedupKey: "alert:" + evt1 + ":" + trigA,
			},
		}, nil
	})
	if n != 1 || err == nil {
		t.Fatalf("firing: n=%d err=%v (one trigger fires, the other reports its error)", n, err)
	}
	a, _ := triggers.Get(ctx, trigA)
	if a.LastFireTime == nil {
		t.Fatal("a fired trigger must record its fire time")
	}
	var cursorID string
	var cursorTime time.Time
	if err := d.Pool.QueryRow(ctx, "SELECT cursor_time, cursor_id::text FROM agent_trigger WHERE id = $1", trigA).Scan(&cursorTime, &cursorID); err != nil || cursorID != evt1 || !cursorTime.Equal(evTime) {
		t.Fatalf("cursor = %v %s, %v", cursorTime, cursorID, err)
	}
	if b, _ := triggers.Get(ctx, trigB); b.LastFireTime != nil {
		t.Fatal("a trigger whose feed failed must be left alone")
	}
	// 同一事件再入队：去重，不算触发。
	n, _ = triggers.FireFeed(ctx, biz.TriggerAlert, 10, func(ft *biz.FeedTrigger) (*biz.FeedFire, error) {
		if ft.Trigger.ID != trigA {
			return nil, nil
		}
		return &biz.FeedFire{Cursor: *ft.Cursor, Run: &biz.Run{
			ID: "018f3e1a-0000-7000-8000-00000000f102", AgentID: agentID, TriggerID: trigA, Kind: biz.TriggerAlert, Prompt: "初判",
			AnchorType: "alert", AnchorID: evt1, DedupKey: "alert:" + evt1 + ":" + trigA,
		}}, nil
	})
	if n != 0 {
		t.Fatalf("duplicate event must not enqueue again, got %d", n)
	}
	run, err := runs.Get(ctx, "018f3e1a-0000-7000-8000-00000000f101")
	if err != nil || run.Kind != biz.TriggerAlert || run.AnchorID != evt1 {
		t.Fatalf("run = %+v, %v", run, err)
	}

	// ---- 运行通知 ----
	claim := func(exclude ...string) *biz.Run {
		t.Helper()
		var out *biz.Run
		if err := txs.WithinTx(ctx, func(tx txrun.Tx) error {
			var err error
			out, err = runs.ClaimNotifyTx(ctx, tx, time.Hour, exclude)
			return err
		}); err != nil {
			t.Fatal(err)
		}
		return out
	}
	if r := claim(); r != nil {
		t.Fatalf("a pending run is not due for notification: %+v", r)
	}
	if _, err := d.Pool.Exec(ctx, `UPDATE agent_run SET status = 'waiting', pending_tool = '{"id":"tc1","tool":"T_Write"}', update_time = now() WHERE id = $1`, run.ID); err != nil {
		t.Fatal(err)
	}
	// 领取后事务回滚：标记没有落下，可以再领。
	_ = txs.WithinTx(ctx, func(tx txrun.Tx) error {
		if r, err := runs.ClaimNotifyTx(ctx, tx, time.Hour, nil); err != nil || r == nil {
			t.Fatalf("claim = %+v, %v", r, err)
		}
		return errors.New("notify failed")
	})
	if dropped, err := runs.RecordNotifyFailure(ctx, run.ID, biz.RunWaiting, 3, 0); err != nil || dropped {
		t.Fatalf("first failure: dropped=%v err=%v", dropped, err)
	}
	if r := claim(run.ID); r != nil {
		t.Fatal("excluded run must not be claimed")
	}
	r := claim()
	if r == nil || r.ID != run.ID || r.Status != biz.RunWaiting || r.NotifyAttempts != 1 || r.AgentName != "triage" {
		t.Fatalf("claim after a failure = %+v", r)
	}
	if again := claim(); again != nil {
		t.Fatal("a notified status must not be claimed twice")
	}
	// 裁决 → 回到 pending 并清掉标记；再次挂起会重新通知。
	if ok, err := runs.Decide(ctx, run.ID, aicontract.AgentRunDecision{ToolCallID: "tc1", Approved: true}, userID); err != nil || !ok {
		t.Fatalf("Decide = %v, %v", ok, err)
	}
	if _, err := d.Pool.Exec(ctx, `UPDATE agent_run SET status = 'waiting', pending_tool = '{"id":"tc2","tool":"T_Write"}', update_time = now() WHERE id = $1`, run.ID); err != nil {
		t.Fatal(err)
	}
	if r := claim(); r == nil || r.NotifyAttempts != 0 {
		t.Fatalf("waiting again after a decision must notify again: %+v", r)
	}
	// 结束：新状态再通知一次；连续失败到上限即放弃。
	if _, err := d.Pool.Exec(ctx, `UPDATE agent_run SET status = 'failed', finish_time = now(), update_time = now(), verify_status = 'unverified', verify_issues = '["x"]' WHERE id = $1`, run.ID); err != nil {
		t.Fatal(err)
	}
	for i := range 2 {
		if dropped, err := runs.RecordNotifyFailure(ctx, run.ID, biz.RunFailed, 2, 0); err != nil || dropped != (i == 1) {
			t.Fatalf("failure #%d: dropped=%v err=%v", i+1, dropped, err)
		}
	}
	if r := claim(); r != nil {
		t.Fatalf("a dropped notification must not be claimed: %+v", r)
	}
	// 状态已经往前走了的失败不记账。
	if dropped, err := runs.RecordNotifyFailure(ctx, run.ID, biz.RunWaiting, 2, 0); err != nil || dropped {
		t.Fatalf("stale failure: dropped=%v err=%v", dropped, err)
	}
	if got, _ := runs.Get(ctx, run.ID); got.VerifyStatus != "unverified" || !slices.Equal(got.VerifyIssues, []string{"x"}) {
		t.Fatalf("verification columns must be readable: %+v", got)
	}
	// 超出时间窗的不领。
	if _, err := d.Pool.Exec(ctx, `UPDATE agent_run SET notified_status = '', notify_after = NULL, update_time = now() - interval '2 hours' WHERE id = $1`, run.ID); err != nil {
		t.Fatal(err)
	}
	if r := claim(); r != nil {
		t.Fatalf("runs outside the window are not notified: %+v", r)
	}
}
