//go:build integration

package data

import (
	"context"
	"testing"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/notify"
)

// TestIntegration_TelecomChannelRoundTrip 短信 / 语音渠道落库再读出：配置原样、has_sign_secret 反映回调令牌是否配置、
// 清除令牌后变回 false；密钥与令牌不随读路径返回。
func TestIntegration_TelecomChannelRoundTrip(t *testing.T) {
	d := newIntegrationNotifyData(t)
	repo := NewChannelRepo(d, newTestSecretBox(t))
	ctx := context.Background()
	now := time.Now().UTC()
	voice := &biz.Channel{
		ID: "018f3e1a-0161-7000-8000-0000000000c1", BizID: "default", Type: biz.ChannelTypeVoice, Name: "voice-it", Enabled: true,
		Secret: "secret-key", SignSecret: "cb_0123456789abcdefghijklmnopqrstuv", CreateTime: now, UpdateTime: now,
		Config: &biz.ChannelConfig{Telecom: &biz.TelecomConfig{
			Provider: "tencent", AccessKeyID: "SECRETID_TEST", Region: "ap-guangzhou", AppID: "1400000000", TemplateCode: "20001",
			Params:      []biz.TelecomParam{{Name: "title", Source: "title", MaxLen: 20}, {Name: "host", Source: "payload:labels.host"}},
			CountryCode: "86", PlayTimes: 2, AckKey: "1", Redial: 2, RedialIntervalS: 60,
			DailyLimit: 500, RecipientIntervalS: 120, RecipientHourlyLimit: 10,
		}},
	}
	if err := repo.CreateChannel(ctx, voice); err != nil {
		t.Fatalf("CreateChannel(voice): %v", err)
	}
	got, err := repo.GetChannel(ctx, voice.ID)
	if err != nil {
		t.Fatalf("GetChannel: %v", err)
	}
	if !got.HasSignSecret || got.Secret != "" || got.SignSecret != "" {
		t.Fatalf("read path = has_sign %v secret %q sign %q", got.HasSignSecret, got.Secret, got.SignSecret)
	}
	c := got.Config.Telecom
	if c == nil || c.Provider != "tencent" || c.AckKey != "1" || c.Redial != 2 || len(c.Params) != 2 || c.Params[1].Source != "payload:labels.host" ||
		c.DailyLimit != 500 || c.RecipientIntervalS != 120 || c.RecipientHourlyLimit != 10 {
		t.Fatalf("telecom config round trip = %+v", c)
	}
	clear := ""
	if err := repo.UpdateChannel(ctx, voice.ID, biz.ChannelUpdate{SignSecret: &clear}); err != nil {
		t.Fatalf("UpdateChannel(clear token): %v", err)
	}
	if got, err = repo.GetChannel(ctx, voice.ID); err != nil || got.HasSignSecret {
		t.Fatalf("after clearing token: has_sign = %v, err = %v", got.HasSignSecret, err)
	}
	list, _, err := repo.ListChannels(ctx, biz.ChannelFilter{}, 1, 10)
	if err != nil || len(list) != 1 || list[0].Config.Telecom == nil {
		t.Fatalf("ListChannels = %+v, %v", list, err)
	}
}

// TestIntegration_ReceiptActionsAndRecall 回执的动作领取与回写、事件撤回、任务回执回填。
func TestIntegration_ReceiptActionsAndRecall(t *testing.T) {
	d := newIntegrationNotifyData(t)
	ctx := context.Background()
	if _, err := d.Pool.Exec(ctx, "TRUNCATE TABLE notify_receipt, notify_recall"); err != nil {
		t.Fatalf("truncate: %v", err)
	}
	t.Cleanup(func() { _, _ = d.Pool.Exec(context.Background(), "TRUNCATE TABLE notify_receipt, notify_recall") })
	const (
		dispatchA = "018f3e1a-0161-7000-8000-0000000000d1"
		dispatchB = "018f3e1a-0161-7000-8000-0000000000d2"
		eventA    = "018f3e1a-0161-7000-8000-0000000000e1"
		eventB    = "018f3e1a-0161-7000-8000-0000000000e2"
		channel   = "018f3e1a-0161-7000-8000-0000000000c1"
		user      = "018f3e1a-0161-7000-8000-0000000000a1"
	)
	insert := func(id, dispatch, event, bizID string, userID any, kind int, action string, age time.Duration) {
		t.Helper()
		if _, err := d.Pool.Exec(ctx,
			`INSERT INTO notify_receipt (id, dispatch_id, event_id, channel_id, biz_id, user_id, recipient, kind, result, digit, action, create_time)
			 VALUES ($1,$2,$3,$4,$5,$6,'+8613800138000',$7,$8,$9,$10, now() - $11::interval)`,
			id, dispatch, event, channel, bizID, userID, kind, map[int]int{1: 1, 2: 0}[kind], map[int]string{1: "", 2: "1"}[kind], action, age); err != nil {
			t.Fatalf("seed receipt %s: %v", id, err)
		}
	}
	insert("018f3e1a-0161-7000-8000-000000000001", dispatchA, eventA, "monitor", user, 1, "", 3*time.Minute)
	insert("018f3e1a-0161-7000-8000-000000000002", dispatchA, eventA, "monitor", user, 2, "ack", 2*time.Minute)
	insert("018f3e1a-0161-7000-8000-000000000003", dispatchB, eventB, "monitor", nil, 2, "ack", time.Minute)
	insert("018f3e1a-0161-7000-8000-000000000004", "018f3e1a-0161-7000-8000-0000000000d3", eventB, "other", user, 2, "ack", time.Minute)

	repo := NewReceiptRepo(d)
	pending, err := repo.ListPendingActions(ctx, "monitor", biz.ReceiptActionAck, 10)
	if err != nil || len(pending) != 2 {
		t.Fatalf("ListPendingActions = %d rows, %v; want 2 (own biz, action rows only)", len(pending), err)
	}
	// 按到达时间升序；可空的用户列读成空串。
	if pending[0].DispatchID != dispatchA || pending[0].UserID != user || pending[1].UserID != "" || pending[0].Digit != "1" {
		t.Fatalf("pending = %+v / %+v", pending[0], pending[1])
	}
	// 回写只成功一次（多实例同时处理同一条）。
	if ok, err := repo.MarkHandled(ctx, pending[0].ID, "已认领"); err != nil || !ok {
		t.Fatalf("MarkHandled = %v, %v", ok, err)
	}
	if ok, err := repo.MarkHandled(ctx, pending[0].ID, "又一次"); err != nil || ok {
		t.Fatalf("second MarkHandled = %v, %v; want false", ok, err)
	}
	if pending, err = repo.ListPendingActions(ctx, "monitor", biz.ReceiptActionAck, 10); err != nil || len(pending) != 1 {
		t.Fatalf("after handling: %d pending, %v", len(pending), err)
	}

	// 任务回执回填：一次取回，各自按时间升序。
	receipts, err := NewDispatchRepo(d).ReceiptsOf(ctx, []string{dispatchA, dispatchB, "018f3e1a-0161-7000-8000-0000000000ff"})
	if err != nil || len(receipts[dispatchA]) != 2 || len(receipts[dispatchB]) != 1 || len(receipts) != 2 {
		t.Fatalf("ReceiptsOf = %v, %v", receipts, err)
	}
	a := receipts[dispatchA]
	if a[0].Kind != biz.ReceiptKindStatus || a[1].Kind != biz.ReceiptKindKeypress || a[1].HandledTime == nil || a[1].HandleNote != "已认领" {
		t.Fatalf("receipts of A = %+v / %+v", a[0], a[1])
	}

	// 撤回：重复登记不报错、不改原因。
	if err := repo.RecallEvents(ctx, []string{eventA, eventB}, biz.RecallAcked); err != nil {
		t.Fatalf("RecallEvents: %v", err)
	}
	if err := repo.RecallEvents(ctx, []string{eventA}, biz.RecallResolved); err != nil {
		t.Fatalf("RecallEvents(again): %v", err)
	}
	var n int
	var reason string
	if err := d.Pool.QueryRow(ctx, "SELECT count(*), min(reason) FROM notify_recall").Scan(&n, &reason); err != nil || n != 2 || reason != biz.RecallAcked {
		t.Fatalf("notify_recall = %d rows, reason %q, err %v", n, reason, err)
	}
}
