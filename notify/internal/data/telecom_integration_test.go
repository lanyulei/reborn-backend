//go:build integration

package data

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lanyulei/reborn/backend/kit/idgen"
	"github.com/lanyulei/reborn/backend/kit/notifycontract"
	"github.com/lanyulei/reborn/backend/notify/internal/biz"
)

const (
	idChanSMS1   = "018f3e1a-0b01-7000-8000-0000000000a1"
	idChanSMS2   = "018f3e1a-0b01-7000-8000-0000000000a2"
	idChanVoice  = "018f3e1a-0b01-7000-8000-0000000000b1"
	idChanVoice2 = "018f3e1a-0b01-7000-8000-0000000000b2"
	idRouteTel   = "018f3e1a-0b02-7000-8000-0000000000a1"
	idUserBob    = "018f3e1a-0b06-7000-8000-0000000000a2"
	telPhone     = "+8613800138000"
	telCallback  = "callback-token-0123456789abcdef"
)

func newID(t testing.TB) string {
	t.Helper()
	id, err := idgen.NewID()
	if err != nil {
		t.Fatal(err)
	}
	return id
}

// newTelecomData 清库（含短信 / 语音的运行表）。
func newTelecomData(t *testing.T) *Data {
	t.Helper()
	d := newIntegrationData(t)
	if _, err := d.Pool.Exec(context.Background(),
		"TRUNCATE TABLE notify_recipient_gate, notify_channel_usage, notify_receipt, notify_recall, notify_call_ref"); err != nil {
		t.Fatalf("truncate telecom tables: %v", err)
	}
	return d
}

// seedTelecom 两个短信渠道、两个语音渠道（第一个开了按键认领与重拨 2 次）、一条绑了全部四个渠道的路由
// （固定号码写了两遍 + 订阅）、两个有手机号的用户（alice 订阅了短信与语音，号码与固定号码相同）。
func seedTelecom(t *testing.T, d *Data) {
	t.Helper()
	ctx := context.Background()
	box := testBox(t)
	seal := func(s string) []byte {
		raw, err := box.Seal(s)
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}
	exec := func(sql string, args ...any) {
		t.Helper()
		if _, err := d.Pool.Exec(ctx, sql, args...); err != nil {
			t.Fatalf("seed: %v\n%s", err, sql)
		}
	}
	sms := `{"provider":"aliyun","access_key_id":"ak","sign_name":"平台","template_code":"SMS_1","params":[{"name":"title","source":"title"}],"country_code":"86","recipient_interval_s":300}`
	voice := `{"provider":"aliyun","access_key_id":"ak","template_code":"TTS_1","country_code":"86","play_times":2,"ack_key":"1","redial":2,"redial_interval_s":60,"recipient_interval_s":300}`
	voice2 := `{"provider":"aliyun","access_key_id":"ak","template_code":"TTS_1","country_code":"86","play_times":2}`
	exec(`INSERT INTO notify_channel (id, biz_id, type, name, config, secret, sign_secret, rate_limit, enabled) VALUES
		($1, 'default', 'sms', 'sms-1', $5, $9, NULL, '{"qps":0,"burst":0}', true),
		($2, 'default', 'sms', 'sms-2', $5, $9, NULL, '{"qps":0,"burst":0}', true),
		($3, 'default', 'voice', 'voice-1', $6, $9, $8, '{"qps":0,"burst":0}', true),
		($4, 'default', 'voice', 'voice-2', $7, $9, $8, '{"qps":0,"burst":0}', true)`,
		idChanSMS1, idChanSMS2, idChanVoice, idChanVoice2, sms, voice, voice2, seal(telCallback), seal("sk"))
	exec(`INSERT INTO notify_route (id, biz_id, event_pattern, severity_min, tag_match, priority, channel_ids, recipient_policy, aggregate_window_s, suppress_threshold, suppress_duration_m, enabled) VALUES
		($1, 'default', 'monitor.*', 1, NULL, 5, $2::uuid[], '{"fixed":["138 0013 8000","+86 138-0013-8000"],"subscription":true}', 0, 500, 30, true)`,
		idRouteTel, []string{idChanSMS1, idChanSMS2, idChanVoice, idChanVoice2})
	exec(`INSERT INTO "system_user" (id, username, password, nickname, email, phone, status) VALUES
		($1, 'alice', 'x', 'Alice', 'alice@example.com', '13800138000', 1),
		($2, 'bob', 'x', 'Bob', NULL, '139-0013-9000', 1)`, idUser, idUserBob)
	exec(`INSERT INTO notify_subscription (id, user_id, biz_id, event_pattern, channel_prefs, enabled) VALUES
		($1, $2, 'default', 'monitor.*', '{"sms":true,"voice":true}', true)`, idSub, idUser)
	exec(`INSERT INTO notify_cfg_version (table_name, version) VALUES ('notify_channel', 3), ('notify_route', 1)`)
}

func TestIntegration_TelecomQuota(t *testing.T) {
	d := newTelecomData(t)
	repo := NewTelecomRepo(d)
	ctx := context.Background()
	var ok atomic.Int32
	var wg sync.WaitGroup
	for range 50 {
		wg.Go(func() {
			got, err := repo.ReserveQuota(ctx, idChanSMS1, 10)
			if err != nil {
				t.Errorf("ReserveQuota: %v", err)
			}
			if got {
				ok.Add(1)
			}
		})
	}
	wg.Wait()
	if ok.Load() != 10 || count(t, d, "SELECT sent FROM notify_channel_usage WHERE channel_id = $1", idChanSMS1) != 10 {
		t.Fatalf("reserved = %d, want exactly 10", ok.Load())
	}
	if got, _ := repo.ReserveQuota(ctx, idChanSMS1, 10); got {
		t.Fatal("quota exhausted: must refuse")
	}
	if err := repo.RefundQuota(ctx, idChanSMS1); err != nil {
		t.Fatal(err)
	}
	if got, err := repo.ReserveQuota(ctx, idChanSMS1, 10); err != nil || !got {
		t.Fatalf("after refund: %v, %v", got, err)
	}
	// 渠道之间互不影响；limit=0 不限（仍计数）。
	for i := range 25 {
		if got, err := repo.ReserveQuota(ctx, idChanSMS2, 0); err != nil || !got {
			t.Fatalf("unlimited reserve %d: %v, %v", i, got, err)
		}
	}
	if count(t, d, "SELECT sent FROM notify_channel_usage WHERE channel_id = $1", idChanSMS2) != 25 {
		t.Fatal("unlimited channels still count usage")
	}
	// 没有行时退回不报错、不出现负数。
	if err := repo.RefundQuota(ctx, idChanVoice); err != nil || count(t, d, "SELECT count(*) FROM notify_channel_usage WHERE sent < 0") != 0 {
		t.Fatalf("refund without usage: %v", err)
	}
}

func TestIntegration_TelecomAdmit(t *testing.T) {
	d := newTelecomData(t)
	repo := NewTelecomRepo(d)
	ctx := context.Background()
	admit := func(typ, phone, event string, interval, hourly int32) biz.TelecomVerdict {
		t.Helper()
		v, err := repo.Admit(ctx, typ, phone, event, interval, hourly)
		if err != nil {
			t.Fatalf("Admit: %v", err)
		}
		return v
	}
	e1, e2, e3 := newID(t), newID(t), newID(t)
	if admit("voice", telPhone, e1, 60, 0) != biz.TelecomAdmitted {
		t.Fatal("first call must be admitted")
	}
	if admit("voice", telPhone, e2, 60, 0) != biz.TelecomThrottled {
		t.Fatal("a different event within the interval must be throttled")
	}
	// 同一事件的再次外呼（重试 / 重拨）不受间隔限制；短信与语音分开计；别的号码不受影响。
	if admit("voice", telPhone, e1, 60, 0) != biz.TelecomAdmitted || admit("sms", telPhone, e2, 60, 0) != biz.TelecomAdmitted ||
		admit("voice", "+8613900139000", e2, 60, 0) != biz.TelecomAdmitted {
		t.Fatal("same event / other type / other number must be admitted")
	}
	// 间隔过去之后放行。
	if _, err := d.Pool.Exec(ctx, "UPDATE notify_recipient_gate SET last_time = now() - interval '61 seconds' WHERE channel_type = 'voice' AND recipient = $1", telPhone); err != nil {
		t.Fatal(err)
	}
	if admit("voice", telPhone, e2, 60, 0) != biz.TelecomAdmitted {
		t.Fatal("after the interval the next event must be admitted")
	}

	// 并发：20 个不同事件同时通知同一个号码，恰好放行 1 个。
	const racePhone = "+8613700137000"
	var admitted atomic.Int32
	var wg sync.WaitGroup
	for range 20 {
		event := newID(t)
		wg.Go(func() {
			v, err := repo.Admit(ctx, "voice", racePhone, event, 60, 0)
			if err != nil {
				t.Errorf("Admit: %v", err)
			}
			if v == biz.TelecomAdmitted {
				admitted.Add(1)
			}
		})
	}
	wg.Wait()
	if admitted.Load() != 1 {
		t.Fatalf("concurrent admits = %d, want exactly 1", admitted.Load())
	}

	// 每小时上限（不设间隔）：第 4 个被限；同一事件也计入上限；窗口满一小时重新计数。
	const hourPhone = "+8613600136000"
	for i := range 3 {
		if admit("sms", hourPhone, newID(t), 0, 3) != biz.TelecomAdmitted {
			t.Fatalf("hourly %d must be admitted", i)
		}
	}
	last := newID(t)
	if admit("sms", hourPhone, last, 0, 3) != biz.TelecomThrottled {
		t.Fatal("hourly limit reached: must be throttled")
	}
	if _, err := d.Pool.Exec(ctx, "UPDATE notify_recipient_gate SET hour_start = now() - interval '61 minutes' WHERE recipient = $1", hourPhone); err != nil {
		t.Fatal(err)
	}
	if admit("sms", hourPhone, last, 0, 3) != biz.TelecomAdmitted || count(t, d, "SELECT hour_count FROM notify_recipient_gate WHERE recipient = $1", hourPhone) != 1 {
		t.Fatal("a new hour window must start counting from 1")
	}

	// Revert：没发出去的那次不占间隔；但不能抹掉后来者。
	const revPhone = "+8613500135000"
	if admit("voice", revPhone, e1, 60, 5) != biz.TelecomAdmitted {
		t.Fatal("admit before revert")
	}
	if err := repo.Revert(ctx, "voice", revPhone, e1); err != nil {
		t.Fatal(err)
	}
	if count(t, d, "SELECT hour_count FROM notify_recipient_gate WHERE recipient = $1", revPhone) != 0 {
		t.Fatal("revert must give the hourly slot back")
	}
	if admit("voice", revPhone, e2, 60, 5) != biz.TelecomAdmitted {
		t.Fatal("after revert another event must be admitted")
	}
	if err := repo.Revert(ctx, "voice", revPhone, e1); err != nil { // e1 的迟到退回：这一行已经记着 e2
		t.Fatal(err)
	}
	if admit("voice", revPhone, e3, 60, 5) != biz.TelecomThrottled {
		t.Fatal("a late revert of an older event must not erase the newer admission")
	}

	// 撤回：不放行、不占名额（没有新行、已有行不变）。
	recalled := newID(t)
	if _, err := d.Pool.Exec(ctx, "INSERT INTO notify_recall (event_id, reason) VALUES ($1, 'acked')", recalled); err != nil {
		t.Fatal(err)
	}
	const freshPhone = "+8613400134000"
	if admit("voice", freshPhone, recalled, 60, 5) != biz.TelecomRecalled || count(t, d, "SELECT count(*) FROM notify_recipient_gate WHERE recipient = $1", freshPhone) != 0 {
		t.Fatal("a recalled event must not be admitted nor take a slot")
	}
	before := count(t, d, "SELECT hour_count FROM notify_recipient_gate WHERE recipient = $1 AND channel_type = 'voice'", revPhone)
	if admit("voice", revPhone, recalled, 0, 0) != biz.TelecomRecalled ||
		count(t, d, "SELECT hour_count FROM notify_recipient_gate WHERE recipient = $1 AND channel_type = 'voice'", revPhone) != before {
		t.Fatal("a recalled event must leave the existing gate row untouched")
	}
}

// telecomAdapter 假的短信 / 语音适配器：记录外呼，语音返回通话标识。
type telecomAdapter struct {
	mu    sync.Mutex
	sent  []biz.RenderedMessage
	fail  error
	calls atomic.Int32
}

func (a *telecomAdapter) Supports(channelType string) bool {
	return notifycontract.IsTelecomChannel(channelType)
}

func (a *telecomAdapter) Send(_ context.Context, _ *biz.Channel, msg biz.RenderedMessage) (biz.SendResult, error) {
	n := a.calls.Add(1)
	a.mu.Lock()
	defer a.mu.Unlock()
	a.sent = append(a.sent, msg)
	if a.fail != nil {
		return biz.SendResult{Retryable: true}, a.fail
	}
	return biz.SendResult{ProviderMsgID: "call-" + msg.DispatchID[len(msg.DispatchID)-6:] + "-" + string(rune('a'+n))}, nil
}

func newTelecomPipeline(t *testing.T, d *Data, adapter biz.ChannelSender) *pipeline {
	t.Helper()
	p := newPipeline(t, d, adapter)
	p.sender.WithTelecomGuard(NewTelecomRepo(d))
	return p
}

// 路由 + 发送端到端：同一个人从固定号码（两种写法）与订阅两条路径被选中、路由绑了两个短信渠道与两个语音渠道，
// 只生成一条短信任务、一条语音任务；紧接着的第二个事件被同号码间隔挡住，记为已跳过。
func TestIntegration_TelecomEndToEnd(t *testing.T) {
	d := newTelecomData(t)
	seedTelecom(t, d)
	ctx := context.Background()
	adapter := &telecomAdapter{}
	p := newTelecomPipeline(t, d, adapter)

	ev1 := newID(t)
	seedEvent(t, d, ev1, "monitor.alert", 3, "", nil)
	if n, err := p.router.RouteOnce(ctx, 100); err != nil || n != 1 {
		t.Fatalf("RouteOnce = %d, %v", n, err)
	}
	if count(t, d, "SELECT count(*) FROM notify_dispatch WHERE event_id = $1", ev1) != 2 {
		t.Fatalf("dispatches = %d, want 2 (one sms + one voice)", count(t, d, "SELECT count(*) FROM notify_dispatch WHERE event_id = $1", ev1))
	}
	if count(t, d, "SELECT count(*) FROM notify_dispatch WHERE event_id = $1 AND recipient = $2 AND user_id = $3 AND channel_id IN ($4, $5)",
		ev1, telPhone, idUser, idChanSMS1, idChanVoice) != 2 {
		t.Fatal("dispatches must go to the first channel of each type, carry the normalized number and the subscriber's user id")
	}
	if n, err := p.sender.SendOnce(ctx, 100); err != nil || n != 2 {
		t.Fatalf("SendOnce = %d, %v", n, err)
	}
	if adapter.calls.Load() != 2 || count(t, d, "SELECT count(*) FROM notify_dispatch WHERE event_id = $1 AND status = 3", ev1) != 2 {
		t.Fatalf("calls = %d", adapter.calls.Load())
	}
	for _, m := range adapter.sent {
		if m.Recipient != telPhone || m.DispatchID == "" {
			t.Fatalf("message = %+v", m)
		}
	}
	// 语音外呼成功：记下通话标识对照；两个渠道各占一次当日用量。
	if count(t, d, "SELECT count(*) FROM notify_call_ref WHERE channel_id = $1", idChanVoice) != 1 || count(t, d, "SELECT count(*) FROM notify_call_ref") != 1 {
		t.Fatal("exactly the voice dispatch records a call ref")
	}
	if count(t, d, "SELECT COALESCE(sum(sent), 0) FROM notify_channel_usage") != 2 {
		t.Fatal("usage must count the two sends")
	}

	// 第二个事件点名 bob 与 alice（alice 写了两遍：用户 ID + 号码字面量）：各一条短信一条语音，带各自的用户 ID。
	ev2 := newID(t)
	seedEvent(t, d, ev2, "monitor.alert", 3, "", `["`+idUserBob+`","`+idUser+`","138-0013-8000"]`)
	if _, err := p.router.RouteOnce(ctx, 100); err != nil {
		t.Fatal(err)
	}
	if count(t, d, "SELECT count(*) FROM notify_dispatch WHERE event_id = $1", ev2) != 4 ||
		count(t, d, "SELECT count(*) FROM notify_dispatch WHERE event_id = $1 AND recipient = '+8613900139000' AND user_id = $2", ev2, idUserBob) != 2 ||
		count(t, d, "SELECT count(*) FROM notify_dispatch WHERE event_id = $1 AND recipient = $2 AND user_id = $3", ev2, telPhone, idUser) != 2 {
		t.Fatalf("addressed event dispatches = %d", count(t, d, "SELECT count(*) FROM notify_dispatch WHERE event_id = $1", ev2))
	}
	if n, err := p.sender.SendOnce(ctx, 100); err != nil || n != 4 {
		t.Fatalf("SendOnce = %d, %v", n, err)
	}
	// alice 刚被通知过（间隔 300s）：她的两条记为已跳过——不外呼、不进死信、投递明细留一行、配额已退回；bob 的照发。
	if adapter.calls.Load() != 4 {
		t.Fatalf("calls = %d, want 4 (2 for the first event + 2 for bob)", adapter.calls.Load())
	}
	if count(t, d, "SELECT count(*) FROM notify_dispatch WHERE event_id = $1 AND recipient = $2 AND status = 6 AND next_retry_time IS NULL AND last_error LIKE 'skipped:%'", ev2, telPhone) != 2 {
		t.Fatal("alice's dispatches must be skipped")
	}
	if count(t, d, "SELECT count(*) FROM notify_dispatch WHERE event_id = $1 AND recipient <> $2 AND status = 3", ev2, telPhone) != 2 {
		t.Fatal("bob's dispatches must be sent")
	}
	if count(t, d, "SELECT count(*) FROM notify_dlq") != 0 {
		t.Fatal("skipped dispatches must not be dead-lettered")
	}
	if count(t, d, `SELECT count(*) FROM notify_delivery_log l JOIN notify_dispatch d ON d.id = l.dispatch_id
		WHERE d.event_id = $1 AND d.status = 6 AND NOT l.ok AND l.error LIKE 'skipped:%'`, ev2) != 2 {
		t.Fatal("each skipped dispatch must leave one delivery log row")
	}
	if count(t, d, "SELECT COALESCE(sum(sent), 0) FROM notify_channel_usage") != 4 {
		t.Fatalf("usage = %d, want 4 (skipped ones refunded)", count(t, d, "SELECT COALESCE(sum(sent), 0) FROM notify_channel_usage"))
	}
	// 已跳过是终态：不会再被声明。
	if n, _ := p.sender.SendOnce(ctx, 100); n != 0 {
		t.Fatalf("skipped dispatches must not be claimed again, got %d", n)
	}

	// 事件被撤回：任务记为已跳过。
	ev3 := newID(t)
	seedEvent(t, d, ev3, "monitor.alert", 3, "", `["`+idUserBob+`"]`)
	if _, err := p.router.RouteOnce(ctx, 100); err != nil {
		t.Fatal(err)
	}
	if _, err := d.Pool.Exec(ctx, "INSERT INTO notify_recall (event_id, reason) VALUES ($1, 'acked')", ev3); err != nil {
		t.Fatal(err)
	}
	if _, err := p.sender.SendOnce(ctx, 100); err != nil {
		t.Fatal(err)
	}
	if adapter.calls.Load() != 4 || count(t, d, "SELECT count(*) FROM notify_dispatch WHERE event_id = $1 AND status = 6 AND last_error LIKE '%recalled%'", ev3) != 2 {
		t.Fatal("recalled event must be skipped without calling out")
	}
}

// 发送失败：配额与同号码名额退回，任务按退避重试；当日配额用尽进死信。
func TestIntegration_TelecomFailureAndQuota(t *testing.T) {
	d := newTelecomData(t)
	seedTelecom(t, d)
	ctx := context.Background()
	if _, err := d.Pool.Exec(ctx, `UPDATE notify_route SET channel_ids = $1::uuid[] WHERE id = $2`, []string{idChanSMS1}, idRouteTel); err != nil {
		t.Fatal(err)
	}
	if _, err := d.Pool.Exec(ctx, `UPDATE notify_channel SET config = jsonb_set(config, '{daily_limit}', '1') WHERE id = $1`, idChanSMS1); err != nil {
		t.Fatal(err)
	}
	adapter := &telecomAdapter{fail: errors.New("provider unavailable")}
	p := newTelecomPipeline(t, d, adapter)
	ev1 := newID(t)
	seedEvent(t, d, ev1, "monitor.alert", 3, "", `["`+idUser+`"]`)
	if _, err := p.router.RouteOnce(ctx, 100); err != nil {
		t.Fatal(err)
	}
	if _, err := p.sender.SendOnce(ctx, 100); err != nil {
		t.Fatal(err)
	}
	if count(t, d, "SELECT count(*) FROM notify_dispatch WHERE event_id = $1 AND status = 4", ev1) != 1 ||
		count(t, d, "SELECT sent FROM notify_channel_usage WHERE channel_id = $1", idChanSMS1) != 0 ||
		count(t, d, "SELECT count(*) FROM notify_recipient_gate WHERE recipient = $1 AND last_time > now() - interval '1 hour'", telPhone) != 0 {
		t.Fatal("a failed send must give back the quota and the recipient slot, and be retried")
	}
	// 重试成功；随后 bob 的事件撞上当日配额（1）：进死信、不外呼。
	adapter.fail = nil
	if _, err := d.Pool.Exec(ctx, "UPDATE notify_dispatch SET next_retry_time = now() WHERE event_id = $1", ev1); err != nil {
		t.Fatal(err)
	}
	if _, err := p.sender.SendOnce(ctx, 100); err != nil || count(t, d, "SELECT count(*) FROM notify_dispatch WHERE event_id = $1 AND status = 3 AND attempts = 2", ev1) != 1 {
		t.Fatalf("retry must succeed: %v", err)
	}
	calls := adapter.calls.Load()
	ev2 := newID(t)
	seedEvent(t, d, ev2, "monitor.alert", 3, "", `["`+idUserBob+`"]`)
	if _, err := p.router.RouteOnce(ctx, 100); err != nil {
		t.Fatal(err)
	}
	if _, err := p.sender.SendOnce(ctx, 100); err != nil {
		t.Fatal(err)
	}
	if adapter.calls.Load() != calls || count(t, d, "SELECT count(*) FROM notify_dispatch WHERE event_id = $1 AND status = 5 AND last_error LIKE '%daily limit%'", ev2) != 1 ||
		count(t, d, "SELECT count(*) FROM notify_dlq WHERE event_id = $1", ev2) != 1 || count(t, d, "SELECT sent FROM notify_channel_usage WHERE channel_id = $1", idChanSMS1) != 1 {
		t.Fatal("over-quota dispatch must be dead-lettered without calling out")
	}
}

// voiceCall 路由并发出一通语音外呼，返回任务 ID 与通话标识。
func voiceCall(t *testing.T, d *Data, p *pipeline, recipients string) (eventID, dispatchID, callID string) {
	t.Helper()
	ctx := context.Background()
	eventID = newID(t)
	seedEvent(t, d, eventID, "monitor.alert", 3, "", recipients)
	if _, err := p.router.RouteOnce(ctx, 100); err != nil {
		t.Fatal(err)
	}
	if _, err := p.sender.SendOnce(ctx, 100); err != nil {
		t.Fatal(err)
	}
	if err := d.Pool.QueryRow(ctx,
		`SELECT d.id::text, r.provider_msg_id FROM notify_dispatch d JOIN notify_call_ref r ON r.dispatch_id = d.id WHERE d.event_id = $1 AND d.status = 3`,
		eventID).Scan(&dispatchID, &callID); err != nil {
		t.Fatalf("voice call was not sent: %v", err)
	}
	return eventID, dispatchID, callID
}

func TestIntegration_TelecomReceipts(t *testing.T) {
	d := newTelecomData(t)
	seedTelecom(t, d)
	ctx := context.Background()
	if _, err := d.Pool.Exec(ctx, `UPDATE notify_route SET channel_ids = $1::uuid[], recipient_policy = '{}' WHERE id = $2`, []string{idChanVoice}, idRouteTel); err != nil {
		t.Fatal(err)
	}
	// 同号码间隔关掉：本用例连续给同一个人打多通电话。
	if _, err := d.Pool.Exec(ctx, `UPDATE notify_channel SET config = config - 'recipient_interval_s'`); err != nil {
		t.Fatal(err)
	}
	p := newTelecomPipeline(t, d, &telecomAdapter{})
	repo := NewTelecomRepo(d)
	plan := biz.ReceiptPlan{AckKey: "1", RedialMax: 2, RedialInterval: time.Minute, CountryCode: "86"}
	record := func(channelID string, r biz.Receipt, pl biz.ReceiptPlan) biz.ReceiptOutcome {
		t.Helper()
		out, err := repo.Record(ctx, channelID, r, pl)
		if err != nil {
			t.Fatalf("Record: %v", err)
		}
		return out
	}
	noAnswer := func(dispatchID string) biz.Receipt {
		return biz.Receipt{DispatchID: dispatchID, Kind: notifycontract.ReceiptKindStatus, Result: notifycontract.ReceiptNoAnswer, Code: "200005", Detail: "用户无应答", Callee: "13800138000", ProviderMsgID: "x"}
	}
	alice := `["` + idUser + `"]`

	// 没接到 → 生成一条重拨；同一回执重复推送不再生成。
	ev, dsp, _ := voiceCall(t, d, p, alice)
	if out := record(idChanVoice, noAnswer(dsp), plan); !out.Recorded || !out.Redialed || out.Ack {
		t.Fatalf("first no-answer = %+v", out)
	}
	if out := record(idChanVoice, noAnswer(dsp), plan); out.Recorded || out.Redialed {
		t.Fatalf("duplicate receipt = %+v", out)
	}
	if count(t, d, "SELECT count(*) FROM notify_dispatch WHERE event_id = $1", ev) != 2 || count(t, d, "SELECT count(*) FROM notify_receipt WHERE dispatch_id = $1", dsp) != 1 {
		t.Fatal("exactly one redial and one receipt")
	}
	var (
		redialID, sendKey, userID string
		raw                       []byte
		future                    bool
	)
	if err := d.Pool.QueryRow(ctx,
		`SELECT id::text, send_key, COALESCE(user_id::text, ''), content, next_retry_time > now() + interval '50 seconds'
		 FROM notify_dispatch WHERE event_id = $1 AND id <> $2 AND status = 1 AND attempts = 0 AND channel_id = $3 AND recipient = $4`,
		ev, dsp, idChanVoice, telPhone).Scan(&redialID, &sendKey, &userID, &raw, &future); err != nil {
		t.Fatalf("redial dispatch: %v", err)
	}
	var content biz.DispatchContent
	if err := json.Unmarshal(raw, &content); err != nil || content.Redial != 1 || !content.Rendered() {
		t.Fatalf("redial content = %+v (%v)", content, err)
	}
	if !future || len(sendKey) == 0 || len(sendKey) > 32 || userID != idUser {
		t.Fatalf("redial row: future=%v send_key=%q user=%q", future, sendKey, userID)
	}
	if count(t, d, "SELECT count(*) FROM notify_receipt WHERE dispatch_id = $1 AND kind = 1 AND result = 2 AND biz_id = 'default' AND user_id = $2 AND recipient = $3 AND event_id = $4 AND action = ''",
		dsp, idUser, telPhone, ev) != 1 {
		t.Fatal("receipt row fields")
	}

	// 重拨的那通又没接到：第二次重拨（content.redial=2）；再没接到：到上限，不再生成。
	second := func(from int) string {
		t.Helper()
		var id string
		if err := d.Pool.QueryRow(ctx, "SELECT id::text FROM notify_dispatch WHERE event_id = $1 AND (content->>'redial')::int = $2", ev, from).Scan(&id); err != nil {
			t.Fatalf("redial #%d: %v", from, err)
		}
		return id
	}
	if out := record(idChanVoice, noAnswer(redialID), plan); !out.Redialed {
		t.Fatalf("second no-answer = %+v", out)
	}
	if out := record(idChanVoice, noAnswer(second(2)), plan); !out.Recorded || out.Redialed {
		t.Fatalf("redial limit reached = %+v", out)
	}
	if count(t, d, "SELECT count(*) FROM notify_dispatch WHERE event_id = $1", ev) != 3 {
		t.Fatal("at most 2 redials")
	}

	// 不重拨的情形：已接听 / 空号；渠道没开重拨；事件已撤回；这个事件已经有人按键认领。
	for _, result := range []int32{notifycontract.ReceiptAnswered, notifycontract.ReceiptInvalid, notifycontract.ReceiptRejected, notifycontract.ReceiptFailed} {
		_, dsp, _ := voiceCall(t, d, p, alice)
		r := noAnswer(dsp)
		r.Result = result
		if out := record(idChanVoice, r, plan); !out.Recorded || out.Redialed {
			t.Fatalf("result %d = %+v", result, out)
		}
	}
	_, dsp, _ = voiceCall(t, d, p, alice)
	if out := record(idChanVoice, noAnswer(dsp), biz.ReceiptPlan{CountryCode: "86"}); !out.Recorded || out.Redialed {
		t.Fatalf("redial disabled = %+v", out)
	}
	ev, dsp, _ = voiceCall(t, d, p, alice)
	if _, err := d.Pool.Exec(ctx, "INSERT INTO notify_recall (event_id, reason) VALUES ($1, 'resolved')", ev); err != nil {
		t.Fatal(err)
	}
	if out := record(idChanVoice, noAnswer(dsp), plan); !out.Recorded || out.Redialed {
		t.Fatalf("recalled event = %+v", out)
	}

	// 按键：命中认领键 → action='ack'，并且此后这个事件不再重拨；别的键只记录。
	ev, dsp, _ = voiceCall(t, d, p, alice)
	key := biz.Receipt{DispatchID: dsp, Kind: notifycontract.ReceiptKindKeypress, Digit: "1", Callee: "+86 138 0013 8000"}
	if out := record(idChanVoice, key, plan); !out.Recorded || !out.Ack {
		t.Fatalf("ack keypress = %+v", out)
	}
	if count(t, d, "SELECT count(*) FROM notify_receipt WHERE dispatch_id = $1 AND kind = 2 AND action = 'ack' AND digit = '1' AND handled_time IS NULL AND user_id = $2", dsp, idUser) != 1 {
		t.Fatal("ack receipt row")
	}
	if out := record(idChanVoice, key, plan); out.Recorded || out.Ack {
		t.Fatalf("duplicate keypress = %+v", out)
	}
	if out := record(idChanVoice, noAnswer(dsp), plan); !out.Recorded || out.Redialed {
		t.Fatalf("no redial once acknowledged = %+v", out)
	}
	_, dsp, _ = voiceCall(t, d, p, alice)
	other := key
	other.DispatchID, other.Digit = dsp, "9"
	if out := record(idChanVoice, other, plan); !out.Recorded || out.Ack || count(t, d, "SELECT count(*) FROM notify_receipt WHERE dispatch_id = $1 AND action = ''", dsp) != 1 {
		t.Fatalf("other key = %+v", out)
	}

	// 对不上的回执一律忽略：被叫号码不符、别的渠道的任务、不存在的任务、非法的被叫号码。
	_, dsp, callID := voiceCall(t, d, p, alice)
	wrongCallee := noAnswer(dsp)
	wrongCallee.Callee = "13900139000"
	badCallee := noAnswer(dsp)
	badCallee.Callee = "garbage"
	for name, c := range map[string]struct {
		channel string
		r       biz.Receipt
	}{
		"callee mismatch":          {idChanVoice, wrongCallee},
		"bad callee":               {idChanVoice, badCallee},
		"other channel":            {idChanVoice2, noAnswer(dsp)},
		"unknown task":             {idChanVoice, noAnswer(newID(t))},
		"no ids":                   {idChanVoice, biz.Receipt{Kind: notifycontract.ReceiptKindStatus}},
		"unknown call id":          {idChanVoice, biz.Receipt{Kind: notifycontract.ReceiptKindStatus, ProviderMsgID: "nope"}},
		"call id of other channel": {idChanVoice2, biz.Receipt{Kind: notifycontract.ReceiptKindStatus, ProviderMsgID: callID}},
	} {
		if out := record(c.channel, c.r, plan); out.Recorded || out.Redialed || out.Ack {
			t.Errorf("%s: %+v", name, out)
		}
	}
	if count(t, d, "SELECT count(*) FROM notify_receipt WHERE dispatch_id = $1", dsp) != 0 {
		t.Fatal("unmatched receipts must not be stored")
	}
	// 回调没带任务标识：凭外呼成功时记下的通话标识对回（回执不带被叫号码时不核对号码）。
	byCall := biz.Receipt{Kind: notifycontract.ReceiptKindStatus, Result: notifycontract.ReceiptBusy, ProviderMsgID: callID}
	if out := record(idChanVoice, byCall, plan); !out.Recorded || !out.Redialed {
		t.Fatalf("matched by call id = %+v", out)
	}
	if count(t, d, "SELECT count(*) FROM notify_receipt WHERE dispatch_id = $1 AND provider_msg_id = $2 AND result = 3", dsp, callID) != 1 {
		t.Fatal("receipt matched by call id must land on the right dispatch")
	}

	// 同一任务的通话结果并发重复推送：只有一条生效、只派生一次重拨。
	ev, dsp, _ = voiceCall(t, d, p, alice)
	var recorded, redialed atomic.Int32
	var wg sync.WaitGroup
	for range 12 {
		wg.Go(func() {
			out, err := repo.Record(ctx, idChanVoice, noAnswer(dsp), plan)
			if err != nil {
				t.Errorf("Record: %v", err)
			}
			if out.Recorded {
				recorded.Add(1)
			}
			if out.Redialed {
				redialed.Add(1)
			}
		})
	}
	wg.Wait()
	if recorded.Load() != 1 || redialed.Load() != 1 || count(t, d, "SELECT count(*) FROM notify_dispatch WHERE event_id = $1", ev) != 2 {
		t.Fatalf("concurrent duplicates: recorded=%d redialed=%d", recorded.Load(), redialed.Load())
	}

	// 重拨任务到期后照常外呼（同一事件不受同号码间隔限制），并带上新的任务标识。
	if _, err := d.Pool.Exec(ctx, "UPDATE notify_dispatch SET next_retry_time = now() WHERE event_id = $1 AND status = 1", ev); err != nil {
		t.Fatal(err)
	}
	if n, err := p.sender.SendOnce(ctx, 100); err != nil || n < 1 || count(t, d, "SELECT count(*) FROM notify_dispatch WHERE event_id = $1 AND status = 3", ev) != 2 {
		t.Fatalf("redial must be sent: n=%d err=%v", n, err)
	}
}

func TestIntegration_TelecomConfigSnapshot(t *testing.T) {
	d := newTelecomData(t)
	seedTelecom(t, d)
	ctx := context.Background()
	// 被改坏的配置（未知字段 / 校验不过）只影响该渠道。
	if _, err := d.Pool.Exec(ctx, `UPDATE notify_channel SET config = config || '{"endpoint":"https://evil.example.com"}' WHERE id = $1`, idChanSMS2); err != nil {
		t.Fatal(err)
	}
	if _, err := d.Pool.Exec(ctx, `UPDATE notify_channel SET config = config || '{"play_times":9}' WHERE id = $1`, idChanVoice2); err != nil {
		t.Fatal(err)
	}
	snap := newCache(t, d).Current()
	v := snap.Channel(idChanVoice)
	if v == nil || v.Telecom == nil || v.SecretErr != nil || v.Secret != "sk" || v.SignSecret != telCallback || v.Telecom.AckKey != "1" || v.Telecom.Redial != 2 {
		t.Fatalf("voice channel = %+v", v)
	}
	if s := snap.Channel(idChanSMS1); s == nil || s.Telecom == nil || s.Telecom.SignName != "平台" || len(s.Telecom.Params) != 1 || s.SecretErr != nil {
		t.Fatalf("sms channel = %+v", s)
	}
	if snap.Channel(idChanSMS2).SecretErr == nil || snap.Channel(idChanVoice2).SecretErr == nil {
		t.Fatal("channels with a broken config must be flagged, not used")
	}
}

func TestIntegration_TelecomMaintenance(t *testing.T) {
	d := newTelecomData(t)
	ctx := context.Background()
	exec := func(sql string, args ...any) {
		t.Helper()
		if _, err := d.Pool.Exec(ctx, sql, args...); err != nil {
			t.Fatalf("seed: %v\n%s", err, sql)
		}
	}
	old := time.Now().Add(-10 * 24 * time.Hour)
	exec(`INSERT INTO notify_recipient_gate (channel_type, recipient, last_time, last_event_id, hour_start, hour_count) VALUES
		('sms', '+8613800000001', $1, $2, $1, 1), ('sms', '+8613800000002', now(), $2, now(), 1), ('voice', '+8613800000003', $1, $2, now(), 1)`, old, newID(t))
	exec(`INSERT INTO notify_channel_usage (channel_id, day, sent) VALUES ($1, $2::timestamptz::date, 5), ($1, (now() AT TIME ZONE 'UTC')::date, 1)`, idChanSMS1, old)
	exec(`INSERT INTO notify_receipt (id, dispatch_id, event_id, channel_id, biz_id, recipient, kind, create_time) VALUES
		($1, $3, $3, $4, 'default', '+8613800000001', 1, $5), ($2, $3, $3, $4, 'default', '+8613800000001', 2, now())`, newID(t), newID(t), newID(t), idChanVoice, old)
	exec(`INSERT INTO notify_recall (event_id, create_time) VALUES ($1, $3), ($2, now())`, newID(t), newID(t), old)
	exec(`INSERT INTO notify_call_ref (channel_id, provider_msg_id, dispatch_id, create_time) VALUES ($1, 'old', $2, $3), ($1, 'new', $2, now())`, idChanVoice, newID(t), old)

	m := NewMaintenanceRepo(d)
	before := time.Now().Add(-24 * time.Hour)
	steps := map[string]struct {
		del   func() (int, error)
		table string
	}{
		"gates":     {func() (int, error) { return m.DeleteStaleRecipientGates(ctx, before, 100) }, "notify_recipient_gate"},
		"usage":     {func() (int, error) { return m.DeleteOldChannelUsage(ctx, before, 100) }, "notify_channel_usage"},
		"receipts":  {func() (int, error) { return m.DeleteOldReceipts(ctx, before, 100) }, "notify_receipt"},
		"recalls":   {func() (int, error) { return m.DeleteOldRecalls(ctx, before, 100) }, "notify_recall"},
		"call refs": {func() (int, error) { return m.DeleteOldCallRefs(ctx, before, 100) }, "notify_call_ref"},
	}
	for name, s := range steps {
		total := count(t, d, "SELECT count(*) FROM "+s.table)
		n, err := s.del()
		if err != nil || n != 1 || count(t, d, "SELECT count(*) FROM "+s.table) != total-1 {
			t.Errorf("%s: deleted %d (%v), rows %d → %d", name, n, err, total, count(t, d, "SELECT count(*) FROM "+s.table))
		}
		if n, err := s.del(); err != nil || n != 0 {
			t.Errorf("%s: second pass deleted %d (%v)", name, n, err)
		}
	}
	// 维护用例整轮跑一遍不报错（新步骤已接入）。
	if err := biz.NewMaintenanceUsecase(m, testLogger()).RunOnce(ctx, time.Now()); err != nil {
		t.Fatalf("RunOnce: %v", err)
	}
}

// TestIntegration_ReapExpiredVoiceNotRetried 语音任务的租约过期（崩溃在拨出之后，或拨通了但结果没落账）不自动重试：
// 第一次尝试就转死信，原因写明；同一批里的短信任务照常退避重试。
func TestIntegration_ReapExpiredVoiceNotRetried(t *testing.T) {
	d := newTelecomData(t)
	seedTelecom(t, d)
	ctx := context.Background()
	repo := NewDispatchRepo(d)
	ev, dVoice, dSMS := newID(t), newID(t), newID(t)
	seedEvent(t, d, ev, "monitor.alert.firing", 2, "", nil)
	seedDispatch(t, d, dVoice, ev, idChanVoice, 1, time.Now())
	seedDispatch(t, d, dSMS, ev, idChanSMS1, 1, time.Now())
	if _, err := d.Pool.Exec(ctx, "UPDATE notify_dispatch SET recipient = id::text WHERE id = ANY($1::uuid[])", []string{dVoice, dSMS}); err != nil {
		t.Fatal(err)
	}
	claimed, err := repo.Claim(ctx, 10, time.Millisecond, nil)
	if err != nil || len(claimed) != 2 {
		t.Fatalf("Claim() = %d, %v; want 2", len(claimed), err)
	}
	time.Sleep(20 * time.Millisecond)
	n, err := repo.ReapExpired(ctx, 10, 6, func(int32) time.Duration { return 10 * time.Minute })
	if err != nil || n != 2 {
		t.Fatalf("ReapExpired() = %d, %v; want 2", n, err)
	}
	if count(t, d, "SELECT count(*) FROM notify_dispatch WHERE id = $1 AND status = 5 AND attempts = 1 AND next_retry_time IS NULL AND last_error = $2", dVoice, leaseExpiredVoiceError) != 1 ||
		count(t, d, "SELECT count(*) FROM notify_dlq WHERE dispatch_id = $1 AND last_error = $2 AND replay_state = 1", dVoice, leaseExpiredVoiceError) != 1 {
		t.Error("an expired voice dispatch must be dead-lettered on its first attempt, not retried")
	}
	if count(t, d, "SELECT count(*) FROM notify_dispatch WHERE id = $1 AND status = 4 AND next_retry_time > now() AND last_error = $2", dSMS, leaseExpiredError) != 1 ||
		count(t, d, "SELECT count(*) FROM notify_dlq") != 1 {
		t.Error("an expired sms dispatch must back off and retry as before")
	}
	if count(t, d, "SELECT count(*) FROM notify_delivery_log WHERE dispatch_id = $1 AND error = $2", dVoice, leaseExpiredVoiceError) != 1 ||
		count(t, d, "SELECT count(*) FROM notify_delivery_log WHERE dispatch_id = $1 AND error = $2", dSMS, leaseExpiredError) != 1 {
		t.Error("each reaped dispatch must log its own reason")
	}
}
