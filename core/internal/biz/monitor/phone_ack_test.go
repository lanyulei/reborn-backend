package biz_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"slices"
	"testing"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/monitor"
	biznotify "github.com/lanyulei/reborn/backend/core/internal/biz/notify"
	"github.com/lanyulei/reborn/backend/core/internal/testfake"
	mc "github.com/lanyulei/reborn/backend/kit/monitorcontract"
)

// fakeReceipts 通知域回执端口的替身：待处理的认领回执、处理结果、被撤回的事件。
type fakeReceipts struct {
	pending   []*biznotify.Receipt
	handled   map[string]string
	recalled  map[string]string
	recallErr error
	listErr   error
}

func newFakeReceipts() *fakeReceipts {
	return &fakeReceipts{handled: map[string]string{}, recalled: map[string]string{}}
}

func (f *fakeReceipts) PendingActions(_ context.Context, bizID, action string, _ int) ([]*biznotify.Receipt, error) {
	if f.listErr != nil {
		return nil, f.listErr
	}
	var out []*biznotify.Receipt
	for _, r := range f.pending {
		if _, done := f.handled[r.ID]; !done && r.BizID == bizID && r.Action == action {
			out = append(out, r)
		}
	}
	return out, nil
}

func (f *fakeReceipts) MarkHandled(_ context.Context, id, note string) (bool, error) {
	if _, done := f.handled[id]; done {
		return false, nil
	}
	f.handled[id] = note
	return true, nil
}

func (f *fakeReceipts) RecallEvents(_ context.Context, eventIDs []string, reason string) error {
	if f.recallErr != nil {
		return f.recallErr
	}
	for _, id := range eventIDs {
		f.recalled[id] = reason
	}
	return nil
}

type phoneEnv struct {
	*p2env
	receipts *fakeReceipts
	phone    *biz.PhoneAckUsecase
}

func newPhoneEnv(t *testing.T) *phoneEnv {
	t.Helper()
	p := newP2Env(t)
	receipts := newFakeReceipts()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	// 重新装配事件操作用例，接上回执端口（认领后撤回）。
	p.actions = biz.NewAlertActionUsecase(biz.AlertActionDeps{
		Alerts: p.alerts, Detail: p.detail, Txm: testfake.NewTxManager(), Ops: p.ops, Events: p.ops, Tickets: p.desk, Cmdb: p.cmdb,
		Receipts: receipts, Logger: logger,
	})
	phone := biz.NewPhoneAckUsecase(biz.PhoneAckDeps{Receipts: receipts, Actions: p.actions, Alerts: p.alerts, Logger: logger})
	return &phoneEnv{p2env: p, receipts: receipts, phone: phone}
}

// notifyWith 给事件写一条通知记录：接收方 users，对应的通知事件 eventIDs。
func (p *phoneEnv) notifyWith(alertID string, eventIDs []string, users ...string) {
	p.ops.SeedNotifyLog(&biz.NotifyLog{
		ID: "log-" + alertID + "-" + eventIDs[0], AlertID: alertID, Kind: mc.NotifyKindFiring, Seq: 1, Source: mc.NotifySourceRule,
		Recipients: users, NotifyEventIDs: eventIDs, CreateTime: time.Now(),
	})
}

func (p *phoneEnv) keypress(id, eventID, userID string) *biznotify.Receipt {
	r := &biznotify.Receipt{
		ID: id, EventID: eventID, BizID: mc.NotifyBizID, UserID: userID, Recipient: "+8613800138000",
		Kind: biznotify.ReceiptKindKeypress, Digit: "1", Action: biznotify.ReceiptActionAck, CreateTime: time.Now(),
	}
	p.receipts.pending = append(p.receipts.pending, r)
	return r
}

func (p *phoneEnv) ackUser(t *testing.T, alertID string) string {
	t.Helper()
	a, err := p.store.Alerts().Get(context.Background(), alertID)
	if err != nil {
		t.Fatal(err)
	}
	return a.AckUser
}

// TestPhoneAck_AcknowledgesAsRecipient 接到电话的人按键认领：哪怕他对事件所在分组没有范围（只是通知接收方），
// 事件也记到他名下、时间线有认领记录，回执标成已处理；这条事件发出过的通知事件被撤回。
func TestPhoneAck_AcknowledgesAsRecipient(t *testing.T) {
	ctx := context.Background()
	p := newPhoneEnv(t)
	host := p.ids["host"]
	// carol 对 host 没有范围，但电话是打给她的。
	p.notifyWith(host, []string{"ev-1", "ev-2"}, uCarol)
	p.keypress("rc-1", "ev-1", uCarol)

	n, err := p.phone.Run(ctx)
	if err != nil || n != 1 {
		t.Fatalf("Run() = %d, %v", n, err)
	}
	if got := p.ackUser(t, host); got != uCarol {
		t.Fatalf("ack user = %q, want %q", got, uCarol)
	}
	if !slices.Contains(p.eventTypes(host), mc.AlertEventAck) {
		t.Fatalf("timeline = %v, want an ack entry", p.eventTypes(host))
	}
	if note := p.receipts.handled["rc-1"]; note != "已认领" {
		t.Fatalf("handle note = %q", note)
	}
	for _, id := range []string{"ev-1", "ev-2"} {
		if p.receipts.recalled[id] != biznotify.RecallAcked {
			t.Fatalf("event %s recalled = %q, want %q (all = %v)", id, p.receipts.recalled[id], biznotify.RecallAcked, p.receipts.recalled)
		}
	}
	// 已处理的回执不会再被领取。
	if n, err := p.phone.Run(ctx); err != nil || n != 0 {
		t.Fatalf("second Run() = %d, %v", n, err)
	}
}

// TestPhoneAck_Refusals 不认领的各种情形都给出明确的处理结果、不改事件，也不会卡住后面的回执。
func TestPhoneAck_Refusals(t *testing.T) {
	ctx := context.Background()
	p := newPhoneEnv(t)
	host, old, app := p.ids["host"], p.ids["host-old"], p.ids["app"]
	p.notifyWith(host, []string{"ev-host"}, uBob)
	p.notifyWith(old, []string{"ev-old"}, uBob)
	p.notifyWith(app, []string{"ev-app"}, uGone)

	p.keypress("no-user", "ev-host", "")           // 固定号码，不对应平台用户
	p.keypress("unknown-event", "ev-nope", uBob)   // 对不上告警
	p.keypress("not-recipient", "ev-host", uCarol) // 不是这条事件的接收方
	p.keypress("inactive", "ev-app", uGone)        // 账号已停用
	p.keypress("resolved", "ev-old", uBob)         // 事件已恢复
	late := p.keypress("late", "ev-host", uBob)    // 回执迟到太久
	late.CreateTime = time.Now().Add(-2 * time.Hour)

	n, err := p.phone.Run(ctx)
	if err != nil || n != 6 {
		t.Fatalf("Run() = %d, %v (handled %v)", n, err, p.receipts.handled)
	}
	want := map[string]string{
		"no-user":       "号码不是平台用户的手机号，未认领",
		"unknown-event": "找不到对应的告警事件，未认领",
		"not-recipient": "按键人不是这条事件的通知接收方，未认领",
		"inactive":      "按键人不是这条事件的通知接收方，未认领",
		"resolved":      "事件已恢复或已关闭，无需认领",
		"late":          "回执到达过晚，未认领",
	}
	for id, note := range want {
		if p.receipts.handled[id] != note {
			t.Errorf("receipt %s note = %q, want %q", id, p.receipts.handled[id], note)
		}
	}
	if got := p.ackUser(t, host); got != "" {
		t.Fatalf("host ack user = %q, want unacknowledged", got)
	}
	if len(p.receipts.recalled) != 0 {
		t.Fatalf("nothing should be recalled, got %v", p.receipts.recalled)
	}
}

// TestPhoneAck_AlreadyAcked 两个人都按了键：先到的认领，后到的得到「已被认领」；同一个人重复按键是无操作。
func TestPhoneAck_AlreadyAcked(t *testing.T) {
	ctx := context.Background()
	p := newPhoneEnv(t)
	host := p.ids["host"]
	p.notifyWith(host, []string{"ev-1"}, uBob, uAlice)
	p.keypress("first", "ev-1", uBob)
	p.keypress("second", "ev-1", uAlice)
	p.keypress("again", "ev-1", uBob)
	if n, err := p.phone.Run(ctx); err != nil || n != 3 {
		t.Fatalf("Run() = %d, %v", n, err)
	}
	if got := p.ackUser(t, host); got != uBob {
		t.Fatalf("ack user = %q, want %q", got, uBob)
	}
	if p.receipts.handled["first"] != "已认领" || p.receipts.handled["second"] != "事件已被认领" || p.receipts.handled["again"] != "已认领" {
		t.Fatalf("notes = %v", p.receipts.handled)
	}
}

// TestPhoneAck_TransientErrorRetries 领取失败上报错误；撤回失败不影响认领本身。
func TestPhoneAck_TransientErrorRetries(t *testing.T) {
	ctx := context.Background()
	p := newPhoneEnv(t)
	host := p.ids["host"]
	p.notifyWith(host, []string{"ev-1"}, uBob)
	p.keypress("rc", "ev-1", uBob)

	boom := errors.New("db down")
	p.receipts.listErr = boom
	if _, err := p.phone.Run(ctx); !errors.Is(err, boom) {
		t.Fatalf("Run() error = %v, want %v", err, boom)
	}
	p.receipts.listErr = nil
	p.receipts.recallErr = boom
	if n, err := p.phone.Run(ctx); err != nil || n != 1 {
		t.Fatalf("Run() with failing recall = %d, %v (ack must still succeed)", n, err)
	}
	if got := p.ackUser(t, host); got != uBob {
		t.Fatalf("ack user = %q, want %q", got, uBob)
	}
}

// TestAlertAction_RecallOnAckTransferClose 页面上的认领 / 转交 / 关闭同样撤回这条事件发出过的通知事件；
// 取消认领、备注不撤回。
func TestAlertAction_RecallOnAckTransferClose(t *testing.T) {
	ctx := context.Background()
	for name, tc := range map[string]struct {
		do     func(p *phoneEnv, id string) error
		reason string
	}{
		"ack": {func(p *phoneEnv, id string) error { _, err := p.actions.Ack(ctx, uBob, id); return err }, biznotify.RecallAcked},
		"transfer": {func(p *phoneEnv, id string) error {
			_, err := p.actions.Transfer(ctx, uBob, id, uAlice, "")
			return err
		}, biznotify.RecallAcked},
		"close": {func(p *phoneEnv, id string) error { _, err := p.actions.Close(ctx, uAlice, id, "误报"); return err }, biznotify.RecallResolved},
		"batch ack": {func(p *phoneEnv, id string) error {
			res, err := p.actions.BatchAck(ctx, uBob, []string{id})
			if err == nil && !res[0].OK {
				err = errors.New(res[0].Message)
			}
			return err
		}, biznotify.RecallAcked},
	} {
		t.Run(name, func(t *testing.T) {
			p := newPhoneEnv(t)
			host := p.ids["host"]
			p.notifyWith(host, []string{"ev-a", "ev-b"}, uBob)
			p.notifyWith(p.ids["db"], []string{"ev-other"}, uBob)
			if err := tc.do(p, host); err != nil {
				t.Fatal(err)
			}
			if p.receipts.recalled["ev-a"] != tc.reason || p.receipts.recalled["ev-b"] != tc.reason {
				t.Fatalf("recalled = %v, want ev-a / ev-b with %q", p.receipts.recalled, tc.reason)
			}
			if _, other := p.receipts.recalled["ev-other"]; other {
				t.Fatalf("another alert's events must not be recalled: %v", p.receipts.recalled)
			}
		})
	}
	p := newPhoneEnv(t)
	host := p.ids["host"]
	p.notifyWith(host, []string{"ev-a"}, uBob)
	if _, err := p.actions.Comment(ctx, uBob, host, "看一下"); err != nil {
		t.Fatal(err)
	}
	if _, err := p.actions.Unack(ctx, uBob, host); err != nil {
		t.Fatal(err)
	}
	if len(p.receipts.recalled) != 0 {
		t.Fatalf("comment / unack must not recall, got %v", p.receipts.recalled)
	}
}
