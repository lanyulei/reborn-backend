package biz

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/lanyulei/reborn/backend/kit/notifycontract"
)

const (
	chSMS1   = "018f3e1a-0a01-7000-8000-0000000000a1"
	chSMS2   = "018f3e1a-0a01-7000-8000-0000000000a2"
	chVoice  = "018f3e1a-0a01-7000-8000-0000000000b1"
	chVoice2 = "018f3e1a-0a01-7000-8000-0000000000b2"
	userA    = "018f3e1a-0a09-7000-8000-00000000000a"
	userB    = "018f3e1a-0a09-7000-8000-00000000000b"
	cbToken  = "callback-token-0123456789abcdef"
)

func telecomChannels() []*Channel {
	voiceCfg := func() *TelecomConfig {
		return &TelecomConfig{Provider: "aliyun", AccessKeyID: "ak", TemplateCode: "TTS_1", CountryCode: "86", PlayTimes: 2, AckKey: "1", Redial: 2, RedialIntervalS: 60, DailyLimit: 100, RecipientIntervalS: 120, RecipientHourlyLimit: 10}
	}
	smsCfg := func() *TelecomConfig {
		return &TelecomConfig{Provider: "aliyun", AccessKeyID: "ak", TemplateCode: "SMS_1", SignName: "平台", CountryCode: "86", DailyLimit: 50, RecipientIntervalS: 30}
	}
	return append(testChannels(),
		&Channel{ID: chSMS1, BizID: "default", Type: ChannelTypeSMS, Name: "sms-1", Enabled: true, Telecom: smsCfg(), Secret: "sk"},
		&Channel{ID: chSMS2, BizID: "default", Type: ChannelTypeSMS, Name: "sms-2", Enabled: true, Telecom: smsCfg(), Secret: "sk"},
		&Channel{ID: chVoice, BizID: "default", Type: ChannelTypeVoice, Name: "voice-1", Enabled: true, Telecom: voiceCfg(), Secret: "sk", SignSecret: cbToken},
		&Channel{ID: chVoice2, BizID: "default", Type: ChannelTypeVoice, Name: "voice-2", Enabled: true, Telecom: voiceCfg(), Secret: "sk", SignSecret: cbToken},
	)
}

func telecomSnapshot(routes []*Route, templates []*Template, mut func([]*Channel)) *Snapshot {
	chs := telecomChannels()
	if mut != nil {
		mut(chs)
	}
	return NewSnapshot(ConfigVersions{"notify_channel": 1}, chs, routes, nil, templates, nil, time.Now())
}

func byType(snap *Snapshot, targets []Target) map[string][]Target {
	out := map[string][]Target{}
	for _, t := range targets {
		typ := snap.Channel(t.ChannelID).Type
		out[typ] = append(out[typ], t)
	}
	return out
}

// 同一个人不管从几条路径被选中、号码写成什么样，每种类型只收一条。
func TestResolveTargets_PhoneDedup(t *testing.T) {
	t.Parallel()
	snap := telecomSnapshot(nil, nil, nil)
	route := &Route{
		ID: routeID, ChannelIDs: []string{chEmail, chSMS1, chSMS2, chVoice, chVoice2},
		Recipient: RouteRecipient{Fixed: []string{"138 0013 8000", "+86 138-0013-8000", "008613800138000", "ops@example.com", "12ab"}, Subscription: true},
	}
	subs := []Subscriber{
		{UserID: userA, Email: "a@example.com", Phone: "8613800138000", Prefs: map[string]any{"sms": true, "voice": true, "email": true}},
		{UserID: userB, Email: "b@example.com", Phone: "13900139000", Prefs: map[string]any{"sms": true}},
		{UserID: "u-nophone", Email: "c@example.com", Prefs: map[string]any{"sms": true, "voice": true}},
		{UserID: "u-off", Phone: "13700137000", Prefs: map[string]any{"sms": false}},
	}
	got, invalid := ResolveTargetsReport(snap, route, nil, subs)
	g := byType(snap, got)
	wantSMS := []Target{
		{ChannelID: chSMS1, Recipient: "+8613800138000", UserID: userA}, // 固定号码先到，订阅者同号补上用户 ID
		{ChannelID: chSMS1, Recipient: "+8613900139000", UserID: userB},
	}
	if !reflect.DeepEqual(g[ChannelTypeSMS], wantSMS) {
		t.Fatalf("sms targets = %+v, want %+v", g[ChannelTypeSMS], wantSMS)
	}
	wantVoice := []Target{{ChannelID: chVoice, Recipient: "+8613800138000", UserID: userA}}
	if !reflect.DeepEqual(g[ChannelTypeVoice], wantVoice) {
		t.Fatalf("voice targets = %+v, want %+v", g[ChannelTypeVoice], wantVoice)
	}
	// 固定收件里的手机号不进邮件渠道；"12ab" 既不是号码也不是合法邮箱写法，按原口径留给邮件渠道。
	var emails []string
	for _, e := range g[ChannelTypeEmail] {
		emails = append(emails, e.Recipient)
		if notifycontract.LooksLikePhone(e.Recipient) {
			t.Fatalf("phone number leaked into the email channel: %+v", e)
		}
	}
	if !reflect.DeepEqual(emails, []string{"ops@example.com", "12ab", "a@example.com"}) {
		t.Fatalf("email targets = %v", emails)
	}
	if len(invalid) != 0 {
		t.Fatalf("invalid = %v", invalid)
	}
	// 第一个同类型渠道停用时由下一个接手，仍然只有一条。
	snap2 := telecomSnapshot(nil, nil, func(chs []*Channel) {
		for _, c := range chs {
			if c.ID == chSMS1 {
				c.Enabled = false
			}
		}
	})
	g2 := byType(snap2, ResolveTargets(snap2, route, nil, subs))
	if len(g2[ChannelTypeSMS]) != 2 || g2[ChannelTypeSMS][0].ChannelID != chSMS2 {
		t.Fatalf("sms targets with first channel disabled = %+v", g2[ChannelTypeSMS])
	}
}

// 事件点了具体的人：短信 / 语音只发给被点到的人，不回退到固定号码与订阅者。
func TestResolveTargets_AddressedDoesNotFallBack(t *testing.T) {
	t.Parallel()
	snap := telecomSnapshot(nil, nil, nil)
	route := &Route{
		ID: routeID, ChannelIDs: []string{chEmail, chSMS1, chVoice},
		Recipient: RouteRecipient{Fixed: []string{"13700137000", "ops@example.com"}, Subscription: true},
	}
	subs := []Subscriber{{UserID: userB, Email: "b@example.com", Phone: "13900139000", Prefs: map[string]any{"sms": true, "voice": true, "email": true}}}
	users := map[string]UserContact{userA: {Email: "a@example.com", Phone: "138-0013-8000"}}

	// 点名的用户有手机号，同时又把他的号码字面量写了一遍：仍然各一条，带用户 ID。
	explicit := ClassifyRecipients([]string{userA, "+8613800138000"}, users)
	if !explicit.Addressed || len(explicit.Phones) != 2 {
		t.Fatalf("explicit = %+v", explicit)
	}
	got, _ := ResolveTargetsReport(snap, route, explicit, subs)
	want := []Target{
		{ChannelID: chEmail, Recipient: "a@example.com"},
		{ChannelID: chSMS1, Recipient: "+8613800138000", UserID: userA},
		{ChannelID: chVoice, Recipient: "+8613800138000", UserID: userA},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("targets = %+v, want %+v", got, want)
	}

	// 被点名的人没有手机号：短信 / 语音零目标，邮件照发。
	explicit = ClassifyRecipients([]string{userA}, map[string]UserContact{userA: {Email: "a@example.com"}})
	got, _ = ResolveTargetsReport(snap, route, explicit, subs)
	if !reflect.DeepEqual(got, []Target{{ChannelID: chEmail, Recipient: "a@example.com"}}) {
		t.Fatalf("targets (no phone) = %+v", got)
	}

	// 只有手机号的用户：不算解析失败；邮件渠道没有显式邮箱时按路由策略走。
	explicit = ClassifyRecipients([]string{userA}, map[string]UserContact{userA: {Phone: "13800138000"}})
	if len(explicit.Unresolved) != 0 || len(explicit.Emails) != 0 {
		t.Fatalf("explicit (phone only) = %+v", explicit)
	}
	g := byType(snap, ResolveTargets(snap, route, explicit, subs))
	if len(g[ChannelTypeSMS]) != 1 || g[ChannelTypeSMS][0].UserID != userA || len(g[ChannelTypeVoice]) != 1 {
		t.Fatalf("targets (phone only) = %+v", g)
	}

	// 点了一个不存在的用户：算点名（不回退），短信 / 语音零目标。
	explicit = ClassifyRecipients([]string{userA}, nil)
	if !explicit.Addressed || len(explicit.Unresolved) != 1 {
		t.Fatalf("explicit (unknown user) = %+v", explicit)
	}
	g = byType(snap, ResolveTargets(snap, route, explicit, subs))
	if len(g[ChannelTypeSMS]) != 0 || len(g[ChannelTypeVoice]) != 0 {
		t.Fatalf("unknown addressed user must not fall back: %+v", g)
	}

	// 只带群标识的事件不算点名：短信 / 语音按路由策略。
	explicit = ClassifyRecipients([]string{"$group:ops"}, nil)
	if explicit.Addressed {
		t.Fatal("a group label must not count as addressing a person")
	}
	g = byType(snap, ResolveTargets(snap, route, explicit, subs))
	if len(g[ChannelTypeSMS]) != 2 {
		t.Fatalf("sms targets (group only) = %+v", g[ChannelTypeSMS])
	}
}

func TestResolveTargets_InvalidPhonesReported(t *testing.T) {
	t.Parallel()
	snap := telecomSnapshot(nil, nil, nil)
	route := &Route{ID: routeID, ChannelIDs: []string{chSMS1}, Recipient: RouteRecipient{Subscription: true}}
	subs := []Subscriber{
		{UserID: userA, Phone: "not-a-phone", Prefs: map[string]any{"sms": true}},
		{UserID: userB, Phone: "13900139000", Prefs: map[string]any{"sms": true}},
	}
	got, invalid := ResolveTargetsReport(snap, route, nil, subs)
	if len(got) != 1 || got[0].Recipient != "+8613900139000" || len(invalid) != 1 {
		t.Fatalf("targets = %+v, invalid = %v", got, invalid)
	}
	if strings.Contains(invalid[0], "not-a-phone") {
		t.Fatalf("invalid numbers must be masked in logs: %v", invalid)
	}
}

// 路由全流程：任务带用户 ID；测试事件的被测渠道排在同类型渠道之后时仍有目标。
func TestRouterUsecase_TelecomDispatches(t *testing.T) {
	t.Parallel()
	routes := []*Route{{
		ID: routeID, BizID: "default", EventPattern: "*", SeverityMin: 1, Priority: 5, Enabled: true,
		ChannelIDs: []string{chSMS1, chSMS2, chVoice}, Recipient: RouteRecipient{Fixed: []string{"13800138000"}, Subscription: true},
	}}
	snap := telecomSnapshot(routes, nil, nil)
	normal := testEvent("e-normal", "monitor.alert", 3)
	addressed := testEvent("e-addressed", "monitor.alert", 3)
	addressed.Recipients = []string{userA, userA, "138 0013 8000"}
	tested := testEvent("e-test", "notify.test", 2)
	tested.Payload = []byte(`{"test":true,"channel_id":"` + chSMS2 + `"}`)
	tested.Recipients = []string{userA}

	uc, tx := newRouter(t, snap, normal, addressed, tested)
	tx.subscribers = []Subscriber{{UserID: userB, Phone: "+86 138 0013 8000", Prefs: map[string]any{"sms": true, "voice": true}}}
	tx.phones = map[string]string{userA: "13800138000"}
	if _, err := uc.RouteOnce(context.Background(), 500); err != nil {
		t.Fatalf("RouteOnce() error = %v", err)
	}
	per := map[string][]*Dispatch{}
	for _, d := range tx.dispatches {
		per[d.EventID] = append(per[d.EventID], d)
	}
	check := func(event string, want ...[3]string) {
		t.Helper()
		ds := per[event]
		if len(ds) != len(want) {
			t.Fatalf("%s: %d dispatches, want %d: %+v", event, len(ds), len(want), ds)
		}
		for i, w := range want {
			if ds[i].ChannelID != w[0] || ds[i].Recipient != w[1] || ds[i].UserID != w[2] {
				t.Fatalf("%s[%d] = (%s, %s, %s), want %v", event, i, ds[i].ChannelID, ds[i].Recipient, ds[i].UserID, w)
			}
		}
	}
	const phone = "+8613800138000"
	check("e-normal", [3]string{chSMS1, phone, userB}, [3]string{chVoice, phone, userB})
	check("e-addressed", [3]string{chSMS1, phone, userA}, [3]string{chVoice, phone, userA})
	check("e-test", [3]string{chSMS2, phone, userA})
}

// ---- sender 守卫 ----

type guardStub struct {
	quotaOK    bool
	quotaErr   error
	verdict    TelecomVerdict
	admitErr   error
	reserved   int
	refunded   int
	admitted   int
	reverted   int
	lastAdmit  [3]string
	lastLimits [3]int32
}

func (g *guardStub) ReserveQuota(_ context.Context, _ string, limit int32) (bool, error) {
	g.reserved++
	g.lastLimits[0] = limit
	return g.quotaOK, g.quotaErr
}

func (g *guardStub) RefundQuota(context.Context, string) error { g.refunded++; return nil }

func (g *guardStub) Admit(_ context.Context, channelType, recipient, eventID string, intervalS, hourly int32) (TelecomVerdict, error) {
	g.admitted++
	g.lastAdmit = [3]string{channelType, recipient, eventID}
	g.lastLimits[1], g.lastLimits[2] = intervalS, hourly
	return g.verdict, g.admitErr
}

func (g *guardStub) Revert(context.Context, string, string, string) error { g.reverted++; return nil }

func telecomSender(t *testing.T, repo *dispatchRepoStub, adapter ChannelSender, guard TelecomGuard) *SenderUsecase {
	t.Helper()
	cache := newTestCache(t, telecomSnapshot(nil, nil, nil))
	repo.events = map[string]*Event{"e1": testEvent("e1", "a.b", 3)}
	uc := NewSenderUsecase(repo, cache, limiterStub{ok: true}, adapter, NewRenderer(), testLogger())
	if guard != nil {
		uc.WithTelecomGuard(guard)
	}
	return uc
}

func telecomClaim(id, channelID string) *ClaimedDispatch {
	d := claimed(id, channelID)
	d.Recipient, d.UserID = "+8613800138000", userA
	return d
}

func TestSenderUsecase_TelecomAdmitted(t *testing.T) {
	t.Parallel()
	repo := &dispatchRepoStub{claims: []*ClaimedDispatch{telecomClaim("d-voice", chVoice), telecomClaim("d-sms", chSMS1)}}
	adapter := &senderStub{}
	guard := &guardStub{quotaOK: true, verdict: TelecomAdmitted}
	uc := telecomSender(t, repo, adapter, guard)
	uc.opts.Concurrency = 1
	if _, err := uc.SendOnce(context.Background(), 10); err != nil {
		t.Fatal(err)
	}
	if len(adapter.sent) != 2 || len(repo.finished) != 2 {
		t.Fatalf("sent = %d, finished = %+v", len(adapter.sent), repo.finished)
	}
	ids := map[string]bool{}
	for _, m := range adapter.sent {
		ids[m.DispatchID] = true
		if m.Recipient != "+8613800138000" || m.EventTime.IsZero() {
			t.Fatalf("message = %+v", m)
		}
	}
	if !ids["d-voice"] || !ids["d-sms"] {
		t.Fatalf("adapters must receive the dispatch id: %v", ids)
	}
	callRefs := 0
	for _, f := range repo.finished {
		if !f.OK || f.Skipped {
			t.Fatalf("finished = %+v", f)
		}
		if f.CallRef {
			callRefs++
		}
	}
	if callRefs != 1 {
		t.Fatalf("exactly the voice dispatch records a call ref, got %d", callRefs)
	}
	if guard.reserved != 2 || guard.admitted != 2 || guard.refunded != 0 || guard.reverted != 0 {
		t.Fatalf("guard = %+v", guard)
	}
}

func TestSenderUsecase_TelecomGuardPassesChannelLimits(t *testing.T) {
	t.Parallel()
	repo := &dispatchRepoStub{claims: []*ClaimedDispatch{telecomClaim("d1", chVoice)}}
	guard := &guardStub{quotaOK: true}
	uc := telecomSender(t, repo, &senderStub{}, guard)
	if _, err := uc.SendOnce(context.Background(), 10); err != nil {
		t.Fatal(err)
	}
	if guard.lastLimits != [3]int32{100, 120, 10} || guard.lastAdmit != [3]string{ChannelTypeVoice, "+8613800138000", "e1"} {
		t.Fatalf("guard args = %v %v", guard.lastLimits, guard.lastAdmit)
	}
}

func TestSenderUsecase_TelecomSkipped(t *testing.T) {
	t.Parallel()
	for verdict, reason := range map[TelecomVerdict]string{TelecomRecalled: SkipRecalled, TelecomThrottled: SkipThrottled} {
		repo := &dispatchRepoStub{claims: []*ClaimedDispatch{telecomClaim("d1", chVoice)}}
		adapter := &senderStub{}
		guard := &guardStub{quotaOK: true, verdict: verdict}
		uc := telecomSender(t, repo, adapter, guard)
		if _, err := uc.SendOnce(context.Background(), 10); err != nil {
			t.Fatal(err)
		}
		if len(adapter.sent) != 0 {
			t.Fatalf("verdict %d: the adapter must not be called", verdict)
		}
		if len(repo.finished) != 1 || !repo.finished[0].Skipped || repo.finished[0].OK || repo.finished[0].Error != reason {
			t.Fatalf("verdict %d: finished = %+v", verdict, repo.finished)
		}
		if len(repo.released) != 0 {
			t.Fatalf("verdict %d: a skipped dispatch is terminal, not released", verdict)
		}
		// 占到的配额退回；门闩没有放行，不需要退。
		if guard.refunded != 1 || guard.reverted != 0 {
			t.Fatalf("verdict %d: guard = %+v", verdict, guard)
		}
	}
}

func TestSenderUsecase_TelecomQuotaExhausted(t *testing.T) {
	t.Parallel()
	repo := &dispatchRepoStub{claims: []*ClaimedDispatch{telecomClaim("d1", chSMS1)}}
	adapter := &senderStub{}
	guard := &guardStub{quotaOK: false}
	uc := telecomSender(t, repo, adapter, guard)
	if _, err := uc.SendOnce(context.Background(), 10); err != nil {
		t.Fatal(err)
	}
	if len(adapter.sent) != 0 || guard.admitted != 0 || guard.refunded != 0 {
		t.Fatalf("sent = %d, guard = %+v", len(adapter.sent), guard)
	}
	f := repo.finished
	if len(f) != 1 || f[0].OK || f[0].Skipped || f[0].Retryable || !strings.Contains(f[0].Error, "daily limit") {
		t.Fatalf("finished = %+v", f)
	}
}

func TestSenderUsecase_TelecomGuardErrorIsTransient(t *testing.T) {
	t.Parallel()
	for _, guard := range []*guardStub{
		{quotaErr: errors.New("db down")},
		{quotaOK: true, admitErr: errors.New("db down")},
	} {
		repo := &dispatchRepoStub{claims: []*ClaimedDispatch{telecomClaim("d1", chVoice)}}
		adapter := &senderStub{}
		uc := telecomSender(t, repo, adapter, guard)
		if _, err := uc.SendOnce(context.Background(), 10); err != nil {
			t.Fatal(err)
		}
		if len(adapter.sent) != 0 || len(repo.finished) != 0 || len(repo.released) != 1 {
			t.Fatalf("guard errors must release without sending: sent=%d finished=%+v released=%v", len(adapter.sent), repo.finished, repo.released)
		}
		if guard.admitErr != nil && guard.refunded != 1 {
			t.Fatalf("quota must be refunded when the gate errors: %+v", guard)
		}
	}
}

func TestSenderUsecase_TelecomSendFailureRefunds(t *testing.T) {
	t.Parallel()
	repo := &dispatchRepoStub{claims: []*ClaimedDispatch{telecomClaim("d1", chVoice)}}
	adapter := &senderStub{err: errors.New("provider 5xx"), retryable: true}
	guard := &guardStub{quotaOK: true}
	uc := telecomSender(t, repo, adapter, guard)
	if _, err := uc.SendOnce(context.Background(), 10); err != nil {
		t.Fatal(err)
	}
	if len(adapter.sent) != 1 || guard.refunded != 1 || guard.reverted != 1 {
		t.Fatalf("sent = %d, guard = %+v", len(adapter.sent), guard)
	}
	if f := repo.finished; len(f) != 1 || f[0].OK || !f[0].Retryable || f[0].CallRef || f[0].Skipped {
		t.Fatalf("finished = %+v", f)
	}
}

// TestSenderUsecase_TelecomUncertainKeepsHold 语音外呼「不确定拨没拨出去」：不重试（进死信），占用的配额与同号码
// 名额不退——电话可能已经拨出，间隔要从这一次起算。
func TestSenderUsecase_TelecomUncertainKeepsHold(t *testing.T) {
	t.Parallel()
	repo := &dispatchRepoStub{claims: []*ClaimedDispatch{telecomClaim("d1", chVoice)}}
	adapter := &senderStub{err: errors.New("call outcome unknown"), uncertain: true}
	guard := &guardStub{quotaOK: true}
	uc := telecomSender(t, repo, adapter, guard)
	if _, err := uc.SendOnce(context.Background(), 10); err != nil {
		t.Fatal(err)
	}
	if len(adapter.sent) != 1 || guard.refunded != 0 || guard.reverted != 0 {
		t.Fatalf("sent = %d, guard = %+v", len(adapter.sent), guard)
	}
	if f := repo.finished; len(f) != 1 || f[0].OK || f[0].Retryable || f[0].CallRef || f[0].Skipped {
		t.Fatalf("finished = %+v", f)
	}
}

func TestSenderUsecase_TelecomWithoutGuardDoesNotSend(t *testing.T) {
	t.Parallel()
	repo := &dispatchRepoStub{claims: []*ClaimedDispatch{telecomClaim("d1", chVoice)}}
	adapter := &senderStub{}
	uc := telecomSender(t, repo, adapter, nil)
	if _, err := uc.SendOnce(context.Background(), 10); err != nil {
		t.Fatal(err)
	}
	if len(adapter.sent) != 0 || len(repo.finished) != 1 || repo.finished[0].OK || repo.finished[0].Retryable {
		t.Fatalf("sent = %d, finished = %+v", len(adapter.sent), repo.finished)
	}
}

func TestSenderUsecase_TelecomSendTimeout(t *testing.T) {
	t.Parallel()
	uc := telecomSender(t, &dispatchRepoStub{}, &senderStub{}, &guardStub{})
	snap := uc.cfg.Current()
	if got := uc.sendTimeout(snap.Channel(chVoice)); got != telecomSendTimeout {
		t.Fatalf("telecom send timeout = %v", got)
	}
	if got := uc.sendTimeout(snap.Channel(chEmail)); got != uc.opts.SendTimeout {
		t.Fatalf("email send timeout = %v", got)
	}
}

func TestTelecomValuesFor(t *testing.T) {
	t.Parallel()
	v := TelecomValuesFor(RenderedMessage{
		Title: "t", Subject: "s", Body: "b", Severity: 3, Payload: []byte(`{"host":"web-1"}`),
		EventTime: time.Date(2026, 12, 12, 10, 0, 0, 0, time.Local), Agg: &AggContext{Count: 5},
	})
	if v.Severity != "严重" || v.Count != 5 || v.Payload["host"] != "web-1" || v.Time != "12-12 10:00" {
		t.Fatalf("values = %+v", v)
	}
	v = TelecomValuesFor(RenderedMessage{Severity: 9, Payload: []byte(`[1,2]`)})
	if v.Severity != "9" || v.Count != 1 || v.Payload != nil || v.Time != "" {
		t.Fatalf("values (odd input) = %+v", v)
	}
}

// ---- 回执 ----

type receiptRepoStub struct {
	calls []receiptCall
	out   ReceiptOutcome
	err   error
}

type receiptCall struct {
	channelID string
	r         Receipt
	plan      ReceiptPlan
}

func (s *receiptRepoStub) Record(_ context.Context, channelID string, r Receipt, plan ReceiptPlan) (ReceiptOutcome, error) {
	s.calls = append(s.calls, receiptCall{channelID, r, plan})
	return s.out, s.err
}

type parserStub struct {
	receipts []Receipt
	err      error
	provider string
}

func (p *parserStub) ParseCallback(provider string, _ []byte) ([]Receipt, []byte, error) {
	p.provider = provider
	return p.receipts, []byte("reply-" + provider), p.err
}

type receiptObserverStub struct{ results []string }

func (o *receiptObserverStub) ObserveReceipt(provider, result string) {
	o.results = append(o.results, provider+"/"+result)
}

func newReceiptUsecase(t *testing.T, mut func([]*Channel), parser *parserStub) (*ReceiptUsecase, *receiptRepoStub, *receiptObserverStub) {
	t.Helper()
	repo, obs := &receiptRepoStub{out: ReceiptOutcome{Recorded: true}}, &receiptObserverStub{}
	uc := NewReceiptUsecase(newTestCache(t, telecomSnapshot(nil, nil, mut)), repo, parser, testLogger()).WithObserver(obs)
	return uc, repo, obs
}

func TestReceiptUsecase_Denied(t *testing.T) {
	t.Parallel()
	parser := &parserStub{receipts: []Receipt{{DispatchID: userA, Kind: notifycontract.ReceiptKindStatus}}}
	uc, repo, obs := newReceiptUsecase(t, func(chs []*Channel) {
		for _, c := range chs {
			if c.ID == chVoice2 {
				c.SignSecret = "" // 没配回调令牌的语音渠道
			}
		}
	}, parser)
	cases := []struct{ name, provider, channel, token string }{
		{"wrong token", "aliyun", chVoice, cbToken + "x"},
		{"empty token", "aliyun", chVoice, ""},
		{"unknown channel", "aliyun", "018f3e1a-0a01-7000-8000-0000000000ff", cbToken},
		{"not a uuid", "aliyun", "../../etc", cbToken},
		{"sms channel", "aliyun", chSMS1, cbToken},
		{"email channel", "aliyun", chEmail, cbToken},
		{"provider mismatch", "tencent", chVoice, cbToken},
		{"no token configured", "aliyun", chVoice2, ""},
		{"no token configured, guessed", "aliyun", chVoice2, cbToken},
	}
	for _, c := range cases {
		reply, err := uc.HandleCallback(context.Background(), c.provider, c.channel, c.token, []byte("[]"))
		if !errors.Is(err, ErrCallbackDenied) || reply != nil {
			t.Errorf("%s: reply=%q err=%v", c.name, reply, err)
		}
	}
	if len(repo.calls) != 0 || parser.provider != "" {
		t.Fatal("a denied callback must not be parsed or recorded")
	}
	if len(obs.results) != len(cases) {
		t.Fatalf("observed = %v", obs.results)
	}
}

func TestReceiptUsecase_RecordsWithPlan(t *testing.T) {
	t.Parallel()
	dispatchID := "018F3E1A-0A0A-7000-8000-000000000001"
	parser := &parserStub{receipts: []Receipt{
		{DispatchID: dispatchID, Kind: notifycontract.ReceiptKindStatus, Result: notifycontract.ReceiptNoAnswer, Detail: strings.Repeat("长", 400), Code: strings.Repeat("c", 100)},
		{DispatchID: "123", ProviderMsgID: "call-1", Kind: notifycontract.ReceiptKindKeypress, Digit: "1"},
		{DispatchID: "not-a-uuid", Kind: notifycontract.ReceiptKindStatus}, // 两样都没有：无从对起
	}}
	uc, repo, _ := newReceiptUsecase(t, nil, parser)
	reply, err := uc.HandleCallback(context.Background(), "ALIYUN", chVoice, cbToken, []byte("[]"))
	if err != nil || string(reply) != "reply-aliyun" {
		t.Fatalf("HandleCallback = %q, %v", reply, err)
	}
	if len(repo.calls) != 2 {
		t.Fatalf("calls = %+v", repo.calls)
	}
	first, second := repo.calls[0], repo.calls[1]
	if first.channelID != chVoice || first.r.DispatchID != strings.ToLower(dispatchID) || len([]rune(first.r.Detail)) > 255 || len(first.r.Code) > 64 {
		t.Fatalf("first = %+v", first)
	}
	if first.plan != (ReceiptPlan{AckKey: "1", RedialMax: 2, RedialInterval: time.Minute, CountryCode: "86"}) {
		t.Fatalf("plan = %+v", first.plan)
	}
	// 任务标识不是 uuid：清空，改凭通话标识对回。
	if second.r.DispatchID != "" || second.r.ProviderMsgID != "call-1" {
		t.Fatalf("second = %+v", second.r)
	}
}

func TestReceiptUsecase_DisabledChannelStillRecordsWithoutRedial(t *testing.T) {
	t.Parallel()
	parser := &parserStub{receipts: []Receipt{{DispatchID: userA, Kind: notifycontract.ReceiptKindStatus, Result: notifycontract.ReceiptNoAnswer}}}
	uc, repo, _ := newReceiptUsecase(t, func(chs []*Channel) {
		for _, c := range chs {
			if c.ID == chVoice {
				c.Enabled = false
			}
		}
	}, parser)
	if _, err := uc.HandleCallback(context.Background(), "aliyun", chVoice, cbToken, nil); err != nil {
		t.Fatal(err)
	}
	if len(repo.calls) != 1 || repo.calls[0].plan.RedialMax != 0 || repo.calls[0].plan.AckKey != "1" {
		t.Fatalf("calls = %+v", repo.calls)
	}
}

func TestReceiptUsecase_MalformedAndErrors(t *testing.T) {
	t.Parallel()
	parser := &parserStub{err: errors.New("not json")}
	uc, repo, _ := newReceiptUsecase(t, nil, parser)
	if _, err := uc.HandleCallback(context.Background(), "aliyun", chVoice, cbToken, []byte("x")); !errors.Is(err, ErrCallbackMalformed) {
		t.Fatalf("err = %v", err)
	}
	parser.err = nil
	parser.receipts = []Receipt{{DispatchID: userA, Kind: notifycontract.ReceiptKindStatus}}
	repo.err = errors.New("db down")
	_, err := uc.HandleCallback(context.Background(), "aliyun", chVoice, cbToken, []byte("[]"))
	if err == nil || errors.Is(err, ErrCallbackDenied) || errors.Is(err, ErrCallbackMalformed) {
		t.Fatalf("repo errors must surface as retryable failures: %v", err)
	}
	// 一次回调的条数有上限。
	repo.err = nil
	repo.calls = nil
	parser.receipts = make([]Receipt, maxReceiptsPerCallback+50)
	for i := range parser.receipts {
		parser.receipts[i] = Receipt{DispatchID: userA, Kind: notifycontract.ReceiptKindStatus}
	}
	if _, err := uc.HandleCallback(context.Background(), "aliyun", chVoice, cbToken, []byte("[]")); err != nil || len(repo.calls) != maxReceiptsPerCallback {
		t.Fatalf("calls = %d, err = %v", len(repo.calls), err)
	}
}
