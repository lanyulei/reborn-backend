package biz

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/lanyulei/reborn/backend/kit/operator"
)

const telecomToken = "cb_0123456789abcdefghijklmnopqrstuv"

func newSMSChannel(name string) *Channel {
	return &Channel{
		Type: ChannelTypeSMS, Name: name, Secret: "access-secret", Enabled: true,
		Config: &ChannelConfig{Telecom: &TelecomConfig{
			Provider: "aliyun", AccessKeyID: "AKID_TEST", SignName: "运维平台", TemplateCode: "SMS_100001",
			Params: []TelecomParam{{Name: "title", Source: "title", MaxLen: 20}},
		}},
	}
}

func newVoiceChannel(name string) *Channel {
	return &Channel{
		Type: ChannelTypeVoice, Name: name, Secret: "secret-key", Enabled: true,
		Config: &ChannelConfig{Telecom: &TelecomConfig{
			Provider: "tencent", AccessKeyID: "SECRETID_TEST", Region: "ap-guangzhou", AppID: "1400000000", TemplateCode: "20001",
			Params: []TelecomParam{{Name: "title", Source: "title"}},
		}},
	}
}

// TestChannelUsecase_TelecomCreate 短信 / 语音渠道的创建：补缺省值、密钥必填、配置种类与类型匹配、
// 语音的按键认领 / 重拨必须先有回调令牌、回调令牌的形态。
func TestChannelUsecase_TelecomCreate(t *testing.T) {
	t.Parallel()
	stub := newChannelRepoStub()
	uc := NewChannelUsecase(stub, new(eventWriterStub), stub)
	ctx := context.Background()

	sms, err := uc.Create(ctx, newSMSChannel("sms"))
	if err != nil {
		t.Fatalf("Create(sms): %v", err)
	}
	if sms.Secret != "" || sms.Config.Telecom.CountryCode != "86" || sms.HasSignSecret {
		t.Fatalf("Create(sms) = %+v / %+v", sms, sms.Config.Telecom)
	}
	noSecret := newSMSChannel("sms-nosecret")
	noSecret.Secret = ""
	if _, err := uc.Create(ctx, noSecret); !errors.Is(err, ErrChannelConfigInvalid) {
		t.Fatalf("Create(sms without secret) error = %v", err)
	}
	// 短信渠道不接受回调令牌（没有回调）。
	withToken := newSMSChannel("sms-token")
	withToken.SignSecret = telecomToken
	if _, err := uc.Create(ctx, withToken); !errors.Is(err, ErrChannelConfigInvalid) {
		t.Fatalf("Create(sms with sign_secret) error = %v", err)
	}
	// 配置种类与类型不匹配：短信类型带邮件配置、邮件类型带短信配置。
	mismatch := newSMSChannel("sms-mismatch")
	mismatch.Config = &ChannelConfig{Email: &EmailConfig{Host: "smtp.example.com", Port: 465, FromAddr: "a@example.com"}}
	if _, err := uc.Create(ctx, mismatch); !errors.Is(err, ErrChannelConfigInvalid) {
		t.Fatalf("Create(sms with email config) error = %v", err)
	}
	mail := newEmailChannel("mail-telecom")
	mail.Config = newSMSChannel("x").Config
	if _, err := uc.Create(ctx, mail); !errors.Is(err, ErrChannelConfigInvalid) {
		t.Fatalf("Create(email with telecom config) error = %v", err)
	}
	// 语音渠道的短信专用项被拒。
	bad := newVoiceChannel("voice-sign")
	bad.Config.Telecom.SignName = "运维平台"
	if _, err := uc.Create(ctx, bad); !errors.Is(err, ErrChannelConfigInvalid) {
		t.Fatalf("Create(voice with sign_name) error = %v", err)
	}

	voice, err := uc.Create(ctx, newVoiceChannel("voice"))
	if err != nil {
		t.Fatalf("Create(voice): %v", err)
	}
	if voice.Config.Telecom.PlayTimes != 2 {
		t.Fatalf("voice play_times default = %d, want 2", voice.Config.Telecom.PlayTimes)
	}
	// 开了按键认领 / 重拨却没有回调令牌：拒绝（否则永远不会触发）。
	ack := newVoiceChannel("voice-ack")
	ack.Config.Telecom.AckKey = "1"
	if _, err := uc.Create(ctx, ack); !errors.Is(err, ErrChannelConfigInvalid) {
		t.Fatalf("Create(voice ack without token) error = %v", err)
	}
	redial := newVoiceChannel("voice-redial")
	redial.Config.Telecom.Redial = 2
	if _, err := uc.Create(ctx, redial); !errors.Is(err, ErrChannelConfigInvalid) {
		t.Fatalf("Create(voice redial without token) error = %v", err)
	}
	// 令牌太短 / 含非 URL 安全字符：拒绝。
	for _, token := range []string{"short", strings.Repeat("a", 23), strings.Repeat("a", 30) + "/x", strings.Repeat("a", 129)} {
		weak := newVoiceChannel("voice-weak")
		weak.SignSecret = token
		if _, err := uc.Create(ctx, weak); !errors.Is(err, ErrChannelConfigInvalid) {
			t.Fatalf("Create(voice token %q) error = %v", token, err)
		}
	}
	ack.SignSecret = telecomToken
	out, err := uc.Create(ctx, ack)
	if err != nil {
		t.Fatalf("Create(voice ack with token): %v", err)
	}
	if !out.HasSignSecret || out.SignSecret != "" {
		t.Fatalf("Create(voice ack) sign secret = (%v, %q), want (true, \"\")", out.HasSignSecret, out.SignSecret)
	}
	redial.SignSecret = telecomToken
	out, err = uc.Create(ctx, redial)
	if err != nil || out.Config.Telecom.RedialIntervalS != 60 {
		t.Fatalf("Create(voice redial) = %+v, %v (want interval default 60)", out, err)
	}
}

// TestChannelUsecase_TelecomUpdate 更新口径：供应商不可改；换 AccessKey ID 须重填密钥；
// 开着按键认领 / 重拨时不能清除回调令牌；本次请求里带的令牌算数。
func TestChannelUsecase_TelecomUpdate(t *testing.T) {
	t.Parallel()
	stub := newChannelRepoStub()
	uc := NewChannelUsecase(stub, new(eventWriterStub), stub)
	ctx := context.Background()
	voice, err := uc.Create(ctx, newVoiceChannel("voice"))
	if err != nil {
		t.Fatal(err)
	}
	next := func(mut func(*TelecomConfig)) *ChannelConfig {
		cfg := *newVoiceChannel("x").Config.Telecom
		mut(&cfg)
		return &ChannelConfig{Telecom: &cfg}
	}
	// 供应商不可改。
	err = uc.Update(ctx, voice.ID, ChannelUpdate{Config: next(func(c *TelecomConfig) {
		c.Provider, c.AppID, c.Region = "aliyun", "", ""
	})})
	if !errors.Is(err, ErrChannelConfigInvalid) {
		t.Fatalf("Update(provider change) error = %v", err)
	}
	// 换 AccessKey ID 不带密钥：拒绝；带上：通过。
	rotate := next(func(c *TelecomConfig) { c.AccessKeyID = "SECRETID_NEW" })
	if err := uc.Update(ctx, voice.ID, ChannelUpdate{Config: rotate}); !errors.Is(err, ErrChannelConfigInvalid) {
		t.Fatalf("Update(access key without secret) error = %v", err)
	}
	secret := "new-secret"
	if err := uc.Update(ctx, voice.ID, ChannelUpdate{Config: rotate, Secret: &secret}); err != nil {
		t.Fatalf("Update(access key with secret): %v", err)
	}
	// 开按键认领：没有令牌被拒；同一次请求带上令牌通过。
	withAck := next(func(c *TelecomConfig) { c.AccessKeyID, c.AckKey = "SECRETID_NEW", "1" })
	if err := uc.Update(ctx, voice.ID, ChannelUpdate{Config: withAck}); !errors.Is(err, ErrChannelConfigInvalid) {
		t.Fatalf("Update(ack without token) error = %v", err)
	}
	token := telecomToken
	if err := uc.Update(ctx, voice.ID, ChannelUpdate{Config: withAck, SignSecret: &token}); err != nil {
		t.Fatalf("Update(ack with token): %v", err)
	}
	// 开着按键认领时清除令牌：拒绝（不带配置的单独清除也一样）。
	clear := ""
	if err := uc.Update(ctx, voice.ID, ChannelUpdate{SignSecret: &clear}); !errors.Is(err, ErrChannelConfigInvalid) {
		t.Fatalf("Update(clear token while ack on) error = %v", err)
	}
	// 同时关掉按键认领再清除：通过。
	off := next(func(c *TelecomConfig) { c.AccessKeyID = "SECRETID_NEW" })
	if err := uc.Update(ctx, voice.ID, ChannelUpdate{Config: off, SignSecret: &clear}); err != nil {
		t.Fatalf("Update(turn ack off and clear token): %v", err)
	}
	// 轮换成不合规的令牌：拒绝。
	weak := "short"
	if err := uc.Update(ctx, voice.ID, ChannelUpdate{SignSecret: &weak}); !errors.Is(err, ErrChannelConfigInvalid) {
		t.Fatalf("Update(weak token) error = %v", err)
	}
	// 只改名字不触发任何配置校验。
	name := "voice-renamed"
	if err := uc.Update(ctx, voice.ID, ChannelUpdate{Name: &name}); err != nil {
		t.Fatalf("Update(name only): %v", err)
	}
}

// TestChannelUsecase_TelecomTestEventOnlySelf 短信 / 语音渠道的测试只发给操作者本人：留空即本人；
// 指定别人、指定号码、路由里的固定号码都被拒；没有登录身份不能测试。
func TestChannelUsecase_TelecomTestEventOnlySelf(t *testing.T) {
	t.Parallel()
	stub := newChannelRepoStub()
	events := &eventWriterStub{}
	uc := NewChannelUsecase(stub, events, stub).WithTestEventCooldown(0)
	const self = "018f3e1a-0000-7000-8000-0000000000aa"
	const other = "018f3e1a-0000-7000-8000-0000000000bb"
	ctx := operator.WithID(context.Background(), self)
	sms, err := uc.Create(ctx, newSMSChannel("sms"))
	if err != nil {
		t.Fatal(err)
	}
	stub.fixed = map[string][]string{sms.ID: {"+8613800138000"}}
	for name, recipients := range map[string][]string{
		"someone else":       {other},
		"a phone number":     {"13800138000"},
		"fixed route number": {"+8613800138000"},
		"self plus other":    {self, other},
	} {
		if _, err := uc.SendTestEvent(ctx, sms.ID, TestEventSpec{Recipients: recipients}); !errors.Is(err, ErrChannelConfigInvalid) {
			t.Fatalf("SendTestEvent(%s) error = %v, want ErrChannelConfigInvalid", name, err)
		}
	}
	if len(events.inserted) != 0 {
		t.Fatalf("rejected tests must not insert events, got %d", len(events.inserted))
	}
	if _, err := uc.SendTestEvent(context.Background(), sms.ID, TestEventSpec{}); !errors.Is(err, ErrChannelConfigInvalid) {
		t.Fatalf("SendTestEvent(anonymous) error = %v", err)
	}
	// 留空 / 本人（大小写不敏感）：事件的显式收件恒为本人。
	for _, recipients := range [][]string{nil, {strings.ToUpper(self)}} {
		ev, err := uc.SendTestEvent(ctx, sms.ID, TestEventSpec{Recipients: recipients})
		if err != nil {
			t.Fatalf("SendTestEvent(%v): %v", recipients, err)
		}
		if len(ev.Recipients) != 1 || ev.Recipients[0] != self {
			t.Fatalf("test event recipients = %v, want [%s]", ev.Recipients, self)
		}
	}
}

// TestSubscriptionPrefs_Telecom 短信 / 语音可订阅，但只有开关。
func TestSubscriptionPrefs_Telecom(t *testing.T) {
	t.Parallel()
	ok := ChannelPrefs{ChannelTypeSMS: {Subscribed: true}, ChannelTypeVoice: {Subscribed: true}}
	if err := validateChannelPrefs(ok); err != nil {
		t.Fatalf("validateChannelPrefs(sms+voice on) = %v", err)
	}
	for _, typ := range []string{ChannelTypeSMS, ChannelTypeVoice} {
		if err := validateChannelPrefs(ChannelPrefs{typ: {Target: "13800138000"}}); !errors.Is(err, ErrSubscriptionInvalid) {
			t.Fatalf("validateChannelPrefs(%s with target) = %v", typ, err)
		}
	}
}
