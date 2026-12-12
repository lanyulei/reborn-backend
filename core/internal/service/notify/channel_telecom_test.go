package service

import (
	"testing"

	notifyv1 "github.com/lanyulei/reborn/backend/core/api/notify/v1"
	biz "github.com/lanyulei/reborn/backend/core/internal/biz/notify"
	"github.com/lanyulei/reborn/backend/kit/notifycontract"
)

// TestTelecomFromProtoDefaults 没填的限量按渠道类型补缺省：语音带同号码间隔，短信不带；显式填 0（不限）要保留，
// 不能被当成「没填」又补回缺省。
func TestTelecomFromProtoDefaults(t *testing.T) {
	t.Parallel()
	if telecomFromProto(biz.ChannelTypeVoice, nil) != nil {
		t.Fatal("nil config must stay nil")
	}
	voice := telecomFromProto(biz.ChannelTypeVoice, &notifyv1.TelecomChannelConfig{Provider: "aliyun"})
	if voice.DailyLimit != notifycontract.TelecomDefaultDailyLimit ||
		voice.RecipientIntervalS != notifycontract.TelecomDefaultVoiceInterval ||
		voice.RecipientHourlyLimit != notifycontract.TelecomDefaultVoiceHourly {
		t.Fatalf("voice defaults = %+v", voice)
	}
	sms := telecomFromProto(biz.ChannelTypeSMS, &notifyv1.TelecomChannelConfig{Provider: "aliyun"})
	if sms.DailyLimit != notifycontract.TelecomDefaultDailyLimit || sms.RecipientIntervalS != 0 ||
		sms.RecipientHourlyLimit != notifycontract.TelecomDefaultSMSHourly {
		t.Fatalf("sms defaults = %+v", sms)
	}
	zero := int32(0)
	explicit := telecomFromProto(biz.ChannelTypeVoice, &notifyv1.TelecomChannelConfig{
		Provider: "aliyun", DailyLimit: &zero, RecipientIntervalS: &zero, RecipientHourlyLimit: &zero,
	})
	if explicit.DailyLimit != 0 || explicit.RecipientIntervalS != 0 || explicit.RecipientHourlyLimit != 0 {
		t.Fatalf("explicit zero must be kept, got %+v", explicit)
	}
}

// TestTelecomProtoRoundTrip 回显不丢字段（编辑表单拿回显值原样提交，丢了的字段会被悄悄清零）。
func TestTelecomProtoRoundTrip(t *testing.T) {
	t.Parallel()
	in := &biz.TelecomConfig{
		Provider: "tencent", AccessKeyID: "AKID", Region: "ap-guangzhou", AppID: "1400000000", SignName: "s",
		TemplateCode: "100", CountryCode: "86", ShowNumber: "0100000000", PlayTimes: 3, AckKey: "1", Redial: 2,
		RedialIntervalS: 90, DailyLimit: 50, RecipientIntervalS: 60, RecipientHourlyLimit: 5,
		Params: []biz.TelecomParam{{Name: "title", Source: "title", MaxLen: 20}},
	}
	out := telecomFromProto(biz.ChannelTypeVoice, telecomToProto(in))
	if out.PlayTimes != in.PlayTimes || out.RedialIntervalS != in.RedialIntervalS || out.Redial != in.Redial ||
		out.AckKey != in.AckKey || out.ShowNumber != in.ShowNumber || out.DailyLimit != in.DailyLimit ||
		out.RecipientIntervalS != in.RecipientIntervalS || out.RecipientHourlyLimit != in.RecipientHourlyLimit ||
		out.AppID != in.AppID || out.Region != in.Region || len(out.Params) != 1 || out.Params[0] != in.Params[0] {
		t.Fatalf("round trip lost fields:\n in=%+v\nout=%+v", in, out)
	}
}
