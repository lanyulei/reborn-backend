package notifycontract

import (
	"reflect"
	"strings"
	"testing"
)

func TestNormalizePhone(t *testing.T) {
	t.Parallel()
	// 同一个号码的各种写法归一后相同：收件人去重靠它。
	for _, raw := range []string{
		"13800138000", "138 0013 8000", "+86 138-0013-8000", "008613800138000", "8613800138000",
		" +8613800138000 ", "(+86)138.0013.8000", "138 0013　8000",
	} {
		if got, ok := NormalizePhone(raw, ""); !ok || got != "+8613800138000" {
			t.Errorf("NormalizePhone(%q) = %q, %v", raw, got, ok)
		}
	}
	for _, raw := range []string{"", "abc", "138-abc-0000", "123", "++8613800138000", "+0123456789", "1380013+8000", "a@b.c", "+861380013800012345", "$bot"} {
		if got, ok := NormalizePhone(raw, ""); ok {
			t.Errorf("NormalizePhone(%q) = %q, want invalid", raw, got)
		}
	}
	// 非 86 区号：补区号并去掉本地前导 0；以区号数字开头的本地号码不被误判为已带区号。
	cases := []struct{ raw, cc, want string }{
		{"07911 123456", "44", "+447911123456"},
		{"4479111234567", "44", "+444479111234567"},
		{"+1 (415) 555-2671", "86", "+14155552671"},
		{"0014155552671", "86", "+14155552671"},
		{"91234567", "65", "+6591234567"},
	}
	for _, c := range cases {
		if got, ok := NormalizePhone(c.raw, c.cc); !ok || got != c.want {
			t.Errorf("NormalizePhone(%q, %q) = %q, %v, want %q", c.raw, c.cc, got, ok, c.want)
		}
	}
}

func TestLooksLikePhoneAndMask(t *testing.T) {
	t.Parallel()
	for _, raw := range []string{"ops@example.com", "018f3e1a-0a09-7000-8000-000000000001", "$group:ops", "$bot", "unknown-user", "", "x"} {
		if LooksLikePhone(raw) {
			t.Errorf("LooksLikePhone(%q) = true", raw)
		}
	}
	if !LooksLikePhone("138 0013 8000") || !LooksLikePhone("+14155552671") {
		t.Error("LooksLikePhone must accept phone numbers")
	}
	if got := MaskPhone("+8613800138000"); got != "+86138****8000" {
		t.Errorf("MaskPhone = %q", got)
	}
	if got := MaskPhone("12345"); got != "****" {
		t.Errorf("MaskPhone(short) = %q", got)
	}
	if strings.Contains(MaskPhone("13800138000"), "0013") {
		t.Error("MaskPhone leaks the middle digits")
	}
}

func TestSplitE164(t *testing.T) {
	t.Parallel()
	if cc, n := SplitE164("+8613800138000", ""); cc != "86" || n != "13800138000" {
		t.Errorf("SplitE164(cn) = %q, %q", cc, n)
	}
	if cc, n := SplitE164("+14155552671", "86"); cc != "" || n != "14155552671" {
		t.Errorf("SplitE164(us) = %q, %q", cc, n)
	}
}

func validVoice() *TelecomConfig {
	return &TelecomConfig{
		Provider: "aliyun", AccessKeyID: "LTAI_test", TemplateCode: "TTS_1", CountryCode: "86", PlayTimes: 2,
		Params: []TelecomParam{{Name: "title", Source: "title"}},
	}
}

func validSMS() *TelecomConfig {
	return &TelecomConfig{Provider: "tencent", AccessKeyID: "AKID", Region: "ap-guangzhou", AppID: "1400000000", SignName: "运维平台", TemplateCode: "123456", CountryCode: "86"}
}

func TestApplyTelecomDefaults(t *testing.T) {
	t.Parallel()
	c := &TelecomConfig{Provider: " Aliyun ", AccessKeyID: " ak ", TemplateCode: " TTS_1 ", CountryCode: "+86", Redial: 2}
	ApplyTelecomDefaults(ChannelTypeVoice, c)
	if c.Provider != "aliyun" || c.AccessKeyID != "ak" || c.TemplateCode != "TTS_1" || c.CountryCode != "86" ||
		c.PlayTimes != TelecomDefaultPlayTimes || c.RedialIntervalS != TelecomDefaultRedialInterval {
		t.Fatalf("voice defaults = %+v", c)
	}
	s := &TelecomConfig{Provider: "tencent"}
	ApplyTelecomDefaults(ChannelTypeSMS, s)
	if s.CountryCode != "86" || s.PlayTimes != 0 || s.RedialIntervalS != 0 {
		t.Fatalf("sms defaults = %+v", s)
	}
}

func TestValidateTelecomConfig(t *testing.T) {
	t.Parallel()
	if err := ValidateTelecomConfig(ChannelTypeVoice, validVoice(), false); err != nil {
		t.Fatalf("valid voice: %v", err)
	}
	if err := ValidateTelecomConfig(ChannelTypeSMS, validSMS(), false); err != nil {
		t.Fatalf("valid sms: %v", err)
	}
	withAck := validVoice()
	withAck.AckKey, withAck.Redial, withAck.RedialIntervalS = "1", 2, 60
	if err := ValidateTelecomConfig(ChannelTypeVoice, withAck, true); err != nil {
		t.Fatalf("voice with ack + token: %v", err)
	}
	if err := ValidateTelecomConfig("email", validSMS(), false); err == nil {
		t.Fatal("non-telecom type must be rejected")
	}
	reject := []struct {
		name string
		typ  string
		base func() *TelecomConfig
		mut  func(*TelecomConfig)
	}{
		{"sms without sign name", ChannelTypeSMS, validSMS, func(c *TelecomConfig) { c.SignName = "" }},
		{"sms with voice options", ChannelTypeSMS, validSMS, func(c *TelecomConfig) { c.PlayTimes = 2 }},
		{"voice ack_key without token", ChannelTypeVoice, validVoice, func(c *TelecomConfig) { c.AckKey = "1" }},
		{"voice redial without token", ChannelTypeVoice, validVoice, func(c *TelecomConfig) { c.Redial, c.RedialIntervalS = 1, 60 }},
		{"voice with sign name", ChannelTypeVoice, validVoice, func(c *TelecomConfig) { c.SignName = "x" }},
		{"tencent without app_id", ChannelTypeSMS, validSMS, func(c *TelecomConfig) { c.AppID = "" }},
		{"tencent without region", ChannelTypeSMS, validSMS, func(c *TelecomConfig) { c.Region = "" }},
		{"aliyun with app_id", ChannelTypeVoice, validVoice, func(c *TelecomConfig) { c.AppID = "1" }},
		{"unknown provider", ChannelTypeVoice, validVoice, func(c *TelecomConfig) { c.Provider = "twilio" }},
		{"missing access key", ChannelTypeVoice, validVoice, func(c *TelecomConfig) { c.AccessKeyID = "" }},
		{"access key with path chars", ChannelTypeVoice, validVoice, func(c *TelecomConfig) { c.AccessKeyID = "a/b?c" }},
		{"missing template", ChannelTypeVoice, validVoice, func(c *TelecomConfig) { c.TemplateCode = "" }},
		{"bad country code", ChannelTypeVoice, validVoice, func(c *TelecomConfig) { c.CountryCode = "+86" }},
		{"bad region", ChannelTypeVoice, validVoice, func(c *TelecomConfig) { c.Region = "cn hangzhou/x" }},
		{"duplicate param", ChannelTypeVoice, validVoice, func(c *TelecomConfig) {
			c.Params = []TelecomParam{{Name: "a", Source: "title"}, {Name: "a", Source: "body"}}
		}},
		{"bad param name", ChannelTypeVoice, validVoice, func(c *TelecomConfig) { c.Params = []TelecomParam{{Name: "1a", Source: "title"}} }},
		{"unknown source", ChannelTypeVoice, validVoice, func(c *TelecomConfig) { c.Params = []TelecomParam{{Name: "a", Source: "env:HOME"}} }},
		{"bad payload path", ChannelTypeVoice, validVoice, func(c *TelecomConfig) { c.Params = []TelecomParam{{Name: "a", Source: "payload:a..b"}} }},
		{"max_len too large", ChannelTypeVoice, validVoice, func(c *TelecomConfig) {
			c.Params = []TelecomParam{{Name: "a", Source: "title", MaxLen: TelecomMaxParamLen + 1}}
		}},
		{"too many params", ChannelTypeVoice, validVoice, func(c *TelecomConfig) {
			c.Params = nil
			for i := 0; i <= TelecomMaxParams; i++ {
				c.Params = append(c.Params, TelecomParam{Name: "p" + string(rune('a'+i)), Source: "title"})
			}
		}},
		{"play_times out of range", ChannelTypeVoice, validVoice, func(c *TelecomConfig) { c.PlayTimes = 4 }},
		{"ack_key not a digit", ChannelTypeVoice, validVoice, func(c *TelecomConfig) { c.AckKey = "#" }},
		{"ack_key two digits", ChannelTypeVoice, validVoice, func(c *TelecomConfig) { c.AckKey = "12" }},
		{"redial too many", ChannelTypeVoice, validVoice, func(c *TelecomConfig) { c.Redial, c.RedialIntervalS = TelecomMaxRedial+1, 60 }},
		{"redial interval too short", ChannelTypeVoice, validVoice, func(c *TelecomConfig) { c.Redial, c.RedialIntervalS = 1, 5 }},
		{"redial interval without redial", ChannelTypeVoice, validVoice, func(c *TelecomConfig) { c.RedialIntervalS = 60 }},
		{"bad show number", ChannelTypeVoice, validVoice, func(c *TelecomConfig) { c.ShowNumber = "abc" }},
		{"negative daily limit", ChannelTypeVoice, validVoice, func(c *TelecomConfig) { c.DailyLimit = -1 }},
		{"recipient interval too long", ChannelTypeVoice, validVoice, func(c *TelecomConfig) { c.RecipientIntervalS = TelecomMaxRecipientInterval + 1 }},
		{"recipient hourly too large", ChannelTypeVoice, validVoice, func(c *TelecomConfig) { c.RecipientHourlyLimit = TelecomMaxRecipientHourly + 1 }},
	}
	for _, r := range reject {
		c := r.base()
		r.mut(c)
		if err := ValidateTelecomConfig(r.typ, c, true); err == nil && !strings.Contains(r.name, "without token") {
			t.Errorf("%s: want error", r.name)
		}
		if strings.Contains(r.name, "without token") {
			if err := ValidateTelecomConfig(r.typ, c, false); err == nil {
				t.Errorf("%s: want error", r.name)
			}
		}
	}
}

func TestValidateCallbackToken(t *testing.T) {
	t.Parallel()
	if err := ValidateCallbackToken(strings.Repeat("aB3-_", 6)); err != nil {
		t.Fatalf("valid token: %v", err)
	}
	for _, tok := range []string{
		"", "short", strings.Repeat("a", TelecomMinCallbackTokenLen-1), strings.Repeat("a", TelecomMaxCallbackTokenLen+1),
		strings.Repeat("a", 23) + "/", strings.Repeat("a", 23) + "?", strings.Repeat("a", 23) + " ",
	} {
		if ValidateCallbackToken(tok) == nil {
			t.Errorf("ValidateCallbackToken(%q) = nil", tok)
		}
	}
}

func TestResolveTelecomParams(t *testing.T) {
	t.Parallel()
	v := TelecomValues{
		Title: "主机失联\n  web-1\t宕机", Subject: "S", Body: "line1\r\nline2\x00end", Severity: "严重", Time: "12-12 10:00", Count: 3,
		Payload: map[string]any{"host": "web-1", "n": float64(42), "ok": true, "tags": map[string]any{"env": "prod", "list": []any{"a"}}},
	}
	params := []TelecomParam{
		{Name: "a", Source: "title"},
		{Name: "b", Source: "subject"},
		{Name: "c", Source: "body"},
		{Name: "d", Source: "severity"},
		{Name: "e", Source: "time"},
		{Name: "f", Source: "count"},
		{Name: "g", Source: "payload:host"},
		{Name: "h", Source: "payload:tags.env"},
		{Name: "i", Source: "payload:missing.x"},
		{Name: "j", Source: "const:请尽快处理"},
		{Name: "k", Source: "title", MaxLen: 4},
		{Name: "l", Source: "payload:n"},
		{Name: "m", Source: "payload:ok"},
		{Name: "n", Source: "payload:tags.list"},
		{Name: "o", Source: "payload:host.deeper"},
	}
	got := ResolveTelecomParams(params, v)
	want := []string{"主机失联 web-1 宕机", "S", "line1 line2 end", "严重", "12-12 10:00", "3", "web-1", "prod", "", "请尽快处理", "主机失联", "42", "true", `["a"]`, ""}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("ResolveTelecomParams =\n%q\nwant\n%q", got, want)
	}
	// 没有载荷时 payload:<路径> 取到空串；超长取值按上限截断。
	long := ResolveTelecomParams([]TelecomParam{{Name: "a", Source: "body"}, {Name: "b", Source: "payload:x"}}, TelecomValues{Body: strings.Repeat("字", TelecomMaxParamLen+10)})
	if len([]rune(long[0])) != TelecomMaxParamLen || long[1] != "" {
		t.Fatalf("limit / nil payload: %d runes, %q", len([]rune(long[0])), long[1])
	}
	if out := ResolveTelecomParams(nil, v); len(out) != 0 {
		t.Fatalf("no params = %v", out)
	}
}

func TestNormalizePhoneRejectsShortBareDigits(t *testing.T) {
	for _, raw := range []string{"12345", "007", "123456", "000123456"} {
		if got, ok := NormalizePhone(raw, ""); ok {
			t.Errorf("NormalizePhone(%q) = %q, want rejected (too short to be a dialable number)", raw, got)
		}
		if LooksLikePhone(raw) {
			t.Errorf("LooksLikePhone(%q) = true", raw)
		}
	}
	// 带国际区号的短号码（小国家 / 地区）不受这条限制。
	if got, ok := NormalizePhone("+6781234567", ""); !ok || got != "+6781234567" {
		t.Errorf("NormalizePhone(+6781234567) = %q, %v", got, ok)
	}
}
