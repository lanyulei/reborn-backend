package channel

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lanyulei/reborn/backend/kit/netguard"
	"github.com/lanyulei/reborn/backend/kit/notifycontract"
	"github.com/lanyulei/reborn/backend/notify/internal/biz"
)

// 阿里云官方文档的签名示例（短信 SendSms，GET）。
func TestAliyunSignature_OfficialVector(t *testing.T) {
	t.Parallel()
	params := map[string]string{
		"AccessKeyId": "testId", "Timestamp": "2017-07-12T02:42:19Z", "SignatureNonce": "45e25e9b-0a6f-4070-8c85-2956eda1b466",
		"PhoneNumbers": "15300000001", "SignName": "阿里云短信测试专用", "TemplateParam": `{"customer":"test"}`,
		"TemplateCode": "SMS_71390007", "OutId": "123", "RegionId": "cn-hangzhou", "Action": "SendSms", "Version": "2017-05-25",
		"Format": "XML", "SignatureMethod": "HMAC-SHA1", "SignatureVersion": "1.0",
	}
	if got := AliyunSignature(http.MethodGet, params, "testSecret"); got != "zJDF+Lrzhj/ThnlvIToysFRq6t4=" {
		t.Fatalf("AliyunSignature = %q", got)
	}
	// Signature 自身不参与签名。
	params["Signature"] = "whatever"
	if got := AliyunSignature(http.MethodGet, params, "testSecret"); got != "zJDF+Lrzhj/ThnlvIToysFRq6t4=" {
		t.Fatalf("AliyunSignature (with Signature present) = %q", got)
	}
	if aliyunEscape("a b*c~d/e+f") != "a%20b%2Ac~d%2Fe%2Bf" {
		t.Fatalf("aliyunEscape = %q", aliyunEscape("a b*c~d/e+f"))
	}
}

// 腾讯云官方文档的 TC3 签名示例（CVM DescribeInstances）。
func TestTencentAuthorization_OfficialVector(t *testing.T) {
	t.Parallel()
	got := TencentAuthorization("AKID********************************", "********************************", "cvm", "cvm.tencentcloudapi.com",
		"application/json; charset=utf-8", []byte(`{"Limit": 1, "Filters": [{"Values": ["未命名"], "Name": "instance-name"}]}`), time.Unix(1551113065, 0))
	const want = "TC3-HMAC-SHA256 Credential=AKID********************************/2019-02-25/cvm/tc3_request, SignedHeaders=content-type;host, Signature="
	if !strings.HasPrefix(got, want) || len(got) != len(want)+64 {
		t.Fatalf("TencentAuthorization = %q", got)
	}
}

const (
	telecomSecret   = "sk-very-secret-value" //nolint:gosec // 测试用的假密钥
	telecomDispatch = "018f3e1a-0a0a-7000-8000-000000000001"
)

var fixedNow = time.Date(2026, 12, 12, 2, 0, 0, 0, time.UTC)

type telecomCapture struct {
	mu      sync.Mutex
	form    url.Values
	json    map[string]any
	headers http.Header
	sigOK   bool
	calls   int
}

// newAliyunServer 假的阿里云入口：独立重算表单签名并校验。
func newAliyunServer(t *testing.T, status int, reply string) (*httptest.Server, *telecomCapture) {
	t.Helper()
	c := &telecomCapture{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		form, _ := url.ParseQuery(string(raw))
		params := map[string]string{}
		for k := range form {
			params[k] = form.Get(k)
		}
		c.mu.Lock()
		c.calls++
		c.form, c.headers = form, r.Header.Clone()
		c.sigOK = r.Method == http.MethodPost && form.Get("Signature") != "" && AliyunSignature(http.MethodPost, params, telecomSecret) == form.Get("Signature")
		c.mu.Unlock()
		w.WriteHeader(status)
		_, _ = w.Write([]byte(reply))
	}))
	t.Cleanup(srv.Close)
	return srv, c
}

// newTencentServer 假的腾讯云入口：独立重算 Authorization 并校验。
func newTencentServer(t *testing.T, service string, status int, reply string) (*httptest.Server, *telecomCapture) {
	t.Helper()
	c := &telecomCapture{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		want := TencentAuthorization("AKIDtest", telecomSecret, service, r.Host, r.Header.Get("Content-Type"), raw, fixedNow)
		c.mu.Lock()
		c.calls++
		c.json = nil
		_ = json.Unmarshal(raw, &c.json)
		c.headers = r.Header.Clone()
		c.sigOK = r.Method == http.MethodPost && r.Header.Get("Authorization") == want
		c.mu.Unlock()
		w.WriteHeader(status)
		_, _ = w.Write([]byte(reply))
	}))
	t.Cleanup(srv.Close)
	return srv, c
}

func telecomSender(provider, channelType, endpoint string) *TelecomSender {
	return NewTelecomSender(netguard.Policy{}).WithEndpoint(provider, channelType, endpoint).
		WithClock(func() time.Time { return fixedNow }, func() (string, error) { return "nonce-1", nil })
}

func telecomMessage(recipient string) biz.RenderedMessage {
	return biz.RenderedMessage{
		EventID: "e1", Title: "主机失联\nweb-1", Subject: "S", Body: "B", Severity: 3, Payload: []byte(`{"host":"web-1"}`),
		Recipient: recipient, DispatchID: telecomDispatch, EventTime: fixedNow,
	}
}

var telecomParams = []notifycontract.TelecomParam{{Name: "title", Source: "title"}, {Name: "host", Source: "payload:host"}, {Name: "level", Source: "severity"}}

func aliyunChannel(channelType string) *biz.Channel {
	cfg := &biz.TelecomConfig{Provider: "aliyun", AccessKeyID: "LTAItest", TemplateCode: "TPL_1", Params: telecomParams, CountryCode: "86"}
	if channelType == biz.ChannelTypeSMS {
		cfg.SignName = "运维平台"
	} else {
		cfg.PlayTimes, cfg.ShowNumber = 2, "057112345678"
	}
	return &biz.Channel{ID: "c1", Type: channelType, Telecom: cfg, Secret: telecomSecret}
}

func tencentChannel(channelType string) *biz.Channel {
	cfg := &biz.TelecomConfig{Provider: "tencent", AccessKeyID: "AKIDtest", Region: "ap-guangzhou", AppID: "1400000001", TemplateCode: "998877", Params: telecomParams, CountryCode: "86"}
	if channelType == biz.ChannelTypeSMS {
		cfg.SignName = "运维平台"
	} else {
		cfg.PlayTimes = 3
	}
	return &biz.Channel{ID: "c2", Type: channelType, Telecom: cfg, Secret: telecomSecret}
}

func TestTelecomSender_AliyunSMS(t *testing.T) {
	t.Parallel()
	srv, c := newAliyunServer(t, 200, `{"Code":"OK","Message":"OK","BizId":"biz-123","RequestId":"r1"}`)
	s := telecomSender("aliyun", biz.ChannelTypeSMS, srv.URL)
	res, err := s.Send(context.Background(), aliyunChannel(biz.ChannelTypeSMS), telecomMessage("+8613800138000"))
	if err != nil || res.ProviderMsgID != "biz-123" {
		t.Fatalf("Send() = %+v, %v", res, err)
	}
	if !c.sigOK {
		t.Fatal("server could not verify the request signature")
	}
	f := c.form
	if f.Get("Action") != "SendSms" || f.Get("PhoneNumbers") != "13800138000" || f.Get("SignName") != "运维平台" || f.Get("TemplateCode") != "TPL_1" ||
		f.Get("OutId") != telecomDispatch || f.Get("AccessKeyId") != "LTAItest" || f.Get("Version") != "2017-05-25" || f.Get("Format") != "JSON" ||
		f.Get("Timestamp") != "2026-12-12T02:00:00Z" || f.Get("SignatureNonce") != "nonce-1" || f.Get("RegionId") != "cn-hangzhou" {
		t.Fatalf("form = %v", f)
	}
	var tp map[string]string
	if err := json.Unmarshal([]byte(f.Get("TemplateParam")), &tp); err != nil || !reflect.DeepEqual(tp, map[string]string{"title": "主机失联 web-1", "host": "web-1", "level": "严重"}) {
		t.Fatalf("TemplateParam = %q (%v)", f.Get("TemplateParam"), err)
	}
	if strings.Contains(f.Encode(), telecomSecret) {
		t.Fatal("the secret must never be sent")
	}
	// 国际号码：区号 + 号码，不带加号。
	if _, err := s.Send(context.Background(), aliyunChannel(biz.ChannelTypeSMS), telecomMessage("+14155552671")); err != nil || c.form.Get("PhoneNumbers") != "14155552671" {
		t.Fatalf("international: %v, PhoneNumbers = %q", err, c.form.Get("PhoneNumbers"))
	}
}

func TestTelecomSender_AliyunVoice(t *testing.T) {
	t.Parallel()
	srv, c := newAliyunServer(t, 200, `{"Code":"OK","Message":"OK","CallId":"call-9^1","RequestId":"r1"}`)
	s := telecomSender("aliyun", biz.ChannelTypeVoice, srv.URL)
	res, err := s.Send(context.Background(), aliyunChannel(biz.ChannelTypeVoice), telecomMessage("+8613800138000"))
	if err != nil || res.ProviderMsgID != "call-9^1" {
		t.Fatalf("Send() = %+v, %v", res, err)
	}
	f := c.form
	if !c.sigOK || f.Get("Action") != "SingleCallByTts" || f.Get("CalledNumber") != "13800138000" || f.Get("TtsCode") != "TPL_1" ||
		f.Get("OutId") != telecomDispatch || f.Get("PlayTimes") != "2" || f.Get("CalledShowNumber") != "57112345678" || f.Get("SignName") != "" {
		t.Fatalf("sigOK = %v, form = %v", c.sigOK, f)
	}
	if !strings.Contains(f.Get("TtsParam"), `"host":"web-1"`) {
		t.Fatalf("TtsParam = %q", f.Get("TtsParam"))
	}
	// 语音只支持大陆号码：不出站。
	before := c.calls
	res, err = s.Send(context.Background(), aliyunChannel(biz.ChannelTypeVoice), telecomMessage("+14155552671"))
	if err == nil || res.Retryable || c.calls != before {
		t.Fatalf("non-mainland voice: %+v, %v, calls %d→%d", res, err, before, c.calls)
	}
}

func TestTelecomSender_TencentSMS(t *testing.T) {
	t.Parallel()
	srv, c := newTencentServer(t, "sms", 200, `{"Response":{"SendStatusSet":[{"SerialNo":"serial-1","PhoneNumber":"+8613800138000","Code":"Ok","Message":"send success"}],"RequestId":"r1"}}`)
	s := telecomSender("tencent", biz.ChannelTypeSMS, srv.URL)
	res, err := s.Send(context.Background(), tencentChannel(biz.ChannelTypeSMS), telecomMessage("+8613800138000"))
	if err != nil || res.ProviderMsgID != "serial-1" {
		t.Fatalf("Send() = %+v, %v", res, err)
	}
	if !c.sigOK {
		t.Fatal("server could not verify the Authorization header")
	}
	h, b := c.headers, c.json
	if h.Get("X-TC-Action") != "SendSms" || h.Get("X-TC-Version") != "2021-01-11" || h.Get("X-TC-Region") != "ap-guangzhou" || h.Get("X-TC-Timestamp") != "1797040800" {
		t.Fatalf("headers = %v", h)
	}
	if !reflect.DeepEqual(b["PhoneNumberSet"], []any{"+8613800138000"}) || b["SmsSdkAppId"] != "1400000001" || b["SignName"] != "运维平台" ||
		b["TemplateId"] != "998877" || b["SessionContext"] != telecomDispatch ||
		!reflect.DeepEqual(b["TemplateParamSet"], []any{"主机失联 web-1", "web-1", "严重"}) {
		t.Fatalf("body = %v", b)
	}
}

func TestTelecomSender_TencentVoice(t *testing.T) {
	t.Parallel()
	srv, c := newTencentServer(t, "vms", 200, `{"Response":{"SendStatus":{"CallId":"call-77","SessionContext":"x"},"RequestId":"r1"}}`)
	s := telecomSender("tencent", biz.ChannelTypeVoice, srv.URL)
	ch := tencentChannel(biz.ChannelTypeVoice)
	ch.Telecom.Params = nil
	res, err := s.Send(context.Background(), ch, telecomMessage("+8613800138000"))
	if err != nil || res.ProviderMsgID != "call-77" {
		t.Fatalf("Send() = %+v, %v", res, err)
	}
	h, b := c.headers, c.json
	if !c.sigOK || h.Get("X-TC-Action") != "SendTtsVoice" || h.Get("X-TC-Version") != "2020-09-02" {
		t.Fatalf("sigOK = %v, headers = %v", c.sigOK, h)
	}
	if b["CalledNumber"] != "+8613800138000" || b["VoiceSdkAppid"] != "1400000001" || b["TemplateId"] != "998877" ||
		b["SessionContext"] != telecomDispatch || b["PlayTimes"] != float64(3) {
		t.Fatalf("body = %v", b)
	}
	// 没有模板变量也要传空数组（而不是 null）。
	if set, ok := b["TemplateParamSet"].([]any); !ok || len(set) != 0 {
		t.Fatalf("TemplateParamSet = %#v", b["TemplateParamSet"])
	}
}

func TestTelecomSender_ErrorClassification(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name, provider, typ string
		status              int
		reply               string
		retryable           bool
	}{
		{"aliyun business limit", "aliyun", biz.ChannelTypeSMS, 200, `{"Code":"isv.BUSINESS_LIMIT_CONTROL","Message":"触发分钟级流控Permits:1, 号码 13800138000","RequestId":"r"}`, false},
		{"aliyun bad number", "aliyun", biz.ChannelTypeSMS, 400, `{"Code":"isv.MOBILE_NUMBER_ILLEGAL","Message":"非法手机号 13800138000","RequestId":"r"}`, false},
		{"aliyun system error", "aliyun", biz.ChannelTypeVoice, 200, `{"Code":"isp.SYSTEM_ERROR","Message":"系统错误","RequestId":"r"}`, true},
		{"aliyun throttling", "aliyun", biz.ChannelTypeVoice, 400, `{"Code":"Throttling.User","Message":"Request was denied due to user flow control.","RequestId":"r"}`, true},
		{"aliyun 503 html", "aliyun", biz.ChannelTypeSMS, 503, `<html>bad gateway</html>`, true},
		{"aliyun 403 html", "aliyun", biz.ChannelTypeSMS, 403, `<html>forbidden</html>`, false},
		{"aliyun 500 with code", "aliyun", biz.ChannelTypeSMS, 500, `{"Code":"SomethingElse","Message":"x","RequestId":"r"}`, true},
		{"tencent auth failure", "tencent", biz.ChannelTypeSMS, 200, `{"Response":{"Error":{"Code":"AuthFailure.SignatureFailure","Message":"bad signature"},"RequestId":"r"}}`, false},
		{"tencent internal", "tencent", biz.ChannelTypeVoice, 200, `{"Response":{"Error":{"Code":"InternalError.OtherError","Message":"oops"},"RequestId":"r"}}`, true},
		{"tencent rate limit", "tencent", biz.ChannelTypeSMS, 200, `{"Response":{"Error":{"Code":"RequestLimitExceeded","Message":"too fast"},"RequestId":"r"}}`, true},
		{"tencent per-number failure", "tencent", biz.ChannelTypeSMS, 200, `{"Response":{"SendStatusSet":[{"SerialNo":"","Code":"LimitExceeded.PhoneNumberDailyLimit","Message":"号码 +8613800138000 超限"}],"RequestId":"r"}}`, false},
		{"tencent empty status set", "tencent", biz.ChannelTypeSMS, 200, `{"Response":{"SendStatusSet":[],"RequestId":"r"}}`, false},
		{"tencent voice no call id", "tencent", biz.ChannelTypeVoice, 200, `{"Response":{"RequestId":"r"}}`, false},
		{"tencent 502 garbage", "tencent", biz.ChannelTypeVoice, 502, `oops`, true},
		{"tencent 200 garbage", "tencent", biz.ChannelTypeVoice, 200, `{}`, false},
	}
	for _, c := range cases {
		var (
			srv *httptest.Server
			ch  *biz.Channel
		)
		if c.provider == "aliyun" {
			srv, _ = newAliyunServer(t, c.status, c.reply)
			ch = aliyunChannel(c.typ)
		} else {
			srv, _ = newTencentServer(t, "sms", c.status, c.reply)
			ch = tencentChannel(c.typ)
		}
		res, err := telecomSender(c.provider, c.typ, srv.URL).Send(context.Background(), ch, telecomMessage("+8613800138000"))
		if err == nil {
			t.Errorf("%s: want error", c.name)
			continue
		}
		if res.Retryable != c.retryable || res.ProviderMsgID != "" {
			t.Errorf("%s: result = %+v (%v), want retryable=%v", c.name, res, err, c.retryable)
		}
		// 错误文案会落进 last_error / 投递明细 / 日志：不带密钥，也不带完整号码。
		if msg := err.Error(); strings.Contains(msg, telecomSecret) || strings.Contains(msg, "13800138000") {
			t.Errorf("%s: error leaks secret or phone number: %s", c.name, msg)
		}
	}
}

func TestTelecomSender_RetryAfterAndTransport(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Retry-After", "7")
		w.WriteHeader(http.StatusTooManyRequests)
	}))
	t.Cleanup(srv.Close)
	res, err := telecomSender("aliyun", biz.ChannelTypeSMS, srv.URL).Send(context.Background(), aliyunChannel(biz.ChannelTypeSMS), telecomMessage("+8613800138000"))
	if err == nil || !res.Retryable || res.RetryAfter != 7*time.Second {
		t.Fatalf("429: %+v, %v", res, err)
	}
	// 连接失败：可重试，错误里不带请求地址。
	dead := httptest.NewServer(http.NotFoundHandler())
	deadURL := dead.URL
	dead.Close()
	res, err = telecomSender("tencent", biz.ChannelTypeSMS, deadURL+"/secret-path").Send(context.Background(), tencentChannel(biz.ChannelTypeSMS), telecomMessage("+8613800138000"))
	if err == nil || !res.Retryable || strings.Contains(err.Error(), "secret-path") {
		t.Fatalf("transport error: %+v, %v", res, err)
	}
	// 出站策略：拒绝回环地址时请求发不出去。
	strict := NewTelecomSender(netguard.Policy{BlockLoopback: true}).WithEndpoint("aliyun", biz.ChannelTypeSMS, srv.URL)
	if _, err := strict.Send(context.Background(), aliyunChannel(biz.ChannelTypeSMS), telecomMessage("+8613800138000")); err == nil {
		t.Fatal("a loopback endpoint must be refused under a strict outbound policy")
	}
}

func TestTelecomSender_Preconditions(t *testing.T) {
	t.Parallel()
	s := NewTelecomSender(netguard.Policy{})
	if !s.Supports(biz.ChannelTypeSMS) || !s.Supports(biz.ChannelTypeVoice) || s.Supports(biz.ChannelTypeEmail) {
		t.Fatal("Supports")
	}
	if !NewMux(NewPluginSender(nil), netguard.Policy{}).Supports(biz.ChannelTypeVoice) {
		t.Fatal("mux must include the telecom adapter")
	}
	ctx := context.Background()
	bad := []struct {
		name string
		ch   *biz.Channel
		msg  biz.RenderedMessage
	}{
		{"no config", &biz.Channel{Type: biz.ChannelTypeSMS, Secret: "x"}, telecomMessage("+8613800138000")},
		{"no secret", func() *biz.Channel { c := aliyunChannel(biz.ChannelTypeSMS); c.Secret = ""; return c }(), telecomMessage("+8613800138000")},
		{"bad recipient", aliyunChannel(biz.ChannelTypeSMS), telecomMessage("ops@example.com")},
		{"unknown provider", func() *biz.Channel { c := aliyunChannel(biz.ChannelTypeSMS); c.Telecom.Provider = "twilio"; return c }(), telecomMessage("+8613800138000")},
	}
	for _, b := range bad {
		if res, err := s.Send(ctx, b.ch, b.msg); err == nil || res.Retryable {
			t.Errorf("%s: %+v, %v", b.name, res, err)
		}
	}
}

func TestScrubDigits(t *testing.T) {
	t.Parallel()
	cases := map[string]string{
		"号码 13800138000 超限":    "号码 *******8000 超限",
		"code 123456 ok":       "code 123456 ok",
		"+8613800138000":       "+*********8000",
		"":                     "",
		"1234567":              "***4567",
		"a1b22c333":            "a1b22c333",
		"tail 008613800138000": "tail ***********8000",
	}
	for in, want := range cases {
		if got := scrubDigits(in); got != want {
			t.Errorf("scrubDigits(%q) = %q, want %q", in, got, want)
		}
	}
}

// ---- 回调解析 ----

func TestParseCallback_Aliyun(t *testing.T) {
	t.Parallel()
	p := NewTelecomCallbackParser()
	body := `[
	 {"call_id":"c1","out_id":"` + telecomDispatch + `","status_code":"200000","status_msg":"用户听完","duration":"12","callee":"13800138000","dtmf":"2#1"},
	 {"call_id":"c2","out_id":"d2","status_code":200005,"status_msg":"用户无应答","duration":0,"callee":"13900139000"},
	 {"call_id":"c3","out_id":"d3","status_code":"200002","status_msg":"用户占线","duration":"0"},
	 {"call_id":"c4","out_id":"d4","status_code":"200010","status_msg":"用户关机"},
	 {"call_id":"c5","out_id":"d5","status_code":"200011","status_msg":"用户停机"},
	 {"call_id":"c6","out_id":"d6","status_code":"200003","status_msg":"用户拒接"},
	 {"call_id":"c7","out_id":"d7","status_code":"200999","status_msg":"线路异常"},
	 {"status_code":"200000"}
	]`
	rs, reply, err := p.ParseCallback("aliyun", []byte(body))
	if err != nil || string(reply) != `{"code":0,"msg":"成功"}` {
		t.Fatalf("ParseCallback = %q, %v", reply, err)
	}
	if len(rs) != 8 {
		t.Fatalf("receipts = %d: %+v", len(rs), rs)
	}
	first, key := rs[0], rs[1]
	if first.Kind != notifycontract.ReceiptKindStatus || first.Result != notifycontract.ReceiptAnswered || first.DispatchID != telecomDispatch ||
		first.ProviderMsgID != "c1" || first.DurationS != 12 || first.Callee != "13800138000" || first.Code != "200000" {
		t.Fatalf("first = %+v", first)
	}
	if key.Kind != notifycontract.ReceiptKindKeypress || key.Digit != "1" || key.DispatchID != telecomDispatch || key.ProviderMsgID != "c1" {
		t.Fatalf("keypress = %+v", key)
	}
	want := []int32{notifycontract.ReceiptNoAnswer, notifycontract.ReceiptBusy, notifycontract.ReceiptUnreachable, notifycontract.ReceiptInvalid, notifycontract.ReceiptRejected, notifycontract.ReceiptFailed}
	for i, w := range want {
		if rs[i+2].Result != w || rs[i+2].Kind != notifycontract.ReceiptKindStatus {
			t.Errorf("receipt %d = %+v, want result %d", i+2, rs[i+2], w)
		}
	}
	if rs[2].Code != "200005" {
		t.Fatalf("numeric status_code = %q", rs[2].Code)
	}
	// 单个对象也接受；只有井号没有数字键的按键不产生回执。
	rs, _, err = p.ParseCallback("aliyun", []byte(`{"call_id":"c1","status_code":"200000","dtmf":"#"}`))
	if err != nil || len(rs) != 1 {
		t.Fatalf("single object = %+v, %v", rs, err)
	}
	for _, garbage := range []string{"", "not json", `"str"`, `123`, `[1,2]`} {
		if _, _, err := p.ParseCallback("aliyun", []byte(garbage)); err == nil {
			t.Errorf("aliyun garbage %q: want error", garbage)
		}
	}
	if _, _, err := p.ParseCallback("twilio", []byte(`[]`)); err == nil {
		t.Fatal("unknown provider must be rejected")
	}
}

func TestParseCallback_Tencent(t *testing.T) {
	t.Parallel()
	p := NewTelecomCallbackParser()
	one := func(body string) biz.Receipt {
		t.Helper()
		rs, reply, err := p.ParseCallback("tencent", []byte(body))
		if err != nil || len(rs) != 1 || string(reply) != `{"result":0,"errmsg":"OK"}` {
			t.Fatalf("ParseCallback(%s) = %+v, %q, %v", body, rs, reply, err)
		}
		return rs[0]
	}
	r := one(`{"voiceprompt_callback":{"result":"0","accept_time":"1470197211","call_from":"","callid":"call-1","end_calltime":"1470197221","fee":"1","mobile":"13800138000","nationcode":"86","start_calltime":"1470197196"}}`)
	if r.Kind != notifycontract.ReceiptKindStatus || r.Result != notifycontract.ReceiptAnswered || r.ProviderMsgID != "call-1" || r.Callee != "+8613800138000" || r.DurationS != 25 || r.DispatchID != "" {
		t.Fatalf("answered = %+v", r)
	}
	r = one(`{"voiceprompt_callback":{"result":2,"callid":"call-2","mobile":13800138000,"nationcode":86,"sessionContext":"` + telecomDispatch + `"}}`)
	if r.Result != notifycontract.ReceiptNoAnswer || r.Code != "2" || r.DispatchID != telecomDispatch || r.Callee != "+8613800138000" {
		t.Fatalf("not answered (numeric fields) = %+v", r)
	}
	r = one(`{"voicekey_callback":{"callid":"call-1","keypress":"1","mobile":"13800138000","nationcode":"86"}}`)
	if r.Kind != notifycontract.ReceiptKindKeypress || r.Digit != "1" || r.ProviderMsgID != "call-1" {
		t.Fatalf("keypress = %+v", r)
	}
	r = one(`{"voice_failure_callback":{"callid":"call-3","failure_code":8,"failure_reason":"空号","mobile":"13800138000","nationcode":"86"}}`)
	if r.Kind != notifycontract.ReceiptKindStatus || r.Result != notifycontract.ReceiptInvalid || r.Code != "8" {
		t.Fatalf("failure = %+v", r)
	}
	// 不认识的事件、没有通话标识的事件：忽略而不是报错（应答成功，供应商不必重推）。
	for _, body := range []string{`{"something_else":{"callid":"x"}}`, `{"voiceprompt_callback":{"result":"0"}}`, `{"voicekey_callback":{"callid":"c","keypress":"#"}}`, `{"voiceprompt_callback":"str"}`} {
		if rs, _, err := p.ParseCallback("tencent", []byte(body)); err != nil || len(rs) != 0 {
			t.Errorf("tencent %s = %+v, %v", body, rs, err)
		}
	}
	for _, garbage := range []string{"", "nope", `[1]`, `{}`} {
		if _, _, err := p.ParseCallback("tencent", []byte(garbage)); err == nil {
			t.Errorf("tencent garbage %q: want error", garbage)
		}
	}
}

// TestTelecomSender_UncertainVoiceOutcome 语音外呼在请求已经发给对端之后断了（没拿到应答）：电话可能已经拨出，
// 不自动重试（Uncertain，不是 Retryable）；请求根本没发出去的照常重试；短信在同样情况下照常重试。
func TestTelecomSender_UncertainVoiceOutcome(t *testing.T) {
	t.Parallel()
	// 读完请求就断开连接，不回应答。
	drop := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		conn, _, err := w.(http.Hijacker).Hijack()
		if err == nil {
			_ = conn.Close()
		}
	}))
	t.Cleanup(drop.Close)
	msg := telecomMessage("+8613800138000")
	for _, tc := range []struct {
		provider string
		ch       *biz.Channel
	}{{"aliyun", aliyunChannel(biz.ChannelTypeVoice)}, {"tencent", tencentChannel(biz.ChannelTypeVoice)}} {
		res, err := telecomSender(tc.provider, biz.ChannelTypeVoice, drop.URL).Send(context.Background(), tc.ch, msg)
		if err == nil || res.Retryable || !res.Uncertain || !strings.Contains(err.Error(), "outcome unknown") {
			t.Fatalf("%s voice, connection dropped after the request: %+v, %v", tc.provider, res, err)
		}
	}
	res, err := telecomSender("aliyun", biz.ChannelTypeSMS, drop.URL).Send(context.Background(), aliyunChannel(biz.ChannelTypeSMS), msg)
	if err == nil || !res.Retryable || res.Uncertain {
		t.Fatalf("sms, connection dropped after the request: %+v, %v", res, err)
	}
	// 连不上：请求没有发出去，语音也可以放心重试。
	dead := httptest.NewServer(http.NotFoundHandler())
	deadURL := dead.URL
	dead.Close()
	res, err = telecomSender("aliyun", biz.ChannelTypeVoice, deadURL).Send(context.Background(), aliyunChannel(biz.ChannelTypeVoice), msg)
	if err == nil || !res.Retryable || res.Uncertain {
		t.Fatalf("voice, connection refused: %+v, %v", res, err)
	}
}
