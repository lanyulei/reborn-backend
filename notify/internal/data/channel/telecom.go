package channel

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha1" //nolint:gosec // 阿里云 RPC 签名算法固定为 HMAC-SHA1（协议规定，非自选）
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/lanyulei/reborn/backend/kit/netguard"
	"github.com/lanyulei/reborn/backend/kit/notifycontract"
	"github.com/lanyulei/reborn/backend/notify/internal/biz"
)

// 短信 / 语音供应商的官方入口。入口是写死的（不由渠道配置给出）：渠道配置里没有任何能改变请求去向的字段，
// 不存在把密钥签名后的请求引到别处的可能。测试经 WithEndpoint 指向 httptest。
const (
	AliyunSMSEndpoint    = "https://dysmsapi.aliyuncs.com/"
	AliyunVoiceEndpoint  = "https://dyvmsapi.aliyuncs.com/"
	TencentSMSEndpoint   = "https://sms.tencentcloudapi.com/"
	TencentVoiceEndpoint = "https://vms.tencentcloudapi.com/"
)

// 接口版本与缺省地域。
const (
	aliyunAPIVersion     = "2017-05-25"
	aliyunDefaultRegion  = "cn-hangzhou"
	tencentSMSVersion    = "2021-01-11"
	tencentVoiceVersion  = "2020-09-02"
	telecomResponseLimit = 64 << 10
)

// TelecomSender 短信 / 语音适配器（阿里云、腾讯云；签名按各家协议手写，不引入 SDK）。
// 一次调用只发给一个号码：任务本就是按号码拆开的，批量接口的「部分成功」没法落到单条任务上。
type TelecomSender struct {
	client    *http.Client
	endpoints map[string]string
	now       func() time.Time
	nonce     func() (string, error)
}

// NewTelecomSender new a TelecomSender；policy 是出站地址策略（官方入口在公网，Strict 即可）。
func NewTelecomSender(policy netguard.Policy) *TelecomSender {
	return &TelecomSender{
		client: &http.Client{
			Transport:     netguard.NewDialer(policy, 3*time.Second).Transport(&http.Transport{MaxIdleConns: 32, MaxIdleConnsPerHost: 8, IdleConnTimeout: 90 * time.Second}),
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
		endpoints: map[string]string{
			endpointKey(notifycontract.TelecomProviderAliyun, biz.ChannelTypeSMS):    AliyunSMSEndpoint,
			endpointKey(notifycontract.TelecomProviderAliyun, biz.ChannelTypeVoice):  AliyunVoiceEndpoint,
			endpointKey(notifycontract.TelecomProviderTencent, biz.ChannelTypeSMS):   TencentSMSEndpoint,
			endpointKey(notifycontract.TelecomProviderTencent, biz.ChannelTypeVoice): TencentVoiceEndpoint,
		},
		now:   time.Now,
		nonce: randomNonce,
	}
}

func endpointKey(provider, channelType string) string { return provider + "/" + channelType }

// WithEndpoint 覆盖某供应商某类渠道的入口（测试用）。
func (s *TelecomSender) WithEndpoint(provider, channelType, endpoint string) *TelecomSender {
	s.endpoints[endpointKey(provider, channelType)] = endpoint
	return s
}

// WithClock 覆盖时钟与随机串（测试用：签名可复现）。
func (s *TelecomSender) WithClock(now func() time.Time, nonce func() (string, error)) *TelecomSender {
	if now != nil {
		s.now = now
	}
	if nonce != nil {
		s.nonce = nonce
	}
	return s
}

func randomNonce() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(b[:]), nil
}

// Supports implements biz.ChannelSender.
func (s *TelecomSender) Supports(channelType string) bool {
	return notifycontract.IsTelecomChannel(channelType)
}

// Send implements biz.ChannelSender.
func (s *TelecomSender) Send(ctx context.Context, ch *biz.Channel, msg biz.RenderedMessage) (biz.SendResult, error) {
	cfg := ch.Telecom
	if cfg == nil {
		return biz.SendResult{}, errors.New("telecom channel config missing")
	}
	if ch.Secret == "" {
		return biz.SendResult{}, errors.New("telecom channel secret (access key secret) missing")
	}
	// 收件号码由路由阶段归一成 E.164；这里再核一次——死信重放、人工改库都可能带进别的写法，不拿不合法的号码外呼。
	phone, ok := notifycontract.NormalizePhone(msg.Recipient, cfg.CountryCode)
	if !ok {
		return biz.SendResult{}, errors.New("recipient is not a valid phone number")
	}
	endpoint, ok := s.endpoints[endpointKey(cfg.Provider, ch.Type)]
	if !ok {
		return biz.SendResult{}, fmt.Errorf("telecom provider %q is not supported", cfg.Provider)
	}
	values := notifycontract.ResolveTelecomParams(cfg.Params, biz.TelecomValuesFor(msg))
	var (
		id  string
		res biz.SendResult
		err error
	)
	switch cfg.Provider {
	case notifycontract.TelecomProviderAliyun:
		id, res, err = s.sendAliyun(ctx, endpoint, ch, phone, values, msg.DispatchID)
	default:
		id, res, err = s.sendTencent(ctx, endpoint, ch, phone, values, msg.DispatchID)
	}
	res.ProviderMsgID = id
	return res, err
}

// ---- 阿里云（RPC 风格：公共参数 + HMAC-SHA1 签名，表单 POST）----

type aliyunResponse struct {
	Code      string `json:"Code"`
	Message   string `json:"Message"`
	RequestID string `json:"RequestId"`
	BizID     string `json:"BizId"`
	CallID    string `json:"CallId"`
}

func (s *TelecomSender) sendAliyun(ctx context.Context, endpoint string, ch *biz.Channel, phone string, values []string, dispatchID string) (string, biz.SendResult, error) {
	cfg := ch.Telecom
	cc, national := notifycontract.SplitE164(phone, notifycontract.TelecomDefaultCountryCode)
	templateParam, err := aliyunTemplateParam(cfg.Params, values)
	if err != nil {
		return "", biz.SendResult{}, err
	}
	params := map[string]string{}
	if ch.Type == biz.ChannelTypeVoice {
		// 语音通知接口只接中国大陆号码（不带区号）。
		if cc == "" {
			return "", biz.SendResult{}, errors.New("aliyun voice calls support mainland China numbers only")
		}
		params["Action"] = "SingleCallByTts"
		params["CalledNumber"] = national
		params["TtsCode"] = cfg.TemplateCode
		if templateParam != "" {
			params["TtsParam"] = templateParam
		}
		if cfg.ShowNumber != "" {
			if _, show := notifycontract.SplitE164(mustNormalize(cfg.ShowNumber, cfg.CountryCode), notifycontract.TelecomDefaultCountryCode); show != "" {
				params["CalledShowNumber"] = show
			}
		}
		if cfg.PlayTimes > 0 {
			params["PlayTimes"] = strconv.Itoa(int(cfg.PlayTimes))
		}
	} else {
		// 短信：大陆号码不带区号；其它国家 / 地区是「区号 + 号码」，不带加号。
		number := national
		if cc == "" {
			number = strings.TrimPrefix(phone, "+")
		}
		params["Action"] = "SendSms"
		params["PhoneNumbers"] = number
		params["SignName"] = cfg.SignName
		params["TemplateCode"] = cfg.TemplateCode
		if templateParam != "" {
			params["TemplateParam"] = templateParam
		}
	}
	if dispatchID != "" {
		params["OutId"] = dispatchID
	}
	nonce, err := s.nonce()
	if err != nil {
		return "", biz.SendResult{Retryable: true}, fmt.Errorf("generate nonce: %w", err)
	}
	region := cfg.Region
	if region == "" {
		region = aliyunDefaultRegion
	}
	params["AccessKeyId"] = cfg.AccessKeyID
	params["Format"] = "JSON"
	params["RegionId"] = region
	params["SignatureMethod"] = "HMAC-SHA1"
	params["SignatureNonce"] = nonce
	params["SignatureVersion"] = "1.0"
	params["Timestamp"] = s.now().UTC().Format("2006-01-02T15:04:05Z")
	params["Version"] = aliyunAPIVersion
	params["Signature"] = AliyunSignature(http.MethodPost, params, ch.Secret)

	form := url.Values{}
	for k, v := range params {
		form.Set(k, v)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, strings.NewReader(form.Encode()))
	if err != nil {
		return "", biz.SendResult{}, fmt.Errorf("build request: %w", err)
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	status, body, retryAfter, sent, err := s.do(req)
	if err != nil {
		return "", transportFailure(ch.Type, sent), transportError(ch.Type, sent, err)
	}
	var out aliyunResponse
	if jerr := json.Unmarshal(body, &out); jerr != nil || out.Code == "" {
		// 没有可识别的应答体：按 HTTP 状态归类（5xx / 429 可重试，其余确定性失败）。
		return "", biz.SendResult{Retryable: retryableStatus(status), RetryAfter: retryAfter}, fmt.Errorf("aliyun: unexpected response (http %d)", status)
	}
	id := out.BizID
	if ch.Type == biz.ChannelTypeVoice {
		id = out.CallID
	}
	if out.Code == "OK" {
		return id, biz.SendResult{}, nil
	}
	return "", biz.SendResult{Retryable: aliyunRetryable(out.Code) || retryableStatus(status), RetryAfter: retryAfter},
		fmt.Errorf("aliyun: %s: %s (request %s)", out.Code, scrubDigits(out.Message), out.RequestID)
}

// aliyunTemplateParam 模板变量的 JSON 对象（变量名 → 取值）；没有变量返回空串（不传该参数）。
func aliyunTemplateParam(params []notifycontract.TelecomParam, values []string) (string, error) {
	if len(params) == 0 {
		return "", nil
	}
	obj := make(map[string]string, len(params))
	for i, p := range params {
		obj[p.Name] = values[i]
	}
	raw, err := json.Marshal(obj)
	if err != nil {
		return "", fmt.Errorf("encode template params: %w", err)
	}
	return string(raw), nil
}

// AliyunSignature 阿里云 RPC 签名：参数按名字排序、各自百分号编码后以 & 连接；待签串 = METHOD&%2F&编码(规范化串)；
// HMAC-SHA1（密钥 = AccessKeySecret + "&"）后 Base64。params 不含 Signature。
func AliyunSignature(method string, params map[string]string, secret string) string {
	keys := make([]string, 0, len(params))
	for k := range params {
		if k != "Signature" {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	var b strings.Builder
	for i, k := range keys {
		if i > 0 {
			b.WriteByte('&')
		}
		b.WriteString(aliyunEscape(k))
		b.WriteByte('=')
		b.WriteString(aliyunEscape(params[k]))
	}
	stringToSign := method + "&" + aliyunEscape("/") + "&" + aliyunEscape(b.String())
	mac := hmac.New(sha1.New, []byte(secret+"&"))
	mac.Write([]byte(stringToSign))
	return base64.StdEncoding.EncodeToString(mac.Sum(nil))
}

// aliyunEscape RFC 3986 百分号编码（空格 %20、星号 %2A、波浪号不编码）。
func aliyunEscape(s string) string {
	e := url.QueryEscape(s)
	e = strings.ReplaceAll(e, "+", "%20")
	e = strings.ReplaceAll(e, "*", "%2A")
	return strings.ReplaceAll(e, "%7E", "~")
}

// aliyunRetryable 值得重试的错误码：服务端自身的问题与接口限流。业务侧的拒绝（号码非法、模板 / 签名不合规、
// 余额不足、单号码流控 isv.BUSINESS_LIMIT_CONTROL）重试也不会成功，且流控类重试只会加剧。
func aliyunRetryable(code string) bool {
	switch {
	case strings.HasPrefix(code, "isp."), strings.HasPrefix(code, "Throttling"),
		strings.HasPrefix(code, "ServiceUnavailable"), strings.HasPrefix(code, "InternalError"):
		return true
	}
	return false
}

// ---- 腾讯云（API 3.0：JSON POST + TC3-HMAC-SHA256 签名）----

type tencentEnvelope struct {
	Response struct {
		Error *struct {
			Code    string `json:"Code"`
			Message string `json:"Message"`
		} `json:"Error"`
		RequestID     string `json:"RequestId"`
		SendStatusSet []struct {
			SerialNo string `json:"SerialNo"`
			Code     string `json:"Code"`
			Message  string `json:"Message"`
		} `json:"SendStatusSet"`
		SendStatus *struct {
			CallID string `json:"CallId"`
		} `json:"SendStatus"`
	} `json:"Response"`
}

func (s *TelecomSender) sendTencent(ctx context.Context, endpoint string, ch *biz.Channel, phone string, values []string, dispatchID string) (string, biz.SendResult, error) {
	cfg := ch.Telecom
	if values == nil {
		values = []string{}
	}
	var (
		action, version, service string
		payload                  any
	)
	if ch.Type == biz.ChannelTypeVoice {
		action, version, service = "SendTtsVoice", tencentVoiceVersion, "vms"
		body := map[string]any{
			"TemplateId": cfg.TemplateCode, "CalledNumber": phone, "VoiceSdkAppid": cfg.AppID,
			"TemplateParamSet": values, "SessionContext": dispatchID,
		}
		if cfg.PlayTimes > 0 {
			body["PlayTimes"] = cfg.PlayTimes
		}
		payload = body
	} else {
		action, version, service = "SendSms", tencentSMSVersion, "sms"
		payload = map[string]any{
			"PhoneNumberSet": []string{phone}, "SmsSdkAppId": cfg.AppID, "SignName": cfg.SignName,
			"TemplateId": cfg.TemplateCode, "TemplateParamSet": values, "SessionContext": dispatchID,
		}
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return "", biz.SendResult{}, fmt.Errorf("encode request: %w", err)
	}
	u, err := url.Parse(endpoint)
	if err != nil {
		return "", biz.SendResult{}, fmt.Errorf("bad endpoint: %w", err)
	}
	now := s.now().UTC()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(raw))
	if err != nil {
		return "", biz.SendResult{}, fmt.Errorf("build request: %w", err)
	}
	const contentType = "application/json; charset=utf-8"
	req.Header.Set("Content-Type", contentType)
	req.Header.Set("X-TC-Action", action)
	req.Header.Set("X-TC-Version", version)
	req.Header.Set("X-TC-Timestamp", strconv.FormatInt(now.Unix(), 10))
	req.Header.Set("X-TC-Region", cfg.Region)
	req.Header.Set("Authorization", TencentAuthorization(cfg.AccessKeyID, ch.Secret, service, u.Host, contentType, raw, now))

	status, body, retryAfter, sent, err := s.do(req)
	if err != nil {
		return "", transportFailure(ch.Type, sent), transportError(ch.Type, sent, err)
	}
	var out tencentEnvelope
	if jerr := json.Unmarshal(body, &out); jerr != nil || (out.Response.RequestID == "" && out.Response.Error == nil) {
		return "", biz.SendResult{Retryable: retryableStatus(status), RetryAfter: retryAfter}, fmt.Errorf("tencent: unexpected response (http %d)", status)
	}
	if e := out.Response.Error; e != nil {
		return "", biz.SendResult{Retryable: tencentRetryable(e.Code) || retryableStatus(status), RetryAfter: retryAfter},
			fmt.Errorf("tencent: %s: %s (request %s)", e.Code, scrubDigits(e.Message), out.Response.RequestID)
	}
	if ch.Type == biz.ChannelTypeVoice {
		if out.Response.SendStatus == nil || out.Response.SendStatus.CallID == "" {
			return "", biz.SendResult{}, fmt.Errorf("tencent: response has no call id (request %s)", out.Response.RequestID)
		}
		return out.Response.SendStatus.CallID, biz.SendResult{}, nil
	}
	if len(out.Response.SendStatusSet) == 0 {
		return "", biz.SendResult{}, fmt.Errorf("tencent: response has no send status (request %s)", out.Response.RequestID)
	}
	st := out.Response.SendStatusSet[0]
	if !strings.EqualFold(st.Code, "Ok") {
		return "", biz.SendResult{Retryable: tencentRetryable(st.Code)},
			fmt.Errorf("tencent: %s: %s (request %s)", st.Code, scrubDigits(st.Message), out.Response.RequestID)
	}
	return st.SerialNo, biz.SendResult{}, nil
}

// TencentAuthorization TC3-HMAC-SHA256 签名头。参与签名的头只有 content-type 与 host（协议要求的最小集合）。
func TencentAuthorization(secretID, secretKey, service, host, contentType string, payload []byte, now time.Time) string {
	const (
		algorithm     = "TC3-HMAC-SHA256"
		signedHeaders = "content-type;host"
	)
	date := now.UTC().Format("2006-01-02")
	canonicalRequest := strings.Join([]string{
		http.MethodPost, "/", "",
		"content-type:" + contentType + "\nhost:" + host + "\n",
		signedHeaders,
		sha256Hex(payload),
	}, "\n")
	scope := date + "/" + service + "/tc3_request"
	stringToSign := strings.Join([]string{algorithm, strconv.FormatInt(now.Unix(), 10), scope, sha256Hex([]byte(canonicalRequest))}, "\n")
	key := hmacSHA256([]byte("TC3"+secretKey), date)
	key = hmacSHA256(key, service)
	key = hmacSHA256(key, "tc3_request")
	signature := hex.EncodeToString(hmacSHA256(key, stringToSign))
	return algorithm + " Credential=" + secretID + "/" + scope + ", SignedHeaders=" + signedHeaders + ", Signature=" + signature
}

func sha256Hex(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func hmacSHA256(key []byte, msg string) []byte {
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte(msg))
	return mac.Sum(nil)
}

// tencentRetryable 值得重试的错误码：服务端内部错误、接口频率限制、资源暂不可用。
func tencentRetryable(code string) bool {
	switch {
	case strings.HasPrefix(code, "InternalError"), strings.HasPrefix(code, "RequestLimitExceeded"),
		strings.HasPrefix(code, "ResourceUnavailable"), strings.HasPrefix(code, "ServiceUnavailable"):
		return true
	}
	return false
}

// ---- 共用 ----

// do 发出请求并读回应答体（有上限）。出站错误去掉 URL 后返回（一律按可重试处理，由调用方标注）。
//
// sent 报告请求是否已经写给了对端（哪怕只写出请求头）：出错且 sent 为 false 时可以确定对端没有收到，重试是安全的；
// sent 为 true 时对端可能已经受理（电话可能已经拨出），由 transportFailure 按渠道类型决定要不要重试。
func (s *TelecomSender) do(req *http.Request) (status int, body []byte, retryAfter time.Duration, sent bool, err error) {
	var wrote atomic.Bool
	trace := &httptrace.ClientTrace{WroteHeaders: func() { wrote.Store(true) }}
	resp, err := s.client.Do(req.WithContext(httptrace.WithClientTrace(req.Context(), trace)))
	if err != nil {
		return 0, nil, 0, wrote.Load(), scrubURLError(err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err = io.ReadAll(io.LimitReader(resp.Body, telecomResponseLimit))
	if err != nil {
		return 0, nil, 0, true, fmt.Errorf("read response: %w", err)
	}
	if secs, perr := strconv.Atoi(strings.TrimSpace(resp.Header.Get("Retry-After"))); perr == nil && secs > 0 {
		retryAfter = time.Duration(secs) * time.Second
	}
	return resp.StatusCode, body, retryAfter, true, nil
}

// transportFailure 出站错误（没有拿到应答）的归类。语音外呼在请求已发出之后失败，电话可能已经拨出：
// 不自动重试（宁可进死信等人确认，也不让同一个人接到两通电话），但计入渠道健康。其余情况——请求没发出去，
// 或是短信（重复一条的代价远小于漏掉）——照常重试。
func transportFailure(channelType string, sent bool) biz.SendResult {
	if sent && channelType == biz.ChannelTypeVoice {
		return biz.SendResult{Uncertain: true}
	}
	return biz.SendResult{Retryable: true}
}

func transportError(channelType string, sent bool, err error) error {
	if sent && channelType == biz.ChannelTypeVoice {
		return fmt.Errorf("call outcome unknown, not retried to avoid a duplicate call (replay manually if needed): %w", err)
	}
	return err
}

func retryableStatus(status int) bool {
	return status == http.StatusTooManyRequests || status >= http.StatusInternalServerError
}

func mustNormalize(number, countryCode string) string {
	n, _ := notifycontract.NormalizePhone(number, countryCode)
	return n
}

// scrubDigits 供应商错误描述里连续 7 位以上的数字打码：描述有时会带上被叫号码，而它会落进任务的 last_error、
// 投递明细、死信与日志。
func scrubDigits(s string) string {
	var b strings.Builder
	run := 0
	flush := func(end int) {
		if run >= 7 {
			b.WriteString(strings.Repeat("*", run-4))
			b.WriteString(s[end-4 : end])
		} else {
			b.WriteString(s[end-run : end])
		}
		run = 0
	}
	for i := 0; i < len(s); i++ {
		if s[i] >= '0' && s[i] <= '9' {
			run++
			continue
		}
		flush(i)
		b.WriteByte(s[i])
	}
	flush(len(s))
	return b.String()
}
