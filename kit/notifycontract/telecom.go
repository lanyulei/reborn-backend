package notifycontract

import (
	"encoding/json"
	"fmt"
	"regexp"
	"strings"
	"unicode"
	"unicode/utf8"
)

// 短信 / 语音电话渠道（notify_channel.type）。两者共用一份配置结构（TelecomConfig）与同一套收件口径：
// 收件标识是 E.164 手机号，同一事件里一个号码每种类型至多一条任务（见管道的 ResolveTargets）。
const (
	ChannelTypeSMS   = "sms"
	ChannelTypeVoice = "voice"
)

// IsTelecomChannel 渠道类型是否按手机号收件（短信 / 语音电话）。
func IsTelecomChannel(channelType string) bool {
	return channelType == ChannelTypeSMS || channelType == ChannelTypeVoice
}

// 云通信供应商（TelecomConfig.Provider）。
const (
	TelecomProviderAliyun  = "aliyun"
	TelecomProviderTencent = "tencent"
)

// DispatchSkipped 发送任务的终态「已跳过」：没有发出，也不是故障——同一号码刚收到过通知（间隔 / 每小时上限）、
// 或业务方已撤回（告警已认领）。不进死信、不计入渠道健康。
const DispatchSkipped int32 = 6

// 回执（notify_receipt）：供应商回调带回的送达情况与按键。
const (
	// ReceiptKindStatus 通话 / 送达结果；ReceiptKindKeypress 接听后的按键。
	ReceiptKindStatus   int32 = 1
	ReceiptKindKeypress int32 = 2

	// 通话结果（notify_receipt.result，kind=1）。
	ReceiptAnswered    int32 = 1 // 已接听
	ReceiptNoAnswer    int32 = 2 // 无人接听 / 超时
	ReceiptBusy        int32 = 3 // 忙线
	ReceiptRejected    int32 = 4 // 拒接 / 挂断
	ReceiptUnreachable int32 = 5 // 关机 / 停机 / 不在服务区
	ReceiptInvalid     int32 = 6 // 空号 / 号码无效
	ReceiptFailed      int32 = 7 // 其它失败（线路、风控等）

	// ReceiptActionAck 回执要求业务方执行的动作：认领（接听后按了渠道配置的认领键）。
	ReceiptActionAck = "ack"
)

// ReceiptRedialable 这个通话结果是否值得重拨（对方没接到，而不是号码有问题或主动拒接）。
func ReceiptRedialable(result int32) bool {
	return result == ReceiptNoAnswer || result == ReceiptBusy || result == ReceiptUnreachable
}

// 短信 / 语音渠道配置的取值范围与缺省值（core 保存时补缺省并校验，管道按落库值执行）。
const (
	TelecomDefaultCountryCode = "86"
	// 语音播报次数。
	TelecomDefaultPlayTimes = 2
	TelecomMaxPlayTimes     = 3
	// 未接重拨：次数上限与间隔范围（秒）。
	TelecomMaxRedial             = 3
	TelecomDefaultRedialInterval = 60
	TelecomMinRedialInterval     = 30
	TelecomMaxRedialInterval     = 600
	// 同一号码两次通知之间的最小间隔（秒）与每小时上限；0 = 不限。
	TelecomMaxRecipientInterval     = 3600
	TelecomMaxRecipientHourly       = 1000
	TelecomDefaultVoiceInterval     = 120
	TelecomDefaultVoiceHourly       = 10
	TelecomDefaultSMSHourly         = 30
	TelecomMaxDailyLimit            = 1_000_000
	TelecomMaxParams                = 16
	TelecomMaxParamLen              = 500
	TelecomMinCallbackTokenLen      = 24
	TelecomMaxCallbackTokenLen      = 128
	telecomParamSourcePayloadPrefix = "payload:"
	telecomParamSourceConstPrefix   = "const:"
)

// TelecomParam 供应商模板的一个变量：国内短信 / 语音模板须预先报备，正文不是自由文本，只能往报备好的模板里填变量。
// Name 是变量名（阿里云按名字传；腾讯云按 Params 的顺序传，Name 只作标注）；Source 决定取值：
//
//	title / subject / body   事件标题 / 平台模板渲染出的标题 / 正文
//	severity / time / count  级别文字 / 事件时间 / 聚合条数
//	payload:<a.b.c>          事件载荷里的字段（点分路径）
//	const:<文字>             固定文字
//
// MaxLen > 0 时按字符截断（供应商对变量长度有限制，超长会被拒发）。
type TelecomParam struct {
	Name   string `json:"name"`
	Source string `json:"source"`
	MaxLen int32  `json:"max_len,omitempty"`
}

// TelecomConfig notify_channel.config（type=sms / voice）。密钥（AccessKey Secret / SecretKey）在 secret 列；
// 语音渠道的回调令牌在 sign_secret 列（供应商回调地址的最后一段，凭它认证回调）。
type TelecomConfig struct {
	// Provider 供应商：aliyun / tencent。
	Provider string `json:"provider"`
	// AccessKeyID 阿里云 AccessKey ID / 腾讯云 SecretId。
	AccessKeyID string `json:"access_key_id"`
	// Region 地域（腾讯云必填，如 ap-guangzhou；阿里云可空）。
	Region string `json:"region,omitempty"`
	// AppID 腾讯云应用 ID（短信 SmsSdkAppId / 语音 VoiceSdkAppid）；阿里云不用。
	AppID string `json:"app_id,omitempty"`
	// SignName 短信签名（仅短信）。
	SignName string `json:"sign_name,omitempty"`
	// TemplateCode 已报备的模板：阿里云 SMS_xxx / TTS_xxx，腾讯云模板 ID。
	TemplateCode string `json:"template_code"`
	// Params 模板变量，按顺序。
	Params []TelecomParam `json:"params,omitempty"`
	// CountryCode 不带国际区号的号码按这个区号补全（缺省 86）。
	CountryCode string `json:"country_code,omitempty"`
	// ShowNumber 语音外呼的主叫显示号码（阿里云已购号码；空 = 用公共号池）。仅语音。
	ShowNumber string `json:"show_number,omitempty"`
	// PlayTimes 语音播报次数 1–3。仅语音。
	PlayTimes int32 `json:"play_times,omitempty"`
	// AckKey 接听后按这个键即认领（单个数字 0–9；空 = 不开启按键认领）。仅语音，需配置回调。
	AckKey string `json:"ack_key,omitempty"`
	// Redial 没接到（无人接听 / 忙线 / 关机）时重拨的次数 0–3；需配置回调才知道没接到。仅语音。
	Redial int32 `json:"redial,omitempty"`
	// RedialIntervalS 两次重拨之间的间隔（秒）。
	RedialIntervalS int32 `json:"redial_interval_s,omitempty"`
	// DailyLimit 本渠道每天（UTC）至多发出的条数 / 通话数；0 = 不限。到上限后当天的任务进死信。
	DailyLimit int32 `json:"daily_limit,omitempty"`
	// RecipientIntervalS 同一号码两次通知之间的最小间隔（秒，跨事件、跨同类型渠道）；0 = 不限。
	RecipientIntervalS int32 `json:"recipient_interval_s,omitempty"`
	// RecipientHourlyLimit 同一号码每小时至多收到的条数 / 通话数；0 = 不限。
	RecipientHourlyLimit int32 `json:"recipient_hourly_limit,omitempty"`
}

var (
	e164Pattern         = regexp.MustCompile(`^\+[1-9][0-9]{6,14}$`)
	countryCodePattern  = regexp.MustCompile(`^[1-9][0-9]{0,3}$`)
	telecomIDPattern    = regexp.MustCompile(`^[A-Za-z0-9_.\-]{1,64}$`)
	telecomParamName    = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]{0,31}$`)
	telecomPayloadPath  = regexp.MustCompile(`^[A-Za-z0-9_\-]+(\.[A-Za-z0-9_\-]+){0,7}$`)
	telecomRegionFormat = regexp.MustCompile(`^[a-z0-9\-]{1,32}$`)
	callbackTokenFormat = regexp.MustCompile(`^[A-Za-z0-9_\-]+$`)
)

// NormalizePhone 把手机号归一成 E.164（+ 国家区号 + 号码）：去掉空格、连字符、括号、点；00 开头视为 +；
// 没有国际区号的按 countryCode（空 = 86）补全，国内写法里开头的 0（座机区号 / 部分国家的本地前缀）去掉。
// 归一后不是合法的 E.164 返回 false。同一个号码的各种写法归一后相同——收件人去重靠它。
func NormalizePhone(raw, countryCode string) (string, bool) {
	var b strings.Builder
	for _, r := range strings.TrimSpace(raw) {
		switch {
		case r >= '0' && r <= '9':
			b.WriteRune(r)
		case r == '+' && b.Len() == 0:
			// 加号只能出现在所有数字之前（前面允许有括号、空格："(+86) 138…"）。
			b.WriteRune(r)
		case r == ' ' || r == '-' || r == '(' || r == ')' || r == '.' || r == '\u00a0' || r == '\u3000':
		default:
			return "", false
		}
	}
	s := b.String()
	switch {
	case strings.HasPrefix(s, "+"):
	case strings.HasPrefix(s, "00"):
		s = "+" + s[2:]
	default:
		if countryCode == "" {
			countryCode = TelecomDefaultCountryCode
		}
		// 不带国际区号的写法至少要有 7 位数字：再短的纯数字串（工号、分机号、验证码）不是能拨的号码，
		// 不能因为补上区号后凑够了位数就被当成手机号。
		if len(strings.TrimLeft(s, "0")) < telecomMinNationalDigits {
			return "", false
		}
		// 已经带着区号写的国内号码（8613800000000）不再补一次：国内号码至多 11 位，再长只能是带了区号。
		if countryCode == TelecomDefaultCountryCode && strings.HasPrefix(s, countryCode) && len(s) > 11 {
			s = "+" + s
		} else {
			s = "+" + countryCode + strings.TrimLeft(s, "0")
		}
	}
	if !e164Pattern.MatchString(s) {
		return "", false
	}
	return s, true
}

// LooksLikePhone 这个收件标识是不是一个手机号写法（供分拣显式收件：与邮箱、群标识、用户 ID 区分）。
func LooksLikePhone(raw string) bool {
	_, ok := NormalizePhone(raw, TelecomDefaultCountryCode)
	return ok
}

// MaskPhone 日志 / 错误文案里的号码：保留区号段与末四位。
func MaskPhone(phone string) string {
	if len(phone) <= 7 {
		return "****"
	}
	return phone[:len(phone)-8] + "****" + phone[len(phone)-4:]
}

// SplitE164 把 E.164 号码拆成（国家区号, 本地号码）：号码以 countryCode（空 = 86）开头时拆开，否则区号返回空、
// 本地号码是去掉 + 的全部数字（供应商的国内接口要不带区号的号码，国际号码则原样带区号传）。
func SplitE164(phone, countryCode string) (cc, national string) {
	digits := strings.TrimPrefix(phone, "+")
	if countryCode == "" {
		countryCode = TelecomDefaultCountryCode
	}
	if strings.HasPrefix(digits, countryCode) {
		return countryCode, digits[len(countryCode):]
	}
	return "", digits
}

// ApplyTelecomDefaults 给没有填写的项补上缺省值（core 保存前调用，落库即显式）。
func ApplyTelecomDefaults(channelType string, c *TelecomConfig) {
	c.Provider = strings.ToLower(strings.TrimSpace(c.Provider))
	c.AccessKeyID, c.Region, c.AppID = strings.TrimSpace(c.AccessKeyID), strings.TrimSpace(c.Region), strings.TrimSpace(c.AppID)
	c.SignName, c.TemplateCode = strings.TrimSpace(c.SignName), strings.TrimSpace(c.TemplateCode)
	c.CountryCode = strings.TrimPrefix(strings.TrimSpace(c.CountryCode), "+")
	if c.CountryCode == "" {
		c.CountryCode = TelecomDefaultCountryCode
	}
	if channelType != ChannelTypeVoice {
		return
	}
	if c.PlayTimes == 0 {
		c.PlayTimes = TelecomDefaultPlayTimes
	}
	if c.Redial > 0 && c.RedialIntervalS == 0 {
		c.RedialIntervalS = TelecomDefaultRedialInterval
	}
}

// ValidateTelecomConfig 校验短信 / 语音渠道配置（已补过缺省值）。hasCallbackToken 报告渠道是否配置了回调令牌：
// 按键认领与未接重拨都依赖供应商回调，没有令牌时不允许开启（否则配置看着生效、实际永远不会触发）。
func ValidateTelecomConfig(channelType string, c *TelecomConfig, hasCallbackToken bool) error {
	if !IsTelecomChannel(channelType) {
		return fmt.Errorf("channel type %q is not sms / voice", channelType)
	}
	voice := channelType == ChannelTypeVoice
	switch c.Provider {
	case TelecomProviderAliyun:
		if c.AppID != "" {
			return fmt.Errorf("app_id is not used by provider %q", c.Provider)
		}
	case TelecomProviderTencent:
		if !telecomIDPattern.MatchString(c.AppID) {
			return fmt.Errorf("app_id is required for provider %q", c.Provider)
		}
		if c.Region == "" {
			return fmt.Errorf("region is required for provider %q", c.Provider)
		}
		if c.ShowNumber != "" {
			return fmt.Errorf("show_number is not used by provider %q", c.Provider)
		}
	default:
		return fmt.Errorf("unknown provider %q (aliyun / tencent)", c.Provider)
	}
	if !telecomIDPattern.MatchString(c.AccessKeyID) {
		return fmt.Errorf("access_key_id is required (letters, digits, _ . -)")
	}
	if c.Region != "" && !telecomRegionFormat.MatchString(c.Region) {
		return fmt.Errorf("bad region %q", c.Region)
	}
	if !telecomIDPattern.MatchString(c.TemplateCode) {
		return fmt.Errorf("template_code is required (letters, digits, _ . -)")
	}
	if !countryCodePattern.MatchString(c.CountryCode) {
		return fmt.Errorf("bad country_code %q", c.CountryCode)
	}
	if voice {
		if c.SignName != "" {
			return fmt.Errorf("sign_name is only used by sms channels")
		}
	} else {
		if n := utf8.RuneCountInString(c.SignName); n == 0 || n > 32 || hasControl(c.SignName) {
			return fmt.Errorf("sign_name is required for sms channels (at most 32 characters)")
		}
		if c.ShowNumber != "" || c.PlayTimes != 0 || c.AckKey != "" || c.Redial != 0 || c.RedialIntervalS != 0 {
			return fmt.Errorf("show_number / play_times / ack_key / redial are only used by voice channels")
		}
	}
	if len(c.Params) > TelecomMaxParams {
		return fmt.Errorf("at most %d template params", TelecomMaxParams)
	}
	names := make(map[string]struct{}, len(c.Params))
	for i, p := range c.Params {
		if !telecomParamName.MatchString(p.Name) {
			return fmt.Errorf("params[%d]: bad name %q", i, p.Name)
		}
		if _, dup := names[p.Name]; dup {
			return fmt.Errorf("params[%d]: duplicate name %q", i, p.Name)
		}
		names[p.Name] = struct{}{}
		if err := validateTelecomSource(p.Source); err != nil {
			return fmt.Errorf("params[%d]: %w", i, err)
		}
		if p.MaxLen < 0 || p.MaxLen > TelecomMaxParamLen {
			return fmt.Errorf("params[%d]: max_len must be 0–%d", i, TelecomMaxParamLen)
		}
	}
	if voice {
		if c.ShowNumber != "" {
			if _, ok := NormalizePhone(c.ShowNumber, c.CountryCode); !ok {
				return fmt.Errorf("bad show_number")
			}
		}
		if c.PlayTimes < 1 || c.PlayTimes > TelecomMaxPlayTimes {
			return fmt.Errorf("play_times must be 1–%d", TelecomMaxPlayTimes)
		}
		if c.AckKey != "" && (len(c.AckKey) != 1 || c.AckKey[0] < '0' || c.AckKey[0] > '9') {
			return fmt.Errorf("ack_key must be a single digit")
		}
		if c.Redial < 0 || c.Redial > TelecomMaxRedial {
			return fmt.Errorf("redial must be 0–%d", TelecomMaxRedial)
		}
		if c.Redial > 0 && (c.RedialIntervalS < TelecomMinRedialInterval || c.RedialIntervalS > TelecomMaxRedialInterval) {
			return fmt.Errorf("redial_interval_s must be %d–%d", TelecomMinRedialInterval, TelecomMaxRedialInterval)
		}
		if c.Redial == 0 && c.RedialIntervalS != 0 {
			return fmt.Errorf("redial_interval_s requires redial")
		}
		if (c.AckKey != "" || c.Redial > 0) && !hasCallbackToken {
			return fmt.Errorf("ack_key and redial need the provider callback: set a callback token first")
		}
	}
	if c.DailyLimit < 0 || c.DailyLimit > TelecomMaxDailyLimit {
		return fmt.Errorf("daily_limit must be 0–%d", TelecomMaxDailyLimit)
	}
	if c.RecipientIntervalS < 0 || c.RecipientIntervalS > TelecomMaxRecipientInterval {
		return fmt.Errorf("recipient_interval_s must be 0–%d", TelecomMaxRecipientInterval)
	}
	if c.RecipientHourlyLimit < 0 || c.RecipientHourlyLimit > TelecomMaxRecipientHourly {
		return fmt.Errorf("recipient_hourly_limit must be 0–%d", TelecomMaxRecipientHourly)
	}
	return nil
}

// ValidateCallbackToken 回调令牌的形态：URL 安全字符、长度足够（它是回调入口唯一的凭据）。
func ValidateCallbackToken(token string) error {
	if len(token) < TelecomMinCallbackTokenLen || len(token) > TelecomMaxCallbackTokenLen || !callbackTokenFormat.MatchString(token) {
		return fmt.Errorf("callback token must be %d–%d URL-safe characters (letters, digits, - _)", TelecomMinCallbackTokenLen, TelecomMaxCallbackTokenLen)
	}
	return nil
}

func validateTelecomSource(source string) error {
	switch source {
	case "title", "subject", "body", "severity", "time", "count":
		return nil
	}
	if path, ok := strings.CutPrefix(source, telecomParamSourcePayloadPrefix); ok {
		if !telecomPayloadPath.MatchString(path) {
			return fmt.Errorf("bad payload path %q", path)
		}
		return nil
	}
	if text, ok := strings.CutPrefix(source, telecomParamSourceConstPrefix); ok {
		if text == "" || utf8.RuneCountInString(text) > TelecomMaxParamLen || hasControl(text) {
			return fmt.Errorf("bad const text")
		}
		return nil
	}
	return fmt.Errorf("unknown source %q (title / subject / body / severity / time / count / payload:<path> / const:<text>)", source)
}

func hasControl(s string) bool {
	return strings.ContainsFunc(s, unicode.IsControl)
}

// TelecomValues 模板变量的取值来源（管道发送时由事件与渲染结果填好）。
type TelecomValues struct {
	Title, Subject, Body string
	Severity, Time       string
	Count                int
	// Payload 事件载荷（已解码的 JSON 对象；nil = 无载荷）。
	Payload map[string]any
}

// ResolveTelecomParams 按配置算出各变量的取值（与 Params 同序）。取值一律压成单行（换行与连续空白折成一个空格、
// 去掉控制字符）：供应商模板变量不接受换行，语音播报里也没有意义。载荷里取不到的字段为空串。
func ResolveTelecomParams(params []TelecomParam, v TelecomValues) []string {
	out := make([]string, len(params))
	for i, p := range params {
		var s string
		switch p.Source {
		case "title":
			s = v.Title
		case "subject":
			s = v.Subject
		case "body":
			s = v.Body
		case "severity":
			s = v.Severity
		case "time":
			s = v.Time
		case "count":
			s = fmt.Sprint(v.Count)
		default:
			if path, ok := strings.CutPrefix(p.Source, telecomParamSourcePayloadPrefix); ok {
				s = payloadText(v.Payload, path)
			} else if text, ok := strings.CutPrefix(p.Source, telecomParamSourceConstPrefix); ok {
				s = text
			}
		}
		s = singleLine(s)
		limit := int(p.MaxLen)
		if limit <= 0 || limit > TelecomMaxParamLen {
			limit = TelecomMaxParamLen
		}
		if utf8.RuneCountInString(s) > limit {
			s = string([]rune(s)[:limit])
		}
		out[i] = s
	}
	return out
}

func payloadText(obj map[string]any, path string) string {
	var cur any = obj
	for seg := range strings.SplitSeq(path, ".") {
		m, ok := cur.(map[string]any)
		if !ok {
			return ""
		}
		cur = m[seg]
	}
	switch t := cur.(type) {
	case nil:
		return ""
	case string:
		return t
	case float64, bool, json.Number:
		return fmt.Sprint(t)
	default:
		raw, err := json.Marshal(t)
		if err != nil {
			return ""
		}
		return string(raw)
	}
}

// singleLine 把文本压成一行：控制字符（含换行、制表）当作空白，连续空白折成一个空格，首尾去空白。
func singleLine(s string) string {
	return strings.Join(strings.FieldsFunc(s, func(r rune) bool { return unicode.IsSpace(r) || unicode.IsControl(r) }), " ")
}

// telecomMinNationalDigits 不带国际区号的号码至少要有的位数。
const telecomMinNationalDigits = 7

// VoiceCallbackPrefix 语音供应商回调入口在通知管道服务上的路径前缀；完整形态是
// VoiceCallbackPrefix + <provider>/<channel_id>/<回调令牌>。
const VoiceCallbackPrefix = "/callback/v1/voice/"

// VoiceCallbackPath 某个语音渠道的回调路径（不含令牌）。
func VoiceCallbackPath(provider, channelID string) string {
	return VoiceCallbackPrefix + provider + "/" + channelID
}

// TelecomDefaultDailyLimit 渠道每日用量上限的缺省值（创建渠道时没有填写才用；显式填 0 = 不限）。
const TelecomDefaultDailyLimit = 1000
