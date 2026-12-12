package channel

import (
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/lanyulei/reborn/backend/kit/notifycontract"
	"github.com/lanyulei/reborn/backend/notify/internal/biz"
)

var _ biz.ReceiptParser = TelecomCallbackParser{}

// TelecomCallbackParser 把语音供应商的回调请求体解析成中性的回执。
//
// 解析是宽容的：字段可以是字符串也可以是数字，不认识的字段忽略，对不上任务的回执交给仓储丢弃。通话结果按
// 「状态码 + 状态描述里的关键词」归类——各家状态码表会增补，描述文字比码表稳定；归不了类的记为「其它失败」，
// 它不触发重拨（只有明确是没接到的才重拨）。
type TelecomCallbackParser struct{}

// NewTelecomCallbackParser new a TelecomCallbackParser.
func NewTelecomCallbackParser() TelecomCallbackParser { return TelecomCallbackParser{} }

// 各供应商期望的成功应答体。
var (
	aliyunCallbackReply  = []byte(`{"code":0,"msg":"成功"}`)
	tencentCallbackReply = []byte(`{"result":0,"errmsg":"OK"}`)
)

// ParseCallback implements biz.ReceiptParser.
func (TelecomCallbackParser) ParseCallback(provider string, body []byte) ([]biz.Receipt, []byte, error) {
	switch provider {
	case notifycontract.TelecomProviderAliyun:
		rs, err := parseAliyunCallback(body)
		return rs, aliyunCallbackReply, err
	case notifycontract.TelecomProviderTencent:
		rs, err := parseTencentCallback(body)
		return rs, tencentCallbackReply, err
	}
	return nil, nil, fmt.Errorf("unknown provider %q", provider)
}

// flex 取回调对象里的一个字段并转成文本（字符串、数字都接受）。
func flex(obj map[string]any, keys ...string) string {
	for _, k := range keys {
		switch v := obj[k].(type) {
		case string:
			if s := strings.TrimSpace(v); s != "" {
				return s
			}
		case float64:
			return strconv.FormatFloat(v, 'f', -1, 64)
		case json.Number:
			return v.String()
		}
	}
	return ""
}

func flexInt(obj map[string]any, keys ...string) int32 {
	n, err := strconv.ParseFloat(flex(obj, keys...), 64)
	if err != nil || n < 0 || n > 1<<30 {
		return 0
	}
	return int32(n)
}

// classifyCall 按状态描述里的关键词归类通话结果；answered 是供应商明确给出的「已接通」信号。
func classifyCall(answered bool, detail string) int32 {
	has := func(words ...string) bool {
		for _, w := range words {
			if strings.Contains(detail, w) {
				return true
			}
		}
		return false
	}
	switch {
	case answered:
		return notifycontract.ReceiptAnswered
	case has("空号", "停机", "号码不存在", "号码有误", "非法号码"):
		return notifycontract.ReceiptInvalid
	case has("拒接", "拒绝", "挂断"):
		return notifycontract.ReceiptRejected
	case has("占线", "忙", "通话中"):
		return notifycontract.ReceiptBusy
	case has("关机", "不在服务区", "无法接通", "不可达"):
		return notifycontract.ReceiptUnreachable
	case has("无人接听", "无应答", "未接", "久叫不应", "未应答"):
		return notifycontract.ReceiptNoAnswer
	}
	return notifycontract.ReceiptFailed
}

// parseAliyunCallback 阿里云语音回执（VoiceReport，HTTP 批量推送）：请求体是对象数组，每个对象一通电话：
// call_id / out_id（外呼时的 OutId）/ status_code / status_msg / duration / callee / dtmf（通话中的按键）。
// 一个对象产出一条通话结果回执；带按键的再产出一条按键回执（取最后一个按键——听完再按的才算数）。
func parseAliyunCallback(body []byte) ([]biz.Receipt, error) {
	var items []map[string]any
	if err := json.Unmarshal(body, &items); err != nil {
		// 也接受单个对象（个别推送方式不包数组）。
		var one map[string]any
		if err2 := json.Unmarshal(body, &one); err2 != nil {
			return nil, errors.New("body is not a JSON array of call reports")
		}
		items = []map[string]any{one}
	}
	var out []biz.Receipt
	for _, it := range items {
		callID, outID := flex(it, "call_id"), flex(it, "out_id")
		if callID == "" && outID == "" {
			continue
		}
		code, msg := flex(it, "status_code"), flex(it, "status_msg")
		duration := flexInt(it, "duration")
		base := biz.Receipt{DispatchID: outID, ProviderMsgID: callID, Callee: flex(it, "callee")}
		status := base
		status.Kind = notifycontract.ReceiptKindStatus
		status.Code, status.Detail, status.DurationS = code, msg, duration
		// 200000 是「用户听完 / 正常接通」；有通话时长也说明接通过。
		status.Result = classifyCall(code == "200000" || duration > 0, msg)
		out = append(out, status)
		if dtmf := flex(it, "dtmf"); dtmf != "" {
			key := base
			key.Kind = notifycontract.ReceiptKindKeypress
			key.Digit = lastDigit(dtmf)
			if key.Digit != "" {
				out = append(out, key)
			}
		}
	}
	return out, nil
}

// lastDigit 按键串里最后一个数字键。
func lastDigit(s string) string {
	for i := len(s) - 1; i >= 0; i-- {
		if s[i] >= '0' && s[i] <= '9' {
			return s[i : i+1]
		}
	}
	return ""
}

// parseTencentCallback 腾讯云语音回调：一次一个事件，外层键即事件类型——
//
//	voiceprompt_callback   通话结束：result（0 = 已接听，其它 = 未接通）、callid、mobile、nationcode
//	voicekey_callback      按键：keypress、callid、mobile、nationcode
//	voice_failure_callback 呼叫失败：failure_code、failure_reason、callid、mobile、nationcode
//
// 外呼时的 SessionContext 若被带回（字段名各版本不一）就用它对任务，否则凭 callid 对。
func parseTencentCallback(body []byte) ([]biz.Receipt, error) {
	var env map[string]json.RawMessage
	if err := json.Unmarshal(body, &env); err != nil {
		return nil, errors.New("body is not a JSON object")
	}
	var out []biz.Receipt
	for name, raw := range env {
		var obj map[string]any
		if err := json.Unmarshal(raw, &obj); err != nil {
			continue
		}
		callID := flex(obj, "callid", "call_id", "CallId")
		session := flex(obj, "sessionContext", "session_context", "SessionContext", "ext")
		if callID == "" && session == "" {
			continue
		}
		callee := flex(obj, "mobile")
		if nation := flex(obj, "nationcode"); callee != "" && nation != "" {
			callee = "+" + strings.TrimPrefix(nation, "+") + callee
		}
		r := biz.Receipt{DispatchID: session, ProviderMsgID: callID, Callee: callee}
		switch name {
		case "voiceprompt_callback":
			r.Kind = notifycontract.ReceiptKindStatus
			r.Code = flex(obj, "result")
			r.Detail = flex(obj, "errmsg", "result_desc")
			// 起止时刻是 unix 秒（超出 flexInt 的取值上限），按 64 位算差值。
			start, _ := strconv.ParseInt(flex(obj, "start_calltime"), 10, 64)
			end, _ := strconv.ParseInt(flex(obj, "end_calltime"), 10, 64)
			if d := end - start; start > 0 && d > 0 && d < 24*3600 {
				r.DurationS = int32(d)
			}
			if r.Code == "0" {
				r.Result = notifycontract.ReceiptAnswered
			} else if r.Result = classifyCall(false, r.Detail); r.Result == notifycontract.ReceiptFailed {
				// 「未接通」而没有更细的说明：按无人接听处理（可重拨）。
				r.Result = notifycontract.ReceiptNoAnswer
			}
		case "voicekey_callback":
			r.Kind = notifycontract.ReceiptKindKeypress
			r.Digit = lastDigit(flex(obj, "keypress"))
			if r.Digit == "" {
				continue
			}
		case "voice_failure_callback":
			r.Kind = notifycontract.ReceiptKindStatus
			r.Code = flex(obj, "failure_code")
			r.Detail = flex(obj, "failure_reason")
			r.Result = classifyCall(false, r.Detail)
		default:
			continue
		}
		out = append(out, r)
	}
	if len(out) == 0 && len(env) == 0 {
		return nil, errors.New("empty callback")
	}
	return out, nil
}
