package biz

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/lanyulei/reborn/backend/kit/notifycontract"
)

// 短信 / 语音渠道的发送守卫与回执。电话和短信有成本、会打扰人，发出去就收不回来，所以在「真正外呼」之前多三道检查，
// 全部由数据库里的单条语句判定（多实例共用，不靠进程内状态）：
//
//  1. 事件是否已被业务方撤回（告警已认领 / 已恢复）——撤回了就不再打；
//  2. 渠道当日用量是否到上限——到了进死信（可次日重放），不悄悄丢；
//  3. 同一个号码是否刚被通知过（最小间隔、每小时上限，跨事件、跨同类型渠道）——是则跳过。
//
// 2、3 是「先占后发」：占到名额才发，发送失败把名额退回。

// TelecomVerdict 收件号码门闩的判定。
type TelecomVerdict int

// 判定取值。
const (
	// TelecomAdmitted 放行。
	TelecomAdmitted TelecomVerdict = iota
	// TelecomRecalled 事件已被业务方撤回。
	TelecomRecalled
	// TelecomThrottled 这个号码刚通知过（间隔未到 / 本小时已到上限）。
	TelecomThrottled
)

// TelecomGuard 发送守卫仓储（data 层以 notify_recall / notify_channel_usage / notify_recipient_gate 实现）。
type TelecomGuard interface {
	// ReserveQuota 预占渠道当日的一次用量；已到 limit 返回 false（limit ≤ 0 = 不限，只计数）。
	ReserveQuota(ctx context.Context, channelID string, limit int32) (bool, error)
	// RefundQuota 退回一次预占（没发出去）。
	RefundQuota(ctx context.Context, channelID string) error
	// Admit 判定并占用这个号码的一次通知名额：先看事件是否已撤回，再看间隔与每小时上限。
	// 同一事件的再次外呼（失败重试 / 未接重拨）不受间隔限制，仍计入每小时上限。intervalS / hourlyLimit ≤ 0 = 不限。
	Admit(ctx context.Context, channelType, recipient, eventID string, intervalS, hourlyLimit int32) (TelecomVerdict, error)
	// Revert 退回 Admit 占用的名额（没发出去）：间隔不再从这一次算起，本小时计数减一。
	Revert(ctx context.Context, channelType, recipient, eventID string) error
}

// 跳过原因（落在 notify_dispatch.last_error 与投递明细里，前缀固定，便于按原因筛选）。
const (
	SkipRecalled  = "skipped: the event was recalled (acknowledged or resolved) before this was sent"
	SkipThrottled = "skipped: this number was notified moments ago (per-recipient interval / hourly limit)"
)

// telecomSendTimeout 短信 / 语音供应商接口的单次调用时限下限：云厂商的接口比群机器人慢，缺省的 3s 容易误判超时，
// 而超时之后对端其实可能已经受理——重试就是第二通电话。
const telecomSendTimeout = 8 * time.Second

// telecomHold 一次短信 / 语音外呼占用的名额；release 把它们退回（没发出去时调用）。
type telecomHold struct {
	guard     TelecomGuard
	channelID string
	chType    string
	recipient string
	eventID   string
	quota     bool
	gate      bool
}

// release 退回已占的名额；失败只记日志——最坏是配额多算一次、这个号码多等一个间隔，都偏向「少打」。
func (h *telecomHold) release(ctx context.Context, log *slog.Logger) {
	if h == nil {
		return
	}
	if h.gate {
		if err := h.guard.Revert(ctx, h.chType, h.recipient, h.eventID); err != nil {
			log.WarnContext(ctx, "revert recipient gate failed", "channel_id", h.channelID, "error", err)
		}
	}
	if h.quota {
		if err := h.guard.RefundQuota(ctx, h.channelID); err != nil {
			log.WarnContext(ctx, "refund channel quota failed", "channel_id", h.channelID, "error", err)
		}
	}
}

// errTelecomQuota 渠道当日用量到上限。
var errTelecomQuota = errors.New("channel daily limit reached")

// admitTelecom 依次过三道检查。返回：
//   - hold 非 nil：放行，调用方发送失败时须 hold.release；
//   - skip 非空：不发，任务记为已跳过（原因即 skip）；
//   - err 为 errTelecomQuota：当日配额用尽（进死信）；其它 err 是瞬时错误（放回重试）。
//
// 中途失败时已占的名额在本函数内退回。
func admitTelecom(ctx context.Context, guard TelecomGuard, ch *Channel, d *ClaimedDispatch, log *slog.Logger) (hold *telecomHold, skip string, err error) {
	cfg := ch.Telecom
	h := &telecomHold{guard: guard, channelID: ch.ID, chType: ch.Type, recipient: d.Recipient, eventID: d.EventID}
	ok, err := guard.ReserveQuota(ctx, ch.ID, cfg.DailyLimit)
	if err != nil {
		return nil, "", fmt.Errorf("reserve channel quota: %w", err)
	}
	if !ok {
		return nil, "", fmt.Errorf("%w (%d per day)", errTelecomQuota, cfg.DailyLimit)
	}
	h.quota = true
	verdict, err := guard.Admit(ctx, ch.Type, d.Recipient, d.EventID, cfg.RecipientIntervalS, cfg.RecipientHourlyLimit)
	if err != nil {
		h.release(context.WithoutCancel(ctx), log)
		return nil, "", fmt.Errorf("recipient gate: %w", err)
	}
	switch verdict {
	case TelecomRecalled:
		h.release(context.WithoutCancel(ctx), log)
		return nil, SkipRecalled, nil
	case TelecomThrottled:
		h.release(context.WithoutCancel(ctx), log)
		return nil, SkipThrottled, nil
	}
	h.gate = true
	return h, "", nil
}

// ---- 回执 ----

// Receipt 供应商回调里的一条回执（适配器解析后的中性形态）。
type Receipt struct {
	// DispatchID 外呼时带给供应商的任务标识（阿里云 OutId / 腾讯云 SessionContext）。
	DispatchID string
	// Kind 回执种类（notifycontract.ReceiptKind*）。
	Kind int32
	// Result 通话结果（Kind=通话结果；notifycontract.Receipt*）。
	Result int32
	// Code / Detail 供应商的状态码与描述原文。
	Code   string
	Detail string
	// DurationS 通话时长（秒）。
	DurationS int32
	// Digit 按键（Kind=按键）。
	Digit string
	// ProviderMsgID 供应商侧通话标识。
	ProviderMsgID string
	// Callee 回调里的被叫号码（供应商给的写法；空 = 回调没带）。
	Callee string
}

// ReceiptParser 把供应商回调的请求体解析成回执，并给出该供应商期望的应答体（data/channel 实现）。
type ReceiptParser interface {
	// ParseCallback 解析；格式不对返回 error（调用方答 400）。reply 是处理成功后回给供应商的应答体。
	ParseCallback(provider string, body []byte) (receipts []Receipt, reply []byte, err error)
}

// ReceiptOutcome 一条回执的处理结果。
type ReceiptOutcome struct {
	// Recorded 这条回执是新写入的（false = 重复回调 / 对不上任务，已忽略）。
	Recorded bool
	// Redialed 据此生成了一次重拨。
	Redialed bool
	// Ack 按键命中了认领键（已登记，等 core 处理）。
	Ack bool
}

// ReceiptPlan 写入回执时由渠道配置决定的两件事。
type ReceiptPlan struct {
	// AckKey 认领键（空 = 不开启）。
	AckKey string
	// Redial 没接到时的重拨上限与间隔（Max=0 = 不重拨）。
	RedialMax      int32
	RedialInterval time.Duration
	// CountryCode 渠道的缺省区号（核对被叫号码时归一用）。
	CountryCode string
}

// ReceiptRepo 回执仓储。
type ReceiptRepo interface {
	// Record 在一个事务里：核对任务属于该渠道且被叫号码一致 → 写回执（每个任务每种回执至多一行，重复回调不再处理）
	// → 没接到且还有重拨余量、事件未撤回时生成一条重拨任务。对不上的回执返回零值、不报错。
	Record(ctx context.Context, channelID string, r Receipt, plan ReceiptPlan) (ReceiptOutcome, error)
}

// ErrCallbackDenied 回调认证失败（渠道不存在 / 不是语音渠道 / 供应商不符 / 没配令牌 / 令牌不对）：对外一律同一个应答，
// 不区分原因——回调入口是匿名的，原因会帮人枚举渠道。
var ErrCallbackDenied = errors.New("callback denied")

// ErrCallbackMalformed 回调的请求体不是该供应商的格式。
var ErrCallbackMalformed = errors.New("callback body malformed")

// maxReceiptsPerCallback 单次回调至多处理的回执条数（供应商按批推送，正常是个位数）。
const maxReceiptsPerCallback = 100

// ReceiptObserver 回执观测钩子（指标）。
type ReceiptObserver interface {
	ObserveReceipt(provider, result string)
}

// ReceiptUsecase 语音渠道的供应商回调处理：认证 → 解析 → 逐条落库（重拨 / 认领登记在同一事务里）。
type ReceiptUsecase struct {
	cfg      *ConfigCache
	repo     ReceiptRepo
	parser   ReceiptParser
	observer ReceiptObserver
	log      *slog.Logger
}

// NewReceiptUsecase new a ReceiptUsecase.
func NewReceiptUsecase(cfg *ConfigCache, repo ReceiptRepo, parser ReceiptParser, logger *slog.Logger) *ReceiptUsecase {
	return &ReceiptUsecase{cfg: cfg, repo: repo, parser: parser, log: logger}
}

// WithObserver 注入指标观测器。
func (uc *ReceiptUsecase) WithObserver(o ReceiptObserver) *ReceiptUsecase {
	uc.observer = o
	return uc
}

func (uc *ReceiptUsecase) observe(provider, result string) {
	if uc.observer != nil {
		uc.observer.ObserveReceipt(provider, result)
	}
}

// authenticate 按（供应商, 渠道, 令牌）找到语音渠道。令牌用常量时间比较；渠道不存在时也做一次等长比较，
// 不让应答时间暴露渠道是否存在。
func (uc *ReceiptUsecase) authenticate(ctx context.Context, provider, channelID, token string) (*Channel, error) {
	snap := uc.cfg.Current()
	if snap == nil {
		return nil, errors.New("config snapshot not loaded")
	}
	ch := snap.Channel(channelID)
	if ch == nil {
		// 渠道刚建好、本实例的快照还没跟上：核对一次版本再找（失败就按不存在处理，供应商会重推）。
		if err := uc.cfg.Refresh(ctx); err == nil {
			ch = uc.cfg.Current().Channel(channelID)
		}
	}
	want := ""
	if ch != nil && ch.Type == ChannelTypeVoice && ch.Telecom != nil && ch.Telecom.Provider == provider && ch.SecretErr == nil {
		want = ch.SignSecret
	}
	if want == "" {
		_ = subtle.ConstantTimeCompare([]byte(token), []byte(token))
		return nil, ErrCallbackDenied
	}
	if subtle.ConstantTimeCompare([]byte(token), []byte(want)) != 1 {
		return nil, ErrCallbackDenied
	}
	return ch, nil
}

// HandleCallback 处理一次供应商回调，返回要回给供应商的应答体。认证失败返回 ErrCallbackDenied，格式不对返回
// ErrCallbackMalformed；落库出错返回其它 error（调用方答 5xx，供应商会重推——回执按唯一键幂等，重推不会重复生效）。
// 停用的渠道仍然接收回执：电话是停用之前打出去的，结果照记，只是不再重拨。
func (uc *ReceiptUsecase) HandleCallback(ctx context.Context, provider, channelID, token string, body []byte) ([]byte, error) {
	provider = strings.ToLower(provider)
	ch, err := uc.authenticate(ctx, provider, channelID, token)
	if err != nil {
		if errors.Is(err, ErrCallbackDenied) {
			uc.observe(provider, "denied")
		}
		return nil, err
	}
	receipts, reply, err := uc.parser.ParseCallback(provider, body)
	if err != nil {
		uc.observe(provider, "malformed")
		return nil, fmt.Errorf("%w: %s", ErrCallbackMalformed, Truncate(err.Error(), 200))
	}
	if len(receipts) > maxReceiptsPerCallback {
		receipts = receipts[:maxReceiptsPerCallback]
	}
	plan := ReceiptPlan{AckKey: ch.Telecom.AckKey, CountryCode: ch.Telecom.CountryCode}
	if ch.Enabled {
		plan.RedialMax = ch.Telecom.Redial
		plan.RedialInterval = time.Duration(ch.Telecom.RedialIntervalS) * time.Second
	}
	for _, r := range receipts {
		r.Code, r.Detail = Truncate(r.Code, 64), Truncate(r.Detail, 255)
		r.Digit, r.ProviderMsgID = Truncate(r.Digit, 8), Truncate(r.ProviderMsgID, maxProviderMsgIDLen)
		// 任务标识不是我们发出去的形态就当作没带：改凭通话标识对回（仓储里查对照表）；两样都没有的无从对起。
		if uuidPattern.MatchString(r.DispatchID) {
			r.DispatchID = strings.ToLower(r.DispatchID)
		} else {
			r.DispatchID = ""
		}
		if r.DispatchID == "" && r.ProviderMsgID == "" {
			uc.observe(provider, "ignored")
			continue
		}
		out, err := uc.repo.Record(ctx, ch.ID, r, plan)
		if err != nil {
			uc.observe(provider, "error")
			return nil, fmt.Errorf("record receipt: %w", err)
		}
		switch {
		case !out.Recorded:
			uc.observe(provider, "ignored")
		case out.Ack:
			uc.observe(provider, "ack")
			uc.log.InfoContext(ctx, "voice call acknowledged by keypress", "channel_id", ch.ID, "dispatch_id", r.DispatchID)
		case out.Redialed:
			uc.observe(provider, "redial")
			uc.log.InfoContext(ctx, "voice call not answered, redial scheduled", "channel_id", ch.ID, "dispatch_id", r.DispatchID, "result", r.Result)
		default:
			uc.observe(provider, "recorded")
		}
	}
	return reply, nil
}

// TelecomValuesFor 组装供应商模板变量的取值来源（事件 + 平台模板渲染结果）。
func TelecomValuesFor(msg RenderedMessage) notifycontract.TelecomValues {
	count := 1
	if msg.Agg != nil && msg.Agg.Count > 0 {
		count = msg.Agg.Count
	}
	v := notifycontract.TelecomValues{
		Title: msg.Title, Subject: msg.Subject, Body: msg.Body, Severity: severityText(msg.Severity), Count: count,
	}
	if !msg.EventTime.IsZero() {
		v.Time = msg.EventTime.Local().Format("01-02 15:04")
	}
	if len(msg.Payload) > 0 {
		// 载荷不是 JSON 对象时按无载荷处理（payload:<路径> 取到空串），不因此发不出去。
		_ = json.Unmarshal(msg.Payload, &v.Payload)
	}
	return v
}

// severityText 级别的中文说法（供应商模板与语音播报用；模板函数 severity 给的是英文标识，读出来不通）。
func severityText(n int32) string {
	switch n {
	case 1:
		return "提示"
	case 2:
		return "警告"
	case 3:
		return "严重"
	case 4:
		return "致命"
	}
	return notifycontract.SeverityLabel(n)
}
