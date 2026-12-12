package biz

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/lanyulei/reborn/backend/kit/notifycontract"

	"golang.org/x/sync/errgroup"
)

// 退避表（设计 §7.1）：30s → 2m → 8m → 30m → 2h，+0~20% jitter；首发 + 5 次重试。
var retryBackoff = []time.Duration{30 * time.Second, 2 * time.Minute, 8 * time.Minute, 30 * time.Minute, 2 * time.Hour}

// Backoff 返回第 attempt 次（1 起）失败后的下次重试延迟（含 jitter）。
func Backoff(attempt int32) time.Duration {
	idx := int(attempt) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(retryBackoff) {
		idx = len(retryBackoff) - 1
	}
	base := retryBackoff[idx]
	return base + time.Duration(rand.Int64N(int64(base)/5+1)) //nolint:gosec // 抖动非安全用途
}

// 发送侧延后口径（不计尝试）：无令牌按桶缺口、熔断打开、渠道停用、secret 不可用、
// 发送前瞬时错误（DB 抖动 / 停机打断的渲染：放回而非烧掉 5 分钟租约 + 一次尝试）。
const (
	releaseMinDelay      = time.Second
	releaseBreakerDelay  = 5 * time.Second
	releaseDisabledDelay = 60 * time.Second
	releaseSecretDelay   = 60 * time.Second
	// releaseNotReadyDelay 适配器报「本实例暂时发不了」（ErrChannelNotReady）时的放回延后：
	// 比插件登记表的比对周期（缺省 10s）略长，本实例加载好之后很快就能接上。
	releaseNotReadyDelay  = 15 * time.Second
	releaseTransientDelay = 5 * time.Second
)

// writebackTimeout 发送后落账（Finish/Release/熔断记录）的独立时限：落账不随
// 停机取消，只受本时限约束。
const writebackTimeout = 10 * time.Second

// defaultMaxSendTimeout 渠道显式超时的缺省上限。
const defaultMaxSendTimeout = 10 * time.Second

// ClaimedDispatch 已声明的任务（含围栏令牌 Attempts：声明时 +1 后的值）。
type ClaimedDispatch struct {
	Dispatch
	// leaseEnd 本次声明的租约到期时刻（本机时钟，按声明之前的时刻起算，只会偏早）；零值 = 不检查。
	leaseEnd time.Time
}

// FinishResult 一次尝试的落账结果。
type FinishResult struct {
	OK            bool
	Retryable     bool
	Error         string
	ProviderMsgID string
	LatencyMs     int32
	// RetryAfter 失败且可重试时距下次重试的间隔（仓储写 now() + RetryAfter，时钟一律
	// 取数据库）；Dead 由仓储按 attempts ≥ MaxAttempts 或 !Retryable 判定。
	RetryAfter time.Duration
	// Content / TemplateID 本次首次渲染的快照（nil = 本次未渲染，列保持不变）：随
	// 落账同事务写入，省一次发送前的独立往返。
	Content    []byte
	TemplateID string
	// Skipped 没有发出、也不是故障（事件已撤回 / 同一号码刚通知过）：任务记为已跳过，原因在 Error；
	// 不重试、不进死信。
	Skipped bool
	// CallRef 记下「供应商通话标识 → 本任务」的对照（语音外呼成功时）：回调里没带回任务标识时凭它对回。
	CallRef bool
}

// DispatchRepo 发送任务仓储（sender 侧）。所有写语句以 (id, create_time, status=2,
// attempts=声明值) 围栏：迟到的旧持有者被拒绝（ErrStaleClaim），评审 #4。
type DispatchRepo interface {
	// Claim 声明一批到期任务：status→2、attempts+1、租约 next_retry_time=now()+lease；
	// paused 渠道排除。
	Claim(ctx context.Context, limit int, lease time.Duration, paused []string) ([]*ClaimedDispatch, error)
	// Finish 落账：delivery_log + 终态/退避 + 渲染快照（围栏）；dead 同事务写
	// notify_dlq。单事务单批（一次往返）。
	Finish(ctx context.Context, d *ClaimedDispatch, res FinishResult, maxAttempts int32) error
	// Release 不计尝试放回：status→1、attempts-1、next_retry_time=now()+delay（围栏）。
	Release(ctx context.Context, d *ClaimedDispatch, delay time.Duration) error
	// ReleaseBatch Release 的多行形态（单语句）：每行各自过围栏，围栏未过的行跳过且不报错
	// （整批放回的调用方本就忽略 ErrStaleClaim）。
	ReleaseBatch(ctx context.Context, ds []*ClaimedDispatch, delay time.Duration) error
	// ReapExpired 回收租约过期的 sending 行：记失败尝试并按退避转 failed / dead。
	ReapExpired(ctx context.Context, limit int, maxAttempts int32, backoff func(int32) time.Duration) (int, error)
	// GetEvents 批量取源事件（渲染上下文）：一批 dispatch 的 distinct event_id 一次
	// 往返；maxCreateTime 为分区剪枝上界（事件先于其 dispatch 创建）。缺失的 id
	// 不在结果中（已按保留期清理）。
	GetEvents(ctx context.Context, ids []string, maxCreateTime time.Time) (map[string]*Event, error)
}

// ErrStaleClaim 围栏拒绝：任务已被回收/他人重领，本次结果丢弃（at-least-once 既定）。
var ErrStaleClaim = errors.New("dispatch claim is stale")

// ErrEventNotFound 源事件不存在（已按保留期清理）→ 不可重试。
var ErrEventNotFound = errors.New("source event not found")

// RateLimiter 令牌桶（PG 条件 UPDATE 共享配额）：ok=false 时 wait 为建议等待。
type RateLimiter interface {
	Take(ctx context.Context, ch *Channel) (ok bool, wait time.Duration, err error)
}

// SendObserver 发送结果观测钩子（指标）：result ∈ sent / retry / dead / released；
// ObserveSendLatency 记录一次真实出站的耗时（成功与失败都记）。
type SendObserver interface {
	ObserveDispatch(channelType, result string)
	ObserveSendLatency(channelType string, d time.Duration)
}

// 观测结果取值。
const (
	ObserveSent     = "sent"
	ObserveRetry    = "retry"
	ObserveDead     = "dead"
	ObserveReleased = "released"
	ObserveSkipped  = "skipped"
)

type noopObserver struct{}

func (noopObserver) ObserveDispatch(string, string)           {}
func (noopObserver) ObserveSendLatency(string, time.Duration) {}

// SenderOptions sender 用例参数。
type SenderOptions struct {
	Lease time.Duration
	// SendTimeout 渠道未显式配置超时时的单次发送超时。
	SendTimeout time.Duration
	// MaxSendTimeout 渠道显式超时（webhook timeout_s）的上限。
	MaxSendTimeout time.Duration
	RenderTimeout  time.Duration
	Concurrency    int
	MaxAttempts    int32
}

// SenderUsecase 发送用例：Claim → 渠道健康检查 → 渲染快照 → 熔断 → 令牌桶 →
// 适配器发送 → Finish（成功/退避重试/死信）。
type SenderUsecase struct {
	repo     DispatchRepo
	cfg      *ConfigCache
	limiter  RateLimiter
	sender   ChannelSender
	breaker  *SharedBreaker
	renderer *Renderer
	observer SendObserver
	// guard 短信 / 语音渠道的发送守卫（撤回 / 配额 / 同号码间隔）；nil 时这两类渠道不发送（宁可不发，也不无限制地打）。
	guard TelecomGuard
	opts  SenderOptions
	log   *slog.Logger

	pausedMu sync.Mutex
	paused   map[string]time.Time // channel → 跳过至（限流/熔断期间不再声明该渠道）
}

// NewSenderUsecase new a SenderUsecase.
func NewSenderUsecase(repo DispatchRepo, cfg *ConfigCache, limiter RateLimiter, sender ChannelSender, renderer *Renderer, logger *slog.Logger) *SenderUsecase {
	return &SenderUsecase{
		repo: repo, cfg: cfg, limiter: limiter, sender: sender, renderer: renderer, log: logger,
		breaker: NewSharedBreaker(nil, logger), paused: make(map[string]time.Time), observer: noopObserver{},
		opts: SenderOptions{
			Lease: 5 * time.Minute, SendTimeout: 3 * time.Second, MaxSendTimeout: defaultMaxSendTimeout,
			RenderTimeout: defaultRenderTimeout, Concurrency: 16, MaxAttempts: 6,
		},
	}
}

// WithOptions 覆盖参数。
func (uc *SenderUsecase) WithOptions(o SenderOptions) *SenderUsecase {
	if o.Lease > 0 {
		uc.opts.Lease = o.Lease
	}
	if o.SendTimeout > 0 {
		uc.opts.SendTimeout = o.SendTimeout
	}
	if o.MaxSendTimeout > 0 {
		uc.opts.MaxSendTimeout = o.MaxSendTimeout
	}
	if o.RenderTimeout > 0 {
		uc.opts.RenderTimeout = o.RenderTimeout
		uc.renderer = uc.renderer.WithTimeout(o.RenderTimeout)
	}
	if o.Concurrency > 0 {
		uc.opts.Concurrency = o.Concurrency
	}
	if o.MaxAttempts > 0 {
		uc.opts.MaxAttempts = o.MaxAttempts
	}
	return uc
}

// WithObserver 注入指标观测器。
func (uc *SenderUsecase) WithObserver(o SendObserver) *SenderUsecase {
	if o != nil {
		uc.observer = o
	}
	return uc
}

// WithHealth 注入共享熔断仓储（nil = 纯进程内熔断）。
func (uc *SenderUsecase) WithHealth(repo ChannelHealthRepo) *SenderUsecase {
	uc.breaker = NewSharedBreaker(repo, uc.log)
	return uc
}

// WithTelecomGuard 注入短信 / 语音渠道的发送守卫。
func (uc *SenderUsecase) WithTelecomGuard(g TelecomGuard) *SenderUsecase {
	uc.guard = g
	return uc
}

// Breaker 暴露熔断器（指标/测试）。
func (uc *SenderUsecase) Breaker() *SharedBreaker { return uc.breaker }

// SendOnce 声明并并发处理一批任务；返回处理条数（0 = 空闲）。
func (uc *SenderUsecase) SendOnce(ctx context.Context, limit int) (int, error) {
	snap := uc.cfg.Current()
	if snap == nil {
		return 0, errors.New("config snapshot not loaded")
	}
	uc.breaker.Refresh(ctx)
	leaseEnd := time.Now().Add(uc.opts.Lease)
	claimed, err := uc.repo.Claim(ctx, limit, uc.opts.Lease, uc.pausedChannels())
	if err != nil {
		return 0, err
	}
	if len(claimed) == 0 {
		return 0, nil
	}
	for _, d := range claimed {
		d.leaseEnd = leaseEnd
	}
	events, err := uc.loadEvents(ctx, claimed)
	if err != nil {
		// 瞬时：整批放回（不计尝试、短延后），不让 100 条任务各占 5 分钟租约。
		uc.releaseAll(ctx, claimed, releaseTransientDelay)
		return 0, err
	}
	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(uc.opts.Concurrency)
	for _, d := range claimed {
		g.Go(func() error {
			// 单任务处理失败只记日志（租约到期后由回收器兜底），不中止其余任务。
			if err := uc.handle(gctx, snap, d, events); err != nil && !errors.Is(err, ErrStaleClaim) {
				uc.log.ErrorContext(gctx, "dispatch handling failed", "dispatch_id", d.ID, "error", err)
			}
			return nil
		})
	}
	_ = g.Wait()
	return len(claimed), nil
}

// ReapOnce 回收过期租约。
func (uc *SenderUsecase) ReapOnce(ctx context.Context, limit int) (int, error) {
	return uc.repo.ReapExpired(ctx, limit, uc.opts.MaxAttempts, Backoff)
}

// loadEvents 一批任务的源事件一次取回（distinct event_id；create_time 上界剪枝）。
func (uc *SenderUsecase) loadEvents(ctx context.Context, claimed []*ClaimedDispatch) (map[string]*Event, error) {
	ids := make([]string, 0, len(claimed))
	seen := make(map[string]struct{}, len(claimed))
	var maxCreate time.Time
	for _, d := range claimed {
		if d.CreateTime.After(maxCreate) {
			maxCreate = d.CreateTime
		}
		if _, ok := seen[d.EventID]; ok {
			continue
		}
		seen[d.EventID] = struct{}{}
		ids = append(ids, d.EventID)
	}
	events, err := uc.repo.GetEvents(ctx, ids, maxCreate)
	if err != nil {
		return nil, fmt.Errorf("load events: %w", err)
	}
	return events, nil
}

// releaseAll 整批放回（落账 ctx 不随取消）；失败只记日志，租约回收兜底。
func (uc *SenderUsecase) releaseAll(ctx context.Context, claimed []*ClaimedDispatch, delay time.Duration) {
	wctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), writebackTimeout)
	defer cancel()
	// 一条语句整批放回（AGENTS §13.7）：此前逐行往返，100 行 = 100 次，且共用同一个 10s 时限。
	if err := uc.repo.ReleaseBatch(wctx, claimed, delay); err != nil {
		uc.log.WarnContext(ctx, "release claimed dispatches failed", "count", len(claimed), "error", err)
	}
}

// breakerDelay 熔断打开时的放回/暂停时长：到 open_until 为止（下限 5s、上限一个
// 打开周期）。固定 5s 会让打开渠道的积压每 5s 被声明再放回一次（每行两次含
// content 的 UPDATE），10 万积压 = 每秒数万次无效写。
func (uc *SenderUsecase) breakerDelay(channelID string) time.Duration {
	delay := releaseBreakerDelay
	if until := uc.breaker.OpenUntil(channelID); !until.IsZero() {
		delay = max(releaseBreakerDelay, min(time.Until(until), breakerOpenFor))
	}
	return delay
}

func (uc *SenderUsecase) handle(ctx context.Context, snap *Snapshot, d *ClaimedDispatch, events map[string]*Event) error {
	ch := snap.Channel(d.ChannelID)
	// 落账一律在不受取消影响的 ctx 上执行（独立超时）：消息一旦发出（或已决定放回），
	// 写回失败即意味着行停在 sending 直到租约到期被回收重发——停机取消不得造成重复投递。
	writeback := func(fn func(ctx context.Context) error) error {
		wctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), writebackTimeout)
		defer cancel()
		return fn(wctx)
	}
	if ch == nil {
		// 本实例的配置快照里没有这个渠道，不等于渠道被删了：多实例时别的实例先看到新建的渠道、已为它生成投递，
		// 本实例的快照可能还没跟上（最长一个刷新周期，刷新失败时更久）。先核对一次版本；核对不了就放回
		// （不计尝试），不能把有效的通知直接判成「渠道已删除」送进死信。
		if err := uc.cfg.Refresh(ctx); err != nil {
			uc.observer.ObserveDispatch("unknown", ObserveReleased)
			return writeback(func(c context.Context) error { return uc.repo.Release(c, d, releaseTransientDelay) })
		}
		snap = uc.cfg.Current()
		ch = snap.Channel(d.ChannelID)
	}
	if ch == nil {
		uc.observer.ObserveDispatch("unknown", ObserveDead)
		return writeback(func(c context.Context) error {
			return uc.repo.Finish(c, d, FinishResult{Retryable: false, Error: "channel deleted"}, uc.opts.MaxAttempts)
		})
	}
	finish := func(res FinishResult) error {
		switch {
		case res.Skipped:
			uc.observer.ObserveDispatch(ch.Type, ObserveSkipped)
		case res.OK:
			uc.observer.ObserveDispatch(ch.Type, ObserveSent)
		case res.Retryable && d.Attempts < uc.opts.MaxAttempts:
			uc.observer.ObserveDispatch(ch.Type, ObserveRetry)
		default:
			uc.observer.ObserveDispatch(ch.Type, ObserveDead)
		}
		return writeback(func(c context.Context) error { return uc.repo.Finish(c, d, res, uc.opts.MaxAttempts) })
	}
	release := func(delay time.Duration) error {
		uc.observer.ObserveDispatch(ch.Type, ObserveReleased)
		return writeback(func(c context.Context) error { return uc.repo.Release(c, d, delay) })
	}
	// transient 发送前瞬时错误：尽力放回（不计尝试、短延后）再上报；放回失败（含围栏
	// 拒绝）只记日志——最坏仍由租约回收兜底。
	transient := func(err error) error {
		if rerr := release(releaseTransientDelay); rerr != nil && !errors.Is(rerr, ErrStaleClaim) {
			uc.log.WarnContext(ctx, "release after transient error failed", "dispatch_id", d.ID, "error", rerr)
		}
		return err
	}
	switch {
	case !ch.Enabled:
		// 与限流/熔断同样进入本实例的跳过名单：否则该渠道的积压任务每分钟被整批声明再放回
		//（各写一次库），期间 sender 循环空转。跳过只是优化，正确性由放回的 next_retry_time 保证。
		uc.pause(ch.ID, releaseDisabledDelay)
		return release(releaseDisabledDelay)
	case ch.SecretErr != nil:
		uc.log.ErrorContext(ctx, "channel secret unavailable, dispatch deferred", "channel_id", ch.ID, "dispatch_id", d.ID)
		uc.pause(ch.ID, releaseSecretDelay)
		return release(releaseSecretDelay)
	case !uc.sender.Supports(ch.Type):
		return finish(FinishResult{Retryable: false, Error: ErrChannelTypeUnsupported.Error()})
	case notifycontract.IsTelecomChannel(ch.Type) && (ch.Telecom == nil || uc.guard == nil):
		// 配置缺失或守卫没装配：没有配额与同号码间隔的保护就不外呼。
		return finish(FinishResult{Retryable: false, Error: "telecom channel is not configured on this pipeline"})
	}
	event, ok := events[d.EventID]
	if !ok {
		return finish(FinishResult{Retryable: false, Error: ErrEventNotFound.Error()})
	}
	content, err := DecodeContent(d.Content)
	if err != nil {
		return finish(FinishResult{Retryable: false, Error: Truncate(err.Error(), 512)})
	}
	// snapshot 本次首次渲染的快照：随落账同事务写入（省一次独立往返）；渲染后又被
	// 放回（熔断/限流）则下次重渲染——模板已缓存，代价微秒级。
	var snapshot []byte
	if !content.Rendered() {
		tpl := snap.Template(event.BizID, event.EventType, ch.Type)
		subject, body, format, err := uc.renderer.Render(ctx, tpl, ch.Type, RenderContextFor(event, content.Agg))
		if err != nil {
			if errors.Is(err, ErrRenderTimeout) {
				if ctx.Err() != nil {
					// 停机 / 上层取消打断的渲染：不是模板的问题，不计尝试放回。
					return transient(fmt.Errorf("render: %w", err))
				}
				// 模板自身跑不完：计一次尝试并按退避重试，次数用尽进死信——不计尝试地放回会让毒模板的任务
				// 每隔几秒重渲染一次、永远停在 pending。
				return finish(FinishResult{Retryable: true, Error: "render: " + err.Error(), RetryAfter: Backoff(d.Attempts)})
			}
			return finish(FinishResult{Retryable: false, Error: Truncate("render: "+err.Error(), 512)})
		}
		content.Subject, content.Body, content.Format = subject, body, format
		if tpl != nil {
			content.TemplateID, content.TemplateVersion = tpl.ID, tpl.Version
		}
		if snapshot, err = EncodeContent(content); err != nil {
			// 确定性失败：落账为死信，不让行停在 sending 等租约回收后重复同一失败。
			return finish(FinishResult{Retryable: false, Error: Truncate("encode content: "+err.Error(), 512)})
		}
	}
	// probe：这次放行是不是半开探测。带着它走完全程——只有探测的结果能关闭 / 再开熔断、只有探测没发出去才归还名额；
	// 普通放行（熔断打开之前就放出去的、或半开期间别的实例在探测时本实例的）的结果只记样本。
	allowed, probe := uc.breaker.AllowProbe(ctx, ch.ID)
	if !allowed {
		delay := uc.breakerDelay(ch.ID)
		uc.pause(ch.ID, delay)
		return release(delay)
	}
	ok, wait, err := uc.limiter.Take(ctx, ch)
	if err != nil {
		uc.cancelProbe(ctx, probe, ch.ID) // 半开探测名额未真正用掉须归还
		return transient(fmt.Errorf("rate limiter: %w", err))
	}
	if !ok {
		uc.cancelProbe(ctx, probe, ch.ID)
		if wait < releaseMinDelay {
			wait = releaseMinDelay
		}
		uc.pause(ch.ID, wait)
		return release(wait)
	}
	// 真正发出去之前确认租约还够用：一批任务排队处理，前面的慢（数据库抖动、渠道超时）时轮到这条可能已接近
	// 或超过租约——回收器会把它判为超时、别的实例重新声明并发送，这里再发就是重复投递。来不及的放回
	// （不计尝试；围栏未命中说明已被回收，什么都不用做），宁可晚发不重发。
	if uc.leaseTooShort(d, ch) {
		uc.cancelProbe(ctx, probe, ch.ID)
		return release(releaseMinDelay)
	}
	// 短信 / 语音：外呼之前过撤回、当日配额、同号码间隔三道检查（见 telecom.go）。放在限流与租约检查之后、
	// 紧挨着发送：占到的名额只有真正要发的任务才持有。
	var hold *telecomHold
	if notifycontract.IsTelecomChannel(ch.Type) {
		var skip string
		hold, skip, err = admitTelecom(ctx, uc.guard, ch, d, uc.log)
		switch {
		case errors.Is(err, errTelecomQuota):
			uc.cancelProbe(ctx, probe, ch.ID)
			uc.log.WarnContext(ctx, "telecom channel daily limit reached, dispatch dead-lettered", "channel_id", ch.ID, "dispatch_id", d.ID)
			return finish(FinishResult{Retryable: false, Error: err.Error(), Content: snapshot, TemplateID: content.TemplateID})
		case err != nil:
			uc.cancelProbe(ctx, probe, ch.ID)
			return transient(err)
		case skip != "":
			uc.cancelProbe(ctx, probe, ch.ID)
			return finish(FinishResult{Skipped: true, Error: skip, Content: snapshot, TemplateID: content.TemplateID})
		}
	}
	msg := RenderedMessage{
		EventID: event.ID, BizID: event.BizID, EventType: event.EventType, Severity: event.Severity,
		Title: event.Title, Subject: content.Subject, Body: content.Body, Format: content.Format, Payload: event.Payload,
		Recipient: d.Recipient, SendKey: d.SendKey, Agg: content.Agg, DispatchID: d.ID, EventTime: event.CreateTime,
	}
	sendCtx, cancel := context.WithTimeout(ctx, uc.sendTimeout(ch))
	start := time.Now()
	res, sendErr := uc.sender.Send(sendCtx, ch, msg)
	cancel()
	if sendErr != nil && hold != nil && !res.Uncertain {
		// 没发出去：把占用的配额与同号码名额退回，重试时重新占。短信超时这类「不确定发没发出去」的失败同样退回——
		// 同一事件的重试本就不受间隔限制，退回只影响别的事件，而别的事件该不该通知这个人不应由一次失败决定。
		// 语音的不确定失败（res.Uncertain）不退：电话可能已经拨出，名额照算，间隔从这一次起计。
		_ = writeback(func(c context.Context) error {
			hold.release(c, uc.log)
			return nil
		})
	}
	if errors.Is(sendErr, ErrChannelNotReady) {
		// 不是渠道的问题，是本实例做不了（插件没加载 / 已停用）：没有真正发出去——归还半开探测名额，
		// 放回任务（不计尝试），并让本实例暂时跳过这个渠道，留给做得了的实例。
		_ = writeback(func(c context.Context) error {
			uc.cancelProbe(c, probe, ch.ID)
			return nil
		})
		uc.log.WarnContext(ctx, "channel not ready on this instance, dispatch deferred", "channel_id", ch.ID, "dispatch_id", d.ID, "error", sendErr)
		uc.pause(ch.ID, releaseNotReadyDelay)
		return release(releaseNotReadyDelay)
	}
	elapsed := time.Since(start)
	uc.observer.ObserveSendLatency(ch.Type, elapsed)
	latency := int32(elapsed.Milliseconds()) //nolint:gosec // 毫秒级时延不会溢出 int32
	// 熔断只统计反映渠道健康的结果：成功，或可重试失败（超时 / 连接错误 / 5xx / 限流）。
	// 不可重试失败（4xx、内容非法、收件地址错误）是单条消息的问题——计入会让几条坏消息
	// 把健康渠道熔断；此时只归还这次可能领到的半开探测名额。
	_ = writeback(func(c context.Context) error {
		switch {
		case sendErr == nil || res.Retryable || res.Uncertain:
			if probe {
				uc.breaker.ReportProbe(c, ch.ID, sendErr == nil)
			} else {
				uc.breaker.Report(c, ch.ID, sendErr == nil)
			}
		default:
			uc.cancelProbe(c, probe, ch.ID)
		}
		return nil
	})
	// 渠道侧消息标识来自对端（webhook 的 X-Request-Id 响应头长度不受控）：不截断则落账语句以 22001
	// 失败，已送达的这条会停在 sending、租约到期后被当作失败重发。统一在落账前按列宽截断。
	fr := FinishResult{OK: sendErr == nil, ProviderMsgID: Truncate(res.ProviderMsgID, maxProviderMsgIDLen), LatencyMs: latency, Content: snapshot, TemplateID: content.TemplateID}
	fr.CallRef = fr.OK && ch.Type == ChannelTypeVoice && fr.ProviderMsgID != ""
	if sendErr != nil {
		fr.Retryable = res.Retryable
		fr.Error = Truncate(sendErr.Error(), 512)
		// 退避取 max(退避表, 对端 Retry-After)，上限一个退避表最大值：对端明确要求等更久
		// 时按对端，否则固定退避把 429 直接变成下一次 429。
		fr.RetryAfter = max(Backoff(d.Attempts), min(res.RetryAfter, retryBackoff[len(retryBackoff)-1]))
	}
	return finish(fr)
}

// sendTimeout 单次发送超时：渠道显式 timeout_s（webhook）取 min(timeout_s,
// MaxSendTimeout)，未配置取 SendTimeout。此前渠道值被嵌在固定 3s 内，>3s 的配置
// 形同虚设。
func (uc *SenderUsecase) sendTimeout(ch *Channel) time.Duration {
	if ch.Webhook != nil && ch.Webhook.TimeoutS > 0 {
		return min(time.Duration(ch.Webhook.TimeoutS)*time.Second, uc.opts.MaxSendTimeout)
	}
	if notifycontract.IsTelecomChannel(ch.Type) {
		return min(max(uc.opts.SendTimeout, telecomSendTimeout), max(uc.opts.MaxSendTimeout, uc.opts.SendTimeout))
	}
	return uc.opts.SendTimeout
}

// leaseTooShort 这条任务剩下的租约是否已不够「发送 + 落账」。余量至多取租约的一半：租约配得比发送超时
// 还短时不至于一条都发不出去。
func (uc *SenderUsecase) leaseTooShort(d *ClaimedDispatch, ch *Channel) bool {
	if d.leaseEnd.IsZero() {
		return false
	}
	margin := min(uc.sendTimeout(ch)+writebackTimeout, uc.opts.Lease/2)
	return time.Until(d.leaseEnd) < margin
}

// cancelProbe 归还这次放行领到的半开探测名额；普通放行（probe=false）什么都不做——归还的会是别的调用正在用的名额。
func (uc *SenderUsecase) cancelProbe(ctx context.Context, probe bool, channelID string) {
	if probe {
		uc.breaker.CancelProbe(ctx, channelID)
	}
}

func (uc *SenderUsecase) pause(channelID string, d time.Duration) {
	uc.pausedMu.Lock()
	defer uc.pausedMu.Unlock()
	uc.paused[channelID] = time.Now().Add(d)
}

func (uc *SenderUsecase) pausedChannels() []string {
	uc.pausedMu.Lock()
	defer uc.pausedMu.Unlock()
	now := time.Now()
	out := make([]string, 0, len(uc.paused))
	for id, until := range uc.paused {
		if now.After(until) {
			delete(uc.paused, id)
			continue
		}
		out = append(out, id)
	}
	return out
}
