package biz

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"slices"
	"strings"
	"time"

	"github.com/lanyulei/reborn/backend/kit/breaker"
	"github.com/lanyulei/reborn/backend/kit/cmdbcontract"
	"github.com/lanyulei/reborn/backend/kit/netguard"

	"golang.org/x/sync/errgroup"
)

// 哨兵错误。
var (
	// ErrLeaseLost 任务租约已被他人接管或任务已不在运行态。
	ErrLeaseLost = errors.New("sync task lease lost")
	// ErrProviderUnknown 没有对应提供方的采集器。
	ErrProviderUnknown = errors.New("no collector registered for provider")
	// ErrCredentialMissing 采集源未配置凭据。
	ErrCredentialMissing = errors.New("sync source credential is not configured")
)

// WorkerOptions 执行器参数。
type WorkerOptions struct {
	Lease          time.Duration
	CollectTimeout time.Duration
	StagingBatch   int
}

// WorkerUsecase 任务执行器：领取 → 解密凭据 → 采集入暂存 → 对账 → 完成；全程租约续约，
// 失主即中止（ctx 取消）。一次 RunOnce 处理一个任务；并发由多条循环 / 多实例提供。
type WorkerUsecase struct {
	sources    SourceRepo
	tasks      TaskRepo
	staging    StagingRepo
	reconcile  ReconcileRepo
	meta       MetaRepo
	opener     CredentialOpener
	notifier   Notifier
	collectors map[string]Collector
	// plugins 插件采集器；nil = 未启用插件运行时。
	plugins PluginProvider
	// pushes 推送快照仓储；nil = 不处理推送型采集源。
	pushes PushRepo
	// breaker 按「提供方:采集源」的采集熔断（kit/breaker 缺省：连续 5 次采集失败打开 30s，半开放一个探测）：
	// 一直超时的采集源不再每次都挂满 collect_timeout 才判失败。只有超时 / 传输类失败计入（见 collectIsFailure）——
	// 凭据 / 配置错这类快失败不耽误别人，也不该被它放大成「暂停采集」。打开期间不把任务判失败、不发通知，而是把
	// 任务放回队列、推后到熔断到期再领（见 RunOnce / TaskRepo.Defer）。进程内状态，只是优化：任务的重试与失败
	// 落账仍由租约与状态机保证。
	breaker *breaker.Breaker
	opts    WorkerOptions
	log     *slog.Logger
}

// NewWorkerUsecase new a WorkerUsecase（collectors 由 data 层注册表提供）。
func NewWorkerUsecase(sources SourceRepo, tasks TaskRepo, staging StagingRepo, reconcile ReconcileRepo, meta MetaRepo,
	opener CredentialOpener, notifier Notifier, collectors []Collector, log *slog.Logger,
) *WorkerUsecase {
	reg := make(map[string]Collector, len(collectors))
	for _, c := range collectors {
		reg[c.Provider()] = c
	}
	return &WorkerUsecase{
		sources: sources, tasks: tasks, staging: staging, reconcile: reconcile, meta: meta, opener: opener, notifier: notifier, collectors: reg, log: log,
		breaker: breaker.New(collectBreakerConfig(log)),
		opts:    WorkerOptions{Lease: 5 * time.Minute, CollectTimeout: 10 * time.Minute, StagingBatch: 500},
	}
}

// collectBreakerConfig 采集熔断参数：kit/breaker 的缺省（连续 5 次失败打开 30s）+ 只计超时 / 传输类失败 + 状态变化记日志。
func collectBreakerConfig(log *slog.Logger) breaker.Config {
	cfg := breaker.Default()
	cfg.IsFailure = collectIsFailure
	cfg.Observer = breaker.LogObserver(log)
	return cfg
}

// collectIsFailure 采集熔断的失败判定：只有超时（collect_timeout / 请求级超时到期）与传输类错误（连接被拒 / 重置、
// DNS、TLS 握手等 net.Error）计入——这些才是「对端连得上却不回话 / 不可达」、每次都要等很久的失败。其余错误（凭据、
// 权限、配置、对端明确返回的业务故障、出站策略拒绝）很快就失败，不耽误别的任务，也不计入。调用方取消不计。
func collectIsFailure(err error) bool {
	if err == nil || errors.Is(err, context.Canceled) || errors.Is(err, netguard.ErrHostBlocked) {
		return false
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	var netErr net.Error
	return errors.As(err, &netErr)
}

// WithOptions 注入参数（非法值回退缺省）。
func (uc *WorkerUsecase) WithOptions(o WorkerOptions) *WorkerUsecase {
	if o.Lease > 0 {
		uc.opts.Lease = o.Lease
	}
	if o.CollectTimeout > 0 {
		uc.opts.CollectTimeout = o.CollectTimeout
	}
	if o.StagingBatch > 0 {
		uc.opts.StagingBatch = o.StagingBatch
	}
	return uc
}

// WithPushes 接入推送快照仓储（推送型采集源的「采集」= 取最新快照）。
func (uc *WorkerUsecase) WithPushes(p PushRepo) *WorkerUsecase {
	uc.pushes = p
	return uc
}

// pushCollector 按快照同步的提供方（推送型、容器平台）的采集器：从快照仓储取最新一份快照写入 sink。
type pushCollector struct {
	pushes PushRepo
	// provider 所服务的提供方；空 = 推送型。
	provider string
}

// Provider implements Collector。
func (c pushCollector) Provider() string {
	if c.provider == "" {
		return cmdbcontract.ProviderPush
	}
	return c.provider
}

// Discover implements Collector：快照存入时已经逐条校验过（类型在登记范围内、形状合法），这里按登记范围再核一遍
// （配置可能在推送之后改过），不合格整次失败。一批里的快照按接收顺序写入 sink，同一条资源后到的覆盖先到的（暂存表
// 按 (run, 类型, external_id) 更新）；批里没有全量时向 sink 声明本次是增量，执行器不做消失判定。
//
// 批里的全量带权威范围时向 sink 声明（见 authoritativeModels）：这些类型即使一条都没有也做消失判定。
func (c pushCollector) Discover(ctx context.Context, src *Source, _ string, sink Sink) error {
	batch, err := c.pushes.Take(ctx, src.ID)
	if err != nil {
		return err
	}
	if batch.Partial {
		MarkPartial(sink)
	}
	models := cmdbcontract.SourceModels(src.Provider, src.Config)
	MarkAuthoritative(sink, authoritativeModels(src, batch, models))
	for _, snap := range batch.Snapshots {
		var resources []cmdbcontract.PluginResource
		if err := json.Unmarshal(snap.Payload, &resources); err != nil {
			return fmt.Errorf("decode pushed snapshot %s: %w", snap.ID, err)
		}
		for i := range resources {
			r := &resources[i]
			if !contains(models, r.ModelCode) {
				return fmt.Errorf("pushed snapshot has a resource of model %q, which this source is not registered for", r.ModelCode)
			}
			if err := r.Validate(); err != nil {
				return fmt.Errorf("pushed snapshot has an invalid resource: %w", err)
			}
			if err := sink.Put(ctx, &Resource{ModelCode: r.ModelCode, ExternalID: r.ExternalID, Name: r.Name, Attrs: r.Attrs, Relations: r.Relations}); err != nil {
				return err
			}
		}
	}
	return nil
}

// authoritativeModels 这批快照生效的权威范围：只认推送型采集源（容器平台的快照带了也无效——集群连不上时它的
// 空快照必须受空集保护）、只认批里那份全量（批的第一份；只有增量的批没有全量，增量不做消失判定）、只认采集源
// 登记范围内的类型（范围外的忽略：声明不能让采集源去判定它不写入的类型）。返回新切片；不生效时为 nil。
func authoritativeModels(src *Source, batch *PushBatch, registered []string) []string {
	if src.Provider != cmdbcontract.ProviderPush || batch.Partial || len(batch.Snapshots) == 0 {
		return nil
	}
	full := batch.Snapshots[0]
	if full.Mode != "" && full.Mode != cmdbcontract.PushModeFull {
		return nil
	}
	var out []string
	for _, m := range full.AuthoritativeModels {
		if contains(registered, m) && !contains(out, m) {
			out = append(out, m)
		}
	}
	return out
}

// WithPlugins 接入插件采集器（nil = 不接入：内置提供方之外的 provider 一律按未知处理）。
func (uc *WorkerUsecase) WithPlugins(p PluginProvider) *WorkerUsecase {
	uc.plugins = p
	return uc
}

// pluginCollector 把 PluginProvider 适配成 Collector（provider 由采集源决定）。
type pluginCollector struct {
	plugins PluginProvider
}

// Provider implements Collector；插件采集器不按固定提供方注册。
func (pluginCollector) Provider() string { return "" }

// Discover implements Collector.
func (c pluginCollector) Discover(ctx context.Context, src *Source, credential string, sink Sink) error {
	return c.plugins.Discover(ctx, src, credential, sink)
}

// DefaultClaimGrace 做不了的任务等多久之后任何实例都可以领（见 ClaimScope.Grace）。插件登记后各实例
// 最多一个比对周期（缺省 10 秒）就加载好，两分钟还没有实例做得了，多半是文件根本没发布到任何实例。
const DefaultClaimGrace = 2 * time.Minute

// claimScope 本实例做得了的提供方：注册表里的内置采集器，加上已加载并启用的插件。
func (uc *WorkerUsecase) claimScope() ClaimScope {
	providers := make([]string, 0, len(uc.collectors)+4)
	for name := range uc.collectors {
		providers = append(providers, name)
	}
	if uc.plugins != nil {
		providers = append(providers, uc.plugins.Loaded()...)
	}
	if uc.pushes != nil {
		providers = append(providers, cmdbcontract.SnapshotProviders()...)
	}
	return ClaimScope{Providers: providers, Grace: DefaultClaimGrace}
}

// collectorFor 采集源的采集器：内置提供方取注册表，其余交给插件。
func (uc *WorkerUsecase) collectorFor(provider string) (Collector, bool) {
	if c, ok := uc.collectors[provider]; ok {
		return c, true
	}
	if cmdbcontract.IsSnapshotProvider(provider) {
		if uc.pushes == nil {
			return nil, false
		}
		return pushCollector{pushes: uc.pushes, provider: provider}, true
	}
	if uc.plugins == nil || cmdbcontract.IsBuiltinProvider(provider) {
		return nil, false
	}
	return pluginCollector{plugins: uc.plugins}, true
}

// sourceModels 采集源写入的资源类型：内置提供方取契约（三朵云是采集源配置里选的那些，缺省云主机），
// 插件取登记表。
func (uc *WorkerUsecase) sourceModels(ctx context.Context, src *Source) ([]string, error) {
	if uc.plugins == nil || cmdbcontract.IsBuiltinProvider(src.Provider) {
		return cmdbcontract.SourceModels(src.Provider, src.Config), nil
	}
	return uc.plugins.Models(ctx, src.Provider)
}

// RunOnce 领取并执行一个任务；无任务返回 0。任务级失败写入任务/运行终态后返回 nil
// （不是循环错误）；只有领取本身失败（DB 不可达）才返回 error。
func (uc *WorkerUsecase) RunOnce(ctx context.Context, token string) (int, error) {
	task, err := uc.tasks.Claim(ctx, token, uc.opts.Lease, uc.claimScope())
	if err != nil {
		return 0, err
	}
	if task == nil {
		return 0, nil
	}
	log := uc.log.With("task_id", task.ID, "run_id", task.RunID, "source_id", task.SourceID, "attempt", task.Attempts)
	log.InfoContext(ctx, "sync task claimed")
	src, counts, samples, runErr := uc.execute(ctx, task, log)
	if runErr != nil && ctx.Err() == nil && errors.Is(runErr, breaker.ErrOpen) {
		// 采集熔断打开期间：不是这次任务的失败（一次都没采），不写失败终态、不发告警，而是把任务放回队列、
		// 推后到熔断到期（最长不超过采集周期）再领——到期后的那次领取就是半开探测。
		return 1, uc.deferPaused(ctx, task, src, log)
	}
	if runErr != nil && ctx.Err() != nil {
		// 进程停机打断的同步不是任务失败：不写终态、不发失败告警，任务保持 running，
		// 租约到期后由存活副本 / 重启后的进程重领重跑（重领时上一条运行记录置失败）。
		log.WarnContext(ctx, "sync task interrupted by shutdown: left for re-claim after lease expiry")
		clearCtx, cancel := settleContext(ctx)
		defer cancel()
		if err := uc.staging.Clear(clearCtx, task.RunID); err != nil {
			log.ErrorContext(ctx, "clear staging failed (scheduler will purge)", "error", err)
		}
		return 1, nil
	}
	status := cmdbcontract.TaskSucceeded
	msg := ""
	if runErr != nil {
		status, msg = cmdbcontract.TaskFailed, truncate(runErr.Error(), 1024)
		log.ErrorContext(ctx, "sync task failed", "error", runErr)
	} else {
		log.InfoContext(ctx, "sync task finished", "discovered", counts.Discovered, "created", counts.Created, "updated", counts.Updated,
			"unchanged", counts.Unchanged, "disappeared", counts.Disappeared, "retired", counts.Retired, "failed", counts.Failed)
	}
	// 完成写入不随停机取消：停机期间也要把终态落库（租约围栏保证不覆盖他人结果）。但各步自带
	// 时限（见 settleContext）——数据库不可达时不能一直挂着拖住进程退出；落不成的终态由租约过期
	// 后的重领兜底，遗留暂存由调度器清理。
	finishCtx, cancelFinish := settleContext(ctx)
	defer cancelFinish()
	if err := uc.tasks.Finish(finishCtx, task, status, counts, msg, samples); err != nil {
		if errors.Is(err, ErrLeaseLost) {
			log.WarnContext(ctx, "sync task finish skipped: lease lost")
			return 1, nil
		}
		return 1, err
	}
	clearCtx, cancelClear := settleContext(ctx)
	defer cancelClear()
	if err := uc.staging.Clear(clearCtx, task.RunID); err != nil {
		log.ErrorContext(ctx, "clear staging failed (scheduler will purge)", "error", err)
	}
	emitCtx, cancelEmit := settleContext(ctx)
	defer cancelEmit()
	uc.emit(emitCtx, src, task, counts, msg, log)
	return 1, nil
}

// deferPaused 熔断打开期间的落账：清掉（本就为空的）暂存、把任务放回并推后，记一条 INFO。放回失败
// （DB 不可达）返回错误交给循环；失主则任务已归他人，不再处理。
func (uc *WorkerUsecase) deferPaused(ctx context.Context, task *Task, src *Source, log *slog.Logger) error {
	delay := uc.pauseDelay(src)
	log.InfoContext(ctx, "sync task deferred: collector breaker is open for this source, task put back without counting as a failure",
		"provider", src.Provider, "delay", delay)
	clearCtx, cancelClear := settleContext(ctx)
	defer cancelClear()
	if err := uc.staging.Clear(clearCtx, task.RunID); err != nil {
		log.ErrorContext(ctx, "clear staging failed (scheduler will purge)", "error", err)
	}
	deferCtx, cancelDefer := settleContext(ctx)
	defer cancelDefer()
	if err := uc.tasks.Defer(deferCtx, task, delay); err != nil {
		if errors.Is(err, ErrLeaseLost) {
			log.WarnContext(ctx, "sync task defer skipped: lease lost")
			return nil
		}
		return err
	}
	return nil
}

// minPauseDelay 熔断已到期（刚好在放回时过期）时的最小推后，避免任务被原地立刻重领。
const minPauseDelay = time.Second

// pauseDelay 熔断打开期间任务推后的时长：到熔断到期为止（到期后那次领取就是探测），最短 minPauseDelay、
// 最长不超过采集源的采集周期（interval_seconds > 0 时）。
func (uc *WorkerUsecase) pauseDelay(src *Source) time.Duration {
	delay := time.Until(uc.breaker.OpenUntil(src.Provider + ":" + src.ID))
	if delay < minPauseDelay {
		delay = minPauseDelay
	}
	if interval := time.Duration(src.IntervalSeconds) * time.Second; interval > 0 && delay > interval {
		delay = interval
	}
	return delay
}

// settleTimeout 落账各步（任务终态 / 清理暂存 / 结果通知）各自的时限。正常情况下都是毫秒级的
// 几条语句；只在数据库或通知通道不可达时才会触顶。
const settleTimeout = 10 * time.Second

// settleContext 落账用的 ctx：不随调用方取消（停机时照样要落库），但有界——此前是无时限的
// WithoutCancel，优雅停机遇上数据库慢 / 不可达时这几步会一直挂到进程被强杀，终态同样没落成。
func settleContext(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(ctx), settleTimeout)
}

// emit 同步结果通知：失败 → critical（按源去重一个周期）；有消失/退役 → warning。
// 通知失败只记日志（事件是旁路，不影响对账结果）。
func (uc *WorkerUsecase) emit(ctx context.Context, src *Source, task *Task, counts Counts, runErr string, log *slog.Logger) {
	if uc.notifier == nil || src == nil {
		return
	}
	var events []SyncEvent
	switch {
	case runErr != "":
		events = append(events, failedEvent(src, task.RunID, runErr))
	default:
		if counts.Created > 0 || counts.Updated > 0 {
			events = append(events, changedEvent(src, task.RunID, counts))
		}
		if counts.Disappeared > 0 || counts.Retired > 0 {
			events = append(events, disappearedEvent(src, task.RunID, counts))
		}
		if counts.Retired > 0 {
			events = append(events, uc.retiredEvents(ctx, src, task, log)...)
		}
	}
	for _, e := range events {
		if err := uc.notifier.Notify(ctx, e); err != nil {
			log.ErrorContext(ctx, "emit sync event failed", "event_type", e.Type, "error", err)
		}
	}
}

// retiredNotifyLimit 一次运行至多逐资源提醒的退役数：整批退役（凭据失效一类的事故）靠汇总事件，不刷屏。
const retiredNotifyLimit = 200

// retiredEvents 本次运行自动退役资源的逐资源提醒（发给负责人）；仓储不具备列举能力时为空。
func (uc *WorkerUsecase) retiredEvents(ctx context.Context, src *Source, task *Task, log *slog.Logger) []SyncEvent {
	lister, ok := uc.reconcile.(RetiredLister)
	if !ok {
		return nil
	}
	items, err := lister.RetiredInRun(ctx, task.RunID, cmdbcontract.SourceOf(src.ID), retiredNotifyLimit)
	if err != nil {
		log.ErrorContext(ctx, "list retired resources failed", "error", err)
		return nil
	}
	events := make([]SyncEvent, 0, len(items))
	for _, ci := range items {
		events = append(events, ciRetiredEvent(src, task.RunID, ci))
	}
	return events
}

// execute 任务主体：续约协程与采集/对账并行，任一失败即取消另一方。返回的 src 供通知使用（可能为 nil）。
func (uc *WorkerUsecase) execute(ctx context.Context, task *Task, log *slog.Logger) (*Source, Counts, []cmdbcontract.RunError, error) {
	src, err := uc.sources.Get(ctx, task.SourceID)
	if err != nil {
		return nil, Counts{}, nil, err
	}
	counts, samples, err := uc.run(ctx, task, src, log)
	return src, counts, samples, err
}

func (uc *WorkerUsecase) run(ctx context.Context, task *Task, src *Source, log *slog.Logger) (Counts, []cmdbcontract.RunError, error) {
	collector, ok := uc.collectorFor(src.Provider)
	if !ok {
		return Counts{}, nil, fmt.Errorf("%w: %s", ErrProviderUnknown, src.Provider)
	}
	var credential string
	if !cmdbcontract.IsSnapshotProvider(src.Provider) {
		// 按快照同步的采集源没有凭据（推送方持有令牌；容器平台的快照由控制面生成）。
		if len(src.Credential) == 0 {
			return Counts{}, nil, ErrCredentialMissing
		}
		opened, err := uc.opener.Open(src.Credential)
		if err != nil {
			return Counts{}, nil, fmt.Errorf("open credential: %w", err)
		}
		credential = opened
	}

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	g, gctx := errgroup.WithContext(runCtx)
	g.Go(func() error { return uc.keepAlive(gctx, task) })

	var counts Counts
	var samples []cmdbcontract.RunError
	g.Go(func() error {
		defer cancel() // 主体结束即停止续约
		var err error
		counts, samples, err = uc.collectAndReconcile(gctx, task, src, collector, credential, log)
		return err
	})
	if err := g.Wait(); err != nil {
		if ctx.Err() != nil {
			return counts, samples, fmt.Errorf("sync interrupted: %w", ctx.Err())
		}
		// 上层未取消时出现的任何错误（含采集器内部包装的 context.Canceled）都按失败处理，
		// 不得当作成功——否则一次没采完的同步会以 0 计数记为成功。
		return counts, samples, err
	}
	return counts, samples, nil
}

// keepAlive 每 lease/3 续约一次；失主返回 ErrLeaseLost（取消采集）。瞬时续约错误（DB
// 抖动）不中止整次同步：改按 lease/10 快速重试，直到续上，或租约剩余不足 lease/3（再拖
// 就可能与重领者并行对账）才放弃。
func (uc *WorkerUsecase) keepAlive(ctx context.Context, task *Task) error {
	interval, retry := uc.opts.Lease/3, uc.opts.Lease/10
	expiry := time.Now().Add(uc.opts.Lease) // 领取略早于此刻：近似值，由 lease/3 余量覆盖
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			start := time.Now()
			err := uc.tasks.Renew(ctx, task, uc.opts.Lease)
			switch {
			case err == nil:
				expiry = start.Add(uc.opts.Lease)
				ticker.Reset(interval)
			case ctx.Err() != nil:
				return nil
			case errors.Is(err, ErrLeaseLost) || time.Until(expiry) <= interval:
				return err
			default:
				uc.log.WarnContext(ctx, "renew sync task lease failed, retrying", "task_id", task.ID, "error", err)
				ticker.Reset(retry)
			}
		}
	}
}

func (uc *WorkerUsecase) collectAndReconcile(ctx context.Context, task *Task, src *Source, collector Collector, credential string, log *slog.Logger) (Counts, []cmdbcontract.RunError, error) {
	sink := newStagingSink(uc.staging, uc.meta, task.RunID, uc.opts.StagingBatch)
	sink.fieldMap = src.fieldMap()
	collectCtx, cancel := context.WithTimeout(ctx, uc.opts.CollectTimeout)
	defer cancel()
	// 按「提供方:采集源」熔断：打开期间不采（ErrOpen 原样带回，RunOnce 据此把任务放回推后），到期放一次探测；
	// 采集超时（collectCtx 到期）与传输类错误计失败（collectIsFailure），任务被取消（失主 / 停机）不计。
	err := uc.breaker.Do(collectCtx, src.Provider+":"+src.ID, func(ctx context.Context) error {
		return collector.Discover(ctx, src, credential, sink)
	})
	if errors.Is(err, breaker.ErrOpen) {
		return Counts{}, nil, fmt.Errorf("collect %s: source is paused after repeated timeouts: %w", src.Provider, err)
	}
	if err != nil {
		return Counts{}, nil, fmt.Errorf("collect %s: %w", src.Provider, err)
	}
	if err := sink.Flush(ctx); err != nil {
		return Counts{}, nil, err
	}
	discovered, err := uc.staging.Count(ctx, task.RunID)
	if err != nil {
		return Counts{}, nil, err
	}
	counts := Counts{Discovered: discovered}
	// 对账前刷新暂存表统计（见 StagingRepo.RefreshStats）；失败不影响正确性，只记日志。
	if err := uc.staging.RefreshStats(ctx); err != nil {
		log.WarnContext(ctx, "refresh staging stats failed: reconcile may be slow on large batches", "error", err)
	}
	// 空集保护：采集成功但一条资源都没有时，不做消失判定（避免凭据/权限变更导致整批退役）。
	// 增量快照（推送型的 merge 模式）只更新列出的资源，同样不做消失判定。
	// 例外：推送方声明了权威范围的全量快照（sink.authoritative，见 AuthoritativeSink）——声明覆盖的类型即使一条
	// 都没有也做消失判定，其余类型照旧受保护（见下面按类型的空集保护）。增量不认声明。
	authoritative := sink.authoritative
	if sink.partial {
		authoritative = nil
	}
	skipDisappear := (discovered == 0 && len(authoritative) == 0) || sink.partial
	switch {
	case sink.partial:
		log.InfoContext(ctx, "partial (merge) snapshot: disappearance check skipped")
	case discovered == 0 && len(authoritative) == 0:
		log.WarnContext(ctx, "empty discovery: disappearance check skipped")
	case discovered == 0:
		log.InfoContext(ctx, "empty snapshot declared authoritative by its writer: disappearance check applies to the declared models",
			"models", authoritative)
	}
	source := cmdbcontract.SourceOf(src.ID)
	grace := time.Duration(src.GracePeriodSeconds) * time.Second
	models, err := uc.staging.Models(ctx, task.RunID)
	if err != nil {
		return counts, nil, err
	}
	staged := len(models) // models[:staged] 本次有暂存行；其后为补入的、本次 0 行的类型
	// 本采集源写入但本次未出现的类型也要进入对账循环（走按类型的空集保护，见下）。三朵云只算采集源配置里
	// 选的类型：没有选的类型不在其中，取消勾选后已采集的该类资源保持原样。
	writable, err := uc.sourceModels(ctx, src)
	if err != nil {
		return counts, nil, err
	}
	for _, m := range writable {
		if !contains(models, m) {
			models = append(models, m)
		}
	}
	var samples []cmdbcontract.RunError
	// 按范围的空集保护：多地域采集里某个地域的某类资源一条都没采到、而库里该地域还有这个采集源的这类资源时，
	// 这部分资源本轮不做消失判定（其余照常），并在运行记录里留一条说明。
	var guards map[string]scopeGuard
	if !skipDisappear && len(sink.emptyScopes) > 0 {
		var guarded []cmdbcontract.RunError
		if guards, guarded, err = uc.guardEmptyScopes(ctx, sink, source); err != nil {
			return counts, nil, err
		}
		if len(guarded) > 0 {
			log.WarnContext(ctx, "empty scope with active resources: disappearance check skipped for those resources", "scopes", len(guarded))
			samples = appendSamples(samples, guarded)
		}
	}
	for i, model := range models {
		fields, err := uc.meta.Fields(ctx, model)
		if err != nil {
			return counts, samples, err
		}
		// 按类型的空集保护：本次该类型一条都没采到（账号失去该类资源的可见性），或类型
		// 停用/不存在（采集行在入暂存前已被丢弃）时，不做该类型的消失/退役判定——否则
		// 只要别的类型有数据，这一类型的全部资源就会被标记消失并在宽限期后整批退役。
		// 代价：某类型资源真的全部下线时不会自动退役（由陈旧标记体现，需人工处理）。
		// 权威范围内的类型越过「本次一条都没采到」这一层（整栈销毁就是全部消失，是预期结果）；类型停用 / 不存在
		// 时仍然保护——那是资源在入暂存前被丢弃，不是推送方说它们没了。
		guard := guards[model]
		skip := skipDisappear || guard.all
		if !skip && (len(fields) == 0 || (i >= staged && !contains(authoritative, model))) {
			skip = true
			active, err := uc.reconcile.HasActive(ctx, model, source)
			if err != nil {
				return counts, samples, err
			}
			if active {
				log.WarnContext(ctx, "no resources discovered for model with active resources: disappearance check skipped",
					"model", model, "model_enabled", len(fields) > 0)
			}
		}
		var manual, syncOwned []string
		for _, f := range fields {
			switch f.Owner {
			case cmdbcontract.FieldOwnerManual:
				manual = append(manual, f.Code)
			case cmdbcontract.FieldOwnerSync:
				syncOwned = append(syncOwned, f.Code)
			}
		}
		c, errs, err := uc.reconcile.ReconcileModel(ctx, ReconcileParams{
			RunID: task.RunID, TaskID: task.ID, Token: task.Token, ModelCode: model, Source: source, Env: src.Env, Grace: grace,
			ManualKeys: manual, SyncKeys: syncOwned, SkipDisappear: skip,
			KeepScopeAttr: guard.attr, KeepScopeValues: guard.values,
		})
		if err != nil {
			return counts, samples, fmt.Errorf("reconcile %s: %w", model, err)
		}
		counts.add(c)
		samples = appendSamples(samples, errs)
	}
	if err := uc.reconcile.ReconcileRelations(ctx, task.RunID, source); err != nil {
		return counts, samples, fmt.Errorf("reconcile relations: %w", err)
	}
	return counts, samples, nil
}

// scopeGuard 一个类型的按范围空集保护结果：values 是属性 attr 上受保护的取值（这些范围里的资源本轮不做
// 消失判定）；all 表示无从按范围比对，整个类型本轮不做消失判定。
type scopeGuard struct {
	all    bool
	attr   string
	values []string
}

// guardEmptyScopes 按范围的空集保护：采集器报告的空范围（如多地域采集里某类资源一条都没采到的地域）里，库中
// 这个采集源仍有该类未退役资源的那些——按类型汇总成 scopeGuard，并各返回一条写进运行记录的说明；从没有过
// 资源的范围不在其中（不影响消失判定）。
//
// 为什么要保护：凭据失去某个地域的可见性（权限策略收窄）时，云厂商接口返回的是空列表而不是错误。按地域
// 分别建采集源时这种情况由「整次为空不做消失判定」兜住；多个地域并进一个采集源后该类型整体不为空，不加这
// 一层的话该地域的资源会被标记消失、过了宽限期整批退役。
// 代价：某个地域的某类资源真的全部下线时，这些资源不会自动退役（之后由陈旧标记体现），需要人工退役，或把
// 该地域从采集源里去掉——去掉即确认下线，下一轮起按正常的消失 / 宽限期流程处理。其它地域、其它类型的消失
// 判定不受影响。
//
// 库里的资源按范围属性比对；这个属性不是该类型的可写字段（字段被删、停用或改成人工归属）时无从比对，
// 保守地只要该类型下还有这个采集源的资源，就整个类型不做消失判定。
func (uc *WorkerUsecase) guardEmptyScopes(ctx context.Context, sink *stagingSink, source string) (map[string]scopeGuard, []cmdbcontract.RunError, error) {
	guards := map[string]scopeGuard{}
	var out []cmdbcontract.RunError
	for _, scope := range sink.emptyScopes {
		guard := guards[scope.model]
		if guard.all {
			continue
		}
		fields, err := sink.fieldsOf(ctx, scope.model)
		if err != nil {
			return nil, nil, err
		}
		if len(fields) == 0 {
			continue // 类型停用 / 不存在：已由按类型的空集保护覆盖
		}
		attr := sink.writtenAs(scope.model, fields, scope.attr)
		// 同一类型的空范围应落在同一个属性上（内置采集器都是地域）；出现第二个属性时无法用一组取值表达，按整个类型保护。
		scoped := attr != "" && (guard.attr == "" || guard.attr == attr)
		var active bool
		if scoped {
			active, err = uc.reconcile.HasActiveScoped(ctx, scope.model, source, attr, scope.value)
		} else {
			active, err = uc.reconcile.HasActive(ctx, scope.model, source)
		}
		if err != nil {
			return nil, nil, err
		}
		if !active {
			continue
		}
		reason := fmt.Sprintf("nothing was discovered for %s %q while this source still has active resources of this type there: "+
			"the disappearance check is skipped for them in this run; if they are really gone, retire them or remove it from the source", scope.attr, scope.value)
		if scoped {
			guard.attr, guard.values = attr, append(guard.values, scope.value)
		} else {
			guard.all = true
			reason = fmt.Sprintf("nothing was discovered for %s %q and resources of this type cannot be told apart by it: "+
				"the disappearance check is skipped for this type in this run", scope.attr, scope.value)
		}
		guards[scope.model] = guard
		out = append(out, cmdbcontract.RunError{ModelCode: scope.model, Name: scope.attr + "=" + scope.value, Reason: reason})
	}
	return guards, out, nil
}

func appendSamples(dst, src []cmdbcontract.RunError) []cmdbcontract.RunError {
	for _, e := range src {
		if len(dst) >= cmdbcontract.RunErrorSampleLimit {
			break
		}
		dst = append(dst, e)
	}
	return dst
}

func contains(list []string, s string) bool {
	for _, x := range list {
		if x == s {
			return true
		}
	}
	return false
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return strings.ToValidUTF8(s[:n], "")
}

// stagingSink 采集结果接收器：按类型字段过滤属性（未定义字段丢弃；人工归属字段不
// 由同步写入）、拼唯一键、分批写暂存。类型字段按 modelCode 缓存于本次运行。
type stagingSink struct {
	staging StagingRepo
	meta    MetaRepo
	runID   string
	batch   int
	buf     []*Resource
	fields  map[string][]ModelField
	// fieldMap 采集器输出键 → 模型字段编码（采集源配置 field_map），在字段过滤前应用。键可以带类型前缀，
	// 按类型取用走 mapFor。
	fieldMap map[string]string
	// fieldMaps 各类型生效的字段映射（mapFor 的缓存）。
	fieldMaps map[string]map[string]string
	// emptyScopes 采集器报告的空范围（ScopeSink），按报告顺序、已去重。
	emptyScopes []emptyScope
	// partial 采集器声明本次只是增量（PartialSink）：不做消失判定。
	partial bool
	// authoritative 采集器声明本次结果对这些类型是权威的（AuthoritativeSink）：即使一条都没有也做消失判定。
	authoritative []string
}

// MarkPartial implements PartialSink。
func (s *stagingSink) MarkPartial() { s.partial = true }

// MarkAuthoritative implements AuthoritativeSink（克隆后保存）。
func (s *stagingSink) MarkAuthoritative(models []string) { s.authoritative = slices.Clone(models) }

// emptyScope 一个本次为空的采集范围：类型，加采集器输出的属性键与取值（如 cloud_host 的 region = cn-hangzhou）。
type emptyScope struct{ model, attr, value string }

// maxEmptyScopes 单次运行记下的空范围上限（内置采集器至多 类型数 × cmdbcontract.MaxRegions 个；防无界上报）。
const maxEmptyScopes = 512

// EmptyScope implements ScopeSink。
func (s *stagingSink) EmptyScope(modelCode, attr, value string) {
	if modelCode == "" || attr == "" || value == "" || len(s.emptyScopes) >= maxEmptyScopes {
		return
	}
	scope := emptyScope{model: modelCode, attr: attr, value: value}
	if !slices.Contains(s.emptyScopes, scope) {
		s.emptyScopes = append(s.emptyScopes, scope)
	}
}

// fieldsOf 类型的字段（本次运行内缓存）；类型不存在或停用返回空。
func (s *stagingSink) fieldsOf(ctx context.Context, modelCode string) ([]ModelField, error) {
	fields, ok := s.fields[modelCode]
	if !ok {
		var err error
		if fields, err = s.meta.Fields(ctx, modelCode); err != nil {
			return nil, err
		}
		s.fields[modelCode] = fields
	}
	return fields, nil
}

// writtenAs 采集器输出的属性 attr 落到资源上用的字段编码：Put 把原键与 field_map 映射后的键都交给字段
// 过滤，所以依次看原键、映射后的键哪个是该类型的可写字段（非人工归属）；都不是返回空串（该属性不落库）。
func (s *stagingSink) writtenAs(modelCode string, fields []ModelField, attr string) string {
	for _, code := range []string{attr, s.mapFor(modelCode)[attr]} {
		if code == "" {
			continue
		}
		for _, f := range fields {
			if f.Code == code && f.Owner != cmdbcontract.FieldOwnerManual {
				return code
			}
		}
	}
	return ""
}

// mapFor 对类型 modelCode 生效的字段映射（cmdbcontract.FieldMapFor，本次运行内缓存）。
func (s *stagingSink) mapFor(modelCode string) map[string]string {
	if len(s.fieldMap) == 0 {
		return nil
	}
	m, ok := s.fieldMaps[modelCode]
	if !ok {
		if s.fieldMaps == nil {
			s.fieldMaps = map[string]map[string]string{}
		}
		m = cmdbcontract.FieldMapFor(s.fieldMap, modelCode)
		s.fieldMaps[modelCode] = m
	}
	return m
}

func newStagingSink(staging StagingRepo, meta MetaRepo, runID string, batch int) *stagingSink {
	return &stagingSink{staging: staging, meta: meta, runID: runID, batch: batch, fields: map[string][]ModelField{}}
}

// Put implements Sink.
func (s *stagingSink) Put(ctx context.Context, r *Resource) error {
	if r == nil || r.ModelCode == "" || r.ExternalID == "" {
		return errors.New("resource model_code and external_id are required")
	}
	fields, err := s.fieldsOf(ctx, r.ModelCode)
	if err != nil {
		return err
	}
	if len(fields) == 0 {
		// 类型不存在/停用：丢弃（运行记录由 reconcile 阶段的 0 行自然体现）。
		return nil
	}
	src := r.Attrs
	if fieldMap := s.mapFor(r.ModelCode); len(fieldMap) > 0 {
		src = make(map[string]any, len(r.Attrs))
		for k, v := range r.Attrs {
			src[k] = v
		}
		for from, to := range fieldMap {
			if v, ok := r.Attrs[from]; ok {
				src[to] = v
			}
		}
	}
	attrs := make(map[string]any, len(fields))
	for _, f := range fields {
		if f.Owner == cmdbcontract.FieldOwnerManual {
			continue
		}
		if v, ok := src[f.Code]; ok && v != nil {
			attrs[f.Code] = v
		}
	}
	name := strings.TrimSpace(r.Name)
	if name == "" {
		name = r.ExternalID
	}
	s.buf = append(s.buf, &Resource{ModelCode: r.ModelCode, ExternalID: r.ExternalID, Name: truncate(name, 128), Attrs: attrs, Relations: r.Relations})
	if len(s.buf) >= s.batch {
		return s.Flush(ctx)
	}
	return nil
}

// Flush 写出缓冲。
func (s *stagingSink) Flush(ctx context.Context) error {
	if len(s.buf) == 0 {
		return nil
	}
	if err := s.staging.Append(ctx, s.runID, s.buf); err != nil {
		return fmt.Errorf("append staging: %w", err)
	}
	s.buf = s.buf[:0]
	return nil
}
