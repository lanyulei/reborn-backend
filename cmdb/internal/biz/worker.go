package biz

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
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
	return ClaimScope{Providers: providers, Grace: DefaultClaimGrace}
}

// collectorFor 采集源的采集器：内置提供方取注册表，其余交给插件。
func (uc *WorkerUsecase) collectorFor(provider string) (Collector, bool) {
	if c, ok := uc.collectors[provider]; ok {
		return c, true
	}
	if uc.plugins == nil || cmdbcontract.IsBuiltinProvider(provider) {
		return nil, false
	}
	return pluginCollector{plugins: uc.plugins}, true
}

// providerModels 提供方可写的资源类型：内置提供方取契约里的固定清单，插件取登记表。
func (uc *WorkerUsecase) providerModels(ctx context.Context, provider string) ([]string, error) {
	if uc.plugins == nil || cmdbcontract.IsBuiltinProvider(provider) {
		return cmdbcontract.ProviderModels(provider), nil
	}
	return uc.plugins.Models(ctx, provider)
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
	}
	for _, e := range events {
		if err := uc.notifier.Notify(ctx, e); err != nil {
			log.ErrorContext(ctx, "emit sync event failed", "event_type", e.Type, "error", err)
		}
	}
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
	if len(src.Credential) == 0 {
		return Counts{}, nil, ErrCredentialMissing
	}
	credential, err := uc.opener.Open(src.Credential)
	if err != nil {
		return Counts{}, nil, fmt.Errorf("open credential: %w", err)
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
	skipDisappear := discovered == 0
	if skipDisappear {
		log.WarnContext(ctx, "empty discovery: disappearance check skipped")
	}
	source := cmdbcontract.SourceOf(src.ID)
	grace := time.Duration(src.GracePeriodSeconds) * time.Second
	models, err := uc.staging.Models(ctx, task.RunID)
	if err != nil {
		return counts, nil, err
	}
	staged := len(models) // models[:staged] 本次有暂存行；其后为补入的、本次 0 行的类型
	// 本提供方可写但本次未出现的类型也要参与消失判定（如 VMware 全部虚拟机被删）。
	writable, err := uc.providerModels(ctx, src.Provider)
	if err != nil {
		return counts, nil, err
	}
	for _, m := range writable {
		if !contains(models, m) {
			models = append(models, m)
		}
	}
	var samples []cmdbcontract.RunError
	for i, model := range models {
		fields, err := uc.meta.Fields(ctx, model)
		if err != nil {
			return counts, samples, err
		}
		// 按类型的空集保护：本次该类型一条都没采到（账号失去该类资源的可见性），或类型
		// 停用/不存在（采集行在入暂存前已被丢弃）时，不做该类型的消失/退役判定——否则
		// 只要别的类型有数据，这一类型的全部资源就会被标记消失并在宽限期后整批退役。
		// 代价：某类型资源真的全部下线时不会自动退役（由陈旧标记体现，需人工处理）。
		skip := skipDisappear
		if !skip && (i >= staged || len(fields) == 0) {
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
			RunID: task.RunID, ModelCode: model, Source: source, Env: src.Env, Grace: grace,
			ManualKeys: manual, SyncKeys: syncOwned, SkipDisappear: skip,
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
	// fieldMap 采集器输出键 → 模型字段编码（采集源配置 field_map），在字段过滤前应用。
	fieldMap map[string]string
}

func newStagingSink(staging StagingRepo, meta MetaRepo, runID string, batch int) *stagingSink {
	return &stagingSink{staging: staging, meta: meta, runID: runID, batch: batch, fields: map[string][]ModelField{}}
}

// Put implements Sink.
func (s *stagingSink) Put(ctx context.Context, r *Resource) error {
	if r == nil || r.ModelCode == "" || r.ExternalID == "" {
		return errors.New("resource model_code and external_id are required")
	}
	fields, ok := s.fields[r.ModelCode]
	if !ok {
		var err error
		if fields, err = s.meta.Fields(ctx, r.ModelCode); err != nil {
			return err
		}
		s.fields[r.ModelCode] = fields
	}
	if len(fields) == 0 {
		// 类型不存在/停用：丢弃（运行记录由 reconcile 阶段的 0 行自然体现）。
		return nil
	}
	src := r.Attrs
	if len(s.fieldMap) > 0 {
		src = make(map[string]any, len(r.Attrs))
		for k, v := range r.Attrs {
			src[k] = v
		}
		for from, to := range s.fieldMap {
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
