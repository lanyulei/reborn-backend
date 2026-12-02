package biz

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"sync"
	"time"

	bizassistant "github.com/lanyulei/reborn/backend/core/internal/biz/assistant"
)

// 运行器参数。
const (
	// claimLeaseGrace 任务领取租约在任务时限之外多留的时间（收尾写入仍在租约内）。
	claimLeaseGrace = 2 * time.Minute
	// leaseGraceS 故障 Agent 租约在任务时限之外多留的秒数（与令牌一致，设计 §5.5）。
	leaseGraceS = 120
	// tokenGrace 机器令牌在任务时限之外多留的时间。
	tokenGrace = 2 * time.Minute
	// respondedSkipAfter 故障已有人响应且超过此时长：首轮分析价值不大，自动任务跳过（人工召唤不受限）。
	respondedSkipAfter = 15 * time.Minute
	// llmPauseAfter / llmPause 模型侧降级：连续这么多次模型不可用 → 运行器暂停这么久（任务留在队列）。
	llmPauseAfter = 5
	llmPause      = 5 * time.Minute
	// denialBreakerAfter 连续这么多条任务遇到授权拒绝（权限被收回）→ 打开 Profile 熔断并通知管理员。
	denialBreakerAfter = 3
	// metricWindow 指标查询允许的时间窗：故障发生前后各这么久。
	metricWindow = 30 * time.Minute
	// minStageTime 进入一个阶段至少要剩这么多时间，否则跳过（结论阶段除外：至少 minConcludeTime）。
	minStageTime    = 45 * time.Second
	minConcludeTime = 20 * time.Second
	// maxSeenIDs 一次运行里记住的对象 ID 上限（写工具参数校验用）。
	maxSeenIDs = 5000
	// 每次运行里写工具的次数上限。
	maxComments  = 2
	maxProposals = 2
	maxAttach    = 20
	// breakerWindow / breakerMinSamples / breakerFailurePct Profile 级熔断：24 小时内自动执行的建议验证失败率 > 30%（样本 ≥ 5）。
	breakerWindow     = 24 * time.Hour
	breakerMinSamples = 5
	breakerFailurePct = 30
	// housekeepingBatch 每轮回收 / 过期的条数上限。
	housekeepingBatch = 100
	// purgeBatch 每轮清理的运行条数上限。
	purgeBatch = 200
	// logTailLines 日志类工具输出只保留尾部这么多行（设计 §5.3）。
	logTailLines = 200
	// logTailMinBytes 输出超过这么多字节才截尾。
	logTailMinBytes = 4 << 10
	// logTailMaxBytes 截尾后单个日志字段的字节预算：通用截断的阈值是 32KB，超过只留开头 1KB 预览；
	// 留出余量给 JSON 转义与其余字段。
	logTailMaxBytes = 24 << 10
	// agentPriorNote 时间线里 Agent 先前产出的标记（设计 §5.3 自身产出打标）。
	agentPriorNote = "[Agent 先前结论，待验证]"
	// retryReason 任务放回队列时运行记录上的结束原因（恢复时据此续跑）。
	retryReason = "retrying"
	// maxDocContent 经验沉淀草稿正文上限（知识库接口上限 512 KiB，这里收紧）。
	maxDocContent = 60000
	// maxCommentText 评论正文上限（与接口校验一致）。
	maxCommentText = 8000
	// transformMaxBytes 超过这个大小的工具输出不做整形（交给通用截断），避免大日志的解码 / 编码开销。
	transformMaxBytes = 1 << 20
	// finalizeTimeout 任务收尾写入（运行 / 任务终态）的时限；收尾不受运行 ctx 取消影响。
	finalizeTimeout = 20 * time.Second
	// 对象 ID 的来源分类（写工具参数只认对应来源里出现过的 ID，设计 §5.2）。
	seenChange   = "change"
	seenAlert    = "alert"
	seenPlaybook = "playbook"
)

// uuidPattern 工具输出里的对象 ID。
var uuidPattern = regexp.MustCompile(`[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}`)

// RunnerUsecase 运行器：领取任务 → 选 Profile → 过滤与配额 → 取令牌与租约 → 分阶段无人值守运行 → 回写。
type RunnerUsecase struct {
	d   *Deps
	now func() time.Time

	mu          sync.Mutex
	inflight    int
	llmFailures int
	pausedUntil time.Time
	denials     map[string]int
	// tasks 在途任务 goroutine；停机时 Wait 等它们收尾（写回与释放租约）。
	tasks sync.WaitGroup
}

// Wait 等待在途任务全部收尾，或 ctx 到期。
func (uc *RunnerUsecase) Wait(ctx context.Context) error {
	done := make(chan struct{})
	go func() {
		uc.tasks.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// NewRunnerUsecase new a RunnerUsecase.
func NewRunnerUsecase(d *Deps) *RunnerUsecase {
	return &RunnerUsecase{d: d, now: time.Now, denials: make(map[string]int)}
}

// Run 一轮：回收过期租约与排队超时 → 按空余槽位领取 → 并行跑完（本轮阻塞到全部结束）。返回处理条数。
func (uc *RunnerUsecase) Run(ctx context.Context) (int, error) {
	if !uc.d.Config.Enabled {
		return 0, nil
	}
	now := uc.now()
	// 租约到期与否由数据库时钟判定（locked_until 也是数据库 now() 算出来的），不传实例本地时间。
	if n, err := uc.d.Tasks.ReleaseStale(ctx, housekeepingBatch); err != nil {
		return 0, err
	} else if n > 0 {
		uc.d.Logger.WarnContext(ctx, "agent: released stale running tasks", "count", n)
	}
	if n, err := uc.d.Tasks.ExpireQueued(ctx, now.Add(-uc.d.Config.QueueTTL), housekeepingBatch); err != nil {
		return 0, err
	} else if n > 0 {
		uc.d.Logger.InfoContext(ctx, "agent: expired queued tasks", "count", n)
	}
	uc.mu.Lock()
	paused := now.Before(uc.pausedUntil)
	slots := uc.d.Config.MaxConcurrentTasks - uc.inflight
	uc.mu.Unlock()
	if paused || slots <= 0 {
		return 0, nil
	}
	tasks, err := uc.d.Tasks.Claim(ctx, slots, uc.d.Config.TaskTimeout+claimLeaseGrace)
	if err != nil {
		return 0, err
	}
	if len(tasks) == 0 {
		return 0, nil
	}
	// 领取后立即返回：任务在各自的 goroutine 里跑完，槽位由 inflight 控制；一条慢任务不再阻塞本实例的领取与回收。
	for _, t := range tasks {
		uc.mu.Lock()
		uc.inflight++
		uc.mu.Unlock()
		uc.tasks.Add(1)
		go func(t *Task) {
			defer uc.tasks.Done()
			defer func() {
				uc.mu.Lock()
				uc.inflight--
				uc.mu.Unlock()
			}()
			defer func() {
				if r := recover(); r != nil {
					uc.d.Logger.ErrorContext(ctx, "agent: task panicked", "task", t.ID, "panic", r)
					fctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), finalizeTimeout)
					defer cancel()
					// panic 原文只进日志（上面那条）：result 列经接口返回，不带内部细节。
					uc.retryOrFail(fctx, t, "运行器内部异常")
				}
			}()
			uc.runTask(ctx, t)
		}(t)
	}
	return len(tasks), nil
}

// Purge 保留期清理：删除结束时间早于保留期的运行及其助手会话（物理删除）、终态任务。
// 运行与它的会话由仓储在同一事务里删除：分两步删的话，会话清理失败时运行已经没了，
// 再没有任何记录指向那些会话，它们会永久残留。
func (uc *RunnerUsecase) Purge(ctx context.Context) (int, error) {
	before := uc.now().Add(-uc.d.Config.Retention)
	runs, err := uc.d.Runs.PurgeBefore(ctx, before, purgeBatch)
	if err != nil {
		return 0, err
	}
	n, err := uc.d.Tasks.Purge(ctx, before, purgeBatch)
	return runs + n, err
}

// runState 一次运行里裁决 / 观察 / 改写回调要用的可变状态。
func (uc *RunnerUsecase) pickProfile(ctx context.Context, t *Task, kind string) (*Profile, string, error) {
	if t.ProfileID != "" {
		p, err := uc.d.Profiles.Get(ctx, t.ProfileID)
		if err != nil {
			if errors.Is(err, ErrProfileNotFound) {
				return nil, "Profile 已删除", nil
			}
			return nil, "", err
		}
		if !p.Spec.Enabled && !t.DryRun {
			return nil, "Profile 已停用", nil
		}
		return p, "", nil
	}
	profiles, err := uc.d.Profiles.ListEnabled(ctx, kind)
	if err != nil {
		return nil, "", err
	}
	for _, p := range profiles {
		if !uc.applies(p, t) {
			continue
		}
		return p, "", nil
	}
	return nil, "没有适用的 Profile", nil
}

// applies 适用范围：等级与业务（人工召唤不受等级范围限制）。
func (uc *RunnerUsecase) applies(p *Profile, t *Task) bool {
	if t.Source == SourceIncident || t.Source == SourcePostmortem {
		found := false
		for _, s := range p.Spec.Severities {
			if s == t.Severity {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	if len(p.Spec.BusinessIDs) > 0 {
		found := false
		for _, b := range p.Spec.BusinessIDs {
			if b == t.BusinessID {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	return true
}

// retryOrFail 可重试的失败：未达尝试上限按退避放回队列（运行保留，重新领取时续跑），否则置 failed（运行一并收口）。
func (uc *RunnerUsecase) retryOrFail(ctx context.Context, t *Task, reason string) {
	reason = clip(reason, 255)
	if int(t.Attempts) < uc.d.Config.MaxAttempts() {
		ok, err := uc.d.Tasks.Requeue(ctx, t.ID, t.LockToken, uc.d.Config.Backoff(int(t.Attempts)), reason)
		if err != nil {
			uc.d.Logger.ErrorContext(ctx, "agent: requeue task", "task", t.ID, "error", err)
		} else if !ok {
			uc.d.Logger.WarnContext(ctx, "agent: task no longer owned at requeue", "task", t.ID)
		}
		return
	}
	if t.RunID != "" {
		uc.closeRun(ctx, t.RunID, TaskFailed)
	}
	ok, err := uc.d.Tasks.Finish(ctx, t.ID, t.LockToken, TaskFailed, reason)
	if err != nil {
		uc.d.Logger.ErrorContext(ctx, "agent: finish task", "task", t.ID, "error", err)
		return
	}
	if ok {
		uc.metrics().TaskFinished(ctx, TaskFailed)
	}
}

// loopback 运行器自己的回环调用（不经模型）：按工具名找目录项，以机器令牌调用。
func (uc *RunnerUsecase) loopback(ctx context.Context, tool string, input any, bearer string) (*bizassistant.InvokeResult, error) {
	spec := uc.d.Tools.Find(tool)
	if spec == nil {
		return nil, fmt.Errorf("agent: tool %s not in catalog", tool)
	}
	raw, err := json.Marshal(input)
	if err != nil {
		return nil, err
	}
	return uc.d.Invoker.Invoke(ctx, *spec, raw, "Bearer "+bearer)
}

// metrics nil 安全的指标面。
func (uc *RunnerUsecase) metrics() Metrics {
	if uc.d.Metrics == nil {
		return noopMetrics{}
	}
	return uc.d.Metrics
}

// noteLLM 记录模型侧成功 / 不可用：连续 llmPauseAfter 次不可用 → 暂停领取 llmPause。
func (uc *RunnerUsecase) noteLLM(ok bool) {
	uc.mu.Lock()
	defer uc.mu.Unlock()
	if ok {
		uc.llmFailures = 0
		return
	}
	uc.llmFailures++
	if uc.llmFailures < llmPauseAfter {
		return
	}
	until := uc.now().Add(llmPause)
	uc.pausedUntil = until
	uc.llmFailures = 0
	uc.mu.Unlock()
	// 通知落库走事务，不能持锁。
	uc.d.Logger.Warn("agent: model unavailable repeatedly, runner paused", "until", until)
	nctx, cancel := context.WithTimeout(context.Background(), finalizeTimeout)
	defer cancel()
	uc.notify(nctx, "agent.paused", "运维 Agent 运行器已暂停",
		fmt.Sprintf("模型连续 %d 次不可用，运行器暂停 %s，任务留在队列。", llmPauseAfter, llmPause), "paused:"+until.Format(time.RFC3339))
	uc.mu.Lock()
}

// countDenial 连续遇到授权拒绝的任务计数：达到阈值打开 Profile 熔断并通知管理员；一次正常运行即清零。
func (uc *RunnerUsecase) countDenial(ctx context.Context, p *Profile, denied bool) {
	uc.mu.Lock()
	if !denied {
		delete(uc.denials, p.ID)
		uc.mu.Unlock()
		return
	}
	uc.denials[p.ID]++
	n := uc.denials[p.ID]
	uc.mu.Unlock()
	if n < denialBreakerAfter {
		return
	}
	reason := fmt.Sprintf("连续 %d 条任务遇到权限拒绝，机器账号权限可能已被收回", n)
	if err := uc.d.Profiles.SetBreaker(ctx, p.ID, true, reason); err != nil {
		uc.d.Logger.ErrorContext(ctx, "agent: set breaker", "profile", p.ID, "error", err)
	}
	uc.notify(ctx, "agent.breaker", "运维 Agent Profile 已熔断", "Profile「"+p.Spec.Name+"」："+reason+"。请检查机器账号的角色授权后在 Profile 里恢复。", "breaker:"+p.ID)
}

// checkBreaker Profile 级熔断：近 24 小时自动执行的建议验证失败率超限 → 停用自动通过能力。
func (uc *RunnerUsecase) checkBreaker(ctx context.Context, p *Profile) {
	if p.BreakerOpen || !p.Spec.Auto.Enabled {
		return
	}
	total, failed, err := uc.d.Runs.RecentAutoOutcome(ctx, p.ID, breakerWindow)
	if err != nil || total < breakerMinSamples || failed*100 <= total*breakerFailurePct {
		return
	}
	reason := fmt.Sprintf("24 小时内自动执行的建议验证失败 %d/%d", failed, total)
	if err := uc.d.Profiles.SetBreaker(ctx, p.ID, true, reason); err != nil {
		uc.d.Logger.ErrorContext(ctx, "agent: set breaker", "profile", p.ID, "error", err)
		return
	}
	uc.notify(ctx, "agent.breaker", "运维 Agent Profile 已熔断", "Profile「"+p.Spec.Name+"」："+reason+"，自动通过能力已停用，需人工恢复。", "breaker:"+p.ID)
}

// notify 平台自监控通知（失败只记日志）。
func (uc *RunnerUsecase) notify(ctx context.Context, kind, title, text, dedup string) {
	if uc.d.Notifier == nil {
		return
	}
	if err := uc.d.Notifier.Notify(ctx, kind, title, text, dedup); err != nil {
		uc.d.Logger.WarnContext(ctx, "agent: notify", "kind", kind, "error", err)
	}
}

// dayKey / hourKey 预算周期键（服务端本地时区）。
func dayKey(t time.Time) string  { return "d:" + t.Format("2006-01-02") }
func hourKey(t time.Time) string { return "h:" + t.Format("2006-01-02T15") }
