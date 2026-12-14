package biz

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/lanyulei/reborn/backend/kit/deps"
	"github.com/lanyulei/reborn/backend/kit/workq"
)

// 例行拉取与任务处理的参数。
const (
	// syncInterval 两次例行拉取的间隔；syncLookback 每次重拉最近几天（云厂商的日账单出来后一两天内还会修订）。
	syncInterval = 6 * time.Hour
	syncLookback = 3
	// closeDay 每月这一天之后对上个月整月重拉一次（月结账单一般在次月 3 日前后出齐）。
	closeDay = 5
	// scheduleBatch 一轮至多调度的账号数。
	scheduleBatch = 50
	// gapWindow 自动补缺往前看的天数（更早的缺口要手动重拉）；gapBatch 一个账号一轮至多补登记的天数；
	// gapRetry 某一天补拉失败后隔多久再试。
	gapWindow = 62
	gapBatch  = 31
	gapRetry  = 24 * time.Hour

	// taskBatch 一轮领取的任务数（同批并发处理）；taskLease 租约；fetchTimeout 拉取一个计费日的上界（留出入库的时间）。
	taskBatch    = 4
	taskLease    = 15 * time.Minute
	fetchTimeout = 10 * time.Minute
	// taskMaxAttempts 一个任务至多尝试的次数；退避从 1 分钟起、至多 30 分钟。
	taskMaxAttempts = 6
	taskBackoffBase = time.Minute
	taskBackoffMax  = 30 * time.Minute

	// taskKeep 结束的任务保留多久；taskPurgeBatch 一次清理的条数。
	taskKeep       = 30 * 24 * time.Hour
	taskPurgeBatch = 5000

	// checkBatch 一轮核对的月份数；checkTimeout 一次取云厂商整月金额的上界。
	checkBatch   = 20
	checkTimeout = 2 * time.Minute
)

// 对账容差：云厂商对每条计费项各自舍入到分，逐条相加与整月合计会差出几分钱。差额不超过 1 个币种单位、
// 或不超过整月金额的万分之一，视为一致。
const (
	checkToleranceAbs Amount = amountScale
	checkToleranceDiv        = 10_000
)

// SyncDeps 账单拉取用例的依赖。
type SyncDeps struct {
	Accounts AccountRepo
	Sync     SyncRepo
	Bills    BillRepo
	Box      SecretBox
	Sources  []BillSource
	Ingest   *Ingestor
	Log      *slog.Logger
}

// SyncUsecase 账单拉取的后台处理：调度、按天拉取入库、月度对账、任务清理。各方法都是多实例并发安全的
// （行锁 + SKIP LOCKED、租约围栏、整天替换幂等）。
type SyncUsecase struct {
	d       SyncDeps
	sources map[string]BillSource
}

// NewSyncUsecase new a SyncUsecase.
func NewSyncUsecase(d SyncDeps) (*SyncUsecase, error) {
	if err := deps.Require("cost sync usecase", map[string]any{
		"Accounts": d.Accounts, "Sync": d.Sync, "Bills": d.Bills, "Box": d.Box, "Ingest": d.Ingest, "Log": d.Log,
	}); err != nil {
		return nil, err
	}
	return &SyncUsecase{d: d, sources: sourceMap(d.Sources)}, nil
}

// Schedule 给到期的账号登记例行拉取任务；返回处理的账号数。
func (uc *SyncUsecase) Schedule(ctx context.Context) (int, error) {
	return uc.d.Sync.ScheduleDue(ctx, SchedulePolicy{
		Timezone: BillingTimezone, Lookback: syncLookback, CloseDay: closeDay, Interval: syncInterval, Batch: scheduleBatch,
		GapWindow: gapWindow, GapBatch: gapBatch, GapRetry: gapRetry,
	})
}

// Run 领取并处理一批到期的拉取任务，返回处理的条数。领取、失败分类、退避重试、放弃、停机放回由
// kit/workq.Runner 统一处理，这里只给出落账方式与「处理一条」。
func (uc *SyncUsecase) Run(ctx context.Context) (int, error) {
	runner, err := workq.New[*Task](taskQueue{repo: uc.d.Sync}, uc.runTask, workq.Policy[*Task]{
		Name: "cost-sync", Batch: taskBatch, Lease: taskLease, Concurrency: taskBatch,
		Attempts:          func(t *Task) int32 { return t.Attempts },
		MaxAttempts:       func(*Task) int32 { return taskMaxAttempts },
		Permanent:         permanentSyncError,
		Backoff:           func(attempts int32) time.Duration { return workq.Backoff(attempts, taskBackoffBase, taskBackoffMax) },
		OverClaimedReason: fmt.Sprintf("gave up after %d attempts that never finished", taskMaxAttempts),
		Logger:            uc.d.Log,
		Attrs: func(t *Task) []any {
			return []any{"account_id", t.AccountID, "billing_day", FormatDay(t.BillingDay)}
		},
	})
	if err != nil {
		return 0, err
	}
	return runner.Run(ctx)
}

// permanentSyncError 不可能靠重试成功的失败：云厂商拒绝（凭据 / 权限）、账单内容不合法（币种不符）、账号已删除
// 或不再按接口拉取、主密钥没配置、月份在任务登记之后被锁定。这些任务直接记为失败——下一次例行调度会重新登记同一天
// （已锁定月份的日子不再登记）。
func permanentSyncError(err error) bool {
	return errors.Is(err, ErrProviderRejected) || errors.Is(err, ErrInvalidArgument) || errors.Is(err, ErrNotFound) ||
		errors.Is(err, ErrAccountNotSyncable) || errors.Is(err, ErrSecretUnavailable) || errors.Is(err, ErrPeriodLocked) ||
		workq.IsPermanent(err)
}

// runTask 拉取一个账号一个计费日的账单并整天替换入库。
func (uc *SyncUsecase) runTask(ctx context.Context, t *Task) (workq.Finisher, error) {
	a, err := uc.d.Accounts.Get(ctx, t.AccountID)
	if err != nil {
		return nil, err
	}
	src, ok := uc.sources[a.Provider]
	if !ok || !a.Enabled {
		return nil, ErrAccountNotSyncable
	}
	cred, err := credentialOf(ctx, uc.d.Accounts, uc.d.Box, a)
	if err != nil {
		return nil, err
	}
	builder := NewBillBuilder(a.Currency)
	fetchCtx, cancel := context.WithTimeout(ctx, fetchTimeout)
	err = src.FetchDay(fetchCtx, cred, t.BillingDay, func(lines []RawLine) error {
		for i := range lines {
			// 计费日以任务为准：适配器按这一天查询，返回的每一条都属于这一天。
			lines[i].Day = t.BillingDay
			if err := builder.Add(lines[i]); err != nil {
				return err
			}
		}
		return nil
	})
	cancel()
	if err != nil {
		return nil, err
	}
	bill := builder.Day(t.BillingDay)
	if err := uc.d.Ingest.Store(ctx, a, []*DayBill{bill}); err != nil {
		return nil, err
	}
	t.LineCount, t.BilledCost = int32(min(len(bill.Lines), 1<<31-1)), bill.Billed
	return func(ctx context.Context) error { return uc.d.Sync.Finish(ctx, t, TaskDone, "") }, nil
}

// taskQueue 把任务仓储接成 workq.Store。成功的落账由 runTask 返回的函数完成（带行数与金额）。
type taskQueue struct{ repo SyncRepo }

func (q taskQueue) Claim(ctx context.Context, limit int, lease time.Duration) ([]*Task, error) {
	return q.repo.Claim(ctx, limit, lease)
}

func (q taskQueue) Done(ctx context.Context, t *Task) error {
	return q.repo.Finish(ctx, t, TaskDone, "")
}

func (q taskQueue) Drop(ctx context.Context, t *Task, reason string) error {
	return q.repo.Finish(ctx, t, TaskFailed, workq.Truncate(reason, 500))
}

func (q taskQueue) Retry(ctx context.Context, t *Task, backoff time.Duration, message string) error {
	return q.repo.Retry(ctx, t, backoff, workq.Truncate(message, 500))
}

// CheckMonths 核对一批已结月份：云厂商的整月应付金额 vs 本平台明细合计。返回核对的月份数。
// 多实例同时核对同一个月得到同一个结果（upsert），不需要互斥。
func (uc *SyncUsecase) CheckMonths(ctx context.Context) (int, error) {
	months, err := uc.d.Bills.MonthsToCheck(ctx, BillingTimezone, closeDay, checkBatch)
	if err != nil {
		return 0, err
	}
	for _, m := range months {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		check, err := uc.checkMonth(ctx, m)
		if err != nil {
			return 0, err
		}
		if err := uc.d.Bills.SaveMonthCheck(ctx, check); err != nil {
			return 0, err
		}
		if check.Status == CheckMismatch {
			uc.d.Log.WarnContext(ctx, "cost month check mismatch", "account_id", m.AccountID, "month", FormatMonth(m.Month), "detail", check.Message)
		}
	}
	return len(months), nil
}

// checkMonth 核对一个月。取不到云厂商金额（接口失败、账号已不可拉取）记为「无法核对」并写明原因，不算错误。
func (uc *SyncUsecase) checkMonth(ctx context.Context, m MonthRef) (*MonthCheck, error) {
	check := &MonthCheck{AccountID: m.AccountID, Month: m.Month, Status: CheckUncertain}
	lineTotal, err := uc.d.Bills.LineTotal(ctx, m.AccountID, m.Month, m.Month.AddDate(0, 1, -1))
	if err != nil {
		return nil, err
	}
	check.LineTotal = lineTotal
	a, err := uc.d.Accounts.Get(ctx, m.AccountID)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			check.Message = "the billing account no longer exists"
			return check, nil
		}
		return nil, err
	}
	src, ok := uc.sources[a.Provider]
	if !ok {
		check.Message = "this account is not pulled through the provider API"
		return check, nil
	}
	cred, err := credentialOf(ctx, uc.d.Accounts, uc.d.Box, a)
	if err != nil {
		check.Message = workq.Truncate(messageOf(err), 250)
		return check, nil
	}
	callCtx, cancel := context.WithTimeout(ctx, checkTimeout)
	total, err := src.MonthTotal(callCtx, cred, m.Month)
	cancel()
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		check.Message = workq.Truncate(messageOf(err), 250)
		return check, nil
	}
	check.ProviderTotal = &total
	check.Status, check.Message = compareTotals(total, lineTotal)
	return check, nil
}

// compareTotals 按容差比较云厂商的整月金额与明细合计。
func compareTotals(provider, lines Amount) (int32, string) {
	diff := provider - lines
	if diff < 0 {
		diff = -diff
	}
	base := provider
	if base < 0 {
		base = -base
	}
	if diff <= checkToleranceAbs || diff <= base/checkToleranceDiv {
		return CheckMatched, ""
	}
	return CheckMismatch, fmt.Sprintf("provider total %s, line total %s, difference %s", provider, lines, provider-lines)
}

// Purge 清理结束已久的任务记录，返回删除的条数。
func (uc *SyncUsecase) Purge(ctx context.Context) (int, error) {
	return uc.d.Sync.Purge(ctx, taskKeep, taskPurgeBatch)
}
