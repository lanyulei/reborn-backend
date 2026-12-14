package biz

import (
	"context"
	"log/slog"
	"strings"
	"time"

	"github.com/lanyulei/reborn/backend/kit/deps"
	"github.com/lanyulei/reborn/backend/kit/txrun"
)

const (
	// periodMonths 账期列表往前看的月数。
	periodMonths = 24
	// GapGraceDays 缺口只算这么多天以前的计费日：昨天的账单云厂商往往第二天才出齐，不算缺。
	GapGraceDays = 2
)

// PeriodTotal 一个月里一个币种的金额。
type PeriodTotal struct {
	Currency    string
	Billed      Amount
	Unallocated Amount
}

// Period 一个账期（月份）及锁定前该看的几项。
type Period struct {
	Month    time.Time
	Locked   bool
	LockTime *time.Time
	Note     string
	// MissingDays 这个月里还没有成功入库的计费日数（各启用的、按接口拉取的账号相加）。
	MissingDays int32
	// MismatchAccounts 月度对账不一致的账号数；PendingTasks 还在排队的拉取任务数。
	MismatchAccounts int32
	PendingTasks     int32
	Totals           []PeriodTotal
}

// PeriodRepo 账期锁定与缺口统计。
//
// 锁定与入库、汇总重建、规则写入之间靠 cost_alloc_state 那一行的行锁互斥：入库与重建持共享锁并核对月份有没有
// 锁定，锁定 / 解锁持排他锁——所以「锁定提交之后」不会再有任何事务改到这个月的明细或汇总。
type PeriodRepo interface {
	// LockedMonths [from, to] 涉及的月份里已锁定的那些（升序）。
	LockedMonths(ctx context.Context, from, to time.Time) ([]time.Time, error)
	// MissingDays [from, to] 内各启用的、按接口拉取的账号还没有成功入库的计费日数之和；只算账号起始日之后、
	// graceDays 天以前（按 tz 时区的今天算）的日子。
	MissingDays(ctx context.Context, tz string, graceDays int, from, to time.Time) (int64, error)
	// List 当前月之前至多 months 个月（最近的在前；最早到有账单或有账号起始日的那个月），以及已锁定的月份总数。
	List(ctx context.Context, tz string, graceDays, months int) ([]*Period, int32, error)
	// Lock 锁定 month 并快照当月有费用的资源的归属，返回快照的资源数。规则集还没应用完、有账号的汇总待重建、
	// 或这个月还有待处理的拉取任务返回 ErrPeriodBusy 的具体说明；已锁定返回 ErrPeriodLocked。
	Lock(ctx context.Context, month time.Time, note, userID string) (int64, error)
	// Unlock 解锁 month：删锁与快照，并把这个月有账单的账号标记为「汇总待重建」（后台按当前归属重建）。
	// 没有锁定返回 ErrNotFound。
	Unlock(ctx context.Context, month time.Time) error
}

// PeriodDeps 账期用例的依赖。
type PeriodDeps struct {
	Periods PeriodRepo
	Alloc   AllocRepo
	Reports ReportRepo
	Txs     txrun.Manager
	Log     *slog.Logger
}

// PeriodUsecase 账期锁定。
type PeriodUsecase struct{ d PeriodDeps }

// NewPeriodUsecase new a PeriodUsecase.
func NewPeriodUsecase(d PeriodDeps) (*PeriodUsecase, error) {
	if err := deps.Require("cost period usecase", map[string]any{
		"Periods": d.Periods, "Alloc": d.Alloc, "Reports": d.Reports, "Txs": d.Txs, "Log": d.Log,
	}); err != nil {
		return nil, err
	}
	return &PeriodUsecase{d: d}, nil
}

// PeriodList 账期列表。
type PeriodList struct {
	Items []*Period
	// Applying 分摊规则有改动、后台还在重算（此时不能锁定）。
	Applying    bool
	LockedCount int32
}

// List 最近的账期与锁定状态。
func (uc *PeriodUsecase) List(ctx context.Context) (*PeriodList, error) {
	items, locked, err := uc.d.Periods.List(ctx, BillingTimezone, GapGraceDays, periodMonths)
	if err != nil {
		return nil, err
	}
	state, err := uc.d.Alloc.State(ctx)
	if err != nil {
		return nil, err
	}
	dirty, err := uc.d.Alloc.DirtyAccounts(ctx)
	if err != nil {
		return nil, err
	}
	return &PeriodList{Items: items, Applying: state.Version != state.AppliedVersion || len(dirty) > 0, LockedCount: locked}, nil
}

// Lock 锁定一个已经结束的月份，返回归属被定格的资源数。
func (uc *PeriodUsecase) Lock(ctx context.Context, userID string, month time.Time, note string) (int64, error) {
	month = MonthStart(month)
	today, err := uc.d.Reports.Today(ctx, BillingTimezone)
	if err != nil {
		return 0, err
	}
	if !month.Before(MonthStart(today)) {
		return 0, Detail(ErrInvalidArgument, "only a month that has ended can be locked")
	}
	note = truncate(strings.TrimSpace(note), 255)
	n, err := uc.d.Periods.Lock(ctx, month, note, userID)
	if err != nil {
		return 0, err
	}
	auditModule.RecordDetached(ctx, uc.d.Txs, auditEntry(auditObjectPeriod, FormatMonth(month), FormatMonth(month), auditLock,
		map[string]any{"month": FormatMonth(month), "note": note, "resources": n}))
	uc.d.Log.InfoContext(ctx, "cost period locked", "month", FormatMonth(month), "resources", n)
	return n, nil
}

// Unlock 解锁一个月份。
func (uc *PeriodUsecase) Unlock(ctx context.Context, month time.Time) error {
	month = MonthStart(month)
	if err := uc.d.Periods.Unlock(ctx, month); err != nil {
		return err
	}
	auditModule.RecordDetached(ctx, uc.d.Txs, auditEntry(auditObjectPeriod, FormatMonth(month), FormatMonth(month), auditUnlock,
		map[string]any{"month": FormatMonth(month)}))
	uc.d.Log.InfoContext(ctx, "cost period unlocked", "month", FormatMonth(month))
	return nil
}

// lockedError 把已锁定的月份整理成 ErrPeriodLocked 的具体说明；没有返回 nil。
func lockedError(months []time.Time) error {
	if len(months) == 0 {
		return nil
	}
	names := make([]string, 0, len(months))
	for _, m := range months {
		names = append(names, FormatMonth(m))
	}
	return Detail(ErrPeriodLocked, "the billing period %s is locked", strings.Join(names, ", "))
}

// ensureUnlocked [from, to] 涉及的月份有锁定的就返回 ErrPeriodLocked（指出是哪几个月）。
func ensureUnlocked(ctx context.Context, periods PeriodRepo, from, to time.Time) error {
	months, err := periods.LockedMonths(ctx, from, to)
	if err != nil {
		return err
	}
	return lockedError(months)
}

// LockedError 供仓储在事务里发现月份已锁定时构造同一口径的错误。
func LockedError(months []time.Time) error { return lockedError(months) }
