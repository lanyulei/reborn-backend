package biz

import (
	"context"
	"time"

	"github.com/lanyulei/reborn/backend/kit/txrun"
)

// ---------------------------------------------------------------------------
// 跨域端口（组合根 internal/biz 绑定，见 cost_adapters.go）
// ---------------------------------------------------------------------------

// Permissions 接口权限判定：「查看全部成本」。
type Permissions interface {
	CanViewAll(ctx context.Context, userID string) (bool, error)
}

// Depts 部门目录（system 域）。
type Depts interface {
	// VisibleTo 用户所在或负责的部门，连同它们的全部下级部门（去重）。
	VisibleTo(ctx context.Context, userID string) ([]string, error)
	// Expand 这些部门连同全部下级部门（去重；不存在的 ID 原样保留——它们匹配不到任何成本）。
	Expand(ctx context.Context, ids []string) ([]string, error)
	// Names 部门 ID → 名称；不存在或已删除的不在结果里。
	Names(ctx context.Context, ids []string) (map[string]string, error)
}

// CILookup 按云厂商侧的资源标识查 CMDB 资源（cmdb 域）。同一标识对上多个资源时任取其一。
type CILookup interface {
	ByExternalIDs(ctx context.Context, ids []string) (map[string]CIRef, error)
}

// SecretBox 账单账号密钥的加解密（kit/secretbox）。主密钥未配置时两个方法都返回 ErrSecretUnavailable。
type SecretBox interface {
	Seal(plain string) ([]byte, error)
	Open(sealed []byte) (string, error)
}

// Credential 调云厂商账单接口用的凭据（只在内存里，不进日志）。
type Credential struct {
	AccessKeyID string
	Secret      string
}

// BillSource 一家云厂商的账单来源（data/cost 实现）。错误口径：凭据 / 权限 / 参数被厂商拒绝返回 ErrProviderRejected
// 的具体说明（不重试）；超时、限流、5xx 返回 ErrProviderUnavailable 的具体说明（退避重试）。
type BillSource interface {
	// Provider 云厂商标识（Provider* 常量）。
	Provider() string
	// FetchDay 逐页拉取一个计费日的全部计费项，每页归一后交给 emit；emit 返回错误即中止。
	FetchDay(ctx context.Context, cred Credential, day time.Time, emit func([]RawLine) error) error
	// MonthTotal 云厂商给出的整月应付金额（与 FetchDay 的 Billed 同口径），用于月度对账。
	MonthTotal(ctx context.Context, cred Credential, month time.Time) (Amount, error)
}

// ---------------------------------------------------------------------------
// 仓储
// ---------------------------------------------------------------------------

// Option 一个筛选项。
type Option struct {
	Key  string
	Name string
}

// AccountRepo 账单账号。
type AccountRepo interface {
	List(ctx context.Context, filter AccountFilter, page, pageSize int64) ([]*Account, int64, error)
	Get(ctx context.Context, id string) (*Account, error)
	// Secret 密钥密文；没有密钥返回 nil。
	Secret(ctx context.Context, id string) ([]byte, error)
	// Create 写入账号；按接口拉取的账号同事务登记从 SyncFrom 到「昨天」（tz 时区）的回填任务。
	Create(ctx context.Context, a *Account, secret []byte, userID, tz string) error
	// Update 乐观锁更新名称 / AccessKey ID / 启停 / 备注；secret 非 nil 时一并替换密钥。
	Update(ctx context.Context, a *Account, secret *[]byte, userID string) error
	// Delete 删除账号及其全部账单数据；仍被预算引用返回 ErrAccountInUse，在已锁定的月份有账单返回 ErrPeriodLocked。
	Delete(ctx context.Context, id, userID string) error
	Names(ctx context.Context, ids []string) (map[string]string, error)
	Options(ctx context.Context) ([]Option, error)
	// FailedCount 最近一次拉取失败的启用账号数。
	FailedCount(ctx context.Context) (int32, error)
}

// SchedulePolicy 例行拉取的调度参数。
type SchedulePolicy struct {
	// Timezone 计费日的时区（「昨天」按它算）。
	Timezone string
	// Lookback 每次例行拉取重拉最近几天（云厂商会修订刚出的账单）。
	Lookback int
	// CloseDay 每月几号之后对上个月做一次整月重拉（月结账单出来之后）。
	CloseDay int
	// Interval 两次例行拉取的间隔。
	Interval time.Duration
	// Batch 一轮至多调度的账号数。
	Batch int
	// GapWindow 自动补缺往前看的天数；GapBatch 一个账号一轮至多补登记的缺口天数（新的日子优先）；
	// GapRetry 某一天补拉失败之后隔多久再试（凭据失效时不至于每轮都把同一批日子重登记一遍）。
	GapWindow int
	GapBatch  int
	GapRetry  time.Duration
}

// SyncRepo 拉取任务队列（租约队列，语义同 kit/workq.Store）。
type SyncRepo interface {
	// ScheduleDue 给到期的账号登记例行任务（必要时加上月结重拉、补缺）并推后下次调度时间；返回处理的账号数。
	// 行锁 + SKIP LOCKED：多实例各拿不同的账号。已锁定月份的日子不登记。
	ScheduleDue(ctx context.Context, p SchedulePolicy) (int, error)
	// Enqueue 登记 [from, to] 每天一条任务；已有待处理任务的日子、已锁定月份的日子跳过。返回新登记的条数。
	Enqueue(ctx context.Context, accountID string, from, to time.Time, reason int32) (int64, error)
	// Yesterday 「昨天」的计费日（数据库时钟，按 tz 时区）。
	Yesterday(ctx context.Context, tz string) (time.Time, error)
	Claim(ctx context.Context, limit int, lease time.Duration) ([]*Task, error)
	Retry(ctx context.Context, t *Task, backoff time.Duration, message string) error
	// Finish 置为终态并记下结果；围栏未命中（已被别的实例重新领取）返回 workq.ErrFenceLost。同事务刷新账号的
	// 最近拉取状态。
	Finish(ctx context.Context, t *Task, status int32, message string) error
	ListTasks(ctx context.Context, filter TaskFilter, page, pageSize int64) ([]*Task, int64, error)
	// Purge 删除结束超过 keep 的任务，至多 limit 条。
	Purge(ctx context.Context, keep time.Duration, limit int) (int, error)
}

// MonthRef 一个账号的一个月份。
type MonthRef struct {
	AccountID string
	Month     time.Time
}

// BillRepo 账单明细、资源维表与按天汇总。
type BillRepo interface {
	// ReplaceDays 一个事务里把这些计费日整天替换：upsert 资源（含归属，allocVersion 旧的不覆盖新的）→ 删旧明细 →
	// 插新明细 → 重建这些天的汇总 → 刷新账号的最新计费日。同一账号的替换与汇总重建由事务级建议锁串行。
	// 事务里对规则集版本加共享锁并核对：版本已不是 allocVersion 时返回 ErrStaleRules（调用方取新快照重算归属再来），
	// 这保证「版本升到 v 之后才提交的入库」一定是按不低于 v 的规则算的，重算归属走一遍就不会漏。
	// 涉及已锁定的月份返回 ErrPeriodLocked（什么都不写）。入库成功的每一天同事务记进按天入库记录。
	ReplaceDays(ctx context.Context, a *Account, bills []*DayBill, allocVersion int64) error
	// LineTotal [from, to] 内明细的应付金额合计。
	LineTotal(ctx context.Context, accountID string, from, to time.Time) (Amount, error)
	// MonthsToCheck 需要（重新）对账的已结月份（月结重拉的日子 closeDay 已过）：该月没有待处理任务，且还没对过、
	// 对账之后又有任务完成、或上次没核对成且已过一天。只看账号起始日之后的完整月份。
	MonthsToCheck(ctx context.Context, tz string, closeDay, limit int) ([]MonthRef, error)
	SaveMonthCheck(ctx context.Context, c *MonthCheck) error
	ListMonthChecks(ctx context.Context, accountID string, limit int) ([]*MonthCheck, error)
	// EnsureLinePartitions 确保明细表当月与之后 ahead 个月的分区都存在（幂等；多实例并发执行结果一致）。
	EnsureLinePartitions(ctx context.Context, ahead int) error
	// DropLinesBefore 整个删除上界不晚于 cutoff 的月分区，并清掉 DEFAULT 分区里早于 cutoff 的行；返回删掉的分区数。
	DropLinesBefore(ctx context.Context, cutoff time.Time) (int, error)
}

// StoredResource 资源维表里的一行（重算归属用）。
type StoredResource struct {
	ID        string
	AccountID string
	ResourceDim
	// CIID 现在关联的 CMDB 资源（空 = 没有）。
	CIID string
}

// ResourceAlloc 一个资源重算后的归属。
type ResourceAlloc struct {
	ID     string
	CIID   string
	DeptID string
	RuleID string
}

// AllocState 规则集的版本与应用进度。
type AllocState struct {
	Version        int64
	AppliedVersion int64
	AppliedTime    *time.Time
	// Unallocated 当前未分摊的资源数。
	Unallocated int64
}

// AllocRepo 分摊规则与归属重算。规则的增删改都在同一事务里把规则集版本 +1。
type AllocRepo interface {
	ListRules(ctx context.Context) ([]*AllocRule, error)
	GetRule(ctx context.Context, id string) (*AllocRule, error)
	// CreateRule 写入规则；总数已到 limit 返回 ErrInvalidArgument 的具体说明（计数与写入同事务）。
	CreateRule(ctx context.Context, r *AllocRule, userID string, limit int) error
	UpdateRule(ctx context.Context, r *AllocRule, userID string) error
	DeleteRule(ctx context.Context, id, userID string) error
	State(ctx context.Context) (AllocState, error)
	// Snapshot 同一时刻的规则集版本与全部规则（单语句读出，版本与内容一致）。
	Snapshot(ctx context.Context) (int64, []*AllocRule, error)
	// ResourcesAfter 按 ID 升序取 afterID 之后、归属版本低于 version 的资源，至多 limit 条。
	ResourcesAfter(ctx context.Context, version int64, afterID string, limit int) ([]*StoredResource, error)
	// ApplyAllocations 写回一批归属并把它们的归属版本置为 version（已不低于 version 的行不动）；归属部门有变化的
	// 账号同事务标记为「汇总待重建」。返回归属部门有变化的资源数。
	ApplyAllocations(ctx context.Context, version int64, rows []ResourceAlloc) (int, error)
	// DirtyAccounts 汇总待重建的账号（归属序号大于汇总序号）。
	DirtyAccounts(ctx context.Context) ([]string, error)
	// RebuildDaily 按现在的归属整体重建一个账号的汇总（逐月，与 ReplaceDays 用同一把建议锁；已锁定的月份跳过），完成后把汇总序号
	// 推到开始时读到的归属序号——期间归属又变了的账号仍是待重建。
	RebuildDaily(ctx context.Context, accountID string) error
	// MarkApplied 记下 version 已应用到全部资源。
	MarkApplied(ctx context.Context, version int64) error
	// TryLock 抢重算归属的会话级建议锁；拿不到返回 ok = false。unlock 释放。
	TryLock(ctx context.Context) (unlock func(), ok bool, err error)
}

// 报表的维度（与 api/cost/v1 的 group_by 取值一致）。
const (
	DimNone    int32 = 0
	DimAccount int32 = 1
	DimService int32 = 2
	DimRegion  int32 = 3
	DimProject int32 = 4
	DimDept    int32 = 5
	DimCharge  int32 = 6
	DimPricing int32 = 7
)

// 金额口径。
const (
	MetricBilled int32 = 1
	MetricList   int32 = 2
)

// 粒度。
const (
	GranularityDay   int32 = 1
	GranularityMonth int32 = 2
)

// Query 报表查询的条件（已合并数据范围）。
type Query struct {
	Start, End time.Time
	Currency   string
	Metric     int32
	Accounts   []string
	Services   []string
	Regions    []string
	Projects   []string
	// DeptKeys 归属部门键（含 UnallocatedKey）；nil = 不限，非 nil 的空集合 = 什么都看不到。
	DeptKeys []string
	// ChargeUsageOnly 只统计用量类费用（月末预测的日均用）。
	ChargeUsageOnly bool
}

// SeriesRow 走势查询的一行。
type SeriesRow struct {
	Period time.Time
	Key    string
	// Name 维度取值自带的名称（按产品分组时是产品名称）；没有为空。
	Name   string
	Amount Amount
}

// CompareRow 期间对比查询的一行。
type CompareRow struct {
	Key    string
	Name   string
	Amount Amount
	Base   Amount
}

// KeyAmount 构成查询的一行。
type KeyAmount struct {
	Key    string
	Name   string
	Amount Amount
}

// ResourceCost 一个资源在查询范围内的成本。
type ResourceCost struct {
	StoredResource
	AccountName string
	RuleName    string
	Amount      Amount
}

// ReportRepo 报表查询（只读；除资源明细外一律查按天汇总表）。
type ReportRepo interface {
	// Today 今天的计费日（数据库时钟，按 tz 时区）。
	Today(ctx context.Context, tz string) (time.Time, error)
	// Currencies 账单账号用到的币种，账号多的在前。
	Currencies(ctx context.Context) ([]string, error)
	// LastDay [q.Start, q.End] 内有数据的最后一个计费日；没有数据返回零值。
	LastDay(ctx context.Context, q Query) (time.Time, error)
	Sum(ctx context.Context, q Query) (Amount, error)
	// Series 按粒度（与可选维度）分组的金额。
	Series(ctx context.Context, q Query, granularity, dim int32) ([]SeriesRow, error)
	// Breakdown 按维度分组，金额大的前 limit 项，以及全部合计。
	Breakdown(ctx context.Context, q Query, dim int32, limit int) ([]KeyAmount, Amount, error)
	// SumByKeys 这些维度取值在 q 范围内各自的金额。
	SumByKeys(ctx context.Context, q Query, dim int32, keys []string) (map[string]Amount, error)
	// Compare 按维度分组，本期（q 的范围）与对比期（base 的范围；其余条件与 q 相同）各自的金额，变化额的绝对值
	// 最大的前 limit 项。
	Compare(ctx context.Context, q, base Query, dim int32, limit int) ([]CompareRow, error)
	// Resources 按（资源, 归属）汇总明细，金额高的在前。归属在已锁定的月份取锁定时的快照，其余取资源现在的归属。
	Resources(ctx context.Context, q Query, keyword string, page, pageSize int64) ([]*ResourceCost, int64, error)
	// CIMonthly 关联到某个 CMDB 资源的账单资源自 from 起各月的应付金额与币种；linked 报告有没有关联的资源。
	CIMonthly(ctx context.Context, ciID string, from time.Time, deptKeys []string) (rows []SeriesRow, currency string, linked bool, err error)
	// Options 可见范围内近期出现过的产品、地域、项目与部门键。
	Options(ctx context.Context, deptKeys []string) (services []Option, regions, projects, depts []string, err error)
	// UnallocatedTagKeys q 范围内（DeptKeys 已限定为未分摊）有费用的资源上出现的云标签键与各自的资源数，资源数多的在前。
	UnallocatedTagKeys(ctx context.Context, q Query, limit int) ([]TagKeyCount, error)
}

// TagKeyCount 一个云标签键与带它的资源数。
type TagKeyCount struct {
	Key       string
	Resources int64
}

// 预算的范围。
const (
	BudgetAll     int32 = 1
	BudgetAccount int32 = 2
	BudgetDept    int32 = 3
)

// 预算告警的种类。
const (
	AlertActual   int16 = 1
	AlertForecast int16 = 2
)

// MaxBudgets 预算数量上限。
const MaxBudgets = 200

// Budget 月度预算。
type Budget struct {
	ID        string
	Name      string
	ScopeKind int32
	ScopeID   string
	ScopeName string
	// Period 预算周期：BudgetMonthly / BudgetQuarterly / BudgetYearly；额度按周期计。
	Period        int32
	Currency      string
	Amount        Amount
	Thresholds    []int32
	Forecast      bool
	NotifyUserIDs []string
	Enabled       bool
	Description   string
	Version       int64
	UpdateTime    time.Time
	// 以下为列表时填的本期状态：Month 本期的起始月份 1 日，PeriodEnd 本期最后一天。
	Month         time.Time
	PeriodEnd     time.Time
	DataDay       time.Time
	Spent         Amount
	ForecastValue Amount
}

// BudgetRepo 预算与告警门闩。
type BudgetRepo interface {
	List(ctx context.Context) ([]*Budget, error)
	Get(ctx context.Context, id string) (*Budget, error)
	Create(ctx context.Context, b *Budget, userID string, limit int) error
	Update(ctx context.Context, b *Budget, userID string) error
	Delete(ctx context.Context, id, userID string) error
	// MarkAlert 事务里登记一次告警；已登记过返回 false（门闩：同一预算同一个月同一档只发一次）。
	MarkAlert(ctx context.Context, tx txrun.Tx, budgetID string, month time.Time, kind int16, threshold int32, amount Amount) (bool, error)
	// CurrentMonth 当前月份的 1 日（数据库时钟，按 tz 时区）。
	CurrentMonth(ctx context.Context, tz string) (time.Time, error)
}
