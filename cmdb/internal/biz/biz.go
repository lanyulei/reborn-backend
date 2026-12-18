// Package biz 承载 CMDB 数据面的业务核心：采集源 / 任务 / 运行记录领域模型、
// 采集器接口、调度器与执行器用例。本包禁止 import 传输层与任何存储驱动
// （depguard 构建期强制）。
//
// 与 core 的契约：采集源与手动任务由 core 写、本服务读；暂存区、运行记录、任务状态
// 与资源对账结果由本服务写、core 只读。字面量取自 kit/cmdbcontract。
package biz

import (
	"context"
	"time"

	"github.com/lanyulei/reborn/backend/kit/cmdbcontract"

	"github.com/google/wire"
)

// ProviderSet is biz providers.
var ProviderSet = wire.NewSet(NewSchedulerUsecase, NewWorkerUsecase, NewMaintenanceUsecase, NewWebhookUsecase)

// Source 采集源（cmdb_sync_source 的数据面视图；凭据仅在执行任务时解密并驻留调用栈）。
type Source struct {
	ID                 string
	Name               string
	Provider           string
	Config             []byte
	Credential         []byte
	Env                string
	IntervalSeconds    int32
	GracePeriodSeconds int32
	Enabled            bool
}

// fieldMap 采集源配置中的字段映射（采集器输出键 → 模型字段编码）。
func (s *Source) fieldMap() map[string]string {
	return cmdbcontract.FieldMapOf(s.Provider, s.Config)
}

// Task 已领取的同步任务（含属主令牌，所有后续写以其围栏）。
type Task struct {
	ID       string
	SourceID string
	Trigger  string
	Attempts int32
	Token    string
	RunID    string
}

// Counts 三态对账统计。
type Counts struct {
	Discovered  int32
	Created     int32
	Updated     int32
	Unchanged   int32
	Disappeared int32
	Retired     int32
	Failed      int32
}

func (c *Counts) add(o Counts) {
	c.Created += o.Created
	c.Updated += o.Updated
	c.Unchanged += o.Unchanged
	c.Disappeared += o.Disappeared
	c.Retired += o.Retired
	c.Failed += o.Failed
}

// Resource 采集器输出的归一化资源。
type Resource struct {
	ModelCode  string
	ExternalID string
	Name       string
	Attrs      map[string]any
	Relations  []cmdbcontract.StagingRelation
}

// Sink 采集结果接收器（执行器实现：按类型字段过滤属性、分批写暂存）。
type Sink interface {
	Put(ctx context.Context, r *Resource) error
}

// ScopeSink Sink 的可选能力：采集器把一次采集拆成多个范围（如云厂商的多个地域）逐个拉取时，用它报告
// 「这个范围里某类资源一条都没采到」。执行器据此做按范围的空集保护（见 WorkerUsecase.guardEmptyScopes）：
// 该类型整体非空时，单个范围的空结果分不清是「资源真的下线了」还是「凭据失去了这个范围的可见性」。
type ScopeSink interface {
	// EmptyScope 报告类型 modelCode 在属性 attr 取值为 value 的范围里本次为空（attr 是采集器输出的属性键，如 region）。
	EmptyScope(modelCode, attr, value string)
}

// PartialSink Sink 的可选能力：采集器声明本次采集只是增量（只含要更新的资源，不是全量清单），执行器据此
// 不做消失判定。推送型采集源的 merge 快照用。
type PartialSink interface {
	MarkPartial()
}

// MarkPartial 向 sink 声明本次是增量；sink 不支持该能力时什么都不做。
func MarkPartial(sink Sink) {
	if p, ok := sink.(PartialSink); ok {
		p.MarkPartial()
	}
}

// AuthoritativeSink Sink 的可选能力：采集器声明本次全量结果对这些资源类型是权威的，包括结果为空，执行器据此对
// 这些类型即使一条都没有也做消失判定（越过空集保护）。只有推送型采集源里由控制面写入、带权威范围的全量快照用
// （见 cmdbcontract.PushAuthoritativeColumn）；主动采集的提供方不得调用——它们的空结果分不清是「真的没有」还是
// 「凭据失去了可见性」。
type AuthoritativeSink interface {
	MarkAuthoritative(models []string)
}

// MarkAuthoritative 向 sink 声明本次对 models 这些类型是权威的；sink 不支持该能力或 models 为空时什么都不做。
func MarkAuthoritative(sink Sink, models []string) {
	if a, ok := sink.(AuthoritativeSink); ok && len(models) > 0 {
		a.MarkAuthoritative(models)
	}
}

// ReportEmptyScope 向 sink 报告一个空范围；sink 不支持该能力时什么都不做。
func ReportEmptyScope(sink Sink, modelCode, attr, value string) {
	if s, ok := sink.(ScopeSink); ok {
		s.EmptyScope(modelCode, attr, value)
	}
}

// Collector 采集器接口：每个提供方一个实现（data/collector/<provider>），注册即可用。
type Collector interface {
	Provider() string
	// Discover 全量拉取并逐条写入 sink；返回错误即整次运行失败（不进入对账，避免误判消失）。
	Discover(ctx context.Context, src *Source, credential string, sink Sink) error
}

// PluginProvider 插件采集器的入口（data 层以 kit/pluginhost 实现）：采集源的 provider 不是内置提供方时，
// 把它当作 cmdb 分组的插件名交给这里。未启用插件运行时的部署里它是 nil。
type PluginProvider interface {
	// Discover 语义同 Collector.Discover，由名为 src.Provider 的插件完成；没有这个插件返回 ErrProviderUnknown。
	Discover(ctx context.Context, src *Source, credential string, sink Sink) error
	// Models 插件 provider 登记的可写资源类型；未登记返回空切片。
	Models(ctx context.Context, provider string) ([]string, error)
	// Sync 把本实例加载的插件对齐到登记表一次，返回生效的变更数（后台循环周期调用）。
	Sync(ctx context.Context) (int, error)
	// Loaded 本实例当前可调用的插件名（已加载且启用的）。
	Loaded() []string
}

// ModelField 类型字段元数据（对账所需子集）。
type ModelField struct {
	Code  string
	Owner string
}

// MetaRepo 类型元数据只读仓储。
type MetaRepo interface {
	// Fields 返回类型未废弃字段；类型不存在或停用返回空切片。
	Fields(ctx context.Context, modelCode string) ([]ModelField, error)
}

// SchedulerRepo 调度器仓储（选主单实例执行，SQL 自身幂等）。
type SchedulerRepo interface {
	// EnqueueDue 为到期且启用的采集源插入 schedule 任务并推进 next_run_time；已有未完成任务的源跳过。返回入队数。
	EnqueueDue(ctx context.Context, now time.Time) (int, error)
	// MarkStale 把 last_synced_at 早于 now - interval×multiplier 的同步资源置 stale。返回行数。
	MarkStale(ctx context.Context, multiplier int32) (int, error)
	// ListStaleForNotify 列出需要提醒负责人的陈旧资源：已陈旧、未退役、未删除、有负责人，且 last_synced_at 早于
	// now - interval×cycles；采集源的启用 / 删除口径与 MarkStale 相同。至多 limit 条（按 last_synced_at 自旧到新）。
	// 提醒频次由通知去重门闩控制（见 SchedulerUsecase），这里不记状态。
	ListStaleForNotify(ctx context.Context, cycles int32, limit int) ([]StaleCI, error)
	// PurgeStaging 清理无对应 running 运行的遗留暂存行（运行异常中止）。
	PurgeStaging(ctx context.Context, olderThan time.Duration) (int, error)
}

// StaleCI 待提醒的陈旧资源（ListStaleForNotify 的一行）。
type StaleCI struct {
	ID         string
	Name       string
	ModelCode  string
	Env        string
	Owner      string
	SourceID   string
	SourceName string
	// SourceDeleted / SourceEnabled 采集源是否已删除 / 启用（提醒正文据此说明原因）。
	SourceDeleted bool
	SourceEnabled bool
	// SourceLastStatus 采集源最近一次同步状态。
	SourceLastStatus string
	// IntervalSeconds 采集源的同步周期（提醒去重的有效期按它计）。
	IntervalSeconds int32
	LastSyncedAt    time.Time
}

// ClaimScope 本实例能做哪些任务。各实例的采集能力可以不同（插件文件只发布到了一部分实例、有的实例
// 没有启用插件运行时），任务应当留给做得了的实例，而不是谁先抢到谁做、做不了就判失败。
type ClaimScope struct {
	// Providers 本实例做得了的提供方：内置采集器，加上本实例已加载并启用的插件。
	Providers []string
	// Grace 一个任务等了这么久还没有做得了的实例来领，任何实例都可以领（随后按「提供方未知」如实判失败）：
	// 不让任务在没有任何实例有这个插件时无限期挂着。≤0 表示不等（任何任务都领）。
	Grace time.Duration
}

// TaskRepo 任务仓储：领取 / 续约 / 完成，全部为围栏条件更新。
type TaskRepo interface {
	// Claim 领取一个 pending 或租约过期的 running 任务（FOR UPDATE SKIP LOCKED），同事务创建 running 运行记录；
	// 无任务返回 (nil, nil)。超过最大尝试次数的任务被直接置 failed（不返回）。
	// 只领 scope 范围内的任务（见 ClaimScope）。
	Claim(ctx context.Context, token string, lease time.Duration, scope ClaimScope) (*Task, error)
	// Renew 续约；属主不符或任务已非 running 返回 ErrLeaseLost。
	Renew(ctx context.Context, task *Task, lease time.Duration) error
	// Finish 以属主围栏写任务终态、运行统计与采集源 last_*；属主不符返回 ErrLeaseLost。
	Finish(ctx context.Context, task *Task, status string, counts Counts, runErr string, samples []cmdbcontract.RunError) error
	// Defer 以属主围栏把任务放回队列并推后 delay 再可领取（采集熔断打开期间用）：任务回到 pending、不计这次尝试、
	// 本次运行记录删除、采集源 last_* 恢复为上一次运行的结果；属主不符返回 ErrLeaseLost。
	Defer(ctx context.Context, task *Task, delay time.Duration) error
}

// SourceRepo 采集源只读仓储。
type SourceRepo interface {
	Get(ctx context.Context, id string) (*Source, error)
}

// StagingRepo 暂存区仓储。
type StagingRepo interface {
	// Append 批量写入（同运行内重复 external_id 以后者为准）。
	Append(ctx context.Context, runID string, rows []*Resource) error
	// Models 返回本次运行涉及的类型编码（按首次出现顺序）。
	Models(ctx context.Context, runID string) ([]string, error)
	// Count 返回本次运行暂存总行数。
	Count(ctx context.Context, runID string) (int32, error)
	// RefreshStats 刷新暂存表的规划器统计信息。暂存行刚批量写入、通常尚无统计——规划器会把
	// 本次运行的行数估成 1，对账的集合语句被排成逐行嵌套循环，大批量下是平方复杂度。
	// 尽力而为：失败只影响性能，不影响结果。
	RefreshStats(ctx context.Context) error
	// Clear 清理本次运行的暂存行。
	Clear(ctx context.Context, runID string) error
}

// ReconcileRepo 对账仓储：集合 SQL，一类型一事务。
type ReconcileRepo interface {
	// ReconcileModel 对单一类型执行 touch / update / insert / disappear / retire，并写历史；
	// manualKeys 为人工归属字段（同步不得覆盖）；syncKeys 为同步归属字段（来源侧不再给出的键从资源上
	// 删除）；唯一约束由 data 层按唯一规则在库内判定。
	ReconcileModel(ctx context.Context, p ReconcileParams) (Counts, []cmdbcontract.RunError, error)
	// HasActive 报告该来源在该类型下是否仍有未退役、未删除的资源（按类型空集保护的告警依据）。
	HasActive(ctx context.Context, modelCode, source string) (bool, error)
	// HasActiveScoped 同 HasActive，但只看属性 attr 取值为 value 的资源（按范围空集保护的判定依据）。
	HasActiveScoped(ctx context.Context, modelCode, source, attr, value string) (bool, error)
	// ReconcileRelations 按暂存声明同步关系：同源同类型多余关系删除、缺失关系插入（一事务）。
	ReconcileRelations(ctx context.Context, runID, source string) error
}

// RetiredLister 对账仓储的可选能力：列出某次运行里被自动退役（含级联）的资源，供逐资源提醒负责人。
// 生产仓储实现；内存桩可以不实现（这时不发逐资源事件，只有按运行汇总的 cmdb.sync.disappeared）。
type RetiredLister interface {
	// RetiredInRun 本次运行退役的、负责人是平台用户的资源，至多 limit 条。Cascaded 表示资源不属于本采集源
	// （随上游级联退役）；同源的级联退役资源分不出来，按消失退役报告。
	RetiredInRun(ctx context.Context, runID, source string, limit int) ([]RetiredCI, error)
}

// ReconcileParams 单类型对账参数。
type ReconcileParams struct {
	RunID string
	// TaskID / Token 发起本次对账的任务与领取令牌（围栏）：非空时对账事务开头确认任务仍由该令牌持有、租约未过期，
	// 否则返回 ErrLeaseLost。进程长时间停顿（宿主机暂停）后任务已被别的实例重领、本轮暂存行已被清掉，
	// 这时再做消失判定会把整类资源标为消失。
	TaskID     string
	Token      string
	ModelCode  string
	Source     string
	Env        string
	Grace      time.Duration
	ManualKeys []string
	// SyncKeys 同步归属（owner=sync）字段：以本轮暂存行的键为准，暂存行里没有的从资源属性中删除。
	// both / manual 归属的字段不在其中，同步只写不删。
	SyncKeys []string
	// SkipDisappear 为真时不做消失/退役判定（本次采集整体或该类型为空集、类型停用时的保护）。
	SkipDisappear bool
	// KeepScopeAttr / KeepScopeValues 按范围的空集保护：属性 KeepScopeAttr 取值在 KeepScopeValues 里的资源
	// 本次不做消失 / 退役判定，其余照常（如多地域采集里一条都没采到、而库里还有资源的那些地域）。
	// KeepScopeValues 为空表示没有受保护的范围。
	KeepScopeAttr   string
	KeepScopeValues []string
}

// CredentialOpener 凭据解密器（data 层以 kit/secretbox 实现；只读）。
type CredentialOpener interface {
	Open(ciphertext []byte) (string, error)
}

// Pinger 数据库连通性探测（健康检查）。
type Pinger interface {
	Ping() error
}
