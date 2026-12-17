package biz

import (
	"context"
	"encoding/base64"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/lanyulei/reborn/backend/kit/cmdbcontract"
	"github.com/lanyulei/reborn/backend/kit/idgen"
)

const (
	CIStatusPlanning    = cmdbcontract.CIStatusPlanning
	CIStatusActive      = cmdbcontract.CIStatusActive
	CIStatusMaintenance = cmdbcontract.CIStatusMaintenance
	CIStatusRetired     = cmdbcontract.CIStatusRetired
)

// 历史动作。
const (
	ActionCreate     = cmdbcontract.ActionCreate
	ActionUpdate     = cmdbcontract.ActionUpdate
	ActionTransition = cmdbcontract.ActionTransition
	ActionDelete     = cmdbcontract.ActionDelete
	ActionLink       = cmdbcontract.ActionLink
	ActionUnlink     = cmdbcontract.ActionUnlink
	ActionRestore    = cmdbcontract.ActionRestore
	ActionPurge      = cmdbcontract.ActionPurge
)

// transitions 状态机：允许的 from → to。
var transitions = map[string][]string{
	CIStatusPlanning:    {CIStatusActive, CIStatusRetired},
	CIStatusActive:      {CIStatusMaintenance, CIStatusRetired},
	CIStatusMaintenance: {CIStatusActive, CIStatusRetired},
	CIStatusRetired:     {},
}

// CanTransition 报告状态流转是否被状态机允许。
func CanTransition(from, to string) bool {
	return slices.Contains(transitions[from], to)
}

// CI 资源实例领域模型。
type CI struct {
	ID           string
	ModelCode    string
	ModelName    string
	Name         string
	Status       string
	Env          string
	Owner        string
	Tags         []string
	Source       string
	ExternalID   string
	Attrs        map[string]any
	LastSyncedAt *time.Time
	// SourceName / SourceDeleted 同步来源的采集源名称与是否已删除（manual 为空）。
	SourceName    string
	SourceDeleted bool
	// SourceEnabled / SourceLastStatus 同步来源的采集源是否启用与最近一次同步状态（manual / 已删除时为零值）：
	// 列表与详情据此说明资源为什么陈旧（采集源已删除 / 已停用 / 最近同步失败）。
	SourceEnabled    bool
	SourceLastStatus string
	// OwnerName 负责人为系统用户（Owner 存用户 ID）时的显示名；否则为空。
	OwnerName string
	// DeleteTime 删除时间（仅回收站查询返回）。
	DeleteTime *time.Time
	Stale      bool
	Version    int64
	CreateUser string
	UpdateUser string
	CreateTime time.Time
	UpdateTime time.Time
}

// CIFilter 资源列表过滤；零值不过滤，Attrs 为属性等值过滤。
type CIFilter struct {
	// Cursor 游标分页（上一页 NextCursor）；非空时忽略 page（按 update_time, id 键集）。
	Cursor string
	// NoCount 不统计总数（返回 total = -1）：内部批量遍历（导出）用，省掉逐页 count(*)。
	NoCount bool
	// RelType / RelDirection / RelTargetID / RelNone 关联条件：
	// RelTargetID 非空 = 关联到该资源；RelNone = 该方向上无任何关联；两者皆空 = 有任意关联。
	RelType      string
	RelDirection string
	RelTargetID  string
	RelNone      bool
	ModelCode    string
	// ModelCodes 可见类型集合（数据范围守卫叠加；与 ModelCode 同时存在时取交集语义由守卫保证）。
	ModelCodes []string
	Keyword    string
	Status     string
	Env        string
	// Envs 可见环境集合（数据范围守卫叠加）。
	Envs []string
	// Grants 逐角色的数据范围授权（数据范围守卫叠加）：非空时资源须落在其中某一条里。
	Grants []ScopeGrant
	Tag    string
	Attrs  map[string]any
	// Owner 负责人精确匹配（用户 ID 或原文）。
	Owner string
	// Deleted 为真查询回收站（已删除的资源），否则只查未删除。
	Deleted bool
	// Issue 数据质量问题（Issue* 常量）；与数据质量看板同口径，只含在册（未退役）资源。
	Issue string
	// Source 来源筛选：采集源 ID（资源的 source = sync:<ID>）或 manual；空不过滤。
	Source string
	// Stale 陈旧筛选：nil 不过滤；true 只看陈旧的，false 只看不陈旧的。与 Issue=stale 不同：不限在册状态。
	Stale *bool
}

// 数据质量问题类别。
const (
	IssueMissingRequired = "missing_required"
	IssueNoOwner         = "no_owner"
	IssueOrphan          = "orphan"
	IssueStale           = "stale"
	IssueOutdated        = "outdated"
	// QualityOutdatedDays "长期未更新"的天数阈值。
	QualityOutdatedDays = 180
)

// HistoryFilter 全局变更审计条件（ModelCodes / Envs 由数据范围守卫叠加）。
type HistoryFilter struct {
	// CIIDs 限定资源（故障管理的变更关联用）；为空不限。
	CIIDs      []string
	ModelCodes []string
	Envs       []string
	// Grants 逐角色的数据范围授权（数据范围守卫叠加）：非空时资源须落在其中某一条里。
	Grants    []ScopeGrant
	ModelCode string
	Action    string
	Operator  string
	Keyword   string
	From      *time.Time
	To        *time.Time
	// RequestID 按请求 ID 精确匹配（= 操作日志的日志 ID）。历史表没有这一列的索引，调用方须同时给 From / To。
	RequestID string
}

// MaskedValue 敏感属性读取占位值。
const MaskedValue = cmdbcontract.MaskedValue

// EncodeCursor 由资源构造下一页游标（update_time 纳秒 + id，base64）。
func EncodeCursor(ci *CI) string {
	if ci == nil {
		return ""
	}
	return base64.RawURLEncoding.EncodeToString([]byte(strconv.FormatInt(ci.UpdateTime.UnixNano(), 10) + "|" + ci.ID))
}

// DecodeCursor 解析游标；非法返回 ErrCIInvalid。
func DecodeCursor(cursor string) (time.Time, string, error) {
	raw, err := base64.RawURLEncoding.DecodeString(cursor)
	if err != nil {
		return time.Time{}, "", detail(ErrCIInvalid, "invalid cursor")
	}
	parts := strings.SplitN(string(raw), "|", 2)
	if len(parts) != 2 || !idgen.IsUUIDFold(parts[1]) {
		return time.Time{}, "", detail(ErrCIInvalid, "invalid cursor")
	}
	nanos, err := strconv.ParseInt(parts[0], 10, 64)
	if err != nil {
		return time.Time{}, "", detail(ErrCIInvalid, "invalid cursor")
	}
	return time.Unix(0, nanos), parts[1], nil
}

// SearchFilter 全局搜索条件（ModelCodes / Envs 由数据范围守卫叠加，空 = 不限）。
type SearchFilter struct {
	Query      string
	ModelCodes []string
	Envs       []string
	// Grants 逐角色的数据范围授权（数据范围守卫叠加）：非空时资源须落在其中某一条里。
	Grants []ScopeGrant
	Limit  int32
}

// SearchHit 搜索命中：Field 为 name / externalId / tags 或属性字段编码。
type SearchHit struct {
	CI    *CI
	Field string
	Value string
	// Attr 命中来自属性值（Field 为属性字段编码；与固定列同名的字段编码据此区分）。
	Attr bool
}

// SearchMaxLimit 全局搜索返回上限。
const SearchMaxLimit = 100

// CIUpdate 资源部分更新；nil 不更新。Attrs 按键合并，值为 nil 的键清空。
type CIUpdate struct {
	Name       *string
	Env        *string
	Owner      *string
	Tags       *[]string
	ExternalID *string
	Attrs      map[string]any
}

// History 变更历史（append-only）。
type History struct {
	ID         string
	CIID       string
	CIName     string
	ModelCode  string
	Action     string
	Diff       map[string]any
	Operator   string
	Source     string
	RequestID  string
	CreateTime time.Time
}

// RelationSummary 资源在某关系类型某方向上的关联统计。
type RelationSummary struct {
	RelationType string
	Direction    string
	Name         string
	TargetModel  string
	Count        int64
}

// CIRepo 资源仓储接口：写操作与历史同事务。
type CIRepo interface {
	Create(ctx context.Context, ci *CI, h *History) error
	Get(ctx context.Context, id string) (*CI, error)
	// GetByIDs 批量取未删除资源（一条语句）；不存在的 ID 静默略过，顺序不保证。
	GetByIDs(ctx context.Context, ids []string) ([]*CI, error)
	// GetByName 按类型 + 名称取未删除资源；不存在返回 ErrCINotFound。
	GetByName(ctx context.Context, modelCode, name string) (*CI, error)
	List(ctx context.Context, filter CIFilter, page, pageSize int64) ([]*CI, int64, error)
	// Update 以 expectedVersion 条件更新全部可变列并 +1 版本；不匹配返回 ErrCIVersionConflict。
	Update(ctx context.Context, ci *CI, expectedVersion int64, h *History) error
	// SoftDelete 软删资源：事务内锁住资源行后数关系，仍有关系返回 ErrCIInUse（带条数）；不存在返回 ErrCINotFound。
	SoftDelete(ctx context.Context, id string, at time.Time, h *History) error
	// Unclaim 解除同步托管：来源置为 manual、清空外部标识与消失 / 陈旧标记，版本 +1 并写历史
	// （与对账互斥）。资源不由采集源维护时返回 ErrNotSyncManaged。
	Unclaim(ctx context.Context, ci *CI, actor Actor, at time.Time, historyID string) error
	// GetDeleted 取回收站中的资源；不存在或未删除返回 ErrCINotFound。
	GetDeleted(ctx context.Context, id string) (*CI, error)
	// Restore 恢复已删除的资源（版本 +1，历史同事务）：名称 / 唯一规则 / 同源外部标识已被
	// 其它未删除资源占用时返回 ErrCIDuplicate。
	Restore(ctx context.Context, ci *CI, at time.Time, h *History) error
	// Purge 彻底删除回收站里的资源（物理删除）并在同一事务内写入历史：不在回收站（不存在或未删除）返回
	// ErrCINotFound；仍有关系返回 ErrCIInUse。
	Purge(ctx context.Context, id string, h *History) error
	// ExistsInModel 报告资源是否存在且属于该类型（ref 字段校验）。
	ExistsInModel(ctx context.Context, modelCode, id string) (bool, error)
	// Search 名称 / 外部标识 / 标签 / 属性值子串匹配；名称命中优先，其次更新时间倒序。
	Search(ctx context.Context, filter SearchFilter) ([]*SearchHit, error)
}

// CIBatchUpdater 仓储可选能力：多条资源的乐观锁更新与历史在同一事务内完成
// （items[i].Version 为新版本，期望版本 = Version-1；任一失败整体回滚）。
// 级联退役使用；仓储未实现时退化为逐条 Update。
type CIBatchUpdater interface {
	UpdateBatch(ctx context.Context, items []*CI, histories []*History) error
}

// CIBatchLookup 仓储可选能力：GetByName 的批量版本，一条语句取某类型下多个名称对应的已存在资源。
// 导入用它一次取齐本批名称与关系目标（此前逐行 GetByName）；结果口径须与 GetByName 完全一致
// （同一组列、不含已删除）。仓储不具备该能力或查询失败时导入退回逐行查询。
type CIBatchLookup interface {
	// GetByNames 返回 modelCode 下名称在 names 内的未删除资源；不存在的名称不在结果里，顺序不保证。
	GetByNames(ctx context.Context, modelCode string, names []string) ([]*CI, error)
}

// RetireEdge 退役闭包展开用的一条出边：SrcID 经关系类型 TypeCode（OnDelete 为其删除策略）指向未删除的对端。
type RetireEdge struct {
	SrcID    string
	TypeCode string
	OnDelete string
	CI       *CI
}

// RetireGraphRepo 关系仓储的可选能力：一条语句取齐退役闭包展开要读的全部出边。此前闭包内每个
// 资源 × 每个适用的关系类型都要计数 + 分页列举（见 retireClosureByType），上千台虚拟机的宿主机
// 退役即数千次往返。生产仓储必须实现（编译期断言）；仓储不具备该能力时（内存桩）退回逐类型遍历。
type RetireGraphRepo interface {
	// RetireEdges 取以 rootID 为根的闭包的出边。会被展开的资源 = 根，加上沿「关系类型未删除、
	// cascade_retire、以该资源的类型为源端适用」的出边可达、且未删除未退役的对端（已退役 / 已删除的
	// 对端不再展开）。返回这些资源的全部出边：关系类型未删除且以该资源的类型为源端适用、对端未删除
	// （任何删除策略；已退役的对端也包含在内，是否跳过由用例层判定）。
	// 行序：资源、关系类型（create_time, code）、对端（name, id）升序——用例层据此重放逐类型遍历的
	// 判定顺序（先遇到的拒绝原因胜出、闭包内资源的顺序），见 retireClosureOf。
	RetireEdges(ctx context.Context, rootID string) ([]*RetireEdge, error)
}

// HistoryRepo 变更历史只读接口（写入随资源/关系操作同事务）。
type HistoryRepo interface {
	ListByCI(ctx context.Context, ciID string, page, pageSize int64) ([]*History, int64, error)
	// ListAfter 资源在 after 之后的变更（时间倒序），至多 limit 条。
	ListAfter(ctx context.Context, ciID string, after time.Time, limit int) ([]*History, error)
	// List 全局审计（join 资源取名称/类型；时间倒序）。
	List(ctx context.Context, filter HistoryFilter, page, pageSize int64) ([]*History, int64, error)
}

// CIUsecase 资源用例：属性校验、唯一键、乐观锁、状态机、历史。
type CIUsecase struct {
	models     ModelRepo
	fields     FieldRepo
	relTypes   RelationTypeRepo
	cis        CIRepo
	relations  RelationRepo
	history    HistoryRepo
	relationUC *RelationUsecase
	owners     OwnerDirectory
	// envs 环境字典校验；nil = 不校验。
	envs EnvChecker
	// retired 退役通知；nil = 不通知。
	retired RetireNotifier
	// managed 资源编排的受管标记；nil = 没有对接。
	managed ManagedLookup
}

// checkEnv 资源环境的字典校验（严格模式）；未接字典时恒通过。
func (uc *CIUsecase) checkEnv(ctx context.Context, env string) error {
	if uc.envs == nil {
		return nil
	}
	return uc.envs.CheckEnv(ctx, env)
}

// OwnerCandidate 可选负责人（系统用户的最小投影：不含邮箱、手机号等）。
type OwnerCandidate struct {
	ID   string
	Name string
}

// OwnerCandidateLimit 可选负责人单次返回上限。
const OwnerCandidateLimit = 50

// OwnerDirectory 负责人目录（data 层读系统用户表实现）。
type OwnerDirectory interface {
	// ListOwnerCandidates 启用且未删除的用户，按显示名排序；keyword 匹配用户名 / 昵称。
	ListOwnerCandidates(ctx context.Context, keyword string, limit int) ([]OwnerCandidate, error)
}

// NewCIUsecase new a CIUsecase.
