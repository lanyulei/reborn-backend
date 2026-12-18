package biz

import (
	"context"
	"time"

	pc "github.com/lanyulei/reborn/backend/kit/provisioncontract"
	"github.com/lanyulei/reborn/backend/kit/txrun"
)

// ---------------------------------------------------------------------------
// 三期的端口与仓储（设计第 13 节「三期」）：表单化服务目录、存量资源导入、状态导入导出、栈的拆分 / 合并
// ---------------------------------------------------------------------------

// PermissionGate 某个接口操作的权限判定（组合根以 AuthzUsecase.Gate 构造）。错误只表示判定没能完成，调用方按无权处理。
type PermissionGate func(ctx context.Context, userID string) (bool, error)

// UserRoleSource 用户的启用角色（组合根以 system 域适配）。超管返回 (true, nil)；用户不存在或不可用返回 (false, nil)。
type UserRoleSource interface {
	EnabledRoleIDs(ctx context.Context, userID string) (bool, []string, error)
}

// PlaneGateway 执行引擎的内部接口（backend/provision，kit/provisioncontract 的 Internal* 路径）。三件事只有持有
// 主密钥的引擎做得了：候选项要解云账号的只读凭据，状态文件只有引擎解得开、写得出。
type PlaneGateway interface {
	// Options 查候选项（可用区、规格、镜像、专有网络、子网、安全组）。引擎按账号、地域、查询缓存一阵。
	Options(ctx context.Context, req pc.OptionsRequest) (*pc.OptionsResponse, error)
	// Configured 是否配置了引擎地址与密钥（没配置时下面三项都返回 ErrPlaneUnavailable）。
	Configured() bool
	// ExportState 把栈导出为可以在平台之外接手的压缩包（状态文件、模块文件、非敏感变量、说明）。含敏感值：
	// 调用方不得把它写进日志。
	ExportState(ctx context.Context, stackID, userID string) ([]byte, error)
	// InspectState 预检一份要迁入的状态文件：解析、列出资源，不写入。
	InspectState(ctx context.Context, stackID string, raw []byte) (*pc.StateInspectResponse, error)
	// ImportState 把状态文件写成栈的第 1 个状态版本。
	ImportState(ctx context.Context, stackID, userID string, raw []byte) (*pc.StateImportResponse, error)
}

// AccountVerifier 云账号凭据的连通性检查（执行引擎的内部接口：凭据密文只有引擎解得开）。
type AccountVerifier interface {
	// VerifyAccount 让引擎用云账号的两组凭据各向云厂商查一次「当前身份」。云不认凭据、问不到、不支持检查都在
	// 应答里按每组凭据给出；引擎没配置或不可达返回 ErrPlaneUnavailable，账号不存在返回 ErrNotFound。
	VerifyAccount(ctx context.Context, accountID string) (*pc.AccountVerifyResponse, error)
}

// StateOp 一条状态操作：把云上已有的资源纳管进状态，或把资源移出状态而不销毁。
type StateOp struct {
	ID, StackID, Kind, Address string
	// ResourceType 登记时声明的资源类型（导入时核对模板里声明的是同一类型）；ExternalID 导入时的云上标识。
	ResourceType, ExternalID string
	// Source 来源（pc.OpSource*）；Status 状态（pc.OpPending / OpPlanned / OpDone / OpFailed / OpCancelled）。
	Source, Status string
	// PlanID 最近一次带上它的计划；DriftID 从漂移项导入时对应的漂移项。
	PlanID, DriftID string
	FailReason      string
	Note            string
	CreateUser      string
	CreateTime      time.Time
}

// StateOpFilter 状态操作清单的筛选：只列未了结的（待处理、已进计划、失败）还是全部；只看某种类。
type StateOpFilter struct {
	// Open 未了结的（待处理、已进计划、失败）；PendingOnly 只要待处理的（还没进任何计划、下一次计划会带上的）。
	Open        bool
	PendingOnly bool
	Kind        string
	Limit       int
}

// StateOpRepo 状态操作清单仓储。
type StateOpRepo interface {
	// Add 登记一条；同一个地址已有一条待处理 / 已进计划的返回 ErrDuplicate（调用方已持有栈行锁）。
	Add(ctx context.Context, tx txrun.Tx, op *StateOp, actor string) error
	// List 栈的清单，新的在前。
	List(ctx context.Context, stackID string, f StateOpFilter) ([]*StateOp, error)
	// Delete 删除一条未进计划的（待处理、失败、已取消）；调用方已持有栈行锁。
	Delete(ctx context.Context, tx txrun.Tx, stackID, id, actor string) error
	// MarkPlanned 把这些操作标为已进计划 planID（只动待处理的）。
	MarkPlanned(ctx context.Context, tx txrun.Tx, ids []string, planID string) (int, error)
	// MarkFailed 把这些待处理的操作标为失败并写明原因（计划里没有它们）。
	MarkFailed(ctx context.Context, tx txrun.Tx, ids []string, reason string) (int, error)
	// 计划结束后这些操作的状态由计划仓储在同一个事务里同步（data/provision/plan.go 的 syncStateOps）：执行成功 →
	// 已完成；计划被拒绝 / 作废 / 过期 / 拦截 → 回到待处理，可以随下一份计划再带上。
}

// 迁移的状态（Transfer.Status）。
const (
	TransferImporting  = "importing"  // 目标栈：导入 → 执行 → 确认无差异
	TransferForgetting = "forgetting" // 源栈：移出 → 执行 → 确认无差异
	TransferDone       = "done"
	TransferFailed     = "failed"
)

// Transfer 栈的拆分 / 合并：把一组资源从源栈迁到目标栈。
type Transfer struct {
	ID, SourceStackID, TargetStackID string
	// SourceName / TargetName 两个栈的名称（仅列表与详情返回）。
	SourceName, TargetName string
	Status, Step           string
	Items                  []TransferItem
	// ImportOpIDs / ForgetOpIDs 在两个栈上登记的状态操作。
	ImportOpIDs, ForgetOpIDs []string
	FailReason               string
	// CurrentPlanID / CurrentRunID 当前步骤的计划与运行（页面跳转用）；ConfirmRunID 确认步骤的运行。
	CurrentPlanID, CurrentRunID, ConfirmRunID string
	CreateUser                                string
	CreateTime, UpdateTime                    time.Time
	DoneTime                                  *time.Time
	// SourceProjectID / TargetProjectID 两个栈归属的交付项目：数据范围判定用，不出接口。
	SourceProjectID, TargetProjectID string
}

// TransferItem 迁移的一个资源。
type TransferItem struct {
	// Source 源栈里的地址；Target 目标栈里的地址（可以不同）；ExternalID 云上标识；ResourceType 资源类型。
	Source, Target, ExternalID, ResourceType string
}

// TransferFilter 迁移列表的筛选。
type TransferFilter struct {
	StackID string
	// Active 只列进行中的（导入中 / 移出中）。
	Active bool
	// Visibility 数据范围（Scope.visibility；零值 = 不限）：源栈或目标栈可见的迁移才列出。
	Visibility
	Limit int
}

// TransferRepo 迁移仓储。
type TransferRepo interface {
	Get(ctx context.Context, id string) (*Transfer, error)
	// List 新的在前；只列用户看得见的（源栈或目标栈可见）。
	List(ctx context.Context, f TransferFilter) ([]*Transfer, error)
	// Create 插入；源栈或目标栈已在一个未结束的迁移里返回 ErrStackBusy。调用方已按固定顺序锁住两个栈行。
	Create(ctx context.Context, tx txrun.Tx, t *Transfer) error
	// Update 写状态、步骤、操作与失败原因（version + 1）。调用方已持有两个栈行锁中的至少当前步骤那一个。
	Update(ctx context.Context, tx txrun.Tx, t *Transfer) error
}
