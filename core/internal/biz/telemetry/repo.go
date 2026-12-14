package biz

import (
	"context"
	"encoding/json"
	"time"

	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
)

// ---------------------------------------------------------------------------
// 仓储接口（data/telemetry 实现）。写方法里的审计列（create_user / update_user）取自参数 userID；
// 时间列一律用数据库 now()。
// ---------------------------------------------------------------------------

// DatasourceRepo 数据源仓储。
type DatasourceRepo interface {
	// List 分页查询（未删除），按名称排序；连同健康状态一并返回。
	List(ctx context.Context, filter DatasourceFilter, page, pageSize int64) ([]*Datasource, int64, error)
	// ListEnabled 全部已启用的数据源（选项、可用状态、关联解析用）；signal 为 0 不过滤。
	ListEnabled(ctx context.Context, signal int32) ([]*Datasource, error)
	// Get 按 ID 取（未删除）；不存在返回 ErrDatasourceNotFound。
	Get(ctx context.Context, id string) (*Datasource, error)
	// Names 批量取名称（含已删除的不返回）。
	Names(ctx context.Context, ids []string) (map[string]string, error)
	// ListNames 全部未删除的数据源的名称清单（含停用的），按名称排序；signal 为 0 不过滤。
	ListNames(ctx context.Context, signal int32) ([]*DatasourceName, error)
	// Secrets 读出凭据密文（只给「沿用已保存凭据」用）；不存在返回 ErrDatasourceNotFound。
	Secrets(ctx context.Context, id string) (*DatasourceSecrets, error)
	// Create 新建；名称重复返回 ErrDatasourceNameExists。secrets 为已加密的密文（nil 字段 = 不存）。
	Create(ctx context.Context, ds *Datasource, secrets DatasourceSecrets, userID string) error
	// Update 整体替换（kind / signal 不变）；version 不一致返回 ErrVersionConflict，名称重复返回
	// ErrDatasourceNameExists。secrets 为 nil 表示凭据两列都不动；非 nil 时两列按给定值整体写入。
	Update(ctx context.Context, ds *Datasource, secrets *DatasourceSecrets, userID string) error
	// Delete 软删，并清掉它的健康状态行、把它从脱敏规则的作用数据源里去掉、解除个人保存查询的绑定；
	// 仍被范围规则 / 关联规则 / 公共保存查询引用返回 ErrDatasourceInUse；不存在返回 ErrDatasourceNotFound。
	Delete(ctx context.Context, id, userID string) error
	// InUse 是否仍被范围规则 / 关联规则 / 保存的查询引用。
	InUse(ctx context.Context, id string) (bool, error)
}

// ScopeRuleRepo 数据范围规则仓储。
type ScopeRuleRepo interface {
	// List 按条件列出（未删除），按角色、创建时间排序。
	List(ctx context.Context, filter ScopeRuleFilter) ([]*ScopeRule, error)
	// ForRoles 这些角色在该数据源上生效的规则：enabled，且 datasource_id 为空或等于 datasourceID。
	ForRoles(ctx context.Context, roleIDs []string, datasourceID string) ([]*ScopeRule, error)
	// AllForRoles 这些角色的全部启用规则（不分数据源；数据源选项与可用状态用，免得逐个数据源查一遍）。
	AllForRoles(ctx context.Context, roleIDs []string) ([]*ScopeRule, error)
	// Get 按 ID 取；不存在返回 ErrNotFound。
	Get(ctx context.Context, id string) (*ScopeRule, error)
	// Create 新建。
	Create(ctx context.Context, rule *ScopeRule, userID string) error
	// Update 整体替换；version 不一致返回 ErrVersionConflict。
	Update(ctx context.Context, rule *ScopeRule, userID string) error
	// Delete 软删；不存在返回 ErrNotFound。
	Delete(ctx context.Context, id, userID string) error
}

// LinkRuleRepo 关联规则仓储。
type LinkRuleRepo interface {
	// List 全部规则（未删除）；signal 为 0 不过滤。按 priority 降序、创建时间排序（即匹配顺序）。
	List(ctx context.Context, signal int32) ([]*LinkRule, error)
	// Get 按 ID 取；不存在返回 ErrNotFound。
	Get(ctx context.Context, id string) (*LinkRule, error)
	// Create 新建；名称重复返回 ErrNameExists。
	Create(ctx context.Context, rule *LinkRule, userID string) error
	// Update 整体替换；version 不一致返回 ErrVersionConflict，名称重复返回 ErrNameExists。
	Update(ctx context.Context, rule *LinkRule, userID string) error
	// Delete 软删；不存在返回 ErrNotFound。
	Delete(ctx context.Context, id, userID string) error
}

// MaskRuleRepo 脱敏规则仓储（物理删除）。
type MaskRuleRepo interface {
	// List 全部规则，按应用顺序（内置在前，其余按创建时间）。
	List(ctx context.Context) ([]*MaskRule, error)
	// Count 规则总数（上限 tc.MaxMaskRules 的判定）。
	Count(ctx context.Context) (int64, error)
	// Get 按 ID 取；不存在返回 ErrNotFound。
	Get(ctx context.Context, id string) (*MaskRule, error)
	// Create 新建；名称重复返回 ErrNameExists。
	Create(ctx context.Context, rule *MaskRule, userID string) error
	// Update 整体替换（builtin 不变）；version 不一致返回 ErrVersionConflict，名称重复返回 ErrNameExists。
	Update(ctx context.Context, rule *MaskRule, userID string) error
	// Delete 物理删除；不存在返回 ErrNotFound（内置规则不可删的判定在用例里）。
	Delete(ctx context.Context, id string) error
}

// SavedQueryRepo 保存的查询仓储（物理删除）。
type SavedQueryRepo interface {
	// List ownerID 的个人查询与全部公共查询；signal 为 0 不过滤。公共在前，其余按名称。
	List(ctx context.Context, ownerID string, signal int32) ([]*SavedQuery, error)
	// CountPersonal ownerID 的个人查询数。
	CountPersonal(ctx context.Context, ownerID string) (int64, error)
	// Get 按 ID 取；不存在返回 ErrNotFound。
	Get(ctx context.Context, id string) (*SavedQuery, error)
	// Create 新建；同一范围内名称重复返回 ErrNameExists。
	Create(ctx context.Context, q *SavedQuery) error
	// Update 整体替换（owner / signal 不变）；名称重复返回 ErrNameExists，不存在返回 ErrNotFound。
	Update(ctx context.Context, q *SavedQuery) error
	// Delete 物理删除；不存在返回 ErrNotFound。
	Delete(ctx context.Context, id string) error
}

// SettingRepo 模块设置仓储（单行，主键 tc.SettingID）。
type SettingRepo interface {
	// Get 读取设置；行不存在时返回缺省值与 version=0。
	Get(ctx context.Context) (*Setting, error)
	// Update 整体替换；version 不一致返回 ErrVersionConflict。返回更新后的行。
	Update(ctx context.Context, settings tc.Settings, version int32, userID string) (*Setting, error)
}

// AuditRepo 查询审计仓储（按月分区表）。
type AuditRepo interface {
	// InsertBatch 追加一批（审计缓冲的后台落库）；ID 与 time 由仓储生成（UUIDv7、数据库时钟）。被库拒绝的坏行跳过并记日志，
	// 不连累同批其它行；整批都写不进才返回错误。
	InsertBatch(ctx context.Context, batch []*QueryAudit) error
	// List 分页查询，最新在前。filter.Start / End 必须给出（用例已规整），查询只扫范围内的分区。
	List(ctx context.Context, filter AuditFilter, page, pageSize int64) ([]*QueryAudit, int64, error)
	// EnsurePartitions 预建当月与未来几个月的分区（幂等）。
	EnsurePartitions(ctx context.Context, now time.Time) error
	// DropPartitionsBefore 删除整月都早于 cutoff 的分区，返回删掉的分区数。
	DropPartitionsBefore(ctx context.Context, cutoff time.Time) (int, error)
	// PurgeBefore 删除 time 早于 cutoff 的行（至多 limit 行；落在尚未整月过期的分区与 DEFAULT 分区里的那些），
	// 返回删掉的行数。
	PurgeBefore(ctx context.Context, cutoff time.Time, limit int) (int, error)
}

// SecretSealer 凭据加密（data 层用 kit/secretbox 实现；主密钥同其它域的凭据）。core 只加密、不解密。
type SecretSealer interface {
	// Seal 加密明文；主密钥未配置返回 ErrSecretUnavailable。
	Seal(plain string) ([]byte, error)
}

// ---------------------------------------------------------------------------
// 数据面端口（internal/pkg/telemetryplane 实现）
// ---------------------------------------------------------------------------

// Plane core → 日志链路数据面。协议见 kit/telemetrycontract（Op* 与 Envelope）。
type Plane interface {
	// Configured 数据面是否已部署（telemetry.addr 与内部密钥都已配置）。
	Configured() bool
	// Call 调用一个内部操作（tc.Op*），返回响应体原文（各操作的结果结构见 tc.Op* 的注释）。
	// 未配置或连不上返回 503 TELEMETRY_PLANE_UNAVAILABLE；数据面返回的错误体还原为同 reason、同状态码的
	// kratos 错误；ctx 取消 / 超时原样返回 ctx.Err()。
	Call(ctx context.Context, op string, env *tc.Envelope) (json.RawMessage, error)
	// Status 数据面的能力状态（各类型适配器是否已注册）。
	Status(ctx context.Context) (*tc.PlaneStatus, error)
}

// ---------------------------------------------------------------------------
// 跨域窄接口（组合根 internal/biz/telemetry_adapters.go 实现并绑定）
// ---------------------------------------------------------------------------

// RoleSource 用户的启用角色与是否系统管理员（system 域 AuthzUsecase 实现）。
type RoleSource interface {
	// EnabledRoleIDs 超管返回 (true, nil)；用户不存在 / 非可用返回 (false, 空)。
	EnabledRoleIDs(ctx context.Context, userID string) (isAdmin bool, roleIDs []string, err error)
}

// Directory 用户与角色的显示名（system 域）。
type Directory interface {
	// UserNames 批量取用户显示名；不存在的用户不在结果中。
	UserNames(ctx context.Context, ids []string) (map[string]string, error)
	// RoleNames 批量取角色名称；不存在（已删除）的角色不在结果中——范围规则保存时据此校验角色存在。
	RoleNames(ctx context.Context, ids []string) (map[string]string, error)
}

// Permissions 按钮权限的后端判定（system 域 AuthzUsecase.Gate 构造，与授权中间件同一口径：超管恒为 true，
// 用户不存在 / 非可用恒为 false；error 只表示仓储故障，调用方 fail closed）。
type Permissions interface {
	// CanNative 能否使用原生查询（接口权限 telemetry.log.native）。
	CanNative(ctx context.Context, userID string) (bool, error)
	// CanExport 能否导出（接口权限 telemetry.log.export）。
	CanExport(ctx context.Context, userID string) (bool, error)
	// CanUnmask 能否查看未脱敏内容（接口权限 telemetry.mask.unmask）。
	CanUnmask(ctx context.Context, userID string) (bool, error)
	// CanUpdateDatasource 能否编辑数据源：测试未保存配置时沿用已保存凭据的前提。
	CanUpdateDatasource(ctx context.Context, userID string) (bool, error)
}

// K8sClusterScope 用户在容器平台一个集群上的可见范围。
type K8sClusterScope struct {
	// ClusterName 集群名称（容器平台里登记的名称，不是 ID）。
	ClusterName string
	// AllNamespaces 有「全部命名空间」的授权；为 true 时 Namespaces 无意义。
	AllNamespaces bool
	// Namespaces 可见的命名空间（已去重排序）。
	Namespaces []string
}

// K8sScopeSource 用户在容器平台的集群 / 命名空间范围（k8s 域）。
type K8sScopeSource interface {
	// K8sScopes 用户各启用角色在容器平台的数据范围并集，按集群名称排序；只含未删除且启用的集群。
	// 没有任何授权返回空切片——「没有范围」不是「全部」，调用方不得把空结果当成不受限。
	// 系统管理员在容器平台不走角色授权，这里同样返回空：管理员不受限由范围计算的第一条规则保证，不靠本接口。
	K8sScopes(ctx context.Context, userID string) ([]K8sClusterScope, error)
}
