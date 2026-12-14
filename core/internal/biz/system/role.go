package biz

import (
	"context"
	"maps"
	"slices"
	"time"

	"github.com/lanyulei/reborn/backend/kit/auditevent"
	"github.com/lanyulei/reborn/backend/kit/idgen"
	"github.com/lanyulei/reborn/backend/kit/paging"
	"github.com/lanyulei/reborn/backend/kit/txrun"

	v1 "github.com/lanyulei/reborn/backend/core/api/system/v1"

	"github.com/go-kratos/kratos/v3/errors"
)

// Role 是角色领域模型（DO）；与 proto 实体、data 层 PO 显式转换，禁止跨层直传。
// Code 为业务标识，创建后不可变。
type Role struct {
	ID         string
	Name       string
	Code       string
	Status     int32
	BizScope   []string // 可管理的通知 biz 列表；空 = 不限
	Builtin    bool     // 内置角色（迁移预置）：不可删除，编辑/授权仅超管，新建用户自动绑定
	CreateTime time.Time
	UpdateTime time.Time
}

// RoleFilter 是角色列表过滤条件；Status 为 nil 表示不过滤。
type RoleFilter struct {
	Keyword string
	Status  *int32
}

// RoleUpdate 是角色部分更新；nil 字段不更新（Code 不可更新）。BizScope 非 nil
// 时整组替换（空切片 = 清空 = 不限）。
type RoleUpdate struct {
	Name     *string
	Status   *int32
	BizScope *[]string
}

// 角色域哨兵错误：reason 与 api/system/v1 的 ErrorReason 枚举对齐。
var (
	// ErrRoleNotFound 目标角色不存在。
	ErrRoleNotFound = errors.NotFound(v1.ErrorReason_ROLE_NOT_FOUND.String(), "role not found")
	// ErrRoleCodeExists 角色标识已被占用。
	ErrRoleCodeExists = errors.Conflict(v1.ErrorReason_ROLE_CODE_EXISTS.String(), "role code already exists")
	// ErrRoleBuiltin 内置角色不可删除。
	ErrRoleBuiltin = errors.BadRequest(v1.ErrorReason_ROLE_BUILTIN_PROTECTED.String(), "built-in role cannot be deleted")
	// ErrRoleGrantConflict 保存授权时带了编辑基线（base_update_time），而角色或其授权已被他人修改。
	ErrRoleGrantConflict = errors.Conflict(v1.ErrorReason_ROLE_GRANT_CONFLICT.String(), "role was modified by someone else; reload and retry")
)

// RoleReader 是角色只读仓储接口，由 data 层实现（依赖倒置）。
type RoleReader interface {
	// GetRole 按 ID 查询未删除角色；不存在返回 ErrRoleNotFound。
	GetRole(ctx context.Context, id string) (*Role, error)
	// ListRoles 分页查询未删除角色；page 从 1 起，pageSize 上限 100，按创建时间倒序。
	ListRoles(ctx context.Context, filter RoleFilter, page, pageSize int64) ([]*Role, int64, error)
	// ListRolesByIDs 按 ID 集合查询未删除角色（绑定校验用），自动去重输入。
	ListRolesByIDs(ctx context.Context, ids []string) ([]*Role, error)
	// ListBuiltinRoleIDs 查询全部未删除内置角色 ID（新建用户自动绑定 / 绑定时兜底保留）。
	ListBuiltinRoleIDs(ctx context.Context) ([]string, error)
}

// RoleWriter 是角色写仓储接口，由 data 层实现（依赖倒置）。
type RoleWriter interface {
	// CreateRole 创建角色；code 冲突返回 ErrRoleCodeExists。
	CreateRole(ctx context.Context, role *Role) error
	// UpdateRole 按 ID 部分更新未删除角色；不存在返回 ErrRoleNotFound。
	UpdateRole(ctx context.Context, id string, upd RoleUpdate) error
	// DeleteRole 软删角色并同事务物理删除其全部用户绑定与授权行；不存在返回 ErrRoleNotFound。
	DeleteRole(ctx context.Context, id string) error
}

// UserRoleRepo 是用户-角色绑定仓储接口，由 data 层实现（依赖倒置）。
type UserRoleRepo interface {
	// BindUserRoles 事务内全量覆盖用户绑定（先物理删除旧绑定再写入新绑定）。
	BindUserRoles(ctx context.Context, userID string, roleIDs []string) error
	// AddUserRole 给用户追加一条绑定，其余绑定不动；已绑定时什么都不做（单语句，可与任何写路径并发）。
	// 用户或角色不存在（含已软删）时同样不写入、不报错——存在性由用例层先行校验。
	AddUserRole(ctx context.Context, userID, roleID string) error
	// ListUserRoles 查询用户当前绑定的角色，按 code 升序。
	ListUserRoles(ctx context.Context, userID string) ([]*Role, error)
}

// RoleUsecase 是角色用例：承载业务规则与事务边界。
type RoleUsecase struct {
	reader RoleReader
	writer RoleWriter
	authz  *Authorizer
	// trail 变更记录（见 auditTrail）。
	trail auditTrail
}

// NewRoleUsecase new a RoleUsecase。txs 是写变更记录（audit_event）用的事务管理器；nil = 不记变更记录。
func NewRoleUsecase(reader RoleReader, writer RoleWriter, authz *Authorizer, txs txrun.Manager) *RoleUsecase {
	return &RoleUsecase{reader: reader, writer: writer, authz: authz, trail: auditTrail{txs: txs}}
}

// Create 创建角色：生成 ID、填充审计时间后落库；返回完整角色实体。
func (uc *RoleUsecase) Create(ctx context.Context, role *Role) (*Role, error) {
	id, err := idgen.NewID()
	if err != nil {
		return nil, err
	}
	now := time.Now().UTC()
	role.ID = id
	role.CreateTime, role.UpdateTime = now, now
	if err := uc.writer.CreateRole(ctx, role); err != nil {
		return nil, err
	}
	uc.trail.record(ctx, auditevent.Entry{
		ObjectType: AuditObjectRole, ObjectID: role.ID, ObjectName: role.Name, Action: AuditActionCreate,
		Detail: map[string]any{"after": roleAuditMap(role)},
	})
	return role, nil
}

// Update 部分更新角色（name/status）；不存在返回 ErrRoleNotFound。
func (uc *RoleUsecase) Update(ctx context.Context, id string, upd RoleUpdate) error {
	// 改动前的角色只用于变更记录：不记变更记录时不读，读失败（含不存在）交给下面的写入去报。快照在写入之前取。
	var (
		before map[string]any
		name   string
	)
	if uc.trail.txs != nil {
		if current, err := uc.reader.GetRole(ctx, id); err == nil {
			before, name = roleAuditMap(current), current.Name
		}
	}
	if err := uc.writer.UpdateRole(ctx, id, upd); err != nil {
		return err
	}
	if before == nil {
		return nil
	}
	after := maps.Clone(before)
	if upd.Name != nil {
		after["name"] = *upd.Name
	}
	if upd.Status != nil {
		after["status"] = *upd.Status
	}
	if upd.BizScope != nil {
		after["biz_scope"] = slices.Clone(*upd.BizScope)
	}
	if detail, changed := auditevent.Diff(before, after); changed {
		uc.trail.record(ctx, auditevent.Entry{
			ObjectType: AuditObjectRole, ObjectID: id, ObjectName: name, Action: AuditActionUpdate, Detail: detail,
		})
	}
	return nil
}

// Delete 软删角色并级联物理删除其用户绑定；不存在返回 ErrRoleNotFound，
// 内置角色返回 ErrRoleBuiltin（不区分操作者身份）。
func (uc *RoleUsecase) Delete(ctx context.Context, id string) error {
	role, err := uc.reader.GetRole(ctx, id)
	if err != nil {
		return err
	}
	if role.Builtin {
		return ErrRoleBuiltin
	}
	if err := uc.writer.DeleteRole(ctx, id); err != nil {
		return err
	}
	uc.trail.record(ctx, auditevent.Entry{
		ObjectType: AuditObjectRole, ObjectID: id, ObjectName: role.Name, Action: AuditActionDelete,
		Detail: map[string]any{"before": roleAuditMap(role)},
	})
	// 删角色级联清理其策略行，刷新本实例快照（WithoutCancel：删除已提交，
	// 刷新不得随请求取消而跳过；刷新失败不回报 500——删除已成功，客户端
	// 重试只会得到 404；其余实例在 policy_ttl 内收敛）。
	uc.authz.ReloadAfterCommit(context.WithoutCancel(ctx))
	return nil
}

// Get 查询角色详情。
func (uc *RoleUsecase) Get(ctx context.Context, id string) (*Role, error) {
	return uc.reader.GetRole(ctx, id)
}

// GetByCode 按标识（code）查询未删除的角色；不存在返回 ErrRoleNotFound。标识有唯一约束，所以至多一个。
// 仓储只提供关键字检索（名称 / 标识的子串匹配）：这里按标识检索后精确比对，翻页直到取到或取尽——
// 上层业务域要按标识找角色时用它，不要各自「搜一页再比对」（关键字命中多时只翻一页会漏）。
func (uc *RoleUsecase) GetByCode(ctx context.Context, code string) (*Role, error) {
	for page := int64(1); ; page++ {
		roles, total, err := uc.reader.ListRoles(ctx, RoleFilter{Keyword: code}, page, paging.MaxPageSize)
		if err != nil {
			return nil, err
		}
		for _, r := range roles {
			if r.Code == code {
				return r, nil
			}
		}
		if len(roles) == 0 || page*paging.MaxPageSize >= total {
			return nil, ErrRoleNotFound
		}
	}
}

// All 全部未删除角色（角色为小集合，按页上限循环取全）：跨域的角色目录（监控 / 知识库的分组授权页）用。
func (uc *RoleUsecase) All(ctx context.Context) ([]*Role, error) {
	var out []*Role
	for page := int64(1); ; page++ {
		roles, total, err := uc.reader.ListRoles(ctx, RoleFilter{}, page, paging.MaxPageSize)
		if err != nil {
			return nil, err
		}
		out = append(out, roles...)
		if int64(len(out)) >= total || len(roles) == 0 {
			return out, nil
		}
	}
}

// List 分页查询角色；分页参数先规整再委托仓储。
// ListRoleRefs 返回全部未删除角色的 ID / 名称 / 编码（跨域窄接口 cmdb.RoleDirectory
// 的实现；角色为小集合，按页上限循环取全）。
func (uc *RoleUsecase) ListRoleRefs(ctx context.Context) (ids, names, codes []string, err error) {
	roles, err := uc.All(ctx)
	if err != nil {
		return nil, nil, nil, err
	}
	for _, r := range roles {
		ids, names, codes = append(ids, r.ID), append(names, r.Name), append(codes, r.Code)
	}
	return ids, names, codes, nil
}

func (uc *RoleUsecase) List(ctx context.Context, filter RoleFilter, page, pageSize int64) ([]*Role, int64, error) {
	page, pageSize = paging.Normalize(page, pageSize)
	return uc.reader.ListRoles(ctx, filter, page, pageSize)
}
