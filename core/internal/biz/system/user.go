package biz

import (
	"context"
	stderrors "errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/lanyulei/reborn/backend/kit/auditevent"
	"github.com/lanyulei/reborn/backend/kit/idgen"
	"github.com/lanyulei/reborn/backend/kit/paging"
	"github.com/lanyulei/reborn/backend/kit/throttle"
	"github.com/lanyulei/reborn/backend/kit/txrun"

	v1 "github.com/lanyulei/reborn/backend/core/api/system/v1"

	"github.com/go-kratos/kratos/v3/errors"
)

// 用户状态常量，与库表契约对齐；0 非法（proto3 默认值，防「未设置」歧义）。
const (
	// StatusEnabled 可用：正常使用。
	StatusEnabled int32 = 1
	// StatusDisabled 停用：管理员停用账号。
	StatusDisabled int32 = 2
	// StatusPaused 暂停：临时暂停（如长假）。
	StatusPaused int32 = 3
	// StatusResigned 离职：账号归档。
	StatusResigned int32 = 4
)

// 角色状态常量（角色仅启用/停用两态）。
const (
	// RoleStatusDisabled 停用。
	RoleStatusDisabled int32 = 0
	// RoleStatusEnabled 启用。
	RoleStatusEnabled int32 = 1
)

// 性别取值（gender 为字符串契约，集合在 proto validate 层强制）。
const (
	// GenderMale 男性。
	GenderMale = "male"
	// GenderFemale 女性。
	GenderFemale = "female"
	// GenderUnknown 未知。
	GenderUnknown = "unknown"
)

// User 是用户领域模型（DO）；与 proto 实体、data 层 PO 显式转换，禁止跨层直传。
// Password 仅在创建/重置链路携带：入参为明文，由用例替换为 Argon2id PHC 串后落库；
// 除认证链路经 UserReader.GetUserByUsername 取哈希校验外，任何读路径不得回填该字段。
// Email/Phone 空串表示未填写，data 层落库为 NULL。
type User struct {
	ID       string
	Username string
	Password string
	Nickname string
	Email    string
	Phone    string
	Gender   string
	IsAdmin  bool
	Status   int32
	// Avatar 头像地址；空 = 未设置。
	Avatar string
	// PasswordChangeRequired 口令仍是迁移预置的初始口令（见 PresetAdminPasswordHash）。只由认证链路
	// （AuthUsecase.Login / Profile）回填，其余读路径恒为 false；纯提示，不参与任何放行判定。
	PasswordChangeRequired bool
	// MfaEnabled 是否已开启登录二次验证；MfaEnrollmentRequired 部署要求开启而还没有开启。两项都只由认证链路
	// （AuthUsecase.Login / Profile、外部登录、MfaUsecase.CompleteLogin）回填，其余读路径恒为 false；纯提示，
	// 拦截由授权链路上的 MfaGate.Required 现查库判定。
	MfaEnabled            bool
	MfaEnrollmentRequired bool
	// PasswordStamp 当前口令的指纹（见 PasswordStamp 函数）：只由按 ID 的读路径（UserReader.GetUser）回填，
	// 供授权判定与刷新令牌换发比对 / 绑定访问令牌；不是口令也不是哈希，不对外输出。
	PasswordStamp string
	// Machine 机器账号（迁移 0197 起的种子标记，不经接口授予）：不能交互登录、只以委托令牌活动，
	// 没有可失窃的第二因子——强制二次验证（security.mfa.require）对它不适用，见 MfaGate。
	Machine bool
	// Depts 所属部门：仅创建链路携带（与建号同事务写入）；读路径不回填，
	// 所属部门经 DeptUsecase.UserDepts 批量查询。
	Depts      *UserDeptAssignment
	CreateTime time.Time
	UpdateTime time.Time
}

// UserFilter 是用户列表过滤条件；Status 为 nil 表示不过滤。DeptID 非空时只
// 返回属于该部门的用户，IncludeSubDepts 同时包含其全部下级部门的用户。
// NameOnly 时 Keyword 只匹配登录名/昵称（最小披露的查询面不得经关键字探测
// 邮箱、手机号是否存在）。
type UserFilter struct {
	Keyword string
	// Exact 为真时 Keyword 按用户名 / 邮箱精确匹配（不区分大小写），而不是模糊包含；供外部账号映射用。
	Exact           bool
	NameOnly        bool
	Status          *int32
	DeptID          string
	IncludeSubDepts bool
}

// UserUpdate 是用户部分更新；nil 字段不更新。
// PasswordHash 仅由 ResetPassword 用例填充（Argon2id PHC 串），不接收明文。
type UserUpdate struct {
	Nickname     *string
	Email        *string
	Phone        *string
	Gender       *string
	IsAdmin      *bool
	Status       *int32
	PasswordHash *string
	Avatar       *string
	// Depts 非 nil 时整组替换所属部门（与资料更新同事务）。
	Depts *UserDeptAssignment
}

// 用户域哨兵错误：跨层业务错误统一携带 Kratos code/reason，
// reason 与 api/system/v1 的 ErrorReason 枚举对齐（单一事实来源）。
var (
	// ErrUserNotFound 目标用户不存在。
	ErrUserNotFound = errors.NotFound(v1.ErrorReason_USER_NOT_FOUND.String(), "user not found")
	// ErrUserExists 用户名已被占用。
	ErrUserExists = errors.Conflict(v1.ErrorReason_USER_EXISTS.String(), "username already exists")
	// ErrUserEmailExists 邮箱已被占用。
	ErrUserEmailExists = errors.Conflict(v1.ErrorReason_USER_EMAIL_EXISTS.String(), "email already exists")
	// ErrUserPhoneExists 手机号已被占用。
	ErrUserPhoneExists = errors.Conflict(v1.ErrorReason_USER_PHONE_EXISTS.String(), "phone already exists")
	// ErrUserSelfOperation 不允许对当前登录账号自身执行停用/删除/变更超管
	// 标记（防止操作者把自己锁在系统之外）；判定在 service 层（需传输层
	// 身份），哨兵在此定义以统一 reason 事实源。
	ErrUserSelfOperation = errors.BadRequest(v1.ErrorReason_USER_SELF_OPERATION.String(), "operation on current user is not allowed")
	// ErrPasswordMismatch 自助修改密码时现密码不正确（400：已认证的自助接口，不用 401 以免客户端当作令牌失效）。
	ErrPasswordMismatch = errors.BadRequest(v1.ErrorReason_PASSWORD_MISMATCH.String(), "current password is incorrect")
)

// UserReader 是用户只读仓储接口，由 data 层实现（依赖倒置）。
type UserReader interface {
	// GetUser 按 ID 查询未删除用户，不返回密码（只回填口令指纹 PasswordStamp）；不存在返回 ErrUserNotFound。
	GetUser(ctx context.Context, id string) (*User, error)
	// GetUserByUsername 按用户名查询未删除用户，出参包含 password 哈希 ——
	// 全部读路径中的唯一例外，仅供认证链路（AuthUsecase.Login）消费；
	// 调用方禁止透传、落日志或回填到任何对外出参。
	GetUserByUsername(ctx context.Context, username string) (*User, error)
	// ListUsers 分页查询未删除用户；page 从 1 起，pageSize 上限 100，按创建时间倒序。
	ListUsers(ctx context.Context, filter UserFilter, page, pageSize int64) ([]*User, int64, error)
}

// UserWriter 是用户写仓储接口，由 data 层实现（依赖倒置）。
type UserWriter interface {
	// CreateUser 创建用户；username/email/phone 冲突分别返回对应哨兵错误。
	CreateUser(ctx context.Context, user *User) error
	// CreateUserWithRoles 创建用户并在同一事务内写入其角色绑定（roleIDs 可空）
	// 与所属部门（user.Depts 非 nil 时；部门不存在返回 ErrDeptNotFound）：
	// 任一步失败整体回滚，不留下「已建号但缺默认角色」的半成品。冲突哨兵同 CreateUser。
	CreateUserWithRoles(ctx context.Context, user *User, roleIDs []string) error
	// UpdateUser 按 ID 部分更新未删除用户（upd.Depts 非 nil 时同事务整组替换
	// 所属部门，部门不存在返回 ErrDeptNotFound）；不存在返回 ErrUserNotFound。
	UpdateUser(ctx context.Context, id string, upd UserUpdate) error
	// DeleteUser 软删用户并同事务物理删除其全部角色绑定、刷新令牌、部门归属与
	// 部门负责人身份；不存在返回 ErrUserNotFound。
	DeleteUser(ctx context.Context, id string) error
}

// UserUsecase 是用户用例：承载业务规则与事务边界。tokens 用于账号安全态
// 变更（重置密码/停用/撤销超管）时吊销该用户全部刷新令牌——否则持有旧
// refresh token 的会话可在 refresh_ttl 内无限续期，管理动作形同虚设。
type UserUsecase struct {
	reader     UserReader
	writer     UserWriter
	roles      UserRoleRepo
	roleReader RoleReader
	hasher     *PasswordHasher
	tokens     RefreshTokenWriter
	// pwdFailures / pwdGate 自助改密的按用户限量（见 ChangeMyPassword）。
	pwdFailures *throttle.Window
	pwdGate     *throttle.Gate
	// trail 变更记录（见 auditTrail）。
	trail auditTrail
}

// 自助改密的限量参数（纯内存、单实例口径，与登录限速同一量级）：现密码一分钟内错 5 次，该窗口内不再校验；
// 同一用户同时只做一次口令派生，另外至多 2 个在闸前等，再多的直接 429。
const (
	changePasswordMaxFailures = 5
	changePasswordMaxQueued   = 2
)

// ErrPasswordChangeThrottled 自助改密被限量（429，reason 与登录限速同口径）。
var ErrPasswordChangeThrottled = errors.New(429, "RATELIMIT", "too many password change attempts, please try again later")

// UserDeps 用户用例的依赖（wire.Struct 填充）。
type UserDeps struct {
	Reader     UserReader
	Writer     UserWriter
	Roles      UserRoleRepo
	RoleReader RoleReader
	Hasher     *PasswordHasher
	Tokens     RefreshTokenWriter
	// Txs 写变更记录（audit_event）用的事务管理器；nil = 不记变更记录。
	Txs txrun.Manager
}

// NewUserUsecase new a UserUsecase.
func NewUserUsecase(d UserDeps) *UserUsecase {
	return &UserUsecase{
		reader: d.Reader, writer: d.Writer, roles: d.Roles, roleReader: d.RoleReader, hasher: d.Hasher, tokens: d.Tokens,
		pwdFailures: throttle.NewWindow(throttle.WindowOptions{MaxFailures: changePasswordMaxFailures}),
		pwdGate:     throttle.NewGate(throttle.GateOptions{MaxInflight: 1, MaxQueued: changePasswordMaxQueued}),
		trail:       auditTrail{txs: d.Txs},
	}
}

// Create 创建用户：生成 ID、解码密码（b64$/明文）、哈希、填充审计时间后落库
// （与内置角色绑定同事务）；
// 返回出参不含密码。
func (uc *UserUsecase) Create(ctx context.Context, user *User) (*User, error) {
	id, err := idgen.NewID()
	if err != nil {
		return nil, err
	}
	plain, err := decodePassword(user.Password)
	if err != nil {
		return nil, err
	}
	hash, err := uc.hasher.Hash(plain)
	if err != nil {
		return nil, fmt.Errorf("hash password: %w", err)
	}
	if user.Depts != nil {
		depts, err := user.Depts.normalized()
		if err != nil {
			return nil, err
		}
		user.Depts = &depts
	}
	now := time.Now().UTC()
	user.ID = id
	user.Password = hash
	user.CreateTime, user.UpdateTime = now, now
	// 新建用户自动绑定全部内置角色（默认角色）；无内置角色时不写绑定。
	// 建号与绑定同事务提交（仓储实现），避免绑定失败留下无默认角色的账号。
	builtin, err := uc.roleReader.ListBuiltinRoleIDs(ctx)
	if err != nil {
		return nil, err
	}
	if err := uc.writer.CreateUserWithRoles(ctx, user, builtin); err != nil {
		return nil, err
	}
	user.Password = ""
	user.Depts = nil
	uc.trail.record(ctx, auditevent.Entry{
		ObjectType: AuditObjectUser, ObjectID: user.ID, ObjectName: user.Username, Action: AuditActionCreate,
		Detail: map[string]any{"after": userAuditMap(user)},
	})
	return user, nil
}

// Update 部分更新用户资料；不存在返回 ErrUserNotFound。撤销超管标记
// （is_admin true→false）属权限收缩，落库后吊销其全部刷新令牌强制重新
// 登录（access token 剩余 ≤access_ttl 的残留窗口由 authz 实时读 is_admin
// 覆盖）。
func (uc *UserUsecase) Update(ctx context.Context, id string, upd UserUpdate) error {
	// 改动前的资料：判定是否真的撤销了超管，也是变更记录里「改动前」的来源。
	current, err := uc.reader.GetUser(ctx, id)
	if err != nil {
		return err
	}
	// 只有真正的撤销（true→false）才吊销会话：前端整表单提交会原样回填 is_admin=false，
	// 值没变的普通用户不能因为管理员改了个昵称就被踢下线。
	revoked := upd.IsAdmin != nil && !*upd.IsAdmin && current.IsAdmin
	if upd.Depts != nil {
		depts, err := upd.Depts.normalized()
		if err != nil {
			return err
		}
		upd.Depts = &depts
	}
	// 快照在写入之前取：仓储返回的对象不保证与落库后的状态无关。
	before, username := userAuditMap(current), current.Username
	if err := uc.writer.UpdateUser(ctx, id, upd); err != nil {
		return err
	}
	detail, changed := auditevent.Diff(before, applyUserUpdate(before, upd))
	if upd.Depts != nil {
		// 所属部门是整组替换，这里只留替换后的结果（改动前的归属不在用户资料里）。
		if detail == nil {
			detail = map[string]any{}
		}
		detail["depts"] = map[string]any{"dept_ids": upd.Depts.DeptIDs, "primary_dept_id": upd.Depts.PrimaryDeptID}
		changed = true
	}
	if changed {
		uc.trail.record(ctx, auditevent.Entry{
			ObjectType: AuditObjectUser, ObjectID: id, ObjectName: username, Action: AuditActionUpdate, Detail: detail,
		})
	}
	if revoked {
		return uc.revokeSessions(ctx, id)
	}
	return nil
}

// UpdateStatus 启用/禁用用户；不存在返回 ErrUserNotFound。置为非可用状态
// 时吊销其全部刷新令牌：令牌失效与账号停用同步生效（authz 同时按实时
// status 拒绝其尚未过期的 access token）。
func (uc *UserUsecase) UpdateStatus(ctx context.Context, id string, status int32) error {
	// 改动前的状态只用于变更记录（状态没变不记）：不记变更记录时不读，读失败交给下面的写入去报。
	var before *User
	if uc.trail.txs != nil {
		before, _ = uc.reader.GetUser(ctx, id)
	}
	var (
		name string
		was  int32
	)
	if before != nil {
		name, was = before.Username, before.Status
	}
	if err := uc.writer.UpdateUser(ctx, id, UserUpdate{Status: &status}); err != nil {
		return err
	}
	if before != nil && was != status {
		action := AuditActionEnable
		if status != StatusEnabled {
			action = AuditActionDisable
		}
		uc.trail.record(ctx, auditevent.Entry{
			ObjectType: AuditObjectUser, ObjectID: id, ObjectName: name, Action: action,
			Detail: map[string]any{"before": map[string]any{"status": was}, "after": map[string]any{"status": status}},
		})
	}
	if status != StatusEnabled {
		return uc.revokeSessions(ctx, id)
	}
	return nil
}

// ResetPassword 重置用户密码：解码（b64$/明文）后哈希落库，并吊销该用户
// 全部刷新令牌（账号失陷场景下重置密码必须逐出在线会话）；不存在返回
// ErrUserNotFound。此前签发的访问令牌随口令指纹改变立即失效（AuthzUsecase.PasswordChanged）。
func (uc *UserUsecase) ResetPassword(ctx context.Context, id, password string) error {
	plain, err := decodePassword(password)
	if err != nil {
		return err
	}
	hash, err := uc.hasher.Hash(plain)
	if err != nil {
		return fmt.Errorf("hash password: %w", err)
	}
	if err := uc.writer.UpdateUser(ctx, id, UserUpdate{PasswordHash: &hash}); err != nil {
		return err
	}
	uc.trail.record(ctx, auditevent.Entry{
		ObjectType: AuditObjectUser, ObjectID: id, ObjectName: uc.usernameOf(ctx, id), Action: AuditActionResetPassword,
	})
	return uc.revokeSessions(ctx, id)
}

// ChangeMyPassword 本人修改密码：核对现密码（Argon2id，等代价比较）后哈希落库，并吊销该用户全部刷新令牌
// （含当前会话在内的全部会话立即登出：此前签发的访问令牌随口令指纹改变立即失效，见
// AuthzUsecase.PasswordChanged；前端改密成功后直接回登录页）。现密码不正确返回
// ErrPasswordMismatch；不存在返回 ErrUserNotFound。管理员重置他人密码走 ResetPassword。
//
// 按用户限量（ErrPasswordChangeThrottled）：登录侧的失败限速套不到这里——拿着有效访问令牌的人（被盗令牌、
// 无人值守的会话）否则可以无限次试现密码；并发闸让一个用户同时至多占一个口令派生槽位，挤不到别人的登录。
func (uc *UserUsecase) ChangeMyPassword(ctx context.Context, id, oldPassword, newPassword string) error {
	current, err := DecodeField(oldPassword)
	if err != nil {
		return err
	}
	plain, err := decodePassword(newPassword)
	if err != nil {
		return err
	}
	if !uc.pwdFailures.Allow(id) {
		return ErrPasswordChangeThrottled
	}
	leave, err := uc.pwdGate.Enter(ctx, id)
	if stderrors.Is(err, throttle.ErrGateFull) {
		return ErrPasswordChangeThrottled
	}
	if err != nil {
		return err
	}
	defer leave()
	u, err := uc.reader.GetUser(ctx, id)
	if err != nil {
		return err
	}
	// 密码哈希只在按用户名的认证读路径上带出；这里只做比较，不外传。
	cred, err := uc.reader.GetUserByUsername(ctx, u.Username)
	if err != nil {
		return err
	}
	// 排队等槽位期间请求被放弃就不再派生（VerifyContext）；那不是「口令错误」，不计失败。
	matched, err := uc.hasher.VerifyContext(ctx, current, cred.Password)
	if err != nil {
		return err
	}
	if !matched {
		uc.pwdFailures.Fail(id)
		return ErrPasswordMismatch
	}
	hash, err := uc.hasher.Hash(plain)
	if err != nil {
		return fmt.Errorf("hash password: %w", err)
	}
	if err := uc.writer.UpdateUser(ctx, id, UserUpdate{PasswordHash: &hash}); err != nil {
		return err
	}
	uc.trail.record(ctx, auditevent.Entry{
		ObjectType: AuditObjectUser, ObjectID: id, ObjectName: u.Username, Action: AuditActionChangePassword,
	})
	return uc.revokeSessions(ctx, id)
}

// usernameOf 取用户的登录名，只用于变更记录里的对象名称：取不到（不记变更记录的夹具、读失败）返回空串，
// 不影响业务。
func (uc *UserUsecase) usernameOf(ctx context.Context, id string) string {
	if uc.trail.txs == nil {
		return ""
	}
	u, err := uc.reader.GetUser(context.WithoutCancel(ctx), id)
	if err != nil {
		return ""
	}
	return u.Username
}

// revokeSessions 吊销用户全部刷新令牌。失败返回错误：主写已提交，但令牌
// 未吊销意味着安全动作未完成，向调用方暴露以便重试（两步均幂等）。
func (uc *UserUsecase) revokeSessions(ctx context.Context, id string) error {
	if err := uc.tokens.DeleteByUser(ctx, id); err != nil {
		return fmt.Errorf("revoke refresh tokens: %w", err)
	}
	return nil
}

// Delete 软删用户并级联物理删除其角色绑定与刷新令牌；不存在返回 ErrUserNotFound。
func (uc *UserUsecase) Delete(ctx context.Context, id string) error {
	// 删除之后就读不到了：登录名先取下来，留给变更记录。
	name := uc.usernameOf(ctx, id)
	if err := uc.writer.DeleteUser(ctx, id); err != nil {
		return err
	}
	uc.trail.record(ctx, auditevent.Entry{ObjectType: AuditObjectUser, ObjectID: id, ObjectName: name, Action: AuditActionDelete})
	return nil
}

// Get 查询用户详情，出参不含密码。
func (uc *UserUsecase) Get(ctx context.Context, id string) (*User, error) {
	return uc.reader.GetUser(ctx, id)
}

// IsAdminUser 报告用户是否超级管理员（is_admin）；用户不存在返回错误
// （fail closed）。跨域窄接口实现：notify 域订阅代管校验经
// biznotify.SubscriptionAdminResolver 消费（组合根 wire.Bind 绑定本类型）。
func (uc *UserUsecase) IsAdminUser(ctx context.Context, id string) (bool, error) {
	user, err := uc.reader.GetUser(ctx, id)
	if err != nil {
		return false, err
	}
	return user.IsAdmin, nil
}

// DescribeActor 返回用户展示信息（跨域窄接口 assistant.ActorDescriber 的实现）：
// 用户不存在返回错误（fail closed）。
func (uc *UserUsecase) DescribeActor(ctx context.Context, id string) (username, nickname string, isAdmin bool, err error) {
	user, err := uc.reader.GetUser(ctx, id)
	if err != nil {
		return "", "", false, err
	}
	return user.Username, user.Nickname, user.IsAdmin, nil
}

// List 分页查询用户；分页参数先规整再委托仓储。
func (uc *UserUsecase) List(ctx context.Context, filter UserFilter, page, pageSize int64) ([]*User, int64, error) {
	page, pageSize = paging.Normalize(page, pageSize)
	return uc.reader.ListUsers(ctx, filter, page, pageSize)
}

// BindRoles 全量覆盖用户角色绑定：用户或任一角色不存在返回对应哨兵错误；
// roleIDs 为空表示清空绑定。
func (uc *UserUsecase) BindRoles(ctx context.Context, userID string, roleIDs []string) error {
	user, err := uc.reader.GetUser(ctx, userID)
	if err != nil {
		return err
	}
	// 角色 ID 统一小写去重：同一个角色以大小写不同的写法出现两次，落库会撞唯一索引、回 500。
	roleIDs = mergeRoleIDs(lowerAll(roleIDs), nil)
	if len(roleIDs) > 0 {
		found, err := uc.roleReader.ListRolesByIDs(ctx, roleIDs)
		if err != nil {
			return err
		}
		if len(found) != len(roleIDs) {
			return ErrRoleNotFound
		}
	}
	// 内置角色不可解绑：无论入参如何，落库集合始终并入全部内置角色（去重保序）。
	builtin, err := uc.roleReader.ListBuiltinRoleIDs(ctx)
	if err != nil {
		return err
	}
	before := uc.boundRoleCodes(ctx, userID)
	if err := uc.roles.BindUserRoles(ctx, userID, mergeRoleIDs(roleIDs, builtin)); err != nil {
		return err
	}
	if after := uc.boundRoleCodes(ctx, userID); before != nil && after != nil && !slices.Equal(before, after) {
		uc.trail.record(ctx, auditevent.Entry{
			ObjectType: AuditObjectUser, ObjectID: userID, ObjectName: user.Username, Action: AuditActionBindRoles,
			Detail: map[string]any{"before": map[string]any{"roles": before}, "after": map[string]any{"roles": after}},
		})
	}
	return nil
}

// boundRoleCodes 用户当前绑定的角色编码（升序），只用于变更记录：不记变更记录或读失败时返回 nil（不记）。
func (uc *UserUsecase) boundRoleCodes(ctx context.Context, userID string) []string {
	if uc.trail.txs == nil {
		return nil
	}
	roles, err := uc.roles.ListUserRoles(context.WithoutCancel(ctx), userID)
	if err != nil {
		return nil
	}
	return roleCodes(roles)
}

// mergeRoleIDs 按出现顺序去重合并两组角色 ID。
func mergeRoleIDs(a, b []string) []string {
	merged := make([]string, 0, len(a)+len(b))
	seen := make(map[string]struct{}, len(a)+len(b))
	for _, id := range slices.Concat(a, b) {
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		merged = append(merged, id)
	}
	return merged
}

// ListRoles 查询用户已绑定的角色；用户不存在返回 ErrUserNotFound。
func (uc *UserUsecase) ListRoles(ctx context.Context, userID string) ([]*Role, error) {
	if _, err := uc.reader.GetUser(ctx, userID); err != nil {
		return nil, err
	}
	return uc.roles.ListUserRoles(ctx, userID)
}

// lowerAll 全部小写（不改入参）。
func lowerAll(ids []string) []string {
	out := make([]string, len(ids))
	for i, id := range ids {
		out[i] = strings.ToLower(id)
	}
	return out
}
