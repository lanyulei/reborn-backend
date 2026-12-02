package biz

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/lanyulei/reborn/backend/kit/idgen"
	"github.com/lanyulei/reborn/backend/kit/paging"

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

// 账号类型：人类账号正常登录；机器账号（运维 Agent 等无人值守调用方）没有密码、不能登录、
// 没有刷新令牌，只能被签发短期访问令牌（AuthUsecase.IssueMachineToken）。
const (
	// UserKindHuman 人。
	UserKindHuman int32 = 1
	// UserKindMachine 机器。
	UserKindMachine int32 = 2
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
	// Kind 账号类型：UserKindHuman / UserKindMachine；零值按人处理（读路径一律回填）。
	Kind int32
	// Avatar 头像地址；空 = 未设置。
	Avatar string
	// PasswordChangeRequired 口令仍是迁移预置的初始口令（见 PresetAdminPasswordHash）。只由认证链路
	// （AuthUsecase.Login / Profile）回填，其余读路径恒为 false；纯提示，不参与任何放行判定。
	PasswordChangeRequired bool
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
	Keyword         string
	NameOnly        bool
	Status          *int32
	DeptID          string
	IncludeSubDepts bool
	// Kind 账号类型过滤；nil 表示不过滤。
	Kind *int32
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
	// ErrMachineAccount 机器账号不能登录、改密码、改资料、上传头像，也不能走人类账号的编辑入口。
	ErrMachineAccount = errors.BadRequest(v1.ErrorReason_USER_MACHINE_ACCOUNT.String(), "machine account does not support this operation")
	// ErrPasswordMismatch 自助修改密码时现密码不正确（400：已认证的自助接口，不用 401 以免客户端当作令牌失效）。
	ErrPasswordMismatch = errors.BadRequest(v1.ErrorReason_PASSWORD_MISMATCH.String(), "current password is incorrect")
)

// IsMachine 报告账号是否为机器账号。
func (u *User) IsMachine() bool { return u != nil && u.Kind == UserKindMachine }

// UserReader 是用户只读仓储接口，由 data 层实现（依赖倒置）。
type UserReader interface {
	// GetUser 按 ID 查询未删除用户，不返回密码；不存在返回 ErrUserNotFound。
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
}

// NewUserUsecase new a UserUsecase.
func NewUserUsecase(reader UserReader, writer UserWriter, roles UserRoleRepo, roleReader RoleReader, hasher *PasswordHasher, tokens RefreshTokenWriter) *UserUsecase {
	return &UserUsecase{reader: reader, writer: writer, roles: roles, roleReader: roleReader, hasher: hasher, tokens: tokens}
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
	return user, nil
}

// Update 部分更新用户资料；不存在返回 ErrUserNotFound。撤销超管标记
// （is_admin true→false）属权限收缩，落库后吊销其全部刷新令牌强制重新
// 登录（access token 剩余 ≤access_ttl 的残留窗口由 authz 实时读 is_admin
// 覆盖）。
func (uc *UserUsecase) Update(ctx context.Context, id string, upd UserUpdate) error {
	if err := uc.rejectMachine(ctx, id); err != nil {
		return err
	}
	// 只有真正的撤销（true→false）才吊销会话：前端整表单提交会原样回填 is_admin=false，
	// 值没变的普通用户不能因为管理员改了个昵称就被踢下线。
	revoked := false
	if upd.IsAdmin != nil && !*upd.IsAdmin {
		was, err := uc.IsAdminUser(ctx, id)
		if err != nil {
			return err
		}
		revoked = was
	}
	if upd.Depts != nil {
		depts, err := upd.Depts.normalized()
		if err != nil {
			return err
		}
		upd.Depts = &depts
	}
	if err := uc.writer.UpdateUser(ctx, id, upd); err != nil {
		return err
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
	if err := uc.writer.UpdateUser(ctx, id, UserUpdate{Status: &status}); err != nil {
		return err
	}
	if status != StatusEnabled {
		return uc.revokeSessions(ctx, id)
	}
	return nil
}

// ResetPassword 重置用户密码：解码（b64$/明文）后哈希落库，并吊销该用户
// 全部刷新令牌（账号失陷场景下重置密码必须逐出在线会话）；不存在返回
// ErrUserNotFound。
func (uc *UserUsecase) ResetPassword(ctx context.Context, id, password string) error {
	if err := uc.rejectMachine(ctx, id); err != nil {
		return err
	}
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
	return uc.revokeSessions(ctx, id)
}

// ChangeMyPassword 本人修改密码：核对现密码（Argon2id，等代价比较）后哈希落库，并吊销该用户全部刷新令牌
// （其它在线会话一并登出；当前会话的访问令牌到期后需重新登录）。机器账号拒绝；现密码不正确返回
// ErrPasswordMismatch；不存在返回 ErrUserNotFound。管理员重置他人密码走 ResetPassword。
func (uc *UserUsecase) ChangeMyPassword(ctx context.Context, id, oldPassword, newPassword string) error {
	u, err := uc.reader.GetUser(ctx, id)
	if err != nil {
		return err
	}
	if u.IsMachine() {
		return ErrMachineAccount
	}
	current, err := DecodeField(oldPassword)
	if err != nil {
		return err
	}
	plain, err := decodePassword(newPassword)
	if err != nil {
		return err
	}
	// 密码哈希只在按用户名的认证读路径上带出；这里只做比较，不外传。
	cred, err := uc.reader.GetUserByUsername(ctx, u.Username)
	if err != nil {
		return err
	}
	if !uc.hasher.Verify(current, cred.Password) {
		return ErrPasswordMismatch
	}
	hash, err := uc.hasher.Hash(plain)
	if err != nil {
		return fmt.Errorf("hash password: %w", err)
	}
	if err := uc.writer.UpdateUser(ctx, id, UserUpdate{PasswordHash: &hash}); err != nil {
		return err
	}
	return uc.revokeSessions(ctx, id)
}

// rejectMachine 机器账号不走人类账号的资料 / 密码入口；不存在返回 ErrUserNotFound。
func (uc *UserUsecase) rejectMachine(ctx context.Context, id string) error {
	u, err := uc.reader.GetUser(ctx, id)
	if err != nil {
		return err
	}
	if u.IsMachine() {
		return ErrMachineAccount
	}
	return nil
}

// IsMachine 报告账号是否为机器账号（跨域窄接口：故障域据此判定 Agent 建议能否申请自动通过，
// Agent 域据此校验 Profile 绑定的账号）；不存在返回 ErrUserNotFound。
func (uc *UserUsecase) IsMachine(ctx context.Context, id string) (bool, error) {
	u, err := uc.reader.GetUser(ctx, id)
	if err != nil {
		return false, err
	}
	return u.IsMachine(), nil
}

// machinePasswordEntropy 机器账号占位口令的随机字节数：口令永不被使用，只为满足列非空与哈希格式。
const machinePasswordEntropy = 32

// CreateMachine 新建机器账号：没有可用口令（随机值哈希后落库，Login 对机器账号恒拒绝）、不绑内置角色
// （内置角色是给人的缺省角色），只绑调用方指定的角色（至少一个，须全部存在）。
func (uc *UserUsecase) CreateMachine(ctx context.Context, username, nickname string, roleIDs []string) (*User, error) {
	if len(roleIDs) == 0 {
		return nil, ErrRoleNotFound
	}
	found, err := uc.roleReader.ListRolesByIDs(ctx, roleIDs)
	if err != nil {
		return nil, err
	}
	if len(found) != len(roleIDs) {
		return nil, ErrRoleNotFound
	}
	id, err := idgen.NewID()
	if err != nil {
		return nil, err
	}
	secret := make([]byte, machinePasswordEntropy)
	if _, err := rand.Read(secret); err != nil {
		return nil, fmt.Errorf("generate machine secret: %w", err)
	}
	hash, err := uc.hasher.Hash(hex.EncodeToString(secret))
	if err != nil {
		return nil, fmt.Errorf("hash machine secret: %w", err)
	}
	now := time.Now().UTC()
	user := &User{
		ID: id, Username: username, Password: hash, Nickname: nickname, Gender: "unknown",
		Status: StatusEnabled, Kind: UserKindMachine, CreateTime: now, UpdateTime: now,
	}
	if err := uc.writer.CreateUserWithRoles(ctx, user, mergeRoleIDs(roleIDs, nil)); err != nil {
		return nil, err
	}
	user.Password = ""
	return user, nil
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
	return uc.writer.DeleteUser(ctx, id)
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
	if _, err := uc.reader.GetUser(ctx, userID); err != nil {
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
	return uc.roles.BindUserRoles(ctx, userID, mergeRoleIDs(roleIDs, builtin))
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
