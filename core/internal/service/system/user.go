// Package service 实现 proto 生成的服务接口：只做参数编排、模型转换与错误透传，
// 业务规则全部收敛在 biz（禁止 import internal/data 与任何驱动）。
package service

import (
	"context"
	"slices"
	"strings"

	v1 "github.com/lanyulei/reborn/backend/core/api/system/v1"
	biz "github.com/lanyulei/reborn/backend/core/internal/biz/system"

	"google.golang.org/protobuf/types/known/timestamppb"
)

// UserService 实现 api/system/v1 生成的 UserServiceServer。
type UserService struct {
	uc    *biz.UserUsecase
	depts *biz.DeptUsecase
	// mfa 登录二次验证：用户详情 / 列表回填是否已开启、管理员重置；nil（测试装配未提供）时不回填、重置不可用。
	mfa *biz.MfaUsecase
}

// NewUserService new a UserService；depts 用于用户详情/列表批量填充所属部门，mfa 用于二次验证状态与重置。
func NewUserService(uc *biz.UserUsecase, depts *biz.DeptUsecase, mfa *biz.MfaUsecase) *UserService {
	return &UserService{uc: uc, depts: depts, mfa: mfa}
}

// CreateUser implements proto UserService/CreateUser：创建超管账号须由超管
// 操作（见 requireAdmin）。
func (s *UserService) CreateUser(ctx context.Context, req *v1.CreateUserRequest) (*v1.CreateUserResponse, error) {
	if req.GetIsAdmin() {
		operator, err := UserIDFromContext(ctx)
		if err != nil {
			return nil, err
		}
		if err := s.requireAdmin(ctx, operator); err != nil {
			return nil, err
		}
	}
	status := biz.StatusEnabled
	if req.Status != nil {
		status = *req.Status
	}
	user, err := s.uc.Create(ctx, &biz.User{
		Username: req.GetUsername(),
		Password: req.GetPassword(),
		Nickname: req.GetNickname(),
		Email:    req.GetEmail(),
		Phone:    req.GetPhone(),
		Gender:   req.GetGender(),
		IsAdmin:  req.GetIsAdmin(),
		Status:   status,
		Depts:    toDeptAssignment(req.GetDepts()),
	})
	if err != nil {
		return nil, err
	}
	resp := &v1.CreateUserResponse{User: toProtoUser(user)}
	if req.GetDepts() != nil {
		// 建号时指定了部门：回填所属部门，免二次查询。
		if err := s.fillDepts(ctx, []*v1.User{resp.User}); err != nil {
			return nil, err
		}
	}
	return resp, nil
}

// UpdateUser implements proto UserService/UpdateUser：携带 is_admin 时走
// 超管标记变更守卫（仅超管可授予/撤销，且不能改自己的）；修改超管账号的
// 资料须由超管操作（否则持「编辑用户」权限者可改超管邮箱/手机号）；其余
// 不受限（用户可改自己的昵称等）。
func (s *UserService) UpdateUser(ctx context.Context, req *v1.UpdateUserRequest) (*v1.UpdateUserResponse, error) {
	// 路径里的 ID 统一成小写：UUID 大小写不敏感（库里是小写），守卫按字符串比较，否则同一账号的
	// 大写写法会被当成另一个人（超管借此可绕过「不能改自己的 is_admin」）。
	id := strings.ToLower(req.GetId())
	if err := s.guardMutation(ctx, id, false); err != nil {
		return nil, err
	}
	if req.IsAdmin != nil {
		if err := s.guardAdminFlagChange(ctx, id, req.GetIsAdmin()); err != nil {
			return nil, err
		}
	}
	upd := biz.UserUpdate{
		Nickname: req.Nickname,
		Email:    req.Email,
		Phone:    req.Phone,
		Gender:   req.Gender,
		IsAdmin:  req.IsAdmin,
		Depts:    toDeptAssignment(req.GetDepts()),
	}
	if err := s.uc.Update(ctx, id, upd); err != nil {
		return nil, err
	}
	return &v1.UpdateUserResponse{}, nil
}

// UpdateUserStatus implements proto UserService/UpdateUserStatus：不能停用
// 自己；停用超管须由超管操作。
func (s *UserService) UpdateUserStatus(ctx context.Context, req *v1.UpdateUserStatusRequest) (*v1.UpdateUserStatusResponse, error) {
	if err := s.guardMutation(ctx, req.GetId(), true); err != nil {
		return nil, err
	}
	if err := s.uc.UpdateStatus(ctx, req.GetId(), req.GetStatus()); err != nil {
		return nil, err
	}
	return &v1.UpdateUserStatusResponse{}, nil
}

// ResetUserPassword implements proto UserService/ResetUserPassword：重置
// 超管密码须由超管操作（否则持「重置密码」权限者可接管超管账号）；不接受对
// 本人操作——改自己的密码走 AuthService/ChangeMyPassword，必须核对现密码。
// 非超管还只能重置「权限不高于自己」的账号（见 guardResetCeiling）。
func (s *UserService) ResetUserPassword(ctx context.Context, req *v1.ResetUserPasswordRequest) (*v1.ResetUserPasswordResponse, error) {
	if err := s.guardMutation(ctx, req.GetId(), true); err != nil {
		return nil, err
	}
	operator, err := UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	if err := s.guardResetCeiling(ctx, operator, req.GetId()); err != nil {
		return nil, err
	}
	if err := s.uc.ResetPassword(ctx, req.GetId(), req.GetPassword()); err != nil {
		return nil, err
	}
	return &v1.ResetUserPasswordResponse{}, nil
}

// ResetUserMfa implements proto UserService/ResetUserMfa：清除目标用户的全部二次验证并登出其会话。
// 守卫与重置密码完全相同——重置二次验证同样是「降低他人账号的登录保护」：不接受对本人操作（本人在账号设置里凭
// 现有验证方式管理）；重置超管须由超管操作；非超管只能重置「权限不高于自己」的账号。
func (s *UserService) ResetUserMfa(ctx context.Context, req *v1.ResetUserMfaRequest) (*v1.ResetUserMfaResponse, error) {
	if s.mfa == nil {
		return nil, biz.ErrMfaUnavailable
	}
	if err := s.guardMutation(ctx, req.GetId(), true); err != nil {
		return nil, err
	}
	operator, err := UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	if err := s.guardResetCeiling(ctx, operator, req.GetId()); err != nil {
		return nil, err
	}
	if err := s.mfa.Reset(ctx, req.GetId()); err != nil {
		return nil, err
	}
	return &v1.ResetUserMfaResponse{}, nil
}

// guardResetCeiling 非超管只能重置「权限不高于自己」的账号的密码：目标用户持有的角色必须全部
// 是操作者自己也持有的。否则持「重置密码」权限的角色可以重置权限更高的用户（如容器平台管理员）
// 的密码，再用对方的身份登录——绕开 guardRoleBinding 的全部上限守卫。超管不受限。
func (s *UserService) guardResetCeiling(ctx context.Context, operator, targetID string) error {
	admin, err := s.uc.IsAdminUser(ctx, operator)
	if err != nil || admin {
		return err
	}
	held, err := s.uc.ListRoles(ctx, operator)
	if err != nil {
		return err
	}
	current, err := s.uc.ListRoles(ctx, targetID)
	if err != nil {
		return err
	}
	owned := make(map[string]struct{}, len(held))
	for _, r := range held {
		owned[strings.ToLower(r.ID)] = struct{}{}
	}
	for _, r := range current {
		if _, ok := owned[strings.ToLower(r.ID)]; !ok {
			return v1.ErrorPermissionDenied("cannot reset the password of a user who holds roles you do not hold")
		}
	}
	return nil
}

// DeleteUser implements proto UserService/DeleteUser：不能删除自己；删除
// 超管须由超管操作。
func (s *UserService) DeleteUser(ctx context.Context, req *v1.DeleteUserRequest) (*v1.DeleteUserResponse, error) {
	if err := s.guardMutation(ctx, req.GetId(), true); err != nil {
		return nil, err
	}
	if err := s.uc.Delete(ctx, req.GetId()); err != nil {
		return nil, err
	}
	return &v1.DeleteUserResponse{}, nil
}

// GetUser implements proto UserService/GetUser.
func (s *UserService) GetUser(ctx context.Context, req *v1.GetUserRequest) (*v1.GetUserResponse, error) {
	user, err := s.uc.Get(ctx, req.GetId())
	if err != nil {
		return nil, err
	}
	resp := &v1.GetUserResponse{User: toProtoUser(user)}
	if err := s.fillDepts(ctx, []*v1.User{resp.User}); err != nil {
		return nil, err
	}
	return resp, nil
}

// ListUsers implements proto UserService/ListUsers.
func (s *UserService) ListUsers(ctx context.Context, req *v1.ListUsersRequest) (*v1.ListUsersResponse, error) {
	filter := biz.UserFilter{
		Keyword:         req.GetKeyword(),
		Status:          req.Status,
		DeptID:          req.GetDeptId(),
		IncludeSubDepts: req.GetIncludeSubDepts(),
	}
	users, total, err := s.uc.List(ctx, filter, req.GetPage(), int64(req.GetPageSize()))
	if err != nil {
		return nil, err
	}
	resp := &v1.ListUsersResponse{
		Items: make([]*v1.User, 0, len(users)),
		Total: total,
	}
	for _, u := range users {
		resp.Items = append(resp.Items, toProtoUser(u))
	}
	if err := s.fillDepts(ctx, resp.Items); err != nil {
		return nil, err
	}
	return resp, nil
}

// fillDepts 批量回填用户所属部门与是否已开启二次验证（各一条查询，无逐用户 N+1）。
func (s *UserService) fillDepts(ctx context.Context, users []*v1.User) error {
	if len(users) == 0 {
		return nil
	}
	ids := make([]string, 0, len(users))
	for _, u := range users {
		ids = append(ids, u.GetId())
	}
	depts, err := s.depts.UserDepts(ctx, ids)
	if err != nil {
		return err
	}
	for _, u := range users {
		u.Depts = toProtoUserDepts(depts[u.GetId()])
	}
	if s.mfa == nil {
		return nil
	}
	enabled, err := s.mfa.EnabledUsers(ctx, ids)
	if err != nil {
		return err
	}
	for _, u := range users {
		u.MfaEnabled = enabled[u.GetId()]
	}
	return nil
}

// BindUserRoles implements proto UserService/BindUserRoles：非超管只能授予
// 自己已持有的角色（见 guardRoleBinding）。
func (s *UserService) BindUserRoles(ctx context.Context, req *v1.BindUserRolesRequest) (*v1.BindUserRolesResponse, error) {
	if err := s.guardRoleBinding(ctx, req.GetId(), req.GetRoleIds()); err != nil {
		return nil, err
	}
	if err := s.uc.BindRoles(ctx, req.GetId(), req.GetRoleIds()); err != nil {
		return nil, err
	}
	return &v1.BindUserRolesResponse{}, nil
}

// ListUserRoles implements proto UserService/ListUserRoles.
func (s *UserService) ListUserRoles(ctx context.Context, req *v1.ListUserRolesRequest) (*v1.ListUserRolesResponse, error) {
	roles, err := s.uc.ListRoles(ctx, req.GetId())
	if err != nil {
		return nil, err
	}
	resp := &v1.ListUserRolesResponse{Items: make([]*v1.Role, 0, len(roles))}
	for _, r := range roles {
		resp.Items = append(resp.Items, toProtoRole(r))
	}
	return resp, nil
}

// guardMutation 是用户管理写操作的操作者侧守卫（身份来自传输层 claims，
// 故在 service 层判定；RBAC 中间件只回答「有没有该接口权限」，回答不了
// 「对谁」）：
//   - selfForbidden 时禁止以自己为目标（ErrUserSelfOperation）——否则唯一
//     超管可把自己停用/删除，系统无人可登录；
//   - 目标是超管时操作者须为超管（PERMISSION_DENIED）——否则仅持用户管理
//     接口权限的普通角色可删除/停用/接管全部超管账号。
//
// 目标不存在返回 ErrUserNotFound（与原写路径同码）。
func (s *UserService) guardMutation(ctx context.Context, targetID string, selfForbidden bool) error {
	operator, err := UserIDFromContext(ctx)
	if err != nil {
		return err
	}
	target, err := s.uc.Get(ctx, targetID)
	if err != nil {
		return err
	}
	if selfForbidden && target.ID == operator {
		return biz.ErrUserSelfOperation
	}
	if target.IsAdmin {
		return s.requireAdmin(ctx, operator)
	}
	return nil
}

// guardRoleBinding 角色绑定守卫：非超管只能授予自己已持有的角色（否则持
// 「绑定用户角色」权限者可把任意高权限角色绑给自己，整体绕过 RBAC）。
// 目标用户已绑定的角色可原样保留（不算新授予）；解绑不受限。超管不受限。
func (s *UserService) guardRoleBinding(ctx context.Context, targetID string, roleIDs []string) error {
	operator, err := UserIDFromContext(ctx)
	if err != nil {
		return err
	}
	admin, err := s.uc.IsAdminUser(ctx, operator)
	if err != nil || admin {
		return err
	}
	held, err := s.uc.ListRoles(ctx, operator)
	if err != nil {
		return err
	}
	// 没有目标用户时只允许授予操作者自己持有的角色。
	var current []*biz.Role
	if targetID != "" {
		current, err = s.uc.ListRoles(ctx, targetID)
		if err != nil {
			return err
		}
	}
	// 角色 ID 的 UUID 大小写不敏感（库里是小写）：按原样比较会把大写写法误判成「未持有」。
	allowed := func(id string) bool {
		return slices.ContainsFunc(held, func(r *biz.Role) bool { return strings.EqualFold(r.ID, id) }) ||
			slices.ContainsFunc(current, func(r *biz.Role) bool { return strings.EqualFold(r.ID, id) })
	}
	for _, id := range roleIDs {
		if !allowed(id) {
			return v1.ErrorPermissionDenied("cannot grant a role you do not hold")
		}
	}
	return nil
}

// guardAdminFlagChange 守卫 is_admin 标记变更：仅超管可授予/撤销（否则持
// 「编辑用户」权限者可把自己提升为超管，整体绕过 RBAC）；不能改自己的
// 标记（唯一超管自我降级即锁死系统）——值未变化的自我提交放行，便于
// 前端整表单回填。
func (s *UserService) guardAdminFlagChange(ctx context.Context, targetID string, isAdmin bool) error {
	operator, err := UserIDFromContext(ctx)
	if err != nil {
		return err
	}
	if err := s.requireAdmin(ctx, operator); err != nil {
		return err
	}
	if strings.EqualFold(targetID, operator) {
		target, err := s.uc.Get(ctx, targetID)
		if err != nil {
			return err
		}
		if target.IsAdmin != isAdmin {
			return biz.ErrUserSelfOperation
		}
	}
	return nil
}

// requireAdmin 要求操作者为超管；操作者不存在按仓储错误透传（fail closed）。
func (s *UserService) requireAdmin(ctx context.Context, operator string) error {
	admin, err := s.uc.IsAdminUser(ctx, operator)
	if err != nil {
		return err
	}
	if !admin {
		return v1.ErrorPermissionDenied("only administrators may manage administrator accounts")
	}
	return nil
}

// toProtoUser 将领域模型（DO）显式转换为 proto 实体；不含密码字段。
func toProtoUser(u *biz.User) *v1.User {
	if u == nil {
		return nil
	}
	return &v1.User{
		Id:         u.ID,
		Username:   u.Username,
		Nickname:   u.Nickname,
		Email:      u.Email,
		Phone:      u.Phone,
		Gender:     u.Gender,
		IsAdmin:    u.IsAdmin,
		Status:     u.Status,
		Avatar:     u.Avatar,
		MfaEnabled: u.MfaEnabled,
		Machine:    u.Machine,
		CreateTime: timestamppb.New(u.CreateTime),
		UpdateTime: timestamppb.New(u.UpdateTime),
	}
}
