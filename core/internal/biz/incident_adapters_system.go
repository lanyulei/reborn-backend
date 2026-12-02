package biz

import (
	"context"

	incidentv1 "github.com/lanyulei/reborn/backend/core/api/incident/v1"
	bizincident "github.com/lanyulei/reborn/backend/core/internal/biz/incident"
	bizsystem "github.com/lanyulei/reborn/backend/core/internal/biz/system"
)

// ---------------------------------------------------------------------------
// system
// ---------------------------------------------------------------------------

type incidentDirectory struct {
	dir *bizsystem.DirectoryUsecase
}

// NewIncidentDirectory 构造组织目录适配器。
func NewIncidentDirectory(dir *bizsystem.DirectoryUsecase) bizincident.Directory {
	return incidentDirectory{dir: dir}
}

func (d incidentDirectory) ActiveUserIDs(ctx context.Context, ids []string) ([]string, error) {
	return d.dir.ActiveUserIDs(ctx, ids)
}

func (d incidentDirectory) UserNames(ctx context.Context, ids []string) (map[string]string, error) {
	return d.dir.UserNames(ctx, ids)
}

// PrimaryDept implements bizincident.Directory：没有主部门时取第一个部门。
func (d incidentDirectory) PrimaryDept(ctx context.Context, userID string) (string, error) {
	primary, all, err := d.dir.PrimaryDept(ctx, userID)
	if err != nil {
		return "", err
	}
	if primary == "" && len(all) > 0 {
		return all[0], nil
	}
	return primary, nil
}

type incidentAdmins struct {
	authz *bizsystem.AuthzUsecase
}

// NewIncidentAdmins 构造超级管理员判定器。
func NewIncidentAdmins(authz *bizsystem.AuthzUsecase) bizincident.Admins {
	return incidentAdmins{authz: authz}
}

func (a incidentAdmins) IsAdmin(ctx context.Context, userID string) (bool, error) {
	isAdmin, _, err := a.authz.EnabledRoleIDs(ctx, userID)
	return isAdmin, err
}

// incidentAccounts 把 system 域的账号类型判定适配为故障域的 Accounts（Agent 建议能否申请自动通过）。
type incidentAccounts struct {
	users *bizsystem.UserUsecase
}

// NewIncidentAccounts 构造账号类型判定适配器。
func NewIncidentAccounts(users *bizsystem.UserUsecase) bizincident.Accounts {
	return incidentAccounts{users: users}
}

// IsMachine implements bizincident.Accounts.
func (a incidentAccounts) IsMachine(ctx context.Context, userID string) (bool, error) {
	return a.users.IsMachine(ctx, userID)
}

type incidentPermissions struct {
	authz *bizsystem.AuthzUsecase
}

// NewIncidentPermissions 构造接口权限判定器（操作码与授权中间件同一口径）。
func NewIncidentPermissions(authz *bizsystem.AuthzUsecase) bizincident.Permissions {
	return incidentPermissions{authz: authz}
}

func (p incidentPermissions) CanReadIncidents(ctx context.Context, userID string) (bool, error) {
	return p.authz.Allowed(ctx, userID, bizsystem.OperationCode(incidentv1.OperationIncidentServiceGetIncident))
}
