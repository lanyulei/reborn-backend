package biz

import (
	"context"

	bizincident "github.com/lanyulei/reborn/backend/core/internal/biz/incident"
	bizsystem "github.com/lanyulei/reborn/backend/core/internal/biz/system"
)

// ---------------------------------------------------------------------------
// system：超管判定（Admins）与接口权限（Permissions）由 system 端口直接满足（见 ports_system.go），只剩组织目录的
// 主部门口径不同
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
