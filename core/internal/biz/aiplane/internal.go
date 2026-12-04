package aiplane

import (
	"context"
	"slices"

	"github.com/lanyulei/reborn/backend/kit/aicontract"
	"github.com/lanyulei/reborn/backend/kit/planeid"

	kerrors "github.com/go-kratos/kratos/v3/errors"
	"github.com/google/uuid"
)

// core 对数据面开放的内部接口（/internal/v1/plane/*）的策略：调用方须是数据面（身份头 Service=ai）。

// requirePlane 内部接口的调用方必须是数据面。
func requirePlane(id planeid.Identity) error {
	if !id.IsService() || id.Service != aicontract.ServiceAI {
		return ErrIdentity
	}
	return nil
}

// Actor 账号描述与可用工具（数据面按账号查询：工具范围、是否超管、菜单权限）。
func (uc *PlaneUsecase) Actor(ctx context.Context, id planeid.Identity, req aicontract.ActorRequest) (*aicontract.ActorResponse, error) {
	if err := requirePlane(id); err != nil {
		return nil, err
	}
	if !validID(req.UserID) {
		return nil, ErrInvalidArgument
	}
	acc, err := uc.d.Accounts.Describe(ctx, req.UserID)
	if err != nil {
		return nil, err
	}
	if acc == nil {
		return &aicontract.ActorResponse{}, nil
	}
	out := &aicontract.ActorResponse{Exists: true, Username: acc.Username, Nickname: acc.Nickname, IsAdmin: acc.IsAdmin, Enabled: acc.Enabled}
	if acc.IsAdmin {
		out.HasMenu = req.Menu != ""
		return out, nil
	}
	codes, err := uc.d.Authz.EffectiveOperations(ctx, req.UserID)
	if err != nil {
		return nil, err
	}
	out.AllowedTools = uc.d.Catalog.NamesForCodes(codes)
	if req.Menu != "" {
		menus, _, err := uc.d.Authz.EffectiveGrants(ctx, req.UserID)
		if err != nil {
			return nil, err
		}
		out.HasMenu = slices.Contains(menus, req.Menu)
	}
	return out, nil
}

func clip(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n]
}

// validID 内部接口里的对象 ID 必须是 UUID（数据层以 ::uuid 比较，畸形值会变成 500）。
func validID(id string) bool {
	_, err := uuid.Parse(id)
	return err == nil
}

func isNotFound(err error) bool {
	e := kerrors.FromError(err)
	return e != nil && e.Code == 404
}
