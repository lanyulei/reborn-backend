package biz

import "context"

// OperationHolderReader 「持有某接口权限的用户」只读仓储接口（由 data 层实现，依赖倒置）。
type OperationHolderReader interface {
	// ListActiveUserIDsByOperations 经启用的角色被授予了任一给定权限码的可用用户（不含超级管理员），按用户 ID 排序，
	// 至多 limit 个。
	ListActiveUserIDsByOperations(ctx context.Context, operations []string, limit int) ([]string, error)
}

// OperationHolders 按接口权限找人：给「谁能审批」这类通知找收件人用（只读查询，不参与授权判定——授权判定
// 只走 Authorizer）。
type OperationHolders struct {
	repo   OperationHolderReader
	admins AdminReader
}

// NewOperationHolders new an OperationHolders。
func NewOperationHolders(repo OperationHolderReader, admins AdminReader) *OperationHolders {
	return &OperationHolders{repo: repo, admins: admins}
}

// UserIDs 被授予了任一给定权限码的可用用户，至多 limit 个。超级管理员不在其中（他们什么都能批，逐条通知是噪音）；
// 一个被授权的人都没有时才退回超级管理员，保证总有人收到。
func (h *OperationHolders) UserIDs(ctx context.Context, operations []string, limit int) ([]string, error) {
	if len(operations) == 0 || limit <= 0 {
		return nil, nil
	}
	ids, err := h.repo.ListActiveUserIDsByOperations(ctx, operations, limit)
	if err != nil || len(ids) > 0 {
		return ids, err
	}
	admins, err := h.admins.ListActiveAdminIDs(ctx)
	if err != nil {
		return nil, err
	}
	return admins[:min(len(admins), limit)], nil
}
