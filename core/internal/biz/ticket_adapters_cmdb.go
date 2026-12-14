package biz

import (
	"context"
	"errors"

	bizcmdb "github.com/lanyulei/reborn/backend/core/internal/biz/cmdb"
	bizticket "github.com/lanyulei/reborn/backend/core/internal/biz/ticket"
)

// ticketCITransitioner 工单动作「变更资源状态」的 cmdb 适配器：以提单人的名义、不受数据范围限制地把资源切到
// 目标状态。范围不限的理由：提单人选资源时已经按自己的可见范围校验过，审批人同意就是授权；动作在后台执行，
// 这时没有谁的会话可以套。变更历史的来源记成 ticket:<工单编号>，能从资源的历史对回工单。
type ticketCITransitioner struct {
	cis *bizcmdb.CIUsecase
}

// NewTicketCITransitioner 构造工单动作用的资源状态切换器。
func NewTicketCITransitioner(cis *bizcmdb.CIUsecase) bizticket.CITransitioner {
	return ticketCITransitioner{cis: cis}
}

// transitionRetries 并发改动引起版本冲突时重读重试的次数（冲突本身是 409，工单动作按不可能成功处理，这里先
// 自己消化掉）。
const transitionRetries = 3

// TransitionCI implements bizticket.CITransitioner。
func (a ticketCITransitioner) TransitionCI(ctx context.Context, actorUserID, source, id, to string) (string, error) {
	var lastErr error
	for range transitionRetries {
		items, err := a.cis.GetByIDs(ctx, []string{id})
		if err != nil {
			return "", err
		}
		if len(items) == 0 {
			return "", bizcmdb.ErrCINotFound
		}
		cur := items[0]
		if cur.Status == to {
			return cur.ModelCode, nil
		}
		actor := bizcmdb.Actor{UserID: actorUserID, Source: source}
		_, err = a.cis.Transition(ctx, actor, bizcmdb.Scope{Unrestricted: true}, id, cur.Version, to)
		if err == nil {
			return cur.ModelCode, nil
		}
		if !errors.Is(err, bizcmdb.ErrCIVersionConflict) {
			return "", err
		}
		lastErr = err
	}
	return "", lastErr
}
