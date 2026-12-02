package data

import (
	"context"
	"errors"
	"fmt"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/monitor"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	"github.com/lanyulei/reborn/backend/core/internal/pkg/txrun"
	"github.com/lanyulei/reborn/backend/kit/dbx"
	mc "github.com/lanyulei/reborn/backend/kit/monitorcontract"
)

var _ biz.ActionRepo = (*actionRepo)(nil)

// actionRepo 事件动作仓储。引擎写入行，core 只改 status / attempts / next_time / last_error / done_time
// （迁移 0076 的列级授权）。
type actionRepo struct {
	data *basedata.Data
}

// NewActionRepo new an actionRepo.
func NewActionRepo(data *basedata.Data) *actionRepo { return &actionRepo{data: data} }

// actionQueue 动作表的租约队列 SQL（kit/dbx.LeaseQueue）。
var actionQueue = dbx.LeaseQueue{Table: "monitor_alert_action", Pending: mc.ActionPending}

// Claim implements biz.ActionRepo。单条语句：行锁 + SKIP LOCKED 选出到期的待执行动作，尝试次数 +1 并把
// next_time 推到租约之后——语句结束即释放行锁，执行期间靠 next_time 挡住别的实例。走
// idx_monitor_alert_action_pending (next_time) WHERE status = 1。
// slow 选车道：只领 AI 摘要，或只领其余的动作；工单追加记录要等同一事件的建单动作结束。
func (r *actionRepo) Claim(ctx context.Context, slow bool, limit int, lease time.Duration) ([]*biz.AlertAction, error) {
	rows, err := actionQueue.Claim(ctx, r.data.Pool, limit, lease, "t.id::text, t.alert_id::text, t.kind, t.payload, t.attempts",
		fmt.Sprintf(`(p.kind = $5) = $6 AND NOT (p.kind = $3 AND EXISTS (
		   SELECT 1 FROM monitor_alert_action w WHERE w.alert_id = p.alert_id AND w.kind = $4 AND w.status = %d))`, mc.ActionPending),
		mc.ActionTicketNote, mc.ActionTicket, mc.ActionAISummary, slow)
	if err != nil {
		return nil, fmt.Errorf("claim monitor alert actions: %w", err)
	}
	defer rows.Close()
	items := make([]*biz.AlertAction, 0, limit)
	for rows.Next() {
		var a biz.AlertAction
		var payload []byte
		if err := rows.Scan(&a.ID, &a.AlertID, &a.Kind, &payload, &a.Attempts); err != nil {
			return nil, fmt.Errorf("scan monitor alert action: %w", err)
		}
		if err := decodeJSON(payload, &a.Payload, "alert action payload"); err != nil {
			return nil, err
		}
		items = append(items, &a)
	}
	return items, rows.Err()
}

// Renew implements biz.ActionRepo。围栏：仍是待执行且尝试次数等于领取时的值。
func (r *actionRepo) Renew(ctx context.Context, a *biz.AlertAction, lease time.Duration) (bool, error) {
	return actionQueue.Renew(ctx, r.data.Pool, a.ID, a.Attempts, lease)
}

// FinishTx implements biz.ActionRepo。同样的围栏；未命中返回 false。
func (r *actionRepo) FinishTx(ctx context.Context, tx txrun.Tx, a *biz.AlertAction, status int32, note string) (bool, error) {
	ptx, ok := basedata.PgxTx(tx)
	if !ok {
		return false, errors.New("finish monitor alert action: transaction handle is not a pgx transaction")
	}
	return actionQueue.Finish(ctx, ptx, a.ID, a.Attempts, status, note)
}

// Retry implements biz.ActionRepo。同样的围栏；未命中（已被重新领取或已终结）是空操作。
func (r *actionRepo) Retry(ctx context.Context, a *biz.AlertAction, backoff time.Duration, reason string) error {
	return actionQueue.Retry(ctx, r.data.Pool, a.ID, a.Attempts, backoff, reason)
}
