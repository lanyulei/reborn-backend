package data

import (
	"context"
	"fmt"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/agent"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	"github.com/lanyulei/reborn/backend/kit/dbx"

	"github.com/jackc/pgx/v5"
)

var _ biz.FollowupRepo = (*followupRepo)(nil)

// followupColumns 跟进事项查询列序（f 为表别名，d 为 Agent 定义），与 scanFollowup 对应。
const followupColumns = "f.id::text, f.agent_id::text, COALESCE(d.name, ''), f.run_id::text, f.root_run_id::text, f.seq, f.anchor_type, f.anchor_id, " +
	"f.note, f.due_time, f.status, COALESCE(f.fired_run_id::text, ''), f.close_reason, f.create_time"

func scanFollowup(scan func(dest ...any) error, extra ...any) (*biz.Followup, error) {
	var f biz.Followup
	dest := append([]any{
		&f.ID, &f.AgentID, &f.AgentName, &f.RunID, &f.RootRunID, &f.Seq, &f.AnchorType, &f.AnchorID, &f.Note, &f.DueTime, &f.Status,
		&f.FiredRunID, &f.CloseReason, &f.CreateTime,
	}, extra...)
	if err := scan(dest...); err != nil {
		return nil, err
	}
	return &f, nil
}

// followupRepo 跟进事项仓储的 PostgreSQL 实现（数据面只插入；这里触发、关闭、查询）。
type followupRepo struct {
	data *basedata.Data
}

// NewFollowupRepo new a followupRepo.
func NewFollowupRepo(data *basedata.Data) *followupRepo { return &followupRepo{data: data} }

// FireDue implements biz.FollowupRepo。领取时把判断所需的上下文一并读出：Agent 是否启用及其上限、来源运行的状态与结论、
// 跟进链起点的提示与创建时间、来源会话是否读过外部数据。
func (r *followupRepo) FireDue(ctx context.Context, limit int, decide func(due *biz.DueFollowup) (*biz.FollowupOutcome, error)) (int, error) {
	fired := 0
	err := dbx.WithTx(ctx, r.data.Pool, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx,
			"SELECT "+followupColumns+`,
			        COALESCE(d.enabled AND d.delete_time IS NULL, false), COALESCE(d.max_followups, 0),
			        COALESCE(o.status, ''), COALESCE(o.result, ''), COALESCE(o.chain_depth, 0), COALESCE(o.trigger_id::text, ''),
			        COALESCE(o.input_tainted, false) OR COALESCE(c.tainted, false),
			        COALESCE(o.input_untrusted, false) OR COALESCE(c.untrusted, false),
			        COALESCE(root.prompt, ''), root.create_time
			 FROM agent_followup f
			 LEFT JOIN agent_definition d ON d.id = f.agent_id
			 LEFT JOIN agent_run o ON o.id = f.run_id
			 LEFT JOIN assistant_conversation c ON c.id = o.conversation_id
			 LEFT JOIN agent_run root ON root.id = f.root_run_id
			 WHERE f.status = 'pending' AND f.due_time <= now()
			 ORDER BY f.due_time, f.id LIMIT $1 FOR UPDATE OF f SKIP LOCKED`, limit)
		if err != nil {
			return fmt.Errorf("claim due agent follow-ups: %w", err)
		}
		var dues []*biz.DueFollowup
		for rows.Next() {
			var (
				due     biz.DueFollowup
				rootAt  *time.Time
				scanErr error
			)
			f, scanErr := scanFollowup(rows.Scan, &due.AgentEnabled, &due.MaxFollowups, &due.OriginStatus, &due.OriginResult, &due.OriginChainDepth,
				&due.OriginTriggerID, &due.OriginTainted, &due.OriginUntrusted, &due.RootPrompt, &rootAt)
			if scanErr != nil {
				rows.Close()
				return fmt.Errorf("scan due agent follow-up: %w", scanErr)
			}
			due.Followup = *f
			if rootAt != nil {
				due.RootCreateTime = *rootAt
			}
			dues = append(dues, &due)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return fmt.Errorf("claim due agent follow-ups: %w", err)
		}
		for _, due := range dues {
			out, err := decide(due)
			if err != nil {
				return err
			}
			id := due.Followup.ID
			switch {
			case out.Run != nil:
				created, err := insertRun(ctx, tx, out.Run)
				if err != nil {
					return err
				}
				if !created {
					// 去重键撞上了（同一条跟进已经入队过）：按已触发收尾，不再重复入队。
					if _, err := tx.Exec(ctx, "UPDATE agent_followup SET status = 'fired', update_time = now() WHERE id = $1", id); err != nil {
						return fmt.Errorf("mark agent follow-up fired: %w", err)
					}
					continue
				}
				fired++
				if _, err := tx.Exec(ctx, "UPDATE agent_followup SET status = 'fired', fired_run_id = $2::uuid, update_time = now() WHERE id = $1", id, out.Run.ID); err != nil {
					return fmt.Errorf("mark agent follow-up fired: %w", err)
				}
			case out.Postpone > 0:
				if _, err := tx.Exec(ctx, "UPDATE agent_followup SET due_time = now() + make_interval(secs => $2::float8), update_time = now() WHERE id = $1",
					id, out.Postpone.Seconds()); err != nil {
					return fmt.Errorf("postpone agent follow-up: %w", err)
				}
			default:
				if _, err := tx.Exec(ctx, "UPDATE agent_followup SET status = $2, close_reason = $3, update_time = now() WHERE id = $1", id, out.Status, out.Reason); err != nil {
					return fmt.Errorf("close agent follow-up: %w", err)
				}
			}
		}
		return nil
	})
	return fired, err
}

// List implements biz.FollowupRepo，按到点时间倒序。
func (r *followupRepo) List(ctx context.Context, filter biz.FollowupFilter, page, pageSize int64) ([]*biz.Followup, int64, error) {
	cond := dbx.Where()
	if filter.AgentID != "" {
		cond.And("f.agent_id = ?::uuid", filter.AgentID)
	}
	if filter.Status != "" {
		cond.And("f.status = ?", filter.Status)
	}
	items := make([]*biz.Followup, 0, pageSize)
	total, err := dbx.Page(ctx, r.data.Pool, dbx.PageQuery{
		Name: "agent follow-ups", Select: followupColumns, From: "agent_followup f LEFT JOIN agent_definition d ON d.id = f.agent_id",
		CountFrom: "agent_followup f", Where: cond, Sort: dbx.Sort{"": "f.due_time DESC, f.id DESC"}, Page: page, Size: pageSize,
		Scan: func(rows pgx.Rows) error {
			f, err := scanFollowup(rows.Scan)
			if err != nil {
				return err
			}
			items = append(items, f)
			return nil
		},
	})
	if err != nil {
		return nil, 0, err
	}
	return items, total, nil
}

// Get implements biz.FollowupRepo。
func (r *followupRepo) Get(ctx context.Context, id string) (*biz.Followup, error) {
	f, err := scanFollowup(r.data.Pool.QueryRow(ctx,
		"SELECT "+followupColumns+" FROM agent_followup f LEFT JOIN agent_definition d ON d.id = f.agent_id WHERE f.id = $1", id).Scan)
	if err != nil {
		return nil, dbx.OrNotFoundf(err, biz.ErrFollowupNotFound, "get agent follow-up")
	}
	return f, nil
}

// Cancel implements biz.FollowupRepo（条件更新：只有 pending 能取消）。
func (r *followupRepo) Cancel(ctx context.Context, id, reason string) (bool, error) {
	tag, err := r.data.Pool.Exec(ctx,
		"UPDATE agent_followup SET status = 'cancelled', close_reason = $2, update_time = now() WHERE id = $1 AND status = 'pending'", id, reason)
	if err != nil {
		return false, fmt.Errorf("cancel agent follow-up: %w", err)
	}
	return tag.RowsAffected() == 1, nil
}
