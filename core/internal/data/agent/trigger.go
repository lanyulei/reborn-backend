package data

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/agent"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	"github.com/lanyulei/reborn/backend/kit/dbx"
	"github.com/lanyulei/reborn/backend/kit/txrun"

	"github.com/jackc/pgx/v5"
)

var _ biz.TriggerRepo = (*triggerRepo)(nil)

// triggerFilter agent_trigger.filter 的 jsonb 结构。
type triggerFilter struct {
	Severities  []int32  `json:"severities,omitempty"`
	BusinessIDs []string `json:"business_ids,omitempty"`
	// 接力触发器（kind = agent）：上游 Agent、对其结论的要求。
	SourceAgentID   string            `json:"source_agent_id,omitempty"`
	Match           map[string]string `json:"match,omitempty"`
	RequireVerified bool              `json:"require_verified,omitempty"`
}

// apply 把过滤条件填回触发器。
func (f triggerFilter) apply(t *biz.Trigger) {
	t.Severities, t.BusinessIDs = f.Severities, f.BusinessIDs
	t.SourceAgentID, t.Match, t.RequireVerified = f.SourceAgentID, f.Match, f.RequireVerified
}

// triggerColumns 触发器查询列序（t 为表别名），与 scanTrigger 对应。
const triggerColumns = "t.id::text, t.agent_id::text, t.name, t.kind, t.prompt, t.cron, t.timezone, t.next_time, t.filter, t.cooldown_seconds, " +
	"t.last_fire_time, t.enabled, COALESCE(t.create_user::text, ''), COALESCE(t.update_user::text, ''), t.create_time, t.update_time"

func scanTrigger(scan func(dest ...any) error) (*biz.Trigger, error) {
	var (
		t      biz.Trigger
		filter []byte
	)
	if err := scan(&t.ID, &t.AgentID, &t.Name, &t.Kind, &t.Prompt, &t.Cron, &t.Timezone, &t.NextTime, &filter, &t.CooldownSeconds,
		&t.LastFireTime, &t.Enabled, &t.CreateUser, &t.UpdateUser, &t.CreateTime, &t.UpdateTime); err != nil {
		return nil, err
	}
	var f triggerFilter
	if err := json.Unmarshal(filter, &f); err != nil {
		return nil, fmt.Errorf("decode filter of trigger %s: %w", t.ID, err)
	}
	f.apply(&t)
	return &t, nil
}

func encodeFilter(t *biz.Trigger) (string, error) {
	raw, err := json.Marshal(triggerFilter{
		Severities: t.Severities, BusinessIDs: t.BusinessIDs, SourceAgentID: t.SourceAgentID, Match: t.Match, RequireVerified: t.RequireVerified,
	})
	if err != nil {
		return "", fmt.Errorf("encode trigger filter: %w", err)
	}
	return string(raw), nil
}

// listTriggers 某 Agent 的触发器（创建时间升序）。
func listTriggers(ctx context.Context, q basedata.Queryer, agentID string) ([]*biz.Trigger, error) {
	rows, err := q.Query(ctx, "SELECT "+triggerColumns+" FROM agent_trigger t WHERE t.agent_id = $1 ORDER BY t.create_time, t.id", agentID)
	if err != nil {
		return nil, fmt.Errorf("list agent triggers: %w", err)
	}
	defer rows.Close()
	out := make([]*biz.Trigger, 0, 4)
	for rows.Next() {
		t, err := scanTrigger(rows.Scan)
		if err != nil {
			return nil, fmt.Errorf("scan agent trigger: %w", err)
		}
		out = append(out, t)
	}
	return out, rows.Err()
}

// triggerRepo 触发器仓储的 PostgreSQL 实现。
type triggerRepo struct {
	data *basedata.Data
}

// NewTriggerRepo new a triggerRepo.
func NewTriggerRepo(data *basedata.Data) *triggerRepo {
	return &triggerRepo{data: data}
}

// Create implements biz.TriggerWriter：所属 Agent 须存在且未删除。
func (r *triggerRepo) Create(ctx context.Context, t *biz.Trigger) error {
	filter, err := encodeFilter(t)
	if err != nil {
		return err
	}
	tag, err := r.data.Pool.Exec(ctx,
		`INSERT INTO agent_trigger (id, agent_id, name, kind, prompt, cron, timezone, next_time, filter, cooldown_seconds, enabled, create_user, update_user, create_time, update_time)
		 SELECT $1, d.id, $3, $4, $5, $6, $7, $8, $9::jsonb, $10, $11, $12, $12, now(), now()
		 FROM agent_definition d WHERE d.id = $2 AND d.delete_time IS NULL`,
		t.ID, t.AgentID, t.Name, t.Kind, t.Prompt, t.Cron, t.Timezone, t.NextTime, filter, t.CooldownSeconds, t.Enabled, basedata.OperatorArg(ctx))
	if err != nil {
		return fmt.Errorf("insert agent trigger: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return biz.ErrAgentNotFound
	}
	return nil
}

// Mutate implements biz.TriggerWriter。
func (r *triggerRepo) Mutate(ctx context.Context, id string, mutate func(current *biz.Trigger) (*biz.TriggerMutation, error)) error {
	return dbx.WithTx(ctx, r.data.Pool, func(tx pgx.Tx) error {
		current, err := scanTrigger(tx.QueryRow(ctx, "SELECT "+triggerColumns+" FROM agent_trigger t WHERE t.id = $1 FOR UPDATE", id).Scan)
		if err != nil {
			return dbx.OrNotFoundf(err, biz.ErrTriggerNotFound, "lock agent trigger")
		}
		m, err := mutate(current)
		if err != nil {
			return err
		}
		if m.Skip {
			return nil
		}
		filter, err := encodeFilter(m.Next)
		if err != nil {
			return err
		}
		if _, err := tx.Exec(ctx,
			`UPDATE agent_trigger SET name = $2, prompt = $3, cron = $4, timezone = $5, next_time = $6, filter = $7::jsonb, cooldown_seconds = $8,
			   enabled = $9, update_user = $10, update_time = now()
			 WHERE id = $1`,
			id, m.Next.Name, m.Next.Prompt, m.Next.Cron, m.Next.Timezone, m.Next.NextTime, filter, m.Next.CooldownSeconds, m.Next.Enabled,
			basedata.OperatorArg(ctx)); err != nil {
			return fmt.Errorf("update agent trigger: %w", err)
		}
		return nil
	})
}

// Delete implements biz.TriggerWriter（硬删；运行行的 trigger_id 不设外键，保留）。
func (r *triggerRepo) Delete(ctx context.Context, id string) error {
	tag, err := r.data.Pool.Exec(ctx, "DELETE FROM agent_trigger WHERE id = $1", id)
	if err != nil {
		return fmt.Errorf("delete agent trigger: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return biz.ErrTriggerNotFound
	}
	return nil
}

// Get implements biz.TriggerReader。
func (r *triggerRepo) Get(ctx context.Context, id string) (*biz.Trigger, error) {
	t, err := scanTrigger(r.data.Pool.QueryRow(ctx, "SELECT "+triggerColumns+" FROM agent_trigger t WHERE t.id = $1", id).Scan)
	if err != nil {
		return nil, dbx.OrNotFoundf(err, biz.ErrTriggerNotFound, "get agent trigger")
	}
	return t, nil
}

// ListByAgent implements biz.TriggerReader。
func (r *triggerRepo) ListByAgent(ctx context.Context, agentID string) ([]*biz.Trigger, error) {
	return listTriggers(ctx, r.data.Pool, agentID)
}

// ManualPrompt implements biz.TriggerReader：最早创建的启用手动触发器的提示。
func (r *triggerRepo) ManualPrompt(ctx context.Context, agentID string) (string, error) {
	var prompt string
	err := r.data.Pool.QueryRow(ctx,
		"SELECT prompt FROM agent_trigger WHERE agent_id = $1 AND kind = $2 AND enabled ORDER BY create_time, id LIMIT 1", agentID, biz.TriggerManual).Scan(&prompt)
	if err != nil {
		if err == pgx.ErrNoRows {
			return "", nil
		}
		return "", fmt.Errorf("get manual prompt: %w", err)
	}
	return prompt, nil
}

// FireDue implements biz.TriggerFirer：一个事务里 FOR UPDATE SKIP LOCKED 领取到期的定时触发器，逐个算下次时间与运行，
// 运行按去重键 ON CONFLICT DO NOTHING。fire 返回错误的触发器把 next_time 清空（停住，管理员处理）并记日志。
func (r *triggerRepo) FireDue(ctx context.Context, limit int, fire func(due *biz.DueSchedule) (*biz.ScheduleFire, error)) (int, error) {
	fired := 0
	err := dbx.WithTx(ctx, r.data.Pool, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx,
			"SELECT "+triggerColumns+", d.name FROM agent_trigger t JOIN agent_definition d ON d.id = t.agent_id AND d.delete_time IS NULL AND d.enabled"+
				" WHERE t.enabled AND t.kind = $1 AND t.next_time IS NOT NULL AND t.next_time <= now() ORDER BY t.next_time, t.id LIMIT $2 FOR UPDATE OF t SKIP LOCKED",
			biz.TriggerSchedule, limit)
		if err != nil {
			return fmt.Errorf("claim due agent schedules: %w", err)
		}
		var dues []*biz.DueSchedule
		for rows.Next() {
			var (
				due    biz.DueSchedule
				filter []byte
			)
			t := &due.Trigger
			if err := rows.Scan(&t.ID, &t.AgentID, &t.Name, &t.Kind, &t.Prompt, &t.Cron, &t.Timezone, &t.NextTime, &filter, &t.CooldownSeconds,
				&t.LastFireTime, &t.Enabled, &t.CreateUser, &t.UpdateUser, &t.CreateTime, &t.UpdateTime, &due.AgentName); err != nil {
				rows.Close()
				return fmt.Errorf("scan due agent schedule: %w", err)
			}
			dues = append(dues, &due)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return fmt.Errorf("claim due agent schedules: %w", err)
		}
		for _, due := range dues {
			f, err := fire(due)
			if err != nil {
				if _, uerr := tx.Exec(ctx, "UPDATE agent_trigger SET next_time = NULL, update_time = now() WHERE id = $1", due.Trigger.ID); uerr != nil {
					return fmt.Errorf("park agent schedule: %w", uerr)
				}
				continue
			}
			if f.Run != nil {
				created, err := insertRun(ctx, tx, f.Run)
				if err != nil {
					return err
				}
				if created {
					fired++
				}
			}
			if _, err := tx.Exec(ctx, "UPDATE agent_trigger SET next_time = $2, last_fire_time = now(), update_time = now() WHERE id = $1", f.TriggerID, f.NextTime); err != nil {
				return fmt.Errorf("advance agent schedule: %w", err)
			}
		}
		return nil
	})
	return fired, err
}

// ListIncidentTriggersTx implements biz.TriggerFirer。
func (r *triggerRepo) ListIncidentTriggersTx(ctx context.Context, tx txrun.Tx) ([]*biz.IncidentTrigger, error) {
	ptx, ok := basedata.PgxTx(tx)
	if !ok {
		return nil, fmt.Errorf("list incident triggers: unsupported transaction handle")
	}
	// PgxTx：多行结果集。
	rows, err := ptx.Query(ctx,
		"SELECT "+triggerColumns+", d.name FROM agent_trigger t JOIN agent_definition d ON d.id = t.agent_id AND d.delete_time IS NULL AND d.enabled"+
			" WHERE t.enabled AND t.kind = $1 ORDER BY t.create_time, t.id", biz.TriggerIncident)
	if err != nil {
		return nil, fmt.Errorf("list incident agent triggers: %w", err)
	}
	defer rows.Close()
	var out []*biz.IncidentTrigger
	for rows.Next() {
		var (
			it     biz.IncidentTrigger
			filter []byte
		)
		t := &it.Trigger
		if err := rows.Scan(&t.ID, &t.AgentID, &t.Name, &t.Kind, &t.Prompt, &t.Cron, &t.Timezone, &t.NextTime, &filter, &t.CooldownSeconds,
			&t.LastFireTime, &t.Enabled, &t.CreateUser, &t.UpdateUser, &t.CreateTime, &t.UpdateTime, &it.AgentName); err != nil {
			return nil, fmt.Errorf("scan incident agent trigger: %w", err)
		}
		var f triggerFilter
		if err := json.Unmarshal(filter, &f); err != nil {
			return nil, fmt.Errorf("decode filter of trigger %s: %w", t.ID, err)
		}
		f.apply(t)
		out = append(out, &it)
	}
	return out, rows.Err()
}

// TryFireTx implements biz.TriggerFirer：条件更新实现冷却（数据库时钟）。
func (r *triggerRepo) TryFireTx(ctx context.Context, tx txrun.Tx, triggerID string, cooldown time.Duration) (bool, error) {
	n, err := tx.Exec(ctx,
		`UPDATE agent_trigger SET last_fire_time = now(), update_time = now()
		 WHERE id = $1 AND (last_fire_time IS NULL OR last_fire_time + make_interval(secs => $2::float8) <= now())`,
		triggerID, cooldown.Seconds())
	if err != nil {
		return false, fmt.Errorf("fire agent trigger: %w", err)
	}
	return n == 1, nil
}

// feedMaxPages 一轮里按 id 翻页处理触发器的页数上限（每页一个事务）。
const feedMaxPages = 20

// FireFeed implements biz.TriggerFirer：按 id 翻页，一页（limit 个触发器）一个事务，一轮走完全部启用的触发器——
// 只取 id 最小的一页的话，同类触发器超过一页时后面的永远轮不到。
func (r *triggerRepo) FireFeed(ctx context.Context, kind string, limit int, fire func(t *biz.FeedTrigger) (*biz.FeedFire, error)) (int, error) {
	fired, after := 0, ""
	var first error
	for range feedMaxPages {
		n, last, got, ferr, err := r.fireFeedPage(ctx, kind, limit, after, fire)
		if err != nil {
			return fired, err
		}
		fired += n
		if first == nil {
			first = ferr
		}
		if got < limit {
			break
		}
		after = last
	}
	return fired, first
}

// fireFeedPage 处理 id 在 after 之后的一页触发器：返回入队数、本页最后一个触发器的 id、本页取到的个数、
// 首个触发器级错误（不中断本页）与事务错误。
func (r *triggerRepo) fireFeedPage(ctx context.Context, kind string, limit int, after string,
	fire func(t *biz.FeedTrigger) (*biz.FeedFire, error),
) (fired int, last string, got int, first, err error) {
	err = dbx.WithTx(ctx, r.data.Pool, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx,
			"SELECT "+triggerColumns+", d.name, t.cursor_time, COALESCE(t.cursor_id::text, '') FROM agent_trigger t"+
				" JOIN agent_definition d ON d.id = t.agent_id AND d.delete_time IS NULL AND d.enabled"+
				" WHERE t.enabled AND t.kind = $1 AND ($3 = '' OR t.id > NULLIF($3, '')::uuid)"+
				" ORDER BY t.id LIMIT $2 FOR UPDATE OF t SKIP LOCKED", kind, limit, after)
		if err != nil {
			return fmt.Errorf("claim %s agent triggers: %w", kind, err)
		}
		var triggers []*biz.FeedTrigger
		for rows.Next() {
			var (
				ft         biz.FeedTrigger
				filter     []byte
				cursorTime *time.Time
				cursorID   string
			)
			t := &ft.Trigger
			if err := rows.Scan(&t.ID, &t.AgentID, &t.Name, &t.Kind, &t.Prompt, &t.Cron, &t.Timezone, &t.NextTime, &filter, &t.CooldownSeconds,
				&t.LastFireTime, &t.Enabled, &t.CreateUser, &t.UpdateUser, &t.CreateTime, &t.UpdateTime, &ft.AgentName, &cursorTime, &cursorID); err != nil {
				rows.Close()
				return fmt.Errorf("scan %s agent trigger: %w", kind, err)
			}
			var f triggerFilter
			if err := json.Unmarshal(filter, &f); err != nil {
				rows.Close()
				return fmt.Errorf("decode filter of trigger %s: %w", t.ID, err)
			}
			f.apply(t)
			if cursorTime != nil {
				ft.Cursor = &biz.FeedCursor{Time: *cursorTime, ID: cursorID}
			}
			triggers = append(triggers, &ft)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return fmt.Errorf("claim %s agent triggers: %w", kind, err)
		}
		got = len(triggers)
		for _, ft := range triggers {
			last = ft.Trigger.ID
			f, err := fire(ft)
			if err != nil {
				if first == nil {
					first = fmt.Errorf("fire %s trigger %s: %w", kind, ft.Trigger.ID, err)
				}
				continue
			}
			if f == nil {
				continue
			}
			created := false
			if f.Run != nil {
				if created, err = insertRun(ctx, tx, f.Run); err != nil {
					return err
				}
				if created {
					fired++
				}
			}
			if _, err := tx.Exec(ctx,
				`UPDATE agent_trigger SET cursor_time = $2, cursor_id = $3::uuid, last_fire_time = CASE WHEN $4 THEN now() ELSE last_fire_time END
				 WHERE id = $1`,
				ft.Trigger.ID, f.Cursor.Time, dbx.NilIfEmpty(f.Cursor.ID), created); err != nil {
				return fmt.Errorf("advance %s agent trigger: %w", kind, err)
			}
		}
		return nil
	})
	if err != nil {
		// 事务回滚：本页入队的运行没有落库。
		return 0, last, got, first, err
	}
	return fired, last, got, first, nil
}

var (
	_ biz.TriggerEdges    = (*triggerRepo)(nil)
	_ biz.FinishedRunFeed = (*runRepo)(nil)
)

// AgentEdges implements biz.TriggerEdges：全部接力触发器的边（所属 Agent 未删除）；停用的也算——停用的触发器随时可以再启用，
// 成环检查不能只看当下启用的。
func (r *triggerRepo) AgentEdges(ctx context.Context, excludeTriggerID string) ([]biz.AgentEdge, error) {
	rows, err := r.data.Pool.Query(ctx,
		`SELECT lower(t.filter->>'source_agent_id'), t.agent_id::text FROM agent_trigger t
		 JOIN agent_definition d ON d.id = t.agent_id AND d.delete_time IS NULL
		 WHERE t.kind = $1 AND t.filter ? 'source_agent_id' AND t.id::text <> $2`, biz.TriggerAgent, excludeTriggerID)
	if err != nil {
		return nil, fmt.Errorf("list agent trigger edges: %w", err)
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (biz.AgentEdge, error) {
		var e biz.AgentEdge
		err := row.Scan(&e.Source, &e.Target)
		return e, err
	})
}

// FinishedAfter implements biz.FinishedRunFeed：某 Agent 成功结束、(结束时间, ID) 在游标之后的运行，按该序升序。
// 「读过外部数据」= 任务输入本就不可信，或运行的会话被标记为已污染；「读过用户内容」同理（input_untrusted / untrusted）。走 idx_agent_run_agent_time 过滤 Agent 后按时间取。
func (r *runRepo) FinishedAfter(ctx context.Context, agentID string, cursor biz.FeedCursor, limit int) ([]*biz.FinishedRun, error) {
	cursorID := cursor.ID
	if cursorID == "" {
		cursorID = "00000000-0000-0000-0000-000000000000"
	}
	rows, err := r.data.Pool.Query(ctx,
		`SELECT r.id::text, d.name, r.finish_time, r.result, r.result_json, r.verify_status, r.chain_depth,
		        r.input_tainted OR COALESCE(c.tainted, false), r.input_untrusted OR COALESCE(c.untrusted, false), r.anchor_type, r.anchor_id
		 FROM agent_run r
		 JOIN agent_definition d ON d.id = r.agent_id
		 LEFT JOIN assistant_conversation c ON c.id = r.conversation_id
		 WHERE r.agent_id = $1::uuid AND r.status = $2 AND (r.finish_time, r.id) > ($3, $4::uuid)
		 ORDER BY r.finish_time, r.id LIMIT $5`, agentID, biz.RunSucceeded, cursor.Time, cursorID, limit)
	if err != nil {
		return nil, fmt.Errorf("list finished agent runs: %w", err)
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (*biz.FinishedRun, error) {
		var (
			f       biz.FinishedRun
			resultJ []byte
		)
		if err := row.Scan(&f.ID, &f.AgentName, &f.FinishTime, &f.Result, &resultJ, &f.VerifyStatus, &f.ChainDepth, &f.Tainted, &f.Untrusted, &f.AnchorType, &f.AnchorID); err != nil {
			return nil, err
		}
		f.ResultJSON = resultJ
		return &f, nil
	})
}
