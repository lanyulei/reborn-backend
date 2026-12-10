package data

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/agent"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	"github.com/lanyulei/reborn/backend/kit/aicontract"
	"github.com/lanyulei/reborn/backend/kit/dbx"
	"github.com/lanyulei/reborn/backend/kit/txrun"

	"github.com/jackc/pgx/v5"
)

var _ biz.RunRepo = (*runRepo)(nil)

// runQueue 运行表的租约队列（与 AI 数据面 worker 的领取语句同一套；core 这边只用它的积压语句）。
var runQueue = dbx.NewLeaseQueue(dbx.LeaseQueue{Table: "agent_run", Pending: biz.RunPending, DoneCol: "finish_time", TouchCol: "update_time"})

// RunBacklog 运行队列的积压指标（core_loop_backlog{loop="agent-run"}；处理循环在 AI 数据面）。
var RunBacklog = basedata.Backlog{Name: "agent-run", SQL: runQueue.BacklogSQL("")}

// NewBacklogs 智能体域的积压数据源。
func NewBacklogs() Backlogs { return Backlogs{Sources: []basedata.BacklogSource{RunBacklog}} }

// Backlogs 智能体域的积压数据源集合（backlogs.Deps 的字段）。
type Backlogs struct {
	Sources []basedata.BacklogSource
}

// runColumns 运行查询列序（r 为表别名），与 scanRun 对应。「处理中」= pending 且被某实例持有：next_time 在将来且上一次
// 不是退避等待（last_error 为空；退避重试时 last_error 记着原因、next_time 也在将来，但没有实例在跑）。
const runColumns = "r.id::text, r.agent_id::text, d.name, COALESCE(r.trigger_id::text, ''), r.kind, r.status, r.next_time > now() AND r.last_error = '', r.prompt, r.anchor_type, r.anchor_id, " +
	"r.dedup_key, COALESCE(r.conversation_id::text, ''), r.pending_tool, r.decision, r.result, r.result_json, r.last_error, r.attempts, r.steps, r.prompt_tokens, r.completion_tokens, " +
	"COALESCE(r.requested_by::text, ''), COALESCE(r.decided_by::text, ''), r.decide_time, r.create_time, r.update_time, r.finish_time, r.verify_status, r.verify_issues, " +
	"COALESCE(r.root_run_id::text, ''), r.followup_seq, r.chain_depth, COALESCE(r.source_run_id::text, ''), r.input_tainted, r.anchor_posted, r.input_untrusted"

func scanRun(scan func(dest ...any) error) (*biz.Run, error) {
	var (
		run                               biz.Run
		pending, decided, resultJ, issues []byte
	)
	if err := scan(&run.ID, &run.AgentID, &run.AgentName, &run.TriggerID, &run.Kind, &run.Status, &run.Running, &run.Prompt, &run.AnchorType, &run.AnchorID,
		&run.DedupKey, &run.ConversationID, &pending, &decided, &run.Result, &resultJ, &run.LastError, &run.Attempts, &run.Steps, &run.PromptTokens, &run.CompletionTokens,
		&run.RequestedBy, &run.DecidedBy, &run.DecideTime, &run.CreateTime, &run.UpdateTime, &run.FinishTime, &run.VerifyStatus, &issues,
		&run.RootRunID, &run.FollowupSeq, &run.ChainDepth, &run.SourceRunID, &run.InputTainted, &run.AnchorPosted, &run.InputUntrusted); err != nil {
		return nil, err
	}
	if issues != nil {
		// 数据面写入的字符串数组；解不开按没有处理（只是展示信息）。
		_ = json.Unmarshal(issues, &run.VerifyIssues)
	}
	if pending != nil {
		run.PendingTool = json.RawMessage(pending)
	}
	if resultJ != nil {
		run.ResultJSON = json.RawMessage(resultJ)
	}
	if decided != nil {
		run.Decision = json.RawMessage(decided)
	}
	// 处理中 = pending 且下次可领取时间在将来（被某实例持有）。
	run.Running = run.Running && run.Status == biz.RunPending
	return &run, nil
}

// ConversationOwner implements biz.RunReader：会话的归属用户（历史运行的会话属于当时的机器账号，换账号后仍按会话归属取消息）。
func (r *runRepo) ConversationOwner(ctx context.Context, conversationID string) (string, error) {
	var userID string
	if err := r.data.Pool.QueryRow(ctx, "SELECT user_id::text FROM assistant_conversation WHERE id = $1", conversationID).Scan(&userID); err != nil {
		return "", dbx.OrNotFoundf(err, biz.ErrRunNotFound, "get conversation owner")
	}
	return userID, nil
}

// PurgeFinished 清理结束超过 keep 的运行（成功 / 失败 / 取消），每次至多 limit 条；返回删除数。运行承载的会话同一事务里
// 软删（消息与审计由 AI 数据面的 assistant-purge 循环按保留期物理清掉），否则机器账号名下的会话只增不减。
func (r *runRepo) PurgeFinished(ctx context.Context, keep time.Duration, limit int) (int, error) {
	var n int
	err := dbx.WithTx(ctx, r.data.Pool, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx,
			`SELECT id, conversation_id FROM agent_run WHERE status IN ($1, $2, $3) AND finish_time < now() - make_interval(secs => $4::float8)
			 ORDER BY finish_time LIMIT $5 FOR UPDATE SKIP LOCKED`,
			biz.RunSucceeded, biz.RunFailed, biz.RunCancelled, keep.Seconds(), limit)
		if err != nil {
			return fmt.Errorf("select purgeable agent runs: %w", err)
		}
		var ids, convs []string
		for rows.Next() {
			var id string
			var conv *string
			if err := rows.Scan(&id, &conv); err != nil {
				rows.Close()
				return fmt.Errorf("scan purgeable agent run: %w", err)
			}
			ids = append(ids, id)
			if conv != nil {
				convs = append(convs, *conv)
			}
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return fmt.Errorf("select purgeable agent runs: %w", err)
		}
		if len(ids) == 0 {
			return nil
		}
		if len(convs) > 0 {
			// 只软删仍属于这些运行的会话（每次运行新建会话，不会被别的运行复用）及其派生的子代理会话。
			if _, err := tx.Exec(ctx,
				"UPDATE assistant_conversation SET delete_time = now() WHERE (id = ANY($1::uuid[]) OR parent_id = ANY($1::uuid[])) AND delete_time IS NULL", convs); err != nil {
				return fmt.Errorf("soft delete agent run conversations: %w", err)
			}
		}
		if _, err := tx.Exec(ctx, "DELETE FROM agent_run WHERE id = ANY($1::uuid[])", ids); err != nil {
			return fmt.Errorf("purge agent runs: %w", err)
		}
		n = len(ids)
		return nil
	})
	return n, err
}

// insertRun 入队（去重键冲突不插入）；exec 为连接池或事务。
func insertRun(ctx context.Context, exec dbx.Execer, run *biz.Run) (bool, error) {
	tag, err := exec.Exec(ctx,
		`INSERT INTO agent_run (id, agent_id, trigger_id, kind, status, prompt, anchor_type, anchor_id, dedup_key, requested_by, next_time, create_time, update_time,
		   root_run_id, followup_seq, chain_depth, source_run_id, input_tainted, input_untrusted)
		 VALUES ($1, $2, $3::uuid, $4, $5, $6, $7, $8, $9, $10::uuid, now(), now(), now(), $11::uuid, $12, $13, $14::uuid, $15, $16)
		 ON CONFLICT (agent_id, dedup_key) WHERE dedup_key <> '' AND status IN ('pending', 'waiting') DO NOTHING`,
		run.ID, run.AgentID, dbx.NilIfEmpty(run.TriggerID), run.Kind, biz.RunPending, run.Prompt, run.AnchorType, run.AnchorID, run.DedupKey, dbx.NilIfEmpty(run.RequestedBy),
		dbx.NilIfEmpty(run.RootRunID), run.FollowupSeq, run.ChainDepth, dbx.NilIfEmpty(run.SourceRunID), run.InputTainted, run.InputUntrusted)
	if err != nil {
		return false, fmt.Errorf("insert agent run: %w", err)
	}
	return tag.RowsAffected() == 1, nil
}

// runRepo 运行仓储的 PostgreSQL 实现。
type runRepo struct {
	data *basedata.Data
}

// NewRunRepo new a runRepo.
func NewRunRepo(data *basedata.Data) *runRepo {
	return &runRepo{data: data}
}

// Create implements biz.RunWriter。
func (r *runRepo) Create(ctx context.Context, run *biz.Run) (bool, error) {
	return insertRun(ctx, r.data.Pool, run)
}

// CreateTx implements biz.RunWriter：在调用方（故障域）的事务里入队。
func (r *runRepo) CreateTx(ctx context.Context, tx txrun.Tx, run *biz.Run) (bool, error) {
	ptx, ok := basedata.PgxTx(tx)
	if !ok {
		return false, fmt.Errorf("insert agent run: unsupported transaction handle")
	}
	return insertRun(ctx, ptx, run)
}

// Decide implements biz.RunWriter：waiting 且挂起的工具调用一致 → 写裁决、回到 pending。领取计数清零：裁决后的续跑是新的
// 开始，不是对上一次失败的重试（否则多次挂起 / 裁决会把计数耗到上限，运行被当成「反复中断」丢弃）。
func (r *runRepo) Decide(ctx context.Context, id string, d aicontract.AgentRunDecision, userID string) (bool, error) {
	decision, err := json.Marshal(d)
	if err != nil {
		return false, err
	}
	tag, err := r.data.Pool.Exec(ctx,
		`UPDATE agent_run SET status = $4, decision = $3::jsonb, decided_by = $5::uuid, decide_time = now(), attempts = 0, next_time = now(), update_time = now(),
		     notified_status = '', notify_attempts = 0, notify_after = NULL
		 WHERE id = $1 AND status = $6 AND pending_tool->>'id' = $2`,
		id, d.ToolCallID, string(decision), biz.RunPending, dbx.NilIfEmpty(userID), biz.RunWaiting)
	if err != nil {
		return false, fmt.Errorf("decide agent run: %w", err)
	}
	return tag.RowsAffected() == 1, nil
}

// Cancel implements biz.RunWriter（记下取消原因，与数据面写的 last_error 区分）。
func (r *runRepo) Cancel(ctx context.Context, id string) (bool, error) {
	tag, err := r.data.Pool.Exec(ctx,
		"UPDATE agent_run SET status = $2, finish_time = now(), update_time = now(), last_error = 'cancelled by operator' WHERE id = $1 AND status IN ($3, $4)",
		id, biz.RunCancelled, biz.RunPending, biz.RunWaiting)
	if err != nil {
		return false, fmt.Errorf("cancel agent run: %w", err)
	}
	return tag.RowsAffected() == 1, nil
}

// Get implements biz.RunReader。
func (r *runRepo) Get(ctx context.Context, id string) (*biz.Run, error) {
	run, err := scanRun(r.data.Pool.QueryRow(ctx,
		"SELECT "+runColumns+" FROM agent_run r JOIN agent_definition d ON d.id = r.agent_id WHERE r.id = $1", id).Scan)
	if err != nil {
		return nil, dbx.OrNotFoundf(err, biz.ErrRunNotFound, "get agent run")
	}
	return run, nil
}

// List implements biz.RunReader，按创建时间倒序。
func (r *runRepo) List(ctx context.Context, filter biz.RunFilter, page, pageSize int64) ([]*biz.Run, int64, error) {
	cond := dbx.Where()
	if filter.AgentID != "" {
		cond.And("r.agent_id = ?::uuid", filter.AgentID)
	}
	if filter.Status != "" {
		cond.And("r.status = ?", filter.Status)
	}
	items := make([]*biz.Run, 0, pageSize)
	total, err := dbx.Page(ctx, r.data.Pool, dbx.PageQuery{
		Name: "agent runs", Select: runColumns, From: "agent_run r JOIN agent_definition d ON d.id = r.agent_id", CountFrom: "agent_run r", Where: cond,
		Sort: dbx.Sort{"": "r.create_time DESC, r.id DESC"}, Page: page, Size: pageSize,
		Scan: func(rows pgx.Rows) error {
			run, err := scanRun(rows.Scan)
			if err != nil {
				return err
			}
			items = append(items, run)
			return nil
		},
	})
	if err != nil {
		return nil, 0, err
	}
	return items, total, nil
}

var _ biz.RunNotifyQueue = (*runRepo)(nil)

// ClaimNotifyTx implements biz.RunNotifyQueue：领取一条待通知的运行并把已通知状态置为当前状态（谓词与部分索引
// idx_agent_run_notify 一致）。
func (r *runRepo) ClaimNotifyTx(ctx context.Context, tx txrun.Tx, window time.Duration, exclude []string) (*biz.Run, error) {
	ptx, ok := basedata.PgxTx(tx)
	if !ok {
		return nil, fmt.Errorf("claim agent run notification: unsupported transaction handle")
	}
	if exclude == nil {
		exclude = []string{}
	}
	var id string
	var attempts int32
	err := ptx.QueryRow(ctx,
		`WITH picked AS MATERIALIZED (
		   SELECT id, notify_attempts FROM agent_run
		   WHERE status IN ('waiting', 'succeeded', 'failed') AND notified_status <> status AND update_time > now() - make_interval(secs => $2::float8)
		     AND (notify_after IS NULL OR notify_after <= now()) AND id <> ALL($1::uuid[])
		   ORDER BY update_time FOR UPDATE SKIP LOCKED LIMIT 1
		 )
		 UPDATE agent_run r SET notified_status = r.status, notify_attempts = 0, notify_after = NULL
		 FROM picked WHERE r.id = picked.id RETURNING r.id::text, picked.notify_attempts`,
		exclude, window.Seconds()).Scan(&id, &attempts)
	if err != nil {
		if err == pgx.ErrNoRows {
			return nil, nil
		}
		return nil, fmt.Errorf("claim agent run notification: %w", err)
	}
	run, err := scanRun(ptx.QueryRow(ctx, "SELECT "+runColumns+" FROM agent_run r JOIN agent_definition d ON d.id = r.agent_id WHERE r.id = $1", id).Scan)
	if err != nil {
		return nil, fmt.Errorf("load agent run for notification: %w", err)
	}
	run.NotifyAttempts = attempts
	return run, nil
}

// RecordNotifyFailure implements biz.RunNotifyQueue：只在运行仍处于那个状态、且还没标记为已通知时记（事务回滚后标记
// 没有落下）；达到上限即标记为已通知（放弃）。状态已经往前走了的不记——新状态会有自己的通知。
func (r *runRepo) RecordNotifyFailure(ctx context.Context, runID, status string, maxAttempts int, backoff time.Duration) (bool, error) {
	var dropped bool
	err := r.data.Pool.QueryRow(ctx,
		`UPDATE agent_run SET notify_attempts = notify_attempts + 1, notify_after = now() + make_interval(secs => $4::float8),
		   notified_status = CASE WHEN notify_attempts + 1 >= $3 THEN status ELSE notified_status END
		 WHERE id = $1 AND status = $2 AND notified_status <> status RETURNING notified_status = status`,
		runID, status, maxAttempts, backoff.Seconds()).Scan(&dropped)
	if err != nil {
		if err == pgx.ErrNoRows {
			return false, nil
		}
		return false, fmt.Errorf("record agent run notify failure: %w", err)
	}
	return dropped, nil
}

var _ biz.AnchorPostQueue = (*runRepo)(nil)

// ClaimAnchorPosts implements biz.AnchorPostQueue：一条语句领取并标记（行锁 + SKIP LOCKED，多实例各领各的）。谓词与部分索引
// idx_agent_run_anchor_post 一致。
func (r *runRepo) ClaimAnchorPosts(ctx context.Context, window time.Duration, limit int) ([]*biz.Run, error) {
	rows, err := r.data.Pool.Query(ctx,
		`WITH picked AS MATERIALIZED (
		   SELECT r.id FROM agent_run r
		   JOIN agent_definition d ON d.id = r.agent_id AND d.post_result
		   WHERE r.status = 'succeeded' AND r.anchor_type <> '' AND NOT r.anchor_posted AND r.finish_time > now() - make_interval(secs => $1::float8)
		   ORDER BY r.finish_time FOR UPDATE OF r SKIP LOCKED LIMIT $2
		 ), marked AS (
		   UPDATE agent_run r SET anchor_posted = true FROM picked WHERE r.id = picked.id RETURNING r.id
		 )
		 SELECT `+runColumns+` FROM agent_run r JOIN agent_definition d ON d.id = r.agent_id WHERE r.id IN (SELECT id FROM marked)
		 ORDER BY r.finish_time`, window.Seconds(), limit)
	if err != nil {
		return nil, fmt.Errorf("claim agent runs to post back: %w", err)
	}
	defer rows.Close()
	out := make([]*biz.Run, 0, limit)
	for rows.Next() {
		run, err := scanRun(rows.Scan)
		if err != nil {
			return nil, fmt.Errorf("scan agent run to post back: %w", err)
		}
		out = append(out, run)
	}
	return out, rows.Err()
}
