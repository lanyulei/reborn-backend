// Package data assistant 域（会话运行时）在 core 侧的仓储：只读写 assistant_* 表。
package data

import (
	"context"
	"fmt"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/assistant"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
)

var _ biz.MetricsRepo = (*metricsRepo)(nil)

// metricsRepo 度量聚合的 PostgreSQL 实现（只读 assistant_tool_call / assistant_turn）。
type metricsRepo struct {
	data *basedata.Data
}

// NewMetricsRepo new a metricsRepo.
func NewMetricsRepo(data *basedata.Data) *metricsRepo { return &metricsRepo{data: data} }

// ToolStats implements biz.MetricsRepo。「失败后立即重试」= 同一会话里紧接着上一次失败 / 无权限的调用再次调用同一工具。
func (r *metricsRepo) ToolStats(ctx context.Context, since time.Time, limit int) ([]biz.ToolStat, error) {
	rows, err := r.data.Pool.Query(ctx,
		`WITH calls AS (
		   SELECT tool_name, write, status, duration_ms,
		          LAG(tool_name) OVER w AS prev_tool, LAG(status) OVER w AS prev_status
		   FROM assistant_tool_call
		   WHERE create_time >= $1
		   WINDOW w AS (PARTITION BY conversation_id ORDER BY create_time, id)
		 )
		 SELECT tool_name, bool_or(write),
		        count(*),
		        count(*) FILTER (WHERE status = 'succeeded'),
		        count(*) FILTER (WHERE status = 'failed'),
		        count(*) FILTER (WHERE status = 'denied'),
		        count(*) FILTER (WHERE status = 'rejected'),
		        count(*) FILTER (WHERE status = 'cancelled'),
		        COALESCE(avg(duration_ms) FILTER (WHERE status = 'succeeded'), 0)::bigint,
		        count(*) FILTER (WHERE prev_tool = tool_name AND prev_status IN ('failed', 'denied'))
		 FROM calls
		 GROUP BY tool_name
		 ORDER BY count(*) DESC, tool_name
		 LIMIT $2`, since, limit)
	if err != nil {
		return nil, fmt.Errorf("aggregate tool stats: %w", err)
	}
	defer rows.Close()
	out := make([]biz.ToolStat, 0, limit)
	for rows.Next() {
		var s biz.ToolStat
		if err := rows.Scan(&s.ToolName, &s.Write, &s.Calls, &s.Succeeded, &s.Failed, &s.Denied, &s.Rejected, &s.Cancelled, &s.AvgDurationMS, &s.RetryAfterFailure); err != nil {
			return nil, fmt.Errorf("scan tool stat: %w", err)
		}
		out = append(out, s)
	}
	return out, rows.Err()
}

// TurnStats implements biz.MetricsRepo。
func (r *metricsRepo) TurnStats(ctx context.Context, since time.Time) ([]biz.TurnKindStat, []biz.ModelStat, error) {
	rows, err := r.data.Pool.Query(ctx,
		`SELECT kind, count(*),
		        count(*) FILTER (WHERE status = 'completed'),
		        count(*) FILTER (WHERE status = 'failed'),
		        count(*) FILTER (WHERE status = 'cancelled'),
		        count(*) FILTER (WHERE status = 'awaiting_confirmation'),
		        COALESCE(sum(steps), 0), COALESCE(sum(prompt_tokens), 0), COALESCE(sum(completion_tokens), 0),
		        COALESCE(avg(duration_ms), 0)::bigint,
		        count(*) FILTER (WHERE feedback = 1), count(*) FILTER (WHERE feedback = -1),
		        count(*) FILTER (WHERE compacted)
		 FROM assistant_turn WHERE create_time >= $1 GROUP BY kind ORDER BY kind`, since)
	if err != nil {
		return nil, nil, fmt.Errorf("aggregate turn stats: %w", err)
	}
	kinds := make([]biz.TurnKindStat, 0, 4)
	for rows.Next() {
		var s biz.TurnKindStat
		if err := rows.Scan(&s.Kind, &s.Turns, &s.Completed, &s.Failed, &s.Cancelled, &s.Awaiting, &s.Steps, &s.PromptTokens, &s.CompletionTokens,
			&s.AvgDurationMS, &s.FeedbackUp, &s.FeedbackDown, &s.Compacted); err != nil {
			rows.Close()
			return nil, nil, fmt.Errorf("scan turn stat: %w", err)
		}
		kinds = append(kinds, s)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, nil, err
	}
	mrows, err := r.data.Pool.Query(ctx,
		`SELECT model, count(*), COALESCE(sum(prompt_tokens), 0), COALESCE(sum(completion_tokens), 0),
		        count(*) FILTER (WHERE status IN ('completed', 'awaiting_confirmation')), count(*) FILTER (WHERE status = 'failed'),
		        COALESCE(sum(steps), 0), COALESCE(avg(duration_ms), 0)::bigint,
		        count(*) FILTER (WHERE feedback = 1), count(*) FILTER (WHERE feedback = -1),
		        count(*) FILTER (WHERE strong_steps > 0), count(*) FILTER (WHERE fallback_steps > 0),
		        COALESCE(sum(guard_blocks), 0), COALESCE(sum(tool_calls), 0), COALESCE(sum(tool_failures), 0),
		        count(*) FILTER (WHERE verify_status = 'verified'), count(*) FILTER (WHERE verify_status = 'unverified')
		 FROM assistant_turn WHERE create_time >= $1 AND model <> '' GROUP BY model ORDER BY count(*) DESC, model`, since)
	if err != nil {
		return nil, nil, fmt.Errorf("aggregate model stats: %w", err)
	}
	defer mrows.Close()
	models := make([]biz.ModelStat, 0, 4)
	for mrows.Next() {
		var s biz.ModelStat
		if err := mrows.Scan(&s.Model, &s.Turns, &s.PromptTokens, &s.CompletionTokens, &s.Completed, &s.Failed, &s.Steps, &s.AvgDurationMS,
			&s.FeedbackUp, &s.FeedbackDown, &s.Escalated, &s.Fallback, &s.GuardBlocks, &s.ToolCalls, &s.ToolFailures, &s.Verified, &s.Unverified); err != nil {
			return nil, nil, fmt.Errorf("scan model stat: %w", err)
		}
		models = append(models, s)
	}
	return kinds, models, mrows.Err()
}

// FlaggedTurns implements biz.MetricsRepo。只读元数据：不取会话内容，也不关联别的域的表（发起方由调用方按 OriginID 解释）。
func (r *metricsRepo) FlaggedTurns(ctx context.Context, since time.Time, limit int) ([]biz.FlaggedTurn, error) {
	rows, err := r.data.Pool.Query(ctx,
		`SELECT t.id::text, t.conversation_id::text, t.user_id::text, COALESCE(t.origin_id::text, ''), t.kind, t.model,
		        COALESCE(t.feedback_note, ''), t.create_time,
		        COALESCE(t.feedback = -1, false), t.writes_rejected > 0, t.verify_status = 'unverified', t.status = 'failed'
		 FROM assistant_turn t
		 WHERE t.create_time >= $1 AND t.kind <> 'subagent'
		   AND (t.feedback = -1 OR t.writes_rejected > 0 OR t.verify_status = 'unverified' OR t.status = 'failed')
		 ORDER BY t.create_time DESC, t.id DESC LIMIT $2`, since, limit)
	if err != nil {
		return nil, fmt.Errorf("list flagged turns: %w", err)
	}
	defer rows.Close()
	out := make([]biz.FlaggedTurn, 0, limit)
	for rows.Next() {
		var t biz.FlaggedTurn
		if err := rows.Scan(&t.TurnID, &t.ConversationID, &t.UserID, &t.OriginID, &t.Kind, &t.Model, &t.FeedbackNote, &t.CreateTime,
			&t.FeedbackDown, &t.WriteRejected, &t.Unverified, &t.Failed); err != nil {
			return nil, fmt.Errorf("scan flagged turn: %w", err)
		}
		out = append(out, t)
	}
	return out, rows.Err()
}
