package data

import (
	"context"
	"fmt"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/agent"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
)

var _ biz.InsightRepo = (*insightRepo)(nil)

// insightRepo 洞察聚合的 PostgreSQL 实现（只读 assistant_tool_call / assistant_turn）。
type insightRepo struct {
	data *basedata.Data
}

// NewInsightRepo new an insightRepo.
func NewInsightRepo(data *basedata.Data) *insightRepo { return &insightRepo{data: data} }

// ToolStats implements biz.InsightRepo。「失败后立即重试」= 同一会话里紧接着上一次失败 / 无权限的调用再次调用同一工具。
func (r *insightRepo) ToolStats(ctx context.Context, since time.Time, limit int) ([]biz.ToolStat, error) {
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

// TurnStats implements biz.InsightRepo。
func (r *insightRepo) TurnStats(ctx context.Context, since time.Time) ([]biz.TurnKindStat, []biz.ModelStat, error) {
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

// EvalCandidates implements biz.InsightRepo。只读元数据：不取会话内容。自主运行的轮次经会话关联到运行（一次运行一个会话），
// 子代理的轮次不列（它们是父运行的一部分）。
func (r *insightRepo) EvalCandidates(ctx context.Context, since time.Time, limit int) ([]biz.EvalCandidate, error) {
	rows, err := r.data.Pool.Query(ctx,
		`SELECT t.id::text, t.kind, t.model, t.user_id::text, COALESCE(d.name, ''), COALESCE(run.id::text, ''), COALESCE(t.feedback_note, ''), t.create_time,
		        COALESCE(t.feedback = -1, false), t.writes_rejected > 0, t.verify_status = 'unverified', t.status = 'failed'
		 FROM assistant_turn t
		 LEFT JOIN agent_definition d ON d.id = t.agent_id
		 LEFT JOIN LATERAL (
		   SELECT r.id FROM agent_run r WHERE t.kind = 'agent' AND r.conversation_id = t.conversation_id ORDER BY r.create_time DESC LIMIT 1
		 ) run ON true
		 WHERE t.create_time >= $1 AND t.kind <> 'subagent'
		   AND (t.feedback = -1 OR t.writes_rejected > 0 OR t.verify_status = 'unverified' OR t.status = 'failed')
		 ORDER BY t.create_time DESC, t.id DESC LIMIT $2`, since, limit)
	if err != nil {
		return nil, fmt.Errorf("list eval candidates: %w", err)
	}
	defer rows.Close()
	out := make([]biz.EvalCandidate, 0, limit)
	for rows.Next() {
		var (
			c                                  biz.EvalCandidate
			down, rejected, unverified, failed bool
		)
		if err := rows.Scan(&c.TurnID, &c.Kind, &c.Model, &c.UserID, &c.AgentName, &c.RunID, &c.FeedbackNote, &c.CreateTime,
			&down, &rejected, &unverified, &failed); err != nil {
			return nil, fmt.Errorf("scan eval candidate: %w", err)
		}
		for _, f := range []struct {
			on     bool
			reason string
		}{{down, biz.CandidateFeedbackDown}, {rejected, biz.CandidateWriteRejected}, {unverified, biz.CandidateUnverified}, {failed, biz.CandidateFailed}} {
			if f.on {
				c.Reasons = append(c.Reasons, f.reason)
			}
		}
		out = append(out, c)
	}
	return out, rows.Err()
}
