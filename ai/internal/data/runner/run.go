// Package data 自主运行（编排层）的存储：运行队列 agent_run 与跟进事项 agent_followup。会话运行时的存储在 data/assistant，
// 本包不读写 assistant_* 表。
package data

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/lanyulei/reborn/backend/ai/internal/biz/runner"
	basedata "github.com/lanyulei/reborn/backend/ai/internal/data"
	"github.com/lanyulei/reborn/backend/kit/dbx"

	"github.com/jackc/pgx/v5"
)

var _ runner.Store = (*runStore)(nil)

// 运行状态（与 core 的 biz/agent 同一套字面量；core 侧有契约测试）。
const (
	runPending   = "pending"
	runWaiting   = "waiting"
	runSucceeded = "succeeded"
	runFailed    = "failed"
)

// runQueue 运行表的租约队列（表归 core 的迁移管理；本服务只领取 / 更新）。
var runQueue = dbx.NewLeaseQueue(dbx.LeaseQueue{Table: "agent_run", Pending: runPending, DoneCol: "finish_time", TouchCol: "update_time"})

// runStore runner.Store 的 PostgreSQL 实现。
type runStore struct {
	data *basedata.Data
}

// NewRunStore new a runStore.
func NewRunStore(data *basedata.Data) *runStore { return &runStore{data: data} }

// Claim implements workq.Store.
func (s *runStore) Claim(ctx context.Context, limit int, lease time.Duration) ([]*runner.Run, error) {
	rows, err := runQueue.Claim(ctx, s.data.Pool, limit, lease, "t.id::text, t.agent_id::text, COALESCE(t.conversation_id::text, ''), t.attempts", "")
	if err != nil {
		return nil, fmt.Errorf("claim agent runs: %w", err)
	}
	out, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (*runner.Run, error) {
		var r runner.Run
		err := row.Scan(&r.ID, &r.AgentID, &r.ConversationID, &r.Attempts)
		return &r, err
	})
	if err != nil {
		return nil, fmt.Errorf("scan agent run: %w", err)
	}
	return out, nil
}

// Done implements workq.Store（没有结论的成功落账）。
func (s *runStore) Done(ctx context.Context, run *runner.Run) error {
	_, err := runQueue.Finish(ctx, s.data.Pool, run.ID, run.Attempts, runSucceeded, "")
	return err
}

// Drop implements workq.Store.
func (s *runStore) Drop(ctx context.Context, run *runner.Run, reason string) error {
	_, err := runQueue.Finish(ctx, s.data.Pool, run.ID, run.Attempts, runFailed, reason)
	return err
}

// Retry implements workq.Store：暂时性失败退避重试（裁决列保留：失败可能发生在裁决应用之前，清掉就把审批丢了；
// 已应用过的裁决由运行器按「调用已不是待确认」改为续跑）。
func (s *runStore) Retry(ctx context.Context, run *runner.Run, backoff time.Duration, reason string) error {
	return runQueue.Retry(ctx, s.data.Pool, run.ID, run.Attempts, backoff, reason)
}

// Renew implements workq.Renewer.
func (s *runStore) Renew(ctx context.Context, run *runner.Run, lease time.Duration) (bool, error) {
	return runQueue.Renew(ctx, s.data.Pool, run.ID, run.Attempts, lease)
}

// Bind implements runner.Store（围栏：仍是本次领取持有）。每轮开始都调：记下会话，并清掉上一次的失败原因——界面据
// 「next_time 在将来且没有失败原因」判断运行正在执行。
func (s *runStore) Bind(ctx context.Context, run *runner.Run, conversationID string) error {
	if _, err := s.data.Pool.Exec(ctx,
		`UPDATE agent_run SET conversation_id = COALESCE($3::uuid, conversation_id), last_error = '', update_time = now()
		 WHERE id = $1 AND status = $4 AND attempts = $2`,
		run.ID, run.Attempts, dbx.NilIfEmpty(conversationID), runPending); err != nil {
		return fmt.Errorf("bind agent run conversation: %w", err)
	}
	return nil
}

// Wait implements runner.Store：status=waiting、挂起的工具、累计用量；裁决列清空，next_time 拉回现在（裁决后立刻可领）。
func (s *runStore) Wait(ctx context.Context, run *runner.Run, conversationID string, pending json.RawMessage, usage runner.Usage) error {
	if _, err := s.data.Pool.Exec(ctx,
		`UPDATE agent_run
		 SET status = $5, pending_tool = $3::jsonb, decision = NULL, conversation_id = COALESCE($4::uuid, conversation_id),
		     steps = steps + $6, prompt_tokens = prompt_tokens + $7, completion_tokens = completion_tokens + $8, last_error = '',
		     next_time = now(), update_time = now()
		 WHERE id = $1 AND status = $9 AND attempts = $2`,
		run.ID, run.Attempts, string(pending), dbx.NilIfEmpty(conversationID), runWaiting, usage.Steps, usage.PromptTokens, usage.CompletionTokens, runPending); err != nil {
		return fmt.Errorf("park agent run: %w", err)
	}
	return nil
}

// Succeed implements runner.Store。
func (s *runStore) Succeed(ctx context.Context, run *runner.Run, conversationID string, out runner.Outcome, usage runner.Usage) error {
	verifyStatus, verifyIssues := "", any(nil)
	if v := out.Verification; v != nil {
		verifyStatus = v.Status
		if len(v.Issues) > 0 {
			raw, err := json.Marshal(v.Issues)
			if err != nil {
				return fmt.Errorf("encode verification issues: %w", err)
			}
			verifyIssues = string(raw)
		}
	}
	if _, err := s.data.Pool.Exec(ctx,
		`UPDATE agent_run
		 SET status = $5, result = $3, result_json = $10::jsonb, verify_status = $11, verify_issues = $12::jsonb,
		     pending_tool = NULL, decision = NULL, conversation_id = COALESCE($4::uuid, conversation_id),
		     steps = steps + $6, prompt_tokens = prompt_tokens + $7, completion_tokens = completion_tokens + $8, last_error = '',
		     finish_time = now(), update_time = now()
		 WHERE id = $1 AND status = $9 AND attempts = $2`,
		run.ID, run.Attempts, out.Result, dbx.NilIfEmpty(conversationID), runSucceeded, usage.Steps, usage.PromptTokens, usage.CompletionTokens, runPending,
		dbx.NilIfEmpty(string(out.Structured)), verifyStatus, verifyIssues); err != nil {
		return fmt.Errorf("finish agent run: %w", err)
	}
	return nil
}

// Defer implements runner.Store：会话忙，推后再领并撤销本次领取的计数（围栏：仍是本次领取持有）。记下原因，界面上不显示为执行中。
// 计数回退让围栏不再单调：一个卡顿超过队列租约、随后恢复的旧执行者能再次匹配围栏——但它同时仍持有会话租约，正是会话忙的
// 原因，让它继续是对的；真正的双写由会话租约这第二道锁挡住。
func (s *runStore) Defer(ctx context.Context, run *runner.Run, backoff time.Duration) error {
	if _, err := s.data.Pool.Exec(ctx,
		`UPDATE agent_run
		 SET attempts = GREATEST(attempts - 1, 0), next_time = now() + make_interval(secs => $3::float8), last_error = $5, update_time = now()
		 WHERE id = $1 AND status = $4 AND attempts = $2`,
		run.ID, run.Attempts, backoff.Seconds(), runPending, deferReason); err != nil {
		return fmt.Errorf("defer agent run: %w", err)
	}
	return nil
}

// deferReason 会话忙推后时写入 last_error 的说明。
const deferReason = "conversation busy; deferred"
