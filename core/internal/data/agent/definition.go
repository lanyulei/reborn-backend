package data

import (
	"context"
	"encoding/json"
	"fmt"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/agent"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	"github.com/lanyulei/reborn/backend/kit/dbx"

	"github.com/jackc/pgx/v5"
)

var _ biz.DefinitionRepo = (*definitionRepo)(nil)

// definitionUniqueErrors 唯一约束名 → 业务哨兵。
var definitionUniqueErrors = map[string]error{"uk_agent_definition_name": biz.ErrAgentNameExists}

// definitionColumns 定义查询列序，与 scanDefinition 对应（d 为表别名）。
const definitionColumns = "d.id::text, d.name, d.title, d.description, d.instructions, d.user_id::text, d.tools, d.skills, d.mcp_servers, " +
	"d.write_policy, d.max_steps, d.run_timeout_seconds, d.daily_token_budget, d.enabled, " +
	"COALESCE(d.create_user::text, ''), COALESCE(d.update_user::text, ''), d.create_time, d.update_time, d.auto_tools, d.notify_user_ids, d.notify_events, d.max_followups, d.post_result, d.strong_steps"

func scanDefinition(scan func(dest ...any) error) (*biz.Definition, error) {
	var (
		d                             biz.Definition
		tools, skills, policy         []byte
		autoTools, notifyUsers, notes []byte
	)
	if err := scan(&d.ID, &d.Name, &d.Title, &d.Description, &d.Instructions, &d.UserID, &tools, &skills, &policy,
		&d.WritePolicy, &d.MaxSteps, &d.RunTimeoutSeconds, &d.DailyTokenBudget, &d.Enabled, &d.CreateUser, &d.UpdateUser, &d.CreateTime, &d.UpdateTime,
		&autoTools, &notifyUsers, &notes, &d.MaxFollowups, &d.PostResult, &d.StrongSteps); err != nil {
		return nil, err
	}
	for _, f := range []struct {
		name string
		raw  []byte
		dst  *[]string
	}{{"auto_tools", autoTools, &d.AutoTools}, {"notify_user_ids", notifyUsers, &d.NotifyUserIDs}, {"notify_events", notes, &d.NotifyEvents}} {
		if err := json.Unmarshal(f.raw, f.dst); err != nil {
			return nil, fmt.Errorf("decode %s of agent %s: %w", f.name, d.Name, err)
		}
		if *f.dst == nil {
			*f.dst = []string{}
		}
	}
	if err := json.Unmarshal(tools, &d.Tools); err != nil {
		return nil, fmt.Errorf("decode tools of agent %s: %w", d.Name, err)
	}
	if skills != nil {
		if err := json.Unmarshal(skills, &d.Skills); err != nil {
			return nil, fmt.Errorf("decode skills of agent %s: %w", d.Name, err)
		}
		if d.Skills == nil {
			d.Skills = []string{}
		}
	}
	if err := json.Unmarshal(policy, &d.MCPServers); err != nil {
		return nil, fmt.Errorf("decode mcp_servers of agent %s: %w", d.Name, err)
	}
	if d.Tools == nil {
		d.Tools = []string{}
	}
	if d.MCPServers == nil {
		d.MCPServers = []string{}
	}
	return &d, nil
}

// encodeList 字符串数组 → jsonb 文本（nil 编码为 []）。
func encodeList(items []string) (string, error) {
	if items == nil {
		items = []string{}
	}
	raw, err := json.Marshal(items)
	if err != nil {
		return "", fmt.Errorf("encode list: %w", err)
	}
	return string(raw), nil
}

// encodeLists 依次编码多个字符串数组。
func encodeLists(lists ...[]string) ([]string, error) {
	out := make([]string, 0, len(lists))
	for _, l := range lists {
		raw, err := encodeList(l)
		if err != nil {
			return nil, err
		}
		out = append(out, raw)
	}
	return out, nil
}

// encodeSkills 技能白名单：nil → SQL NULL（不限定）。
func encodeSkills(items []string) (any, error) {
	if items == nil {
		return nil, nil
	}
	raw, err := encodeList(items)
	if err != nil {
		return nil, err
	}
	return raw, nil
}

// definitionRepo Agent 定义仓储的 PostgreSQL 实现。
type definitionRepo struct {
	data *basedata.Data
}

// NewDefinitionRepo new a definitionRepo.
func NewDefinitionRepo(data *basedata.Data) *definitionRepo {
	return &definitionRepo{data: data}
}

// Create implements biz.DefinitionWriter.
func (r *definitionRepo) Create(ctx context.Context, d *biz.Definition) error {
	tools, err := encodeList(d.Tools)
	if err != nil {
		return err
	}
	skills, err := encodeSkills(d.Skills)
	if err != nil {
		return err
	}
	servers, err := encodeList(d.MCPServers)
	if err != nil {
		return err
	}
	extra, err := encodeLists(d.AutoTools, d.NotifyUserIDs, d.NotifyEvents)
	if err != nil {
		return err
	}
	if _, err := r.data.Pool.Exec(ctx,
		`INSERT INTO agent_definition (id, name, title, description, instructions, user_id, tools, skills, mcp_servers, write_policy, max_steps,
		   run_timeout_seconds, daily_token_budget, enabled, create_user, update_user, create_time, update_time, auto_tools, notify_user_ids, notify_events,
		   max_followups, post_result, strong_steps)
		 VALUES ($1, $2, $3, $4, $5, $6, $7::jsonb, $8::jsonb, $9::jsonb, $10, $11, $12, $13, false, $14, $14, now(), now(), $15::jsonb, $16::jsonb, $17::jsonb,
		   $18, $19, $20)`,
		d.ID, d.Name, d.Title, d.Description, d.Instructions, d.UserID, tools, skills, servers, d.WritePolicy, d.MaxSteps,
		d.RunTimeoutSeconds, d.DailyTokenBudget, basedata.OperatorArg(ctx), extra[0], extra[1], extra[2], d.MaxFollowups, d.PostResult, d.StrongSteps); err != nil {
		return dbx.MapUniqueViolation(fmt.Errorf("insert agent definition: %w", err), definitionUniqueErrors)
	}
	return nil
}

// Mutate implements biz.DefinitionWriter。
func (r *definitionRepo) Mutate(ctx context.Context, id string, mutate func(current *biz.Definition) (*biz.DefinitionMutation, error)) error {
	return dbx.WithTx(ctx, r.data.Pool, func(tx pgx.Tx) error {
		current, err := scanDefinition(tx.QueryRow(ctx,
			"SELECT "+definitionColumns+" FROM agent_definition d WHERE d.id = $1 AND d.delete_time IS NULL FOR UPDATE", id).Scan)
		if err != nil {
			return dbx.OrNotFoundf(err, biz.ErrAgentNotFound, "lock agent definition")
		}
		m, err := mutate(current)
		if err != nil {
			return err
		}
		if m.Skip {
			return nil
		}
		tools, err := encodeList(m.Next.Tools)
		if err != nil {
			return err
		}
		skills, err := encodeSkills(m.Next.Skills)
		if err != nil {
			return err
		}
		servers, err := encodeList(m.Next.MCPServers)
		if err != nil {
			return err
		}
		extra, err := encodeLists(m.Next.AutoTools, m.Next.NotifyUserIDs, m.Next.NotifyEvents)
		if err != nil {
			return err
		}
		if _, err := tx.Exec(ctx,
			`UPDATE agent_definition
			 SET title = $2, description = $3, instructions = $4, user_id = $5, tools = $6::jsonb, skills = $7::jsonb, mcp_servers = $8::jsonb,
			     write_policy = $9, max_steps = $10, run_timeout_seconds = $11, daily_token_budget = $12, enabled = $13,
			     update_user = $14, update_time = now(), auto_tools = $15::jsonb, notify_user_ids = $16::jsonb, notify_events = $17::jsonb,
			     max_followups = $18, post_result = $19, strong_steps = $20
			 WHERE id = $1`,
			id, m.Next.Title, m.Next.Description, m.Next.Instructions, m.Next.UserID, tools, skills, servers, m.Next.WritePolicy,
			m.Next.MaxSteps, m.Next.RunTimeoutSeconds, m.Next.DailyTokenBudget, m.Next.Enabled, basedata.OperatorArg(ctx), extra[0], extra[1], extra[2],
			m.Next.MaxFollowups, m.Next.PostResult, m.Next.StrongSteps); err != nil {
			return fmt.Errorf("update agent definition: %w", err)
		}
		if current.Enabled && !m.Next.Enabled {
			// 停用即排空：排队与挂起中的运行一并取消（停用后领取会被 core 以 400 拒绝、挂起的会无限等人；停用期间换了机器账号
			// 再启用，旧会话的运行也无法续跑）。定时触发器的 next_time 不动：领取时 Agent 停用的会被跳过，再启用后过期太久的
			// 那一次只推进时间不补跑（见 TriggerUsecase.FireSchedules 的补跑窗口）。
			if _, err := tx.Exec(ctx,
				"UPDATE agent_run SET status = $2, finish_time = now(), update_time = now(), last_error = 'agent disabled' WHERE agent_id = $1 AND status IN ($3, $4)",
				id, biz.RunCancelled, biz.RunPending, biz.RunWaiting); err != nil {
				return fmt.Errorf("cancel agent runs: %w", err)
			}
			if err := cancelFollowups(ctx, tx, id, "agent disabled"); err != nil {
				return err
			}
		}
		return nil
	})
}

// cancelFollowups 取消某 Agent 全部待触发的跟进事项（停用 / 删除时同事务调用：停用的 Agent 不该在将来被自己排的日程叫醒）。
func cancelFollowups(ctx context.Context, tx pgx.Tx, agentID, reason string) error {
	if _, err := tx.Exec(ctx,
		"UPDATE agent_followup SET status = 'cancelled', close_reason = $2, update_time = now() WHERE agent_id = $1 AND status = 'pending'",
		agentID, reason); err != nil {
		return fmt.Errorf("cancel agent follow-ups: %w", err)
	}
	return nil
}

// SoftDelete implements biz.DefinitionWriter：软删 + 停用触发器 + 取消未结束的运行，同一事务。
func (r *definitionRepo) SoftDelete(ctx context.Context, id string) error {
	return dbx.WithTx(ctx, r.data.Pool, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx,
			"UPDATE agent_definition SET delete_time = now(), enabled = false, update_user = $2, update_time = now() WHERE id = $1 AND delete_time IS NULL",
			id, basedata.OperatorArg(ctx))
		if err != nil {
			return fmt.Errorf("delete agent definition: %w", err)
		}
		if tag.RowsAffected() == 0 {
			return biz.ErrAgentNotFound
		}
		if _, err := tx.Exec(ctx, "UPDATE agent_trigger SET enabled = false, next_time = NULL, update_time = now() WHERE agent_id = $1 AND enabled", id); err != nil {
			return fmt.Errorf("disable agent triggers: %w", err)
		}
		if _, err := tx.Exec(ctx,
			"UPDATE agent_run SET status = $2, finish_time = now(), update_time = now(), last_error = 'agent deleted' WHERE agent_id = $1 AND status IN ($3, $4)",
			id, biz.RunCancelled, biz.RunPending, biz.RunWaiting); err != nil {
			return fmt.Errorf("cancel agent runs: %w", err)
		}
		return cancelFollowups(ctx, tx, id, "agent deleted")
	})
}

// Get implements biz.DefinitionReader（含触发器）。
func (r *definitionRepo) Get(ctx context.Context, id string) (*biz.Definition, error) {
	d, err := scanDefinition(r.data.Pool.QueryRow(ctx,
		"SELECT "+definitionColumns+" FROM agent_definition d WHERE d.id = $1 AND d.delete_time IS NULL", id).Scan)
	if err != nil {
		return nil, dbx.OrNotFoundf(err, biz.ErrAgentNotFound, "get agent definition")
	}
	triggers, err := listTriggers(ctx, r.data.Pool, id)
	if err != nil {
		return nil, err
	}
	for _, t := range triggers {
		d.Triggers = append(d.Triggers, *t)
	}
	return d, nil
}

// List implements biz.DefinitionReader（不含触发器），按名称升序。
func (r *definitionRepo) List(ctx context.Context, filter biz.DefinitionFilter, page, pageSize int64) ([]*biz.Definition, int64, error) {
	cond := dbx.Where().Alive("d").Keyword([]string{"d.name", "d.title"}, filter.Keyword)
	if filter.Enabled != nil {
		cond.And("d.enabled = ?", *filter.Enabled)
	}
	items := make([]*biz.Definition, 0, pageSize)
	total, err := dbx.Page(ctx, r.data.Pool, dbx.PageQuery{
		Name: "agent definitions", Select: definitionColumns, From: "agent_definition d", Where: cond,
		Sort: dbx.Sort{"": "d.name"}, Page: page, Size: pageSize,
		Scan: func(rows pgx.Rows) error {
			d, err := scanDefinition(rows.Scan)
			if err != nil {
				return err
			}
			items = append(items, d)
			return nil
		},
	})
	if err != nil {
		return nil, 0, err
	}
	return items, total, nil
}
