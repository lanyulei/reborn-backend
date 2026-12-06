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

var _ biz.McpServerRepo = (*mcpRepo)(nil)

// mcpUniqueErrors 唯一约束名 → 业务哨兵。
var mcpUniqueErrors = map[string]error{
	"uk_agent_mcp_server_name": biz.ErrMcpServerNameExists,
}

// mcpColumns 服务查询列序（含两个计数子查询），与 scanMcpServer 对应。s 为表别名。
const mcpColumns = "s.id::text, s.name, s.title, s.description, s.url, s.auth_type, s.auth_header, s.secret, s.role_ids, s.enabled, " +
	"s.sync_status, s.sync_error, s.sync_time, COALESCE(s.create_user::text, ''), COALESCE(s.update_user::text, ''), s.create_time, s.update_time, " +
	"(SELECT count(*) FROM agent_mcp_tool t WHERE t.server_id = s.id), " +
	"(SELECT count(*) FROM agent_mcp_tool t WHERE t.server_id = s.id AND t.approved)"

// scanMcpServer 扫描一行服务。
func scanMcpServer(scan func(dest ...any) error) (*biz.McpServer, error) {
	var (
		s     biz.McpServer
		roles []byte
	)
	if err := scan(&s.ID, &s.Name, &s.Title, &s.Description, &s.URL, &s.AuthType, &s.AuthHeader, &s.Secret, &roles, &s.Enabled,
		&s.SyncStatus, &s.SyncError, &s.SyncTime, &s.CreateUser, &s.UpdateUser, &s.CreateTime, &s.UpdateTime, &s.ToolTotal, &s.ToolApproved); err != nil {
		return nil, err
	}
	if err := json.Unmarshal(roles, &s.RoleIDs); err != nil {
		return nil, fmt.Errorf("decode role_ids of mcp server %s: %w", s.Name, err)
	}
	if s.RoleIDs == nil {
		s.RoleIDs = []string{}
	}
	return &s, nil
}

// mcpToolColumns 工具快照列序，与 scanMcpTool 对应。
const mcpToolColumns = "name, tool_name, title, description, input_schema, read_only_hint, read_only, approved, changed, hash::text"

func scanMcpTool(scan func(dest ...any) error) (*biz.McpTool, error) {
	var (
		t      biz.McpTool
		schema []byte
	)
	if err := scan(&t.Name, &t.ToolName, &t.Title, &t.Description, &schema, &t.ReadOnlyHint, &t.ReadOnly, &t.Approved, &t.Changed, &t.Hash); err != nil {
		return nil, err
	}
	t.InputSchema = json.RawMessage(schema)
	return &t, nil
}

// encodeRoleIDs 角色数组的 jsonb 编码。
func encodeRoleIDs(ids []string) (string, error) {
	if ids == nil {
		ids = []string{}
	}
	raw, err := json.Marshal(ids)
	if err != nil {
		return "", fmt.Errorf("encode role ids: %w", err)
	}
	return string(raw), nil
}

// mcpRepo MCP 服务与工具快照仓储的 PostgreSQL 实现。
type mcpRepo struct {
	data *basedata.Data
}

// NewMcpRepo new a mcpRepo.
func NewMcpRepo(data *basedata.Data) *mcpRepo {
	return &mcpRepo{data: data}
}

// Create implements biz.McpServerWriter.
func (r *mcpRepo) Create(ctx context.Context, s *biz.McpServer) error {
	roles, err := encodeRoleIDs(s.RoleIDs)
	if err != nil {
		return err
	}
	if _, err := r.data.Pool.Exec(ctx,
		`INSERT INTO agent_mcp_server (id, name, title, description, url, auth_type, auth_header, secret, role_ids, enabled, sync_status,
		   create_user, update_user, create_time, update_time)
		 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9::jsonb, false, $10, $11, $11, now(), now())`,
		s.ID, s.Name, s.Title, s.Description, s.URL, s.AuthType, s.AuthHeader, dbx.NilIfEmptyBytes(s.Secret), roles, biz.McpSyncNever,
		basedata.OperatorArg(ctx)); err != nil {
		return dbx.MapUniqueViolation(fmt.Errorf("insert agent mcp server: %w", err), mcpUniqueErrors)
	}
	return nil
}

// lockServer FOR UPDATE 锁行并读当前值（不含工具快照，带计数）。
func lockServer(ctx context.Context, tx pgx.Tx, id string) (*biz.McpServer, error) {
	s, err := scanMcpServer(tx.QueryRow(ctx,
		"SELECT "+mcpColumns+" FROM agent_mcp_server s WHERE s.id = $1 AND s.delete_time IS NULL FOR UPDATE OF s", id).Scan)
	if err != nil {
		return nil, dbx.OrNotFoundf(err, biz.ErrMcpServerNotFound, "lock agent mcp server")
	}
	return s, nil
}

// Mutate implements biz.McpServerWriter。
func (r *mcpRepo) Mutate(ctx context.Context, id string, mutate func(current *biz.McpServer) (*biz.McpServerMutation, error)) error {
	return dbx.WithTx(ctx, r.data.Pool, func(tx pgx.Tx) error {
		current, err := lockServer(ctx, tx, id)
		if err != nil {
			return err
		}
		m, err := mutate(current)
		if err != nil {
			return err
		}
		if m.Skip {
			return nil
		}
		roles, err := encodeRoleIDs(m.Next.RoleIDs)
		if err != nil {
			return err
		}
		if _, err := tx.Exec(ctx,
			`UPDATE agent_mcp_server
			 SET title = $2, description = $3, url = $4, auth_type = $5, auth_header = $6, secret = $7, role_ids = $8::jsonb, enabled = $9,
			     update_user = $10, update_time = now()
			 WHERE id = $1`,
			id, m.Next.Title, m.Next.Description, m.Next.URL, m.Next.AuthType, m.Next.AuthHeader, dbx.NilIfEmptyBytes(m.Next.Secret), roles,
			m.Next.Enabled, basedata.OperatorArg(ctx)); err != nil {
			return fmt.Errorf("update agent mcp server: %w", err)
		}
		if m.RevokeTools {
			if _, err := tx.Exec(ctx,
				"UPDATE agent_mcp_tool SET approved = false, changed = true, update_time = now() WHERE server_id = $1 AND approved", id); err != nil {
				return fmt.Errorf("revoke agent mcp tools: %w", err)
			}
		}
		return nil
	})
}

// SoftDelete implements biz.McpServerWriter。
func (r *mcpRepo) SoftDelete(ctx context.Context, id string) error {
	tag, err := r.data.Pool.Exec(ctx,
		"UPDATE agent_mcp_server SET delete_time = now(), enabled = false, update_user = $2, update_time = now() WHERE id = $1 AND delete_time IS NULL",
		id, basedata.OperatorArg(ctx))
	if err != nil {
		return fmt.Errorf("delete agent mcp server: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return biz.ErrMcpServerNotFound
	}
	return nil
}

// Get implements biz.McpServerReader（含工具快照，按工具名升序）。
func (r *mcpRepo) Get(ctx context.Context, id string) (*biz.McpServer, error) {
	s, err := scanMcpServer(r.data.Pool.QueryRow(ctx,
		"SELECT "+mcpColumns+" FROM agent_mcp_server s WHERE s.id = $1 AND s.delete_time IS NULL", id).Scan)
	if err != nil {
		return nil, dbx.OrNotFoundf(err, biz.ErrMcpServerNotFound, "get agent mcp server")
	}
	rows, err := r.data.Pool.Query(ctx, "SELECT "+mcpToolColumns+" FROM agent_mcp_tool WHERE server_id = $1 ORDER BY name", id)
	if err != nil {
		return nil, fmt.Errorf("list agent mcp tools: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		t, err := scanMcpTool(rows.Scan)
		if err != nil {
			return nil, fmt.Errorf("scan agent mcp tool: %w", err)
		}
		s.Tools = append(s.Tools, *t)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list agent mcp tools: %w", err)
	}
	return s, nil
}

// List implements biz.McpServerReader（不含工具快照），按名称升序。
func (r *mcpRepo) List(ctx context.Context, filter biz.McpServerFilter, page, pageSize int64) ([]*biz.McpServer, int64, error) {
	cond := dbx.Where().Alive("s").Keyword([]string{"s.name", "s.title", "s.url"}, filter.Keyword)
	if filter.Enabled != nil {
		cond.And("s.enabled = ?", *filter.Enabled)
	}
	items := make([]*biz.McpServer, 0, pageSize)
	total, err := dbx.Page(ctx, r.data.Pool, dbx.PageQuery{
		Name: "agent mcp servers", Select: mcpColumns, From: "agent_mcp_server s", Where: cond,
		Sort: dbx.Sort{"": "s.name"}, Page: page, Size: pageSize,
		Scan: func(rows pgx.Rows) error {
			s, err := scanMcpServer(rows.Scan)
			if err != nil {
				return err
			}
			items = append(items, s)
			return nil
		},
	})
	if err != nil {
		return nil, 0, err
	}
	return items, total, nil
}

// ListEnabled implements biz.McpServerReader：启用且有已批准工具的服务（ID / Name / RoleIDs）。
func (r *mcpRepo) ListEnabled(ctx context.Context) ([]*biz.McpServer, error) {
	rows, err := r.data.Pool.Query(ctx,
		`SELECT s.id::text, s.name, s.role_ids FROM agent_mcp_server s
		 WHERE s.delete_time IS NULL AND s.enabled AND EXISTS (SELECT 1 FROM agent_mcp_tool t WHERE t.server_id = s.id AND t.approved)
		 ORDER BY s.name`)
	if err != nil {
		return nil, fmt.Errorf("list enabled agent mcp servers: %w", err)
	}
	defer rows.Close()
	out := make([]*biz.McpServer, 0, 8)
	for rows.Next() {
		var (
			s     biz.McpServer
			roles []byte
		)
		if err := rows.Scan(&s.ID, &s.Name, &roles); err != nil {
			return nil, fmt.Errorf("scan agent mcp server: %w", err)
		}
		if err := json.Unmarshal(roles, &s.RoleIDs); err != nil {
			return nil, fmt.Errorf("decode role_ids of mcp server %s: %w", s.Name, err)
		}
		out = append(out, &s)
	}
	return out, rows.Err()
}

// ListNames implements biz.McpServerIndex。
func (r *mcpRepo) ListNames(ctx context.Context) ([]string, error) {
	rows, err := r.data.Pool.Query(ctx, "SELECT name FROM agent_mcp_server WHERE delete_time IS NULL ORDER BY name")
	if err != nil {
		return nil, fmt.Errorf("list agent mcp server names: %w", err)
	}
	names, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, fmt.Errorf("scan agent mcp server names: %w", err)
	}
	return names, nil
}

// SaveSync implements biz.McpToolWriter：同一事务里更新同步列、按哈希合并工具快照。
func (r *mcpRepo) SaveSync(ctx context.Context, serverID string, result biz.McpSyncResult) error {
	return dbx.WithTx(ctx, r.data.Pool, func(tx pgx.Tx) error {
		current, err := lockServer(ctx, tx, serverID)
		if err != nil {
			return err
		}
		if result.Fingerprint != "" && result.Fingerprint != current.ConnFingerprint() {
			// 发现期间地址 / 认证被改过：快照来自旧服务，作废（Update 已撤销批准并停用，管理员需重新同步）。
			return biz.ErrMcpSyncStale
		}
		status := result.Status
		if status == biz.McpSyncFailed {
			_, err := tx.Exec(ctx,
				"UPDATE agent_mcp_server SET sync_status = $2, sync_error = $3, sync_time = now() WHERE id = $1",
				serverID, status, result.Error)
			if err != nil {
				return fmt.Errorf("record agent mcp sync failure: %w", err)
			}
			return nil
		}
		// 旧快照的哈希与复核结论。
		old := make(map[string]biz.McpTool, 16)
		rows, err := tx.Query(ctx, "SELECT "+mcpToolColumns+" FROM agent_mcp_tool WHERE server_id = $1 FOR UPDATE", serverID)
		if err != nil {
			return fmt.Errorf("lock agent mcp tools: %w", err)
		}
		for rows.Next() {
			t, err := scanMcpTool(rows.Scan)
			if err != nil {
				rows.Close()
				return fmt.Errorf("scan agent mcp tool: %w", err)
			}
			old[t.Name] = *t
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return fmt.Errorf("lock agent mcp tools: %w", err)
		}
		changed := false
		keep := make([]string, 0, len(result.Tools))
		for _, t := range result.Tools {
			keep = append(keep, t.Name)
			prev, exists := old[t.Name]
			approved, readOnly, flag := false, false, false
			switch {
			case !exists:
				changed = true
			case prev.Hash == t.Hash:
				approved, readOnly, flag = prev.Approved, prev.ReadOnly, prev.Changed
			default:
				// 描述 / 入参结构变了：撤销批准、重置读写标注，等管理员复核。
				changed, flag = true, true
			}
			if _, err := tx.Exec(ctx,
				`INSERT INTO agent_mcp_tool (server_id, name, tool_name, title, description, input_schema, read_only_hint, read_only, approved, changed, hash)
				 VALUES ($1, $2, $3, $4, $5, $6::jsonb, $7, $8, $9, $10, $11)
				 ON CONFLICT (server_id, name) DO UPDATE
				 SET tool_name = EXCLUDED.tool_name, title = EXCLUDED.title, description = EXCLUDED.description, input_schema = EXCLUDED.input_schema,
				     read_only_hint = EXCLUDED.read_only_hint, read_only = EXCLUDED.read_only, approved = EXCLUDED.approved, changed = EXCLUDED.changed,
				     hash = EXCLUDED.hash, update_time = now()`,
				serverID, t.Name, t.ToolName, t.Title, t.Description, string(t.InputSchema), t.ReadOnlyHint, readOnly, approved, flag, t.Hash); err != nil {
				return fmt.Errorf("upsert agent mcp tool %s: %w", t.Name, err)
			}
		}
		tag, err := tx.Exec(ctx, "DELETE FROM agent_mcp_tool WHERE server_id = $1 AND NOT (name = ANY($2::text[]))", serverID, keep)
		if err != nil {
			return fmt.Errorf("prune agent mcp tools: %w", err)
		}
		if tag.RowsAffected() > 0 {
			changed = true
		}
		if changed {
			status = biz.McpSyncChanged
		}
		// 没有已批准工具的服务不能保持启用（新工具或变化撤销了批准）。
		if _, err := tx.Exec(ctx,
			`UPDATE agent_mcp_server
			 SET sync_status = $2, sync_error = $3, sync_time = now(),
			     enabled = enabled AND EXISTS (SELECT 1 FROM agent_mcp_tool t WHERE t.server_id = agent_mcp_server.id AND t.approved)
			 WHERE id = $1`,
			serverID, status, result.Error); err != nil {
			return fmt.Errorf("record agent mcp sync: %w", err)
		}
		return nil
	})
}

// Review implements biz.McpToolWriter：逐条条件更新；任何一条不存在整批回滚。批准即清 changed。
func (r *mcpRepo) Review(ctx context.Context, serverID string, reviews []biz.McpToolReview) error {
	return dbx.WithTx(ctx, r.data.Pool, func(tx pgx.Tx) error {
		if _, err := lockServer(ctx, tx, serverID); err != nil {
			return err
		}
		for _, rv := range reviews {
			tag, err := tx.Exec(ctx,
				`UPDATE agent_mcp_tool SET approved = $3, read_only = $4, changed = CASE WHEN $3 THEN false ELSE changed END, update_time = now()
				 WHERE server_id = $1 AND name = $2`, serverID, rv.Name, rv.Approved, rv.ReadOnly)
			if err != nil {
				return fmt.Errorf("review agent mcp tool %s: %w", rv.Name, err)
			}
			if tag.RowsAffected() == 0 {
				return fmt.Errorf("%w: %s", biz.ErrMcpToolNotFound, rv.Name)
			}
		}
		// 撤销到一个都不剩时服务自动停用。
		if _, err := tx.Exec(ctx,
			`UPDATE agent_mcp_server SET enabled = enabled AND EXISTS (SELECT 1 FROM agent_mcp_tool t WHERE t.server_id = agent_mcp_server.id AND t.approved),
			     update_user = $2, update_time = now()
			 WHERE id = $1`, serverID, basedata.OperatorArg(ctx)); err != nil {
			return fmt.Errorf("update agent mcp server after review: %w", err)
		}
		return nil
	})
}
