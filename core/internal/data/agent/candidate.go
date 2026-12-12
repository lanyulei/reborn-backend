package data

import (
	"context"
	"fmt"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/agent"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
)

var _ biz.CandidateRefs = (*candidateRefs)(nil)

// candidateRefs 评测候选在本域的关联（只读 agent_definition / agent_run）。
type candidateRefs struct {
	data *basedata.Data
}

// NewCandidateRefs new a candidateRefs.
func NewCandidateRefs(data *basedata.Data) *candidateRefs { return &candidateRefs{data: data} }

// AgentNames implements biz.CandidateRefs（含已删除的定义）。
func (r *candidateRefs) AgentNames(ctx context.Context, agentIDs []string) (map[string]string, error) {
	return r.pairs(ctx, "list agent names",
		"SELECT id::text, name FROM agent_definition WHERE id = ANY($1::uuid[])", agentIDs)
}

// RunsByConversation implements biz.CandidateRefs：同一会话有多条运行时取最近创建的。
func (r *candidateRefs) RunsByConversation(ctx context.Context, conversationIDs []string) (map[string]string, error) {
	return r.pairs(ctx, "list runs by conversation",
		`SELECT DISTINCT ON (conversation_id) conversation_id::text, id::text FROM agent_run
		 WHERE conversation_id = ANY($1::uuid[]) ORDER BY conversation_id, create_time DESC, id DESC`, conversationIDs)
}

// pairs 执行一条返回 (键, 值) 两列的查询并收成 map；ids 为空不查库。
func (r *candidateRefs) pairs(ctx context.Context, what, sql string, ids []string) (map[string]string, error) {
	out := make(map[string]string, len(ids))
	if len(ids) == 0 {
		return out, nil
	}
	rows, err := r.data.Pool.Query(ctx, sql, ids)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", what, err)
	}
	defer rows.Close()
	for rows.Next() {
		var k, v string
		if err := rows.Scan(&k, &v); err != nil {
			return nil, fmt.Errorf("%s: %w", what, err)
		}
		out[k] = v
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("%s: %w", what, err)
	}
	return out, nil
}
