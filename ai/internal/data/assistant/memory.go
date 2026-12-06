package data

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	biz "github.com/lanyulei/reborn/backend/ai/internal/biz/assistant"
	basedata "github.com/lanyulei/reborn/backend/ai/internal/data"
	"github.com/lanyulei/reborn/backend/kit/dbx"
)

var _ biz.MemoryStore = (*memoryStore)(nil)

// 记忆存储参数。
const (
	// memoryVectorProbeTimeout 启动时探测向量列的时限。
	memoryVectorProbeTimeout = 3 * time.Second
	// memoryDedupDistance 写入时与已有记忆的余弦距离小于它视为同一件事：只记一次命中，不重复写。
	memoryDedupDistance = 0.08
	// memoryEmbedTimeout 写入 / 召回时向量化的时限（失败退化为按时间召回 / 不带向量写入，不阻断对话）。
	memoryEmbedTimeout = 5 * time.Second
)

// memoryStore 记忆存储的 PostgreSQL 实现（agent_memory：SELECT / INSERT / UPDATE 命中统计；复核与删除只经 core）。
// 配置了向量化且库里有向量列时按语义召回，否则按时间。
type memoryStore struct {
	data     *basedata.Data
	embedder Embedder
	vector   bool
	log      *slog.Logger
}

// NewMemoryStore new a memoryStore：探测向量列（迁移 0121 的条件 DDL）。
func NewMemoryStore(data *basedata.Data, embedder *EmbeddingClient, logger *slog.Logger) *memoryStore {
	s := &memoryStore{data: data, embedder: embedder, log: logger}
	s.vector = s.probeVectorColumn()
	if embedder.Enabled() && !s.vector {
		logger.Info("agent memory: embedding configured but pgvector column absent; recall runs by recency")
	}
	return s
}

func (s *memoryStore) probeVectorColumn() bool {
	ctx, cancel := context.WithTimeout(context.Background(), memoryVectorProbeTimeout)
	defer cancel()
	var ok bool
	if err := s.data.Pool.QueryRow(ctx,
		`SELECT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_name = 'agent_memory' AND column_name = 'embedding')`).Scan(&ok); err != nil {
		s.log.Warn("agent memory: probe vector column failed; recall runs by recency", "error", err)
		return false
	}
	return ok
}

// semantic 本次是否能按语义召回 / 写向量。
func (s *memoryStore) semantic() bool { return s.vector && s.embedder != nil && s.embedder.Enabled() }

// embed 单段文本的向量（失败返回 nil，只记日志）。
func (s *memoryStore) embed(ctx context.Context, text string) []float32 {
	if !s.semantic() || strings.TrimSpace(text) == "" {
		return nil
	}
	ectx, cancel := context.WithTimeout(ctx, memoryEmbedTimeout)
	defer cancel()
	vecs, err := s.embedder.Embed(ectx, []string{text})
	if err != nil || len(vecs) != 1 {
		s.log.WarnContext(ctx, "agent memory: embed failed; falling back", "error", err)
		return nil
	}
	return vecs[0]
}

// Recall implements biz.MemoryStore：生效且未过期的记忆。有查询向量时按余弦距离升序（没有向量的记忆排最后），否则按创建
// 时间倒序；召回的记一次命中。作用域以 (scope, key) 对匹配。
func (s *memoryStore) Recall(ctx context.Context, scopes []biz.MemoryScope, query string, limit int) ([]biz.MemoryItem, error) {
	if len(scopes) == 0 || limit <= 0 {
		return nil, nil
	}
	cond := dbx.Where().Alive().And("status = ?", biz.MemoryActive).Raw("(expire_time IS NULL OR expire_time > now())")
	parts := make([]string, 0, len(scopes))
	for _, sc := range scopes {
		parts = append(parts, "(scope = "+cond.Add(sc.Scope)+" AND scope_key = "+cond.Add(sc.Key)+")")
	}
	cond.Raw("(" + strings.Join(parts, " OR ") + ")")
	where, args := cond.Build()
	order := "create_time DESC, id DESC"
	if vec := s.embed(ctx, query); vec != nil {
		args = append(args, vectorLiteral(vec))
		order = fmt.Sprintf("embedding <=> $%d::halfvec NULLS LAST, create_time DESC", len(args))
	}
	args = append(args, limit)
	rows, err := s.data.Pool.Query(ctx,
		fmt.Sprintf("SELECT id::text, scope, scope_key, content, create_time FROM agent_memory WHERE %s ORDER BY %s LIMIT $%d", where, order, len(args)), args...)
	if err != nil {
		return nil, fmt.Errorf("recall agent memories: %w", err)
	}
	defer rows.Close()
	out := make([]biz.MemoryItem, 0, limit)
	ids := make([]string, 0, limit)
	for rows.Next() {
		var (
			id string
			it biz.MemoryItem
		)
		if err := rows.Scan(&id, &it.Scope, &it.Key, &it.Content, &it.CreateTime); err != nil {
			return nil, fmt.Errorf("scan agent memory: %w", err)
		}
		out = append(out, it)
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(ids) > 0 {
		// 命中统计是软信息：失败只记日志。
		if _, err := s.data.Pool.Exec(ctx, "UPDATE agent_memory SET hit_count = hit_count + 1, last_hit_time = now() WHERE id = ANY($1::uuid[])", ids); err != nil {
			s.log.WarnContext(ctx, "agent memory: record hits", "error", err)
		}
	}
	return out, nil
}

// Save implements biz.MemoryStore：先按内容精确查重（md5 部分索引），再按语义查重（同作用域、余弦距离小于阈值的生效记忆
// 视为同一件事：记一次命中、不重复写）；都没有才插入（带向量）。
func (s *memoryStore) Save(ctx context.Context, e biz.MemoryEntry) error {
	vec := s.embed(ctx, e.Content)
	if vec != nil {
		var dup string
		err := s.data.Pool.QueryRow(ctx,
			`SELECT id::text FROM agent_memory
			 WHERE scope = $1 AND scope_key = $2 AND delete_time IS NULL AND status IN ('pending', 'active')
			   AND (expire_time IS NULL OR expire_time > now()) AND embedding IS NOT NULL AND embedding <=> $3::halfvec < $4
			 ORDER BY embedding <=> $3::halfvec LIMIT 1`,
			e.Scope, e.Key, vectorLiteral(vec), memoryDedupDistance).Scan(&dup)
		switch {
		case err == nil:
			_, err = s.data.Pool.Exec(ctx, "UPDATE agent_memory SET hit_count = hit_count + 1, last_hit_time = now() WHERE id = $1::uuid", dup)
			if err != nil {
				return fmt.Errorf("touch duplicate agent memory: %w", err)
			}
			return nil
		case !errors.Is(err, errNoRows()):
			s.log.WarnContext(ctx, "agent memory: semantic dedup failed; inserting", "error", err)
		}
	}
	var embedding any
	if vec != nil {
		embedding = vectorLiteral(vec)
	}
	cols, vals := "", ""
	if s.vector {
		cols, vals = ", embedding", ", $10::halfvec"
	}
	args := []any{e.ID, e.Scope, e.Key, e.Content, e.Status, dbx.NilIfEmpty(e.SourceUserID), dbx.NilIfEmpty(e.SourceAgentID), dbx.NilIfEmpty(e.ConversationID), e.ExpireTime}
	if s.vector {
		args = append(args, embedding)
	}
	if _, err := s.data.Pool.Exec(ctx,
		`INSERT INTO agent_memory (id, scope, scope_key, content, status, source_user_id, source_agent_id, conversation_id, expire_time`+cols+`)
		 SELECT $1::uuid, $2::text, $3::text, $4::text, $5::text, $6::uuid, $7::uuid, $8::uuid, $9::timestamptz`+vals+`
		 WHERE NOT EXISTS (
		   SELECT 1 FROM agent_memory
		   WHERE scope = $2::text AND scope_key = $3::text AND md5(content) = md5($4::text) AND content = $4::text
		     AND delete_time IS NULL AND status IN ('pending', 'active')
		     AND (expire_time IS NULL OR expire_time > now()))`, args...); err != nil {
		return fmt.Errorf("insert agent memory: %w", err)
	}
	return nil
}
