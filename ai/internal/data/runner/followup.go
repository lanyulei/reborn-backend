package data

import (
	"context"
	"errors"
	"fmt"
	"strings"

	biz "github.com/lanyulei/reborn/backend/ai/internal/biz/assistant"
	basedata "github.com/lanyulei/reborn/backend/ai/internal/data"

	"github.com/jackc/pgx/v5/pgconn"
)

var _ biz.FollowupStore = (*followupStore)(nil)

// followupPendingIndex 「一条跟进链同一时刻至多一条待触发的跟进」的部分唯一索引（迁移 0126）。
const followupPendingIndex = "uk_agent_followup_pending"

// followupStore 跟进事项存储的 PostgreSQL 实现（agent_followup：数据面只插入；触发与取消在 core）。接口由会话内核
// （biz/assistant 的内置工具 schedule_followup）声明，实现归编排层。
type followupStore struct {
	data *basedata.Data
}

// NewFollowupStore new a followupStore.
func NewFollowupStore(data *basedata.Data) *followupStore { return &followupStore{data: data} }

// Schedule implements biz.FollowupStore。只在来源运行仍在执行（pending）时插入：运行已被取消 / Agent 已停用（运行随之取消）
// 的，登记不进去——不会留下一条没人管的跟进。
func (s *followupStore) Schedule(ctx context.Context, e biz.FollowupEntry) error {
	anchorType, anchorID, _ := strings.Cut(e.Anchor, ":")
	tag, err := s.data.Pool.Exec(ctx,
		`INSERT INTO agent_followup (id, agent_id, run_id, root_run_id, seq, anchor_type, anchor_id, note, due_time)
		 SELECT $1::uuid, r.agent_id, r.id, $4::uuid, $5::int, $6::text, $7::text, $8::text, $9::timestamptz
		 FROM agent_run r WHERE r.id = $3::uuid AND r.agent_id = $2::uuid AND r.status = 'pending'`,
		e.ID, e.AgentID, e.RunID, e.RootRunID, e.Seq, anchorType, anchorID, e.Note, e.DueTime)
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23505" && pgErr.ConstraintName == followupPendingIndex {
			return biz.ErrFollowupExists
		}
		return fmt.Errorf("insert agent follow-up: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("insert agent follow-up: run %s is no longer running", e.RunID)
	}
	return nil
}
