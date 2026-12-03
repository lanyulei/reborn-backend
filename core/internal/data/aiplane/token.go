package data

import (
	"context"
	"fmt"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/aiplane"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"

	"github.com/jackc/pgx/v5"
)

// TokenAudit implements biz.TokenAudit：机器令牌签发记录（system_machine_token）。
type TokenAudit struct {
	data *basedata.Data
}

// NewTokenAudit new a TokenAudit.
func NewTokenAudit(data *basedata.Data) *TokenAudit { return &TokenAudit{data: data} }

// Issue implements biz.TokenAudit：一条语句完成「最近一分钟内该账号的签发数未超限」与「request_id 未出现过」两项判定并
// 落记录——插进去了返回 true；没插进去（超限或重放）返回 false。多副本并发时限频是软的（各自读到的计数可能略旧）。
func (a *TokenAudit) Issue(ctx context.Context, rec biz.MachineTokenRecord, perMinute int) (bool, error) {
	var id string
	err := a.data.Pool.QueryRow(ctx, `
		INSERT INTO system_machine_token (id, user_id, request_id, caller, profile_id, task_id, ttl_seconds)
		SELECT $1, $2::uuid, $3, $4, $5, $6, $7
		 WHERE (SELECT count(*) FROM system_machine_token WHERE user_id = $2::uuid AND create_time > now() - interval '1 minute') < $8
		ON CONFLICT (request_id) DO NOTHING
		RETURNING id::text`,
		rec.ID, rec.UserID, rec.RequestID, rec.Caller, rec.ProfileID, rec.TaskID, int(rec.TTL/time.Second), perMinute).Scan(&id)
	if err == pgx.ErrNoRows {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("record machine token: %w", err)
	}
	return true, nil
}

// Prune implements biz.TokenAudit。
func (a *TokenAudit) Prune(ctx context.Context, retention time.Duration, limit int) (int, error) {
	tag, err := a.data.Pool.Exec(ctx,
		`DELETE FROM system_machine_token WHERE id IN (SELECT id FROM system_machine_token WHERE create_time < now() - make_interval(secs => $1::float8) LIMIT $2)`,
		retention.Seconds(), limit)
	if err != nil {
		return 0, fmt.Errorf("prune machine tokens: %w", err)
	}
	return int(tag.RowsAffected()), nil
}
