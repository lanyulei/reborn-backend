// Package complete 一次性补全的用量仓储（assistant_usage）。
package complete

import (
	"context"
	"errors"
	"fmt"

	biz "github.com/lanyulei/reborn/backend/ai/internal/biz/complete"
	basedata "github.com/lanyulei/reborn/backend/ai/internal/data"

	"github.com/google/wire"
	"github.com/jackc/pgx/v5"
)

// ProviderSet is complete data providers.
var ProviderSet = wire.NewSet(NewUsageRepo, wire.Bind(new(biz.UsageRepo), new(*usageRepo)))

// 编译期断言锁住 biz 契约。
var _ biz.UsageRepo = (*usageRepo)(nil)

// usageRepo 用量计数的 PostgreSQL 实现。
type usageRepo struct {
	data *basedata.Data
}

// NewUsageRepo new a usageRepo.
func NewUsageRepo(data *basedata.Data) *usageRepo { return &usageRepo{data: data} }

// Add implements biz.UsageRepo：按 (scope, key, period) UPSERT 累加。
func (r *usageRepo) Add(ctx context.Context, scope, key, period string, calls int32, prompt, completion int64) error {
	if _, err := r.data.Pool.Exec(ctx,
		`INSERT INTO assistant_usage (scope, key, period, calls, prompt_tokens, completion_tokens, update_time) VALUES ($1, $2, $3, $4, $5, $6, now())
		 ON CONFLICT (scope, key, period) DO UPDATE SET calls = assistant_usage.calls + EXCLUDED.calls, prompt_tokens = assistant_usage.prompt_tokens + EXCLUDED.prompt_tokens,
		   completion_tokens = assistant_usage.completion_tokens + EXCLUDED.completion_tokens, update_time = now()`,
		scope, key, period, calls, prompt, completion); err != nil {
		return fmt.Errorf("add assistant usage: %w", err)
	}
	return nil
}

// Get implements biz.UsageRepo：没有记录为零值。
func (r *usageRepo) Get(ctx context.Context, scope, key, period string) (*biz.Usage, error) {
	var u biz.Usage
	err := r.data.Pool.QueryRow(ctx, "SELECT calls, prompt_tokens, completion_tokens FROM assistant_usage WHERE scope = $1 AND key = $2 AND period = $3", scope, key, period).Scan(&u.Calls, &u.PromptTokens, &u.CompletionTokens)
	if errors.Is(err, pgx.ErrNoRows) {
		return &biz.Usage{}, nil
	}
	if err != nil {
		return nil, fmt.Errorf("get assistant usage: %w", err)
	}
	return &u, nil
}
