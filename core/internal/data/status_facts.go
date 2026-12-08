package data

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
)

// 系统状态页用的「布尔事实」：引导清单的每一项（有没有通知渠道、有没有集群……）与数据面实例是否存活，各是一条
// 只读的 EXISTS 查询，由拥有那张表的域自报（StatusFact），本包只负责把它们放进一个 pgx.Batch 一次往返取回。
// 与积压指标（backlog_stats.go）同一做法：各域只查自己的表，没有跨域 JOIN；组合根在 internal/data/statusfacts。
//
// 多实例：只读、无共享状态。每条语句都必须是廉价的（EXISTS / 走索引 / 有上限），不得做全表计数。

// StatusFact 一条布尔事实。
type StatusFact struct {
	// Key 事实名（全局唯一；与 biz/system 的状态用例约定的键一致）。
	Key string
	// SQL 返回一行一列 boolean 的只读语句，参数用 $1…（只绑定值，不拼接）。
	SQL string
	// Args SQL 的参数。
	Args []any
}

// StatusFactsRepo 布尔事实的数据源（biz/system.StatusFactReader 的实现，在组合根 wire.Bind）。
type StatusFactsRepo struct {
	data  *Data
	facts []StatusFact
}

// NewStatusFactsRepo 收下各域自报的事实；键为空、语句为空或键重复是装配错误。
func NewStatusFactsRepo(data *Data, facts []StatusFact) (*StatusFactsRepo, error) {
	seen := make(map[string]struct{}, len(facts))
	for _, f := range facts {
		if f.Key == "" || f.SQL == "" {
			return nil, fmt.Errorf("status fact %q: key and sql are required", f.Key)
		}
		if _, dup := seen[f.Key]; dup {
			return nil, fmt.Errorf("status fact %q registered twice", f.Key)
		}
		seen[f.Key] = struct{}{}
	}
	return &StatusFactsRepo{data: data, facts: append([]StatusFact(nil), facts...)}, nil
}

// Keys 已登记的事实名（登记顺序）。
func (r *StatusFactsRepo) Keys() []string {
	keys := make([]string, 0, len(r.facts))
	for _, f := range r.facts {
		keys = append(keys, f.Key)
	}
	return keys
}

// StatusFacts 一次往返取回全部事实。某一条失败时，它与排在它后面的都不在返回的 map 里（同一批里前一条出错
// 后面的不再执行），已取到的照常返回，并返回第一个错误——调用方把缺的键按「未知」处理，不因一条失败丢掉全部。
func (r *StatusFactsRepo) StatusFacts(ctx context.Context) (map[string]bool, error) {
	out := make(map[string]bool, len(r.facts))
	if len(r.facts) == 0 {
		return out, nil
	}
	batch := &pgx.Batch{}
	for _, f := range r.facts {
		batch.Queue(f.SQL, f.Args...)
	}
	res := r.data.Pool.SendBatch(ctx, batch)
	var first error
	for _, f := range r.facts {
		var v bool
		if err := res.QueryRow().Scan(&v); err != nil {
			first = fmt.Errorf("status fact %s: %w", f.Key, err)
			break
		}
		out[f.Key] = v
	}
	if err := res.Close(); err != nil && first == nil {
		first = fmt.Errorf("close status facts batch: %w", err)
	}
	return out, first
}
