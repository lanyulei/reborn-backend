package data

import (
	"context"
	"fmt"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/monitor"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	"github.com/lanyulei/reborn/backend/kit/dbx"
	mc "github.com/lanyulei/reborn/backend/kit/monitorcontract"
	"github.com/lanyulei/reborn/backend/kit/monitorpipeline"
)

// ciUnmatchedRepo 登记完整性核对：只读 monitor_alert / monitor_rule / monitor_ci_index。
type ciUnmatchedRepo struct {
	data *basedata.Data
}

// NewCIUnmatchedRepo new a ciUnmatchedRepo.
func NewCIUnmatchedRepo(data *basedata.Data) *ciUnmatchedRepo { return &ciUnmatchedRepo{data: data} }

// UnmatchedAlerts implements biz.CIUnmatchedRepo。规则已被删除的告警按缺省关联方式处理（LEFT JOIN）。
func (r *ciUnmatchedRepo) UnmatchedAlerts(ctx context.Context, since time.Time, limit int) ([]*biz.UnmatchedAlert, error) {
	rows, err := r.data.Pool.Query(ctx, `
		SELECT a.rule_name, a.labels, COALESCE(r.ci_match, '{}'::jsonb), a.first_fire_time, a.last_fire_time
		FROM monitor_alert a
		LEFT JOIN monitor_rule r ON r.id = a.rule_id
		WHERE a.ci_id IS NULL AND a.last_fire_time >= $1
		  AND NOT COALESCE((r.ci_match->>'disabled')::boolean, false)
		ORDER BY a.last_fire_time DESC
		LIMIT $2`, since, limit)
	if err != nil {
		return nil, fmt.Errorf("list unmatched alerts: %w", err)
	}
	defer rows.Close()
	var out []*biz.UnmatchedAlert
	for rows.Next() {
		var a biz.UnmatchedAlert
		var labels, match []byte
		if err := rows.Scan(&a.RuleName, &labels, &match, &a.FirstTime, &a.LastTime); err != nil {
			return nil, fmt.Errorf("list unmatched alerts: scan: %w", err)
		}
		if err := dbx.DecodeJSON(labels, &a.Labels, "alert labels"); err != nil {
			return nil, err
		}
		if err := dbx.DecodeJSON(match, &a.CIMatch, "rule ci_match"); err != nil {
			return nil, err
		}
		out = append(out, &a)
	}
	return out, rows.Err()
}

// IndexedKeys implements biz.CIUnmatchedRepo。数据库里只做大小写不敏感的粗筛，归一（去端口等）在内存里按
// 流水线同一个函数做，保证口径一致。
func (r *ciUnmatchedRepo) IndexedKeys(ctx context.Context, by, attr string, keys []string) (map[string]struct{}, error) {
	out := map[string]struct{}{}
	if len(keys) == 0 {
		return out, nil
	}
	var sql string
	args := []any{keys}
	if by == mc.CIMatchByName {
		sql = `SELECT name FROM monitor_ci_index WHERE valid AND lower(btrim(name)) = ANY($1::text[])`
	} else {
		if attr == "" {
			attr = mc.DefaultCIMatchAttr
		}
		sql = `SELECT v FROM monitor_ci_index i, jsonb_array_elements_text(i.attrs -> $2) AS v
		       WHERE i.valid AND jsonb_typeof(i.attrs -> $2) = 'array' AND lower(btrim(v)) = ANY($1::text[])`
		args = append(args, attr)
	}
	rows, err := r.data.Pool.Query(ctx, sql, args...)
	if err != nil {
		return nil, fmt.Errorf("indexed keys: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var v string
		if err := rows.Scan(&v); err != nil {
			return nil, fmt.Errorf("indexed keys: scan: %w", err)
		}
		if k := monitorpipeline.CIKey(v); k != "" {
			out[k] = struct{}{}
		}
	}
	return out, rows.Err()
}
