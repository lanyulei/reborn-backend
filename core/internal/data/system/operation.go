package data

import (
	"context"
	"fmt"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/system"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
)

// operationRepo 权限码字典 system_operation：注册表的镜像（不是历史），启动时整表对齐。
type operationRepo struct {
	data *basedata.Data
}

// NewOperationRepo new an operationRepo.
func NewOperationRepo(data *basedata.Data) *operationRepo {
	return &operationRepo{data: data}
}

var _ biz.OperationDictionary = (*operationRepo)(nil)

// SyncOperations implements biz.OperationDictionary：先删注册表里没有的码（码改了的 rpc 会以新码重新插入，
// 旧码连同旧 full_method 一起删，避免撞 full_method 的唯一索引），再按码 upsert，内容没变的行不更新。
func (r *operationRepo) SyncOperations(ctx context.Context, records []biz.OperationRecord) error {
	codes := make([]string, 0, len(records))
	methods := make([]string, 0, len(records))
	titles := make([]string, 0, len(records))
	kinds := make([]int32, 0, len(records))
	for _, rec := range records {
		codes = append(codes, rec.Code)
		methods = append(methods, rec.FullMethod)
		titles = append(titles, rec.Title)
		kinds = append(kinds, rec.Kind)
	}
	tx, err := r.data.Pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin sync operations: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, "DELETE FROM system_operation WHERE code <> ALL($1::text[])", codes); err != nil {
		return fmt.Errorf("delete stale operations: %w", err)
	}
	if _, err := tx.Exec(ctx, `
INSERT INTO system_operation (code, full_method, title, kind)
SELECT * FROM unnest($1::text[], $2::text[], $3::text[], $4::smallint[])
ON CONFLICT (code) DO UPDATE
   SET full_method = EXCLUDED.full_method, title = EXCLUDED.title, kind = EXCLUDED.kind, update_time = now()
 WHERE (system_operation.full_method, system_operation.title, system_operation.kind)
       IS DISTINCT FROM (EXCLUDED.full_method, EXCLUDED.title, EXCLUDED.kind)`,
		codes, methods, titles, kinds); err != nil {
		return fmt.Errorf("upsert operations: %w", err)
	}
	return tx.Commit(ctx)
}

// maxOrphanCodes 孤儿码查询封顶（日志用，不需要全量）。
const maxOrphanCodes = 500

// OrphanOperationCodes implements biz.OperationDictionary.
func (r *operationRepo) OrphanOperationCodes(ctx context.Context, known []string) ([]string, error) {
	rows, err := r.data.Pool.Query(ctx,
		"SELECT DISTINCT operation FROM system_permission WHERE operation <> ALL($1::text[]) ORDER BY operation LIMIT $2",
		known, maxOrphanCodes)
	if err != nil {
		return nil, fmt.Errorf("list orphan permission codes: %w", err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var code string
		if err := rows.Scan(&code); err != nil {
			return nil, fmt.Errorf("scan orphan permission code: %w", err)
		}
		out = append(out, code)
	}
	return out, rows.Err()
}
