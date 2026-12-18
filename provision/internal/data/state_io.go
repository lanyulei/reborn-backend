package data

import (
	"context"
	"errors"
	"fmt"

	"github.com/lanyulei/reborn/backend/kit/dbx"
	"github.com/lanyulei/reborn/backend/provision/internal/biz"

	"github.com/jackc/pgx/v5"
)

// stateIORepo 栈状态的导出与迁入（只读配置表 + 写状态版本）。
type stateIORepo struct {
	data *Data
}

// NewStateIORepo new a stateIORepo。
func NewStateIORepo(data *Data) *stateIORepo { return &stateIORepo{data: data} }

// ExportInfo implements biz.StateIORepo。
func (r *stateIORepo) ExportInfo(ctx context.Context, stackID string) (*biz.ExportInfo, error) {
	info := &biz.ExportInfo{StackID: stackID}
	err := r.data.Pool.QueryRow(ctx, `
		SELECT region, state_serial, COALESCE(current_revision_id::text, '')
		FROM provision_stack WHERE id = $1 AND delete_time IS NULL`, stackID,
	).Scan(&info.Region, &info.StateSerial, &info.RevisionID)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, biz.ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("read stack for export: %w", err)
	}
	return info, nil
}

// ExportMaterial implements biz.StateIORepo：修订的非敏感变量、已取值的敏感变量名，及其模板版本的文件。
func (r *stateIORepo) ExportMaterial(ctx context.Context, revisionID string) (*biz.ExportMaterial, error) {
	m := &biz.ExportMaterial{}
	var names []string
	err := r.data.Pool.QueryRow(ctx, `
		SELECT r.variables, r.secret_names, r.seq::int4, v.label, v.files, v.files_sha256
		FROM provision_revision r
		JOIN provision_template_version v ON v.id = r.template_version_id
		WHERE r.id = $1`, revisionID,
	).Scan(&m.Variables, &names, &m.Seq, &m.VersionLabel, &m.Files, &m.FilesSHA256)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, biz.ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("read revision for export: %w", err)
	}
	m.SecretNames = names
	return m, nil
}

// foreignOwnersSQL 这些云上标识里，已出现在同一云账号下别的未删除的栈的资源清单里的。$1 = 这个栈，$2 = 标识数组。
// 限定同一云账号：不同账号下标识相同的资源是两个资源，不应误拒。走 idx_provision_stack_resource_external。
const foreignOwnersSQL = `
	SELECT DISTINCT sr.external_id, sr.stack_id::text
	FROM provision_stack_resource sr
	JOIN provision_stack s ON s.id = sr.stack_id
	WHERE sr.external_id = ANY($2::text[]) AND sr.stack_id <> $1 AND s.delete_time IS NULL
	  AND s.account_id = (SELECT me.account_id FROM provision_stack me WHERE me.id = $1)`

// foreignOwners 执行 foreignOwnersSQL（连接池或事务）。
func foreignOwners(ctx context.Context, q dbx.Querier, stackID string, externalIDs []string) (map[string]string, error) {
	out := map[string]string{}
	if len(externalIDs) == 0 {
		return out, nil
	}
	rows, err := q.Query(ctx, foreignOwnersSQL, stackID, externalIDs)
	if err != nil {
		return nil, fmt.Errorf("find owners of state resources: %w", err)
	}
	var id, stack string
	if _, err = pgx.ForEachRow(rows, []any{&id, &stack}, func() error {
		out[id] = stack
		return nil
	}); err != nil {
		return nil, fmt.Errorf("scan owners of state resources: %w", err)
	}
	return out, nil
}

// ForeignOwners implements biz.StateIORepo（预检用的快照，不加锁；迁入时 ImportState 在事务里复查）。
func (r *stateIORepo) ForeignOwners(ctx context.Context, stackID string, externalIDs []string) (map[string]string, error) {
	return foreignOwners(ctx, r.data.Pool, stackID, externalIDs)
}

// importLockKey 按云账号互斥的事务级 advisory lock 键：同一云账号的状态迁入串行化，「资源是否已属于别的栈」
// 的复查与写入之间插不进另一次迁入。与领取用的 accountLockKey 是两把锁：迁入要写一份可能很大的状态，
// 不让它挡住这个账号的领取。
func importLockKey(accountID string) int64 { return dbx.LockID("provision:import:" + accountID) }

// ImportState implements biz.StateIORepo。栈行锁把同一个栈的状态写入串行化：锁内复核「栈未删除、没有栈锁、
// 没有在途运行、状态序号仍为 0」才写；任一不成立返回 ErrStateConflict（迁入只对空栈，且 core 那边
// 已拦住大部分情形，这里是最后一道闸）。
//
// 归属在同一事务里复查：先取按云账号的事务级 advisory lock（提交即释放，实例崩溃随连接释放），再查
// in.ExternalIDs 里有没有已属于同账号别的栈的；有就不写，原样返回它们。两个人同时把同一份状态迁入两个栈时，
// 后到的那个在锁后看得到先到的已提交的资源清单，被拒绝。加锁顺序：栈行 → 账号迁入锁；别的路径不取这把锁。
func (r *stateIORepo) ImportState(ctx context.Context, in biz.StateImport) (foreign map[string]string, err error) {
	err = dbx.WithTx(ctx, r.data.Pool, func(tx pgx.Tx) error {
		var (
			ok        bool
			serial    int64
			accountID string
		)
		err := tx.QueryRow(ctx, `
			SELECT lock_run_id IS NULL AND active_run_id IS NULL, state_serial, account_id::text
			FROM provision_stack WHERE id = $1 AND delete_time IS NULL FOR UPDATE`, in.StackID,
		).Scan(&ok, &serial, &accountID)
		if errors.Is(err, pgx.ErrNoRows) {
			return biz.ErrNotFound
		}
		if err != nil {
			return fmt.Errorf("lock stack for import: %w", err)
		}
		if !ok || serial != 0 {
			return biz.ErrStateConflict
		}
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1)`, importLockKey(accountID)); err != nil {
			return fmt.Errorf("lock account for import: %w", err)
		}
		if foreign, err = foreignOwners(ctx, tx, in.StackID, in.ExternalIDs); err != nil {
			return err
		}
		if len(foreign) > 0 {
			return nil // 不写入；调用方据返回值拒绝
		}
		return writeVersion(ctx, tx, in.StackID, "", 1, &in.Version)
	})
	if err != nil {
		return nil, err
	}
	return foreign, nil
}
