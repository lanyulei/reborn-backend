package dbx

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// 约束类错误（PG SQLSTATE 23xxx）的判定。此前每个域的 data 包各写一份 isUniqueViolation /
// mapXxxUniqueViolation（各域 data 包不能互相 import），这里只留一份。

// SQLSTATE 约束类错误码（与 github.com/jackc/pgerrcode 同值；kit 不为四个常量引一个包）。
const (
	CodeUniqueViolation     = "23505"
	CodeForeignKeyViolation = "23503"
	CodeCheckViolation      = "23514"
	CodeExclusionViolation  = "23P01"
)

// Constraint 返回 err 命中的约束名（唯一 / 外键 / 检查 / 排他约束）；不是约束类错误返回 ok=false。
func Constraint(err error) (name string, ok bool) {
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) {
		return "", false
	}
	switch pgErr.Code {
	case CodeUniqueViolation, CodeForeignKeyViolation, CodeCheckViolation, CodeExclusionViolation:
		return pgErr.ConstraintName, true
	}
	return "", false
}

// IsUniqueViolation 报告是否唯一约束冲突（23505）：不给 names 时不区分约束；给了 names 时须命中其中之一。
func IsUniqueViolation(err error, names ...string) bool {
	return isViolation(err, CodeUniqueViolation, names)
}

// IsForeignKeyViolation 报告是否外键冲突（23503）；names 语义同 IsUniqueViolation。
func IsForeignKeyViolation(err error, names ...string) bool {
	return isViolation(err, CodeForeignKeyViolation, names)
}

// IsExclusionViolation 报告是否排他约束冲突（23P01，如班次时间重叠）；names 语义同 IsUniqueViolation。
func IsExclusionViolation(err error, names ...string) bool {
	return isViolation(err, CodeExclusionViolation, names)
}

func isViolation(err error, code string, names []string) bool {
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != code {
		return false
	}
	if len(names) == 0 {
		return true
	}
	for _, n := range names {
		if pgErr.ConstraintName == n {
			return true
		}
	}
	return false
}

// MapUniqueViolation 把唯一约束冲突按约束名映射为业务哨兵错误：命中 byConstraint 里的键返回对应值，
// 其它情况（不是唯一冲突、或约束名不在表里）原样返回 err（保留错误链）。
func MapUniqueViolation(err error, byConstraint map[string]error) error {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == CodeUniqueViolation {
		if mapped, ok := byConstraint[pgErr.ConstraintName]; ok {
			return mapped
		}
	}
	return err
}

// OrNotFound 把「没有行」（pgx.ErrNoRows）换成业务哨兵 sentinel，其它错误原样返回。
// 找不到一律用哨兵表达，而不是 (nil, nil)——调用方只需 errors.Is 一种判定。
func OrNotFound(err, sentinel error) error {
	if errors.Is(err, pgx.ErrNoRows) {
		return sentinel
	}
	return err
}

// OrNotFoundf 同 OrNotFound，但其它错误按 what 包装（`what: %w`）——data 层最常见的
// 「找不到给哨兵、其它错误带上下文上抛」写法。
func OrNotFoundf(err, sentinel error, what string) error {
	if errors.Is(err, pgx.ErrNoRows) {
		return sentinel
	}
	return fmt.Errorf("%s: %w", what, err)
}

// RowQuerier Pool 与 Tx 共有的单行查询面。
type RowQuerier interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// Reader Pool 与 Tx 共有的读面（Query + QueryRow）。
type Reader interface {
	Querier
	RowQuerier
}

// MissingOrConflict 乐观锁（`WHERE id = $1 AND version = $2`）更新没有命中任何行时区分原因：
// 行不存在或已软删返回 notFound，否则是版本不一致返回 conflict。table 是代码内常量（不合法 panic）。
func MissingOrConflict(ctx context.Context, q RowQuerier, table, id string, notFound, conflict error) error {
	mustIdent(table)
	var exists bool
	if err := q.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM "+table+" WHERE id = $1 AND delete_time IS NULL)", id).Scan(&exists); err != nil {
		return fmt.Errorf("check %s exists: %w", table, err)
	}
	if !exists {
		return notFound
	}
	return conflict
}
