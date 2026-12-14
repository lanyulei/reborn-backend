package data

import (
	"context"
	"strconv"

	"github.com/lanyulei/reborn/backend/kit/dbx"
	"github.com/lanyulei/reborn/backend/kit/txrun"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// TxManager 是 txrun.Manager 的 PostgreSQL 实现：biz 用例层的跨域事务
// 编排（业务写 + 通知事件直插同事务原子提交，notify 设计 §11）经此开启
// 事务；复用 WithTx 的 Begin/Rollback/Commit 样板，句柄适配为零驱动
// 依赖的窄视图供 biz 引用。
type TxManager struct {
	pool *pgxpool.Pool
}

// NewTxManager new a TxManager.
func NewTxManager(data *Data) *TxManager {
	return &TxManager{pool: data.Pool}
}

// WithinTx implements txrun.Manager：fn 出错回滚并透传，成功提交。
func (m *TxManager) WithinTx(ctx context.Context, fn func(tx txrun.Tx) error) error {
	return dbx.WithTx(ctx, m.pool, func(tx pgx.Tx) error {
		return fn(txHandle{tx: tx})
	})
}

// txHandle 将 pgx.Tx 适配为 txrun.Tx 窄视图（仅 Exec——业务写与事件
// INSERT 均为无结果集语句，无需暴露查询/批量接口）。
type txHandle struct{ tx pgx.Tx }

// Exec implements txrun.Tx。
func (h txHandle) Exec(ctx context.Context, sql string, args ...any) (int64, error) {
	tag, err := h.tx.Exec(ctx, sql, args...)
	if err != nil {
		return 0, err
	}
	return tag.RowsAffected(), nil
}

// QueryRow implements txrun.Tx（pgx.Row 即 txrun.Row）。
func (h txHandle) QueryRow(ctx context.Context, sql string, args ...any) txrun.Row {
	return h.tx.QueryRow(ctx, sql, args...)
}

// 编译期断言锁住 txrun 契约。
var (
	_ txrun.Tx      = txHandle{}
	_ txrun.Manager = (*TxManager)(nil)
)

// TxOf 把 data 层自己开的 pgx 事务包成 txrun.Tx：域仓储在自己的 dbx.WithTx 里要往发件箱写事件（Data.PublishTx）时用。
func TxOf(tx pgx.Tx) txrun.Tx { return txHandle{tx: tx} }

// PgxTx 在 data 层内取回事务句柄背后的 pgx.Tx：biz 只见窄视图（Exec / QueryRow），
// 域仓储需要结果集查询或批量写时经此还原。句柄不是本包签发的（如测试桩）返回 false。
//
// 只给确实需要多行结果集（Query / FOR UPDATE 多行）、pgx.Batch、CopyFrom 的仓储方法用，并在调用处注明原因
// （AGENTS.md 第 15 节）；只要 Exec / QueryRow 就能完成的直接用 txrun.Tx，执行面要 dbx.Execer 的用 Execer。
func PgxTx(tx txrun.Tx) (pgx.Tx, bool) {
	if tx == nil {
		return nil, false
	}
	h, ok := tx.(txHandle)
	if !ok {
		return nil, false
	}
	return h.tx, true
}

// Execer 把事务句柄适配成 dbx.Execer（kit/dbx 的租约队列等只认它）：本包签发的句柄直接给出 pgx.Tx 的执行面，
// 别的实现（测试桩）以窄视图的 Exec 适配——dbx 只读 RowsAffected，命令标签按 UPDATE 口径合成。
func Execer(tx txrun.Tx) dbx.Execer {
	if ptx, ok := PgxTx(tx); ok {
		return ptx
	}
	return narrowExecer{tx: tx}
}

type narrowExecer struct{ tx txrun.Tx }

// Exec implements dbx.Execer。
func (e narrowExecer) Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	n, err := e.tx.Exec(ctx, sql, args...)
	if err != nil {
		return pgconn.CommandTag{}, err
	}
	return pgconn.NewCommandTag("UPDATE " + strconv.FormatInt(n, 10)), nil
}

// Queryer 是 Pool 与 Tx 共有的查询面。
type Queryer interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// QueryerFrom 返回本次查询应使用的连接：ctx 携带本包签发的事务句柄（txrun.NewContext）
// 时用该事务，否则用连接池。供「既会在事务内、也会在事务外被调用」的只读仓储使用。
func QueryerFrom(ctx context.Context, pool *pgxpool.Pool) Queryer {
	if tx, ok := PgxTx(txrun.FromContext(ctx)); ok {
		return tx
	}
	return pool
}
