package dbx

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// LeaseQueue 租约队列表的通用 SQL。core 的几张队列表（故障动作、故障 Webhook 出站、监控动作、工单动作）
// 都是同一套结构：待处理状态 + 尝试次数 + 下次可领取时间 + 失败原因（+ 完成时间），领取、续租、落账、重试的
// 语句只差表名与列名。这里只写一份；表自己的列（payload、kind……）由调用方在 RETURNING 里给出并自行 Scan。
//
// 语义（与 kit/workq.Runner 的 Store 对应）：
//   - Claim：单条语句，行锁 + SKIP LOCKED 选出到期的待处理行，尝试次数 +1 并把下次可领取时间推到租约之后；
//     语句结束即释放行锁，处理期间靠下次可领取时间挡住别的实例。
//   - Renew / Finish / Retry：都以「仍是待处理且尝试次数等于领取时的值」为围栏——租约到期被别的实例重新领取
//     （次数又 +1）后，晚到的写入不落。
//   - 时间一律取数据库时钟。
type LeaseQueue struct {
	// Table 表名；Pending 待处理状态值。
	Table   string
	Pending int32
	// 列名；空取缺省：status / attempts / next_time / last_error / done_time。DoneCol 设为 "-" 表示没有完成时间列；
	// TouchCol 非空（如 update_time）则每次写入都置为 now()。
	StatusCol, AttemptsCol, NextCol, ErrorCol, DoneCol, TouchCol string
}

// Execer Pool 与 Tx 共有的执行面。
type Execer interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
}

// Querier Pool 与 Tx 共有的查询面。
type Querier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
}

func (q LeaseQueue) cols() (status, attempts, next, lastErr, done string) {
	pick := func(v, def string) string {
		if v == "" {
			return def
		}
		return v
	}
	done = pick(q.DoneCol, "done_time")
	if done == "-" {
		done = ""
	}
	return pick(q.StatusCol, "status"), pick(q.AttemptsCol, "attempts"), pick(q.NextCol, "next_time"), pick(q.ErrorCol, "last_error"), done
}

func (q LeaseQueue) touch() string {
	if q.TouchCol == "" {
		return ""
	}
	return ", " + q.TouchCol + " = now()"
}

// ClaimSQL 领取语句。returning 为 RETURNING 子句的列（以 t. 引用表）；where 追加在待处理谓词之后
// （以 p. 引用表，参数从 $3 起编号；空 = 没有额外条件）。$1 = 条数，$2 = 租约秒数。
func (q LeaseQueue) ClaimSQL(returning, where string) string {
	status, attempts, next, _, _ := q.cols()
	if strings.TrimSpace(where) != "" {
		where = " AND (" + where + ")"
	}
	return fmt.Sprintf(`UPDATE %[1]s t SET %[3]s = t.%[3]s + 1, %[4]s = now() + make_interval(secs => $2::float8)%[7]s
 WHERE t.id IN (SELECT p.id FROM %[1]s p WHERE p.%[2]s = %[5]d AND p.%[4]s <= now()%[6]s ORDER BY p.%[4]s, p.id LIMIT $1 FOR UPDATE SKIP LOCKED)
 RETURNING %[8]s`, q.Table, status, attempts, next, q.Pending, where, q.touch(), returning)
}

// Claim 领取至多 limit 条，返回结果集（调用方按 returning 的列 Scan）。args 为 where 的参数（从 $3 起）。
func (q LeaseQueue) Claim(ctx context.Context, db Querier, limit int, lease time.Duration, returning, where string, args ...any) (pgx.Rows, error) {
	return db.Query(ctx, q.ClaimSQL(returning, where), append([]any{limit, lease.Seconds()}, args...)...)
}

// Renew 续租：下次可领取时间再推后 lease；围栏未命中返回 false。
func (q LeaseQueue) Renew(ctx context.Context, db Execer, id string, attempts int32, lease time.Duration) (bool, error) {
	status, attemptsCol, next, _, _ := q.cols()
	tag, err := db.Exec(ctx, fmt.Sprintf(`UPDATE %s SET %s = now() + make_interval(secs => $3::float8)%s WHERE id = $1 AND %s = %d AND %s = $2`,
		q.Table, next, q.touch(), status, q.Pending, attemptsCol), id, attempts, lease.Seconds())
	if err != nil {
		return false, fmt.Errorf("renew %s: %w", q.Table, err)
	}
	return tag.RowsAffected() == 1, nil
}

// Finish 置为终态 status 并记下原因（完成时间列存在时置为 now()）；围栏未命中返回 false。
func (q LeaseQueue) Finish(ctx context.Context, db Execer, id string, attempts, status int32, reason string) (bool, error) {
	statusCol, attemptsCol, _, errCol, done := q.cols()
	set := fmt.Sprintf("%s = $3, %s = $4", statusCol, errCol)
	if done != "" {
		set += ", " + done + " = now()"
	}
	tag, err := db.Exec(ctx, fmt.Sprintf(`UPDATE %s SET %s%s WHERE id = $1 AND %s = %d AND %s = $2`,
		q.Table, set, q.touch(), statusCol, q.Pending, attemptsCol), id, attempts, status, reason)
	if err != nil {
		return false, fmt.Errorf("finish %s: %w", q.Table, err)
	}
	return tag.RowsAffected() == 1, nil
}

// Retry 暂时性失败：记下原因，下次可领取时间推到 backoff 之后（0 = 立刻可被重领，即放回）；围栏未命中是空操作。
func (q LeaseQueue) Retry(ctx context.Context, db Execer, id string, attempts int32, backoff time.Duration, reason string) error {
	statusCol, attemptsCol, next, errCol, _ := q.cols()
	if _, err := db.Exec(ctx, fmt.Sprintf(`UPDATE %s SET %s = $3, %s = now() + make_interval(secs => $4::float8)%s WHERE id = $1 AND %s = %d AND %s = $2`,
		q.Table, errCol, next, q.touch(), statusCol, q.Pending, attemptsCol), id, attempts, reason, backoff.Seconds()); err != nil {
		return fmt.Errorf("retry %s: %w", q.Table, err)
	}
	return nil
}
