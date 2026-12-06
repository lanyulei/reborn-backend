package dbx

import (
	"context"
	"fmt"
	"reflect"
	"strconv"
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
//
// 表名与列名都是代码内常量：经 NewLeaseQueue 构造时逐个核对，不合法直接 panic；直接写字面量的
// 在首次拼语句时核对。
type LeaseQueue struct {
	// Table 表名；Pending 待处理状态值（整型或字符串枚举，拼进语句时按类型转成字面量）。
	Table   string
	Pending any
	// 列名；空取缺省：status / attempts / next_time / last_error / done_time。DoneCol 设为 "-" 表示没有完成时间列；
	// TouchCol 非空（如 update_time）则每次写入都置为 now()。
	StatusCol, AttemptsCol, NextCol, ErrorCol, DoneCol, TouchCol string
	// CreatedCol 条目入队时间列（积压观测里「最早一条等了多久」的起点）；空取 create_time。
	CreatedCol string
	// OrderCol 领取时的排序列（其后再按 id）；空取 NextCol。保序队列（如事件发件箱）用入箱 / 事件时间列：
	// 按 next_time 排的话，失败放回的旧条目（next_time 被推到放回时刻）会被更早入箱的新条目越过。
	OrderCol string
}

// NewLeaseQueue 核对标识符（表名、各列名）后返回 q；不合法 panic——在包级变量初始化期暴露，而不是第一次领取时。
func NewLeaseQueue(q LeaseQueue) LeaseQueue {
	q.check()
	return q
}

// check 核对全部标识符与待处理状态值。
func (q LeaseQueue) check() {
	mustIdent(q.Table)
	for _, col := range []string{q.StatusCol, q.AttemptsCol, q.NextCol, q.ErrorCol, q.TouchCol, q.CreatedCol, q.OrderCol} {
		if col != "" {
			mustIdent(col)
		}
	}
	if q.DoneCol != "" && q.DoneCol != "-" {
		mustIdent(q.DoneCol)
	}
	q.pending()
}

// pending 把待处理状态值渲染成 SQL 字面量（整型按十进制，字符串加单引号并转义）；别的类型是编程错误。
func (q LeaseQueue) pending() string {
	v := reflect.ValueOf(q.Pending)
	switch v.Kind() { // 按 Kind 判定：各域的状态常量多是具名整型（type Status int32）
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return strconv.FormatInt(v.Int(), 10)
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return strconv.FormatUint(v.Uint(), 10)
	case reflect.String:
		return "'" + strings.ReplaceAll(v.String(), "'", "''") + "'"
	default:
		panic(fmt.Sprintf("dbx.LeaseQueue %s: Pending must be an integer or string, got %T", q.Table, q.Pending))
	}
}

// BacklogSQL 积压自报语句：`SELECT count(*), min(入队时间) FROM 表 p WHERE p.待处理 AND (where)`，供 core 的
// 积压指标按队列拼 UNION ALL。where 以 p. 引用表、不带参数（空 = 全部待处理行）。
func (q LeaseQueue) BacklogSQL(where string) string {
	q.check()
	status, _, _, _, _ := q.cols()
	created := q.CreatedCol
	if created == "" {
		created = "create_time"
	}
	if strings.TrimSpace(where) != "" {
		where = " AND (" + where + ")"
	}
	return fmt.Sprintf("SELECT count(*), min(p.%s) FROM %s p WHERE p.%s = %s%s", created, q.Table, status, q.pending(), where)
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
	q.check()
	status, attempts, next, _, _ := q.cols()
	if strings.TrimSpace(where) != "" {
		where = " AND (" + where + ")"
	}
	order := next
	if q.OrderCol != "" {
		order = q.OrderCol
	}
	return fmt.Sprintf(`UPDATE %[1]s t SET %[3]s = t.%[3]s + 1, %[4]s = now() + make_interval(secs => $2::float8)%[7]s
 WHERE t.id IN (SELECT p.id FROM %[1]s p WHERE p.%[2]s = %[5]s AND p.%[4]s <= now()%[6]s ORDER BY p.%[9]s, p.id LIMIT $1 FOR UPDATE SKIP LOCKED)
 RETURNING %[8]s`, q.Table, status, attempts, next, q.pending(), where, q.touch(), returning, order)
}

// Claim 领取至多 limit 条，返回结果集（调用方按 returning 的列 Scan）。args 为 where 的参数（从 $3 起）。
func (q LeaseQueue) Claim(ctx context.Context, db Querier, limit int, lease time.Duration, returning, where string, args ...any) (pgx.Rows, error) {
	return db.Query(ctx, q.ClaimSQL(returning, where), append([]any{limit, lease.Seconds()}, args...)...)
}

// Renew 续租：下次可领取时间再推后 lease；围栏未命中返回 false。
func (q LeaseQueue) Renew(ctx context.Context, db Execer, id string, attempts int32, lease time.Duration) (bool, error) {
	q.check()
	status, attemptsCol, next, _, _ := q.cols()
	tag, err := db.Exec(ctx, fmt.Sprintf(`UPDATE %s SET %s = now() + make_interval(secs => $3::float8)%s WHERE id = $1 AND %s = %s AND %s = $2`,
		q.Table, next, q.touch(), status, q.pending(), attemptsCol), id, attempts, lease.Seconds())
	if err != nil {
		return false, fmt.Errorf("renew %s: %w", q.Table, err)
	}
	return tag.RowsAffected() == 1, nil
}

// Finish 置为终态 status（类型与 Pending 一致）并记下原因（完成时间列存在时置为 now()）；围栏未命中返回 false。
func (q LeaseQueue) Finish(ctx context.Context, db Execer, id string, attempts int32, status any, reason string) (bool, error) {
	q.check()
	statusCol, attemptsCol, _, errCol, done := q.cols()
	set := fmt.Sprintf("%s = $3, %s = $4", statusCol, errCol)
	if done != "" {
		set += ", " + done + " = now()"
	}
	tag, err := db.Exec(ctx, fmt.Sprintf(`UPDATE %s SET %s%s WHERE id = $1 AND %s = %s AND %s = $2`,
		q.Table, set, q.touch(), statusCol, q.pending(), attemptsCol), id, attempts, status, reason)
	if err != nil {
		return false, fmt.Errorf("finish %s: %w", q.Table, err)
	}
	return tag.RowsAffected() == 1, nil
}

// Retry 暂时性失败：记下原因，下次可领取时间推到 backoff 之后（0 = 立刻可被重领，即放回）；围栏未命中是空操作。
func (q LeaseQueue) Retry(ctx context.Context, db Execer, id string, attempts int32, backoff time.Duration, reason string) error {
	q.check()
	statusCol, attemptsCol, next, errCol, _ := q.cols()
	if _, err := db.Exec(ctx, fmt.Sprintf(`UPDATE %s SET %s = $3, %s = now() + make_interval(secs => $4::float8)%s WHERE id = $1 AND %s = %s AND %s = $2`,
		q.Table, errCol, next, q.touch(), statusCol, q.pending(), attemptsCol), id, attempts, reason, backoff.Seconds()); err != nil {
		return fmt.Errorf("retry %s: %w", q.Table, err)
	}
	return nil
}
