package dbx

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Granularity 时间分区的粒度。
type Granularity int

const (
	// Monthly 月分区：<table>_YYYY_MM，UTC 月界。
	Monthly Granularity = iota
	// Daily 日分区：<table>_YYYY_MM_DD，UTC 日界。
	Daily
)

// 分区 DDL 的公共参数。
const (
	// partitionBoundLayout 分区边界字面量带显式 UTC 偏移：边界是绝对时刻（迁移建的分区为 UTC 期初），
	// 不得随会话 TimeZone 漂移——DSN 设 Asia/Shanghai 时裸日期字面量会被解释成 +08 期初，与相邻分区
	// 重叠 8 小时，ATTACH 永久失败、行全部落 DEFAULT。
	partitionBoundLayout = "2006-01-02 15:04:05+00"
	// partitionLockTimeout 分区 DDL 等锁上限：拿不到锁就放弃，下一轮重试，不长时间阻塞业务写入。
	partitionLockTimeout = "SET LOCAL lock_timeout = '2s'"
	// sqlstateDuplicateObject 42710：约束已存在（接续半成品分区时）。
	sqlstateDuplicateObject = "42710"
)

// ErrNotPartitioned 父表不是分区表：通常是库结构落后于二进制（改分区的迁移尚未执行）。分区维护本轮放弃，迁移执行后自行恢复。
var ErrNotPartitioned = errors.New("dbx: table is not partitioned (database schema is behind; run migrations)")

// partitionIdentPattern 分区表名 / 分区键列名的白名单：只接受不带引号、不带模式前缀的小写标识符
// （分区名、约束名由它拼出，带前缀会拼错）。
var partitionIdentPattern = regexp.MustCompile(`^[a-z_][a-z0-9_]{0,62}$`)

// Partitioner 一张按时间范围分区的表的分区维护（通知运行表、CMDB 历史、判定记录、审计日志共用这一份）。
//
// 做法（四个服务此前各写一份，这里取最完备的）：
//  1. 独立建表（LIKE 父表含默认值 / 约束）并加区间 CHECK（ATTACH 时免扫描），属主对齐（Owner 或父表属主）；
//  2. 单短事务（lock_timeout 2s）：锁 DEFAULT 分区 → 迁出其中落在该区间的行 → ATTACH。
//
// 不用 CREATE TABLE … PARTITION OF：它对父表取 ACCESS EXCLUSIVE 并扫描 DEFAULT，会阻塞嵌在业务事务里的
// INSERT。全部语句幂等，多实例并发执行结果一致（选主只是省重复劳动）；拿不到锁的那一轮返回错误，下一轮重试。
// 标识符来自固定表名 + 格式化日期，SQL 文本不含任何外部输入。零值不可用：Table 与 Column 必填。
type Partitioner struct {
	// Table 父表名；Column 分区键列名（timestamptz）。
	Table  string
	Column string
	// Granularity 分区粒度，缺省按月。
	Granularity Granularity
	// Owner 新分区的属主；空 = 对齐父表的属主（由登录账号 A 建的分区，换成账号 B 后无法 DROP，所以总要对齐）。
	Owner string
	// OnCreate 可选：新分区建出、属主已对齐、尚未 ATTACH 时的钩子（如收回写权限）；owner 是对齐后的属主。
	// 新分区此时是空表、没有读者，钩子里的 DDL 不阻塞业务写入。
	OnCreate func(ctx context.Context, pool *pgxpool.Pool, partition, owner string) error
}

// Default 返回 DEFAULT 分区名（<table>_default，与各服务的迁移一致）。
func (p Partitioner) Default() string { return p.Table + "_default" }

// Name 返回 at 所在期的分区名。
func (p Partitioner) Name(at time.Time) string {
	lo, _ := p.Bounds(at)
	if p.Granularity == Daily {
		return fmt.Sprintf("%s_%04d_%02d_%02d", p.Table, lo.Year(), int(lo.Month()), lo.Day())
	}
	return fmt.Sprintf("%s_%04d_%02d", p.Table, lo.Year(), int(lo.Month()))
}

// Bounds 返回 at 所在期的 [lo, hi)（UTC 期初）。
func (p Partitioner) Bounds(at time.Time) (lo, hi time.Time) {
	at = at.UTC()
	if p.Granularity == Daily {
		lo = time.Date(at.Year(), at.Month(), at.Day(), 0, 0, 0, 0, time.UTC)
		return lo, lo.AddDate(0, 0, 1)
	}
	lo = time.Date(at.Year(), at.Month(), 1, 0, 0, 0, 0, time.UTC)
	return lo, lo.AddDate(0, 1, 0)
}

// step 下一期的期初。
func (p Partitioner) step(lo time.Time, n int) time.Time {
	if p.Granularity == Daily {
		return lo.AddDate(0, 0, n)
	}
	return lo.AddDate(0, n, 0)
}

// pattern 本表分区名的正则（只认本粒度的命名；也是拼进 DDL 的标识符白名单）。
func (p Partitioner) pattern() *regexp.Regexp {
	if p.Granularity == Daily {
		return regexp.MustCompile(`^` + regexp.QuoteMeta(p.Table) + `_(\d{4})_(\d{2})_(\d{2})$`)
	}
	return regexp.MustCompile(`^` + regexp.QuoteMeta(p.Table) + `_(\d{4})_(\d{2})$`)
}

// parse 从分区名解析期初；不是本表的分区返回 false。
func (p Partitioner) parse(rel string) (time.Time, bool) {
	m := p.pattern().FindStringSubmatch(rel)
	if m == nil {
		return time.Time{}, false
	}
	var (
		t   time.Time
		err error
	)
	if p.Granularity == Daily {
		t, err = time.Parse("2006_01_02", m[1]+"_"+m[2]+"_"+m[3])
	} else {
		t, err = time.Parse("2006_01", m[1]+"_"+m[2])
	}
	if err != nil {
		return time.Time{}, false
	}
	return t, true
}

// validate 表名 / 列名白名单。
func (p Partitioner) validate() error {
	if !partitionIdentPattern.MatchString(p.Table) {
		return fmt.Errorf("dbx: invalid partitioned table name %s", quoteForPanic(p.Table))
	}
	if !partitionIdentPattern.MatchString(p.Column) {
		return fmt.Errorf("dbx: invalid partition column name %s", quoteForPanic(p.Column))
	}
	if p.Owner != "" && !partitionIdentPattern.MatchString(p.Owner) {
		return fmt.Errorf("dbx: invalid partition owner %s", quoteForPanic(p.Owner))
	}
	return nil
}

// Current 数据库时钟下当前期的期初（分区维护的「现在」一律取数据库时钟，与写入同一时钟源）。
func (p Partitioner) Current(ctx context.Context, pool *pgxpool.Pool) (time.Time, error) {
	var now time.Time
	if err := pool.QueryRow(ctx, "SELECT now()").Scan(&now); err != nil {
		return time.Time{}, fmt.Errorf("read database clock: %w", err)
	}
	lo, _ := p.Bounds(now)
	return lo, nil
}

// EnsureAhead 确保 now 所在期与之后 n 期的分区都存在（n ≤ 0 只保证当期）。某一期失败不影响其余期，返回第一个错误。
func (p Partitioner) EnsureAhead(ctx context.Context, pool *pgxpool.Pool, now time.Time, n int) error {
	if err := p.validate(); err != nil {
		return err
	}
	lo, _ := p.Bounds(now)
	var first error
	for i := 0; i <= max(n, 0); i++ {
		if err := p.Ensure(ctx, pool, p.step(lo, i)); err != nil && first == nil {
			first = err
		}
	}
	return first
}

// Ensure 确保 at 所在期的分区存在并已挂在父表上（见类型说明）。已挂上的分区原样保留；只建了表还没挂上的
// 半成品接着做完。父表不是分区表时返回 ErrNotPartitioned，不建任何表。
func (p Partitioner) Ensure(ctx context.Context, pool *pgxpool.Pool, at time.Time) error {
	if err := p.validate(); err != nil {
		return err
	}
	lo, hi := p.Bounds(at)
	name := p.Name(lo)
	var partitioned, attached bool
	if err := pool.QueryRow(ctx,
		`SELECT c.relkind = 'p',
		        EXISTS (SELECT 1 FROM pg_inherits WHERE inhparent = c.oid AND inhrelid = to_regclass($2))
		   FROM pg_class c WHERE c.oid = $1::regclass`,
		p.Table, name).Scan(&partitioned, &attached); err != nil {
		return fmt.Errorf("check partition %s: %w", name, err)
	}
	// 父表还不是分区表（库结构落后于本二进制：改分区的迁移尚未执行）时什么都不建。否则独立表建得出来、ATTACH 做不了，
	// 留下的同名孤儿表会让之后的迁移撞名失败。
	if !partitioned {
		return fmt.Errorf("ensure partition %s: %w", name, ErrNotPartitioned)
	}
	if attached {
		return nil
	}
	loS, hiS := lo.Format(partitionBoundLayout), hi.Format(partitionBoundLayout)
	if _, err := pool.Exec(ctx, fmt.Sprintf(
		"CREATE TABLE IF NOT EXISTS %s (LIKE %s INCLUDING DEFAULTS INCLUDING CONSTRAINTS)", name, p.Table)); err != nil {
		return fmt.Errorf("create partition table %s: %w", name, err)
	}
	owner, err := p.alignOwner(ctx, pool, name)
	if err != nil {
		return err
	}
	if p.OnCreate != nil {
		if err := p.OnCreate(ctx, pool, name, owner); err != nil {
			return fmt.Errorf("prepare partition %s: %w", name, err)
		}
	}
	if _, err := pool.Exec(ctx, fmt.Sprintf(
		"ALTER TABLE %s ADD CONSTRAINT %s_range CHECK (%s >= '%s' AND %s < '%s')", name, name, p.Column, loS, p.Column, hiS)); err != nil &&
		!isSQLState(err, sqlstateDuplicateObject) {
		return fmt.Errorf("add range check %s: %w", name, err)
	}
	def := p.Default()
	return WithTx(ctx, pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, partitionLockTimeout); err != nil {
			return err
		}
		// 先锁 DEFAULT：迁出与 ATTACH 之间不得再有行落进该区间（否则 ATTACH 校验失败）。路由到其它分区的写入不受影响。
		if _, err := tx.Exec(ctx, "LOCK TABLE "+def+" IN ACCESS EXCLUSIVE MODE"); err != nil {
			return fmt.Errorf("lock default partition: %w", err)
		}
		if _, err := tx.Exec(ctx, fmt.Sprintf(
			"WITH moved AS (DELETE FROM %s WHERE %s >= '%s' AND %s < '%s' RETURNING *) INSERT INTO %s SELECT * FROM moved",
			def, p.Column, loS, p.Column, hiS, name)); err != nil {
			return fmt.Errorf("move rows out of default partition: %w", err)
		}
		if _, err := tx.Exec(ctx, fmt.Sprintf(
			"ALTER TABLE %s ATTACH PARTITION %s FOR VALUES FROM ('%s') TO ('%s')", p.Table, name, loS, hiS)); err != nil {
			return fmt.Errorf("attach partition %s: %w", name, err)
		}
		return nil
	})
}

// alignOwner 把新分区的属主对齐到 Owner（空则父表属主），返回对齐后的属主。
func (p Partitioner) alignOwner(ctx context.Context, pool *pgxpool.Pool, name string) (string, error) {
	var owner, parentOwner string
	if err := pool.QueryRow(ctx,
		`SELECT pg_get_userbyid(c.relowner), pg_get_userbyid(p.relowner)
		 FROM pg_class c, pg_class p WHERE c.oid = to_regclass($1) AND p.oid = $2::regclass`, name, p.Table).
		Scan(&owner, &parentOwner); err != nil {
		return "", fmt.Errorf("read owner of %s: %w", name, err)
	}
	want := p.Owner
	if want == "" {
		want = parentOwner
	}
	if owner == want {
		return want, nil
	}
	if _, err := pool.Exec(ctx, fmt.Sprintf("ALTER TABLE %s OWNER TO %s", name, pgx.Identifier{want}.Sanitize())); err != nil {
		return "", fmt.Errorf("align owner of %s: %w", name, err)
	}
	return want, nil
}

// DropBefore 逐个 DROP 上界 ≤ cutoff 的分区（DEFAULT 分区与不是本表命名的子表不动），返回删除数。
//
// DROP 需要父表与 DEFAULT 分区的 ACCESS EXCLUSIVE（PG 要重算 DEFAULT 的分区约束）；有 DEFAULT 分区时
// DETACH CONCURRENTLY 不可用，普通 DETACH 拿的锁与 DROP 一样。所以保留 DROP，把影响压到最小：每个分区一个
// 极短事务（只改系统目录），lock_timeout 2s——拿不到锁就放弃并返回错误，本轮不再尝试其余分区（排队中的
// ACCESS EXCLUSIVE 会挡住后来的写入，一轮至多挡这一次），下一轮重试。
func (p Partitioner) DropBefore(ctx context.Context, pool *pgxpool.Pool, cutoff time.Time) (int, error) {
	if err := p.validate(); err != nil {
		return 0, err
	}
	// 取模式名与表名两列：regclass 的文本形式在表不在 search_path 上时带模式前缀（或带引号），按名字匹配就会
	// 漏掉，过期分区永远删不掉。
	rows, err := pool.Query(ctx,
		`SELECT n.nspname, c.relname FROM pg_inherits i
		 JOIN pg_class c ON c.oid = i.inhrelid JOIN pg_namespace n ON n.oid = c.relnamespace
		 WHERE i.inhparent = $1::regclass`, p.Table)
	if err != nil {
		return 0, fmt.Errorf("list partitions: %w", err)
	}
	type part struct{ schema, rel string }
	parts, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (part, error) {
		var pt part
		return pt, row.Scan(&pt.schema, &pt.rel)
	})
	if err != nil {
		return 0, fmt.Errorf("list partitions: %w", err)
	}
	dropped := 0
	for _, pt := range parts {
		start, ok := p.parse(pt.rel)
		if !ok || p.step(start, 1).After(cutoff) {
			continue
		}
		name := pgx.Identifier{pt.schema, pt.rel}.Sanitize()
		err := WithTx(ctx, pool, func(tx pgx.Tx) error {
			if _, err := tx.Exec(ctx, partitionLockTimeout); err != nil {
				return err
			}
			_, err := tx.Exec(ctx, "DROP TABLE IF EXISTS "+name)
			return err
		})
		if err != nil {
			return dropped, fmt.Errorf("drop partition %s: %w", name, err)
		}
		dropped++
	}
	return dropped, nil
}

// PurgeDefault 删除 DEFAULT 分区里分区键早于 before 的行（至多 limit 行）：分区维护失效期间落进 DEFAULT、
// 且已过保留期的行，没有分区会再为它们建出来（Ensure 只建当期与未来），不删就永远留在那里。
// 落在已建分区区间内的行不会留在 DEFAULT：Ensure 在 ATTACH 的同一事务里把它们搬过去。
func (p Partitioner) PurgeDefault(ctx context.Context, pool *pgxpool.Pool, before time.Time, limit int) (int, error) {
	if err := p.validate(); err != nil {
		return 0, err
	}
	if limit <= 0 {
		return 0, errors.New("dbx: PurgeDefault limit must be positive")
	}
	def := p.Default()
	tag, err := pool.Exec(ctx, fmt.Sprintf(
		"DELETE FROM %s WHERE ctid = ANY(ARRAY(SELECT ctid FROM %s WHERE %s < $1 LIMIT $2))", def, def, p.Column), before, limit)
	if err != nil {
		return 0, fmt.Errorf("purge default partition %s: %w", def, err)
	}
	return int(tag.RowsAffected()), nil
}

// isSQLState 报告 err 是否为给定 SQLSTATE 的 PG 错误。
func isSQLState(err error, code string) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == code
}
