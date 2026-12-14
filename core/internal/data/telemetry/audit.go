package data

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"
	"unicode/utf8"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/telemetry"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	"github.com/lanyulei/reborn/backend/kit/dbx"
	"github.com/lanyulei/reborn/backend/kit/idgen"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// auditRepo implements biz.AuditRepo（表 telemetry_query_audit）。
type auditRepo struct {
	data *basedata.Data
}

// NewAuditRepo new a auditRepo.
func NewAuditRepo(data *basedata.Data) *auditRepo { return &auditRepo{data: data} }

// auditPartitions 审计表的月分区维护（kit/dbx.Partitioner：独立建表 + CHECK、属主对齐父表、短事务 ATTACH）。
// 父表属主是 telemetry_core_role（迁移 0160），所以建 / 删分区由 core 执行。
var auditPartitions = dbx.Partitioner{Table: "telemetry_query_audit", Column: "time", Granularity: dbx.Monthly}

const (
	// auditPartitionsAhead 预建的未来分区数（当月之外）。
	auditPartitionsAhead = 2
)

// auditInsertColumns 写入的列。不含 time：分区键取列的缺省值 now()（数据库时钟），各实例的时钟偏差不影响落在哪个分区。
var auditInsertColumns = []string{
	"id", "user_id", "username", "client_ip", "datasource_id", "datasource_name", "signal", "op", "query",
	"from_time", "to_time", "rows", "dropped", "duration_ms", "status", "reason", "export", "native", "unmask",
}

// auditInsertSQL 逐行写入（COPY 被拒之后的退路）；列序同 auditInsertColumns。
const auditInsertSQL = `INSERT INTO telemetry_query_audit
	(id, user_id, username, client_ip, datasource_id, datasource_name, signal, op, query,
	 from_time, to_time, rows, dropped, duration_ms, status, reason, export, native, unmask)
	VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19)`

// auditSelectColumns 列表的列序，与 scanAudit 对应。
const auditSelectColumns = `id::text, time, COALESCE(user_id::text, ''), username, client_ip,
	COALESCE(datasource_id::text, ''), datasource_name, signal, op, query, from_time, to_time,
	rows, dropped, duration_ms, status, reason, export, native, unmask`

// auditSort 最新在前；同一批写入的行 time 相同，按 id（UUIDv7，生成顺序）定序。
var auditSort = dbx.Sort{"": "time DESC, id DESC"}

// InsertBatch implements biz.AuditRepo：一批一次 COPY。COPY 是整批原子的——库因为某一行的数据拒绝时退化为逐行写，
// 坏行跳过并记日志，不让一行拖垮同批其它人的审计（做法同 system_operation_log）。
func (r *auditRepo) InsertBatch(ctx context.Context, batch []*biz.QueryAudit) error {
	rows := make([][]any, 0, len(batch))
	for _, a := range batch {
		if a == nil {
			continue
		}
		row, err := auditRow(a)
		if err != nil {
			return err
		}
		rows = append(rows, row)
	}
	if len(rows) == 0 {
		return nil
	}
	_, err := r.data.Pool.CopyFrom(ctx, pgx.Identifier{"telemetry_query_audit"}, auditInsertColumns, pgx.CopyFromRows(rows))
	if err == nil {
		return nil
	}
	// 只有库明确拒绝数据（SQLSTATE 22 数据异常 / 23 约束）才逐行重写；连接、超时类故障逐行也写不进，原样上抛。
	if !isRowRejection(err) {
		return fmt.Errorf("copy telemetry query audits: %w", err)
	}
	skipped := 0
	for i, row := range rows {
		_, rowErr := r.data.Pool.Exec(ctx, auditInsertSQL, row...)
		if rowErr == nil {
			continue
		}
		if !isRowRejection(rowErr) {
			return fmt.Errorf("insert telemetry query audits row by row after copy failure (%d of %d left): %w", len(rows)-i, len(rows), rowErr)
		}
		skipped++
		// 只记定位用的列，不记查询内容。
		slog.WarnContext(ctx, "telemetry query audit row rejected by database; skipped", "user_id", row[1], "op", row[7], "error", rowErr)
	}
	if skipped == len(rows) {
		return fmt.Errorf("copy telemetry query audits: %w", err)
	}
	return nil
}

// auditRow 一条审计的列值（列序同 auditInsertColumns）。文本列按列宽截断并去掉库存不下的字节，ID 列不是 UUID 的
// 落 NULL，信号 / 结果夹到 CHECK 允许的取值：任何一条记录都不该因为形态问题被库拒绝。
func auditRow(a *biz.QueryAudit) ([]any, error) {
	id, err := idgen.NewID()
	if err != nil {
		return nil, err
	}
	query := string(a.Query)
	if query == "" {
		query = "{}"
	}
	signal := a.Signal
	if signal != 1 && signal != 2 {
		signal = 1
	}
	status := a.Status
	if status < 1 || status > 3 {
		status = 2
	}
	return []any{
		id, uuidOrNil(a.UserID), clip(a.Username, 64), clip(a.ClientIP, 64), uuidOrNil(a.DatasourceID), clip(a.DatasourceName, 64),
		int16(signal), clip(a.Op, 32), query, a.FromTime, a.ToTime, a.Rows, a.Dropped, a.DurationMs, int16(status),
		clip(a.Reason, 64), a.Export, a.Native, a.Unmask,
	}, nil
}

// uuidOrNil UUID 文本原样返回，其余（含空串）返回 nil（落 NULL）。
func uuidOrNil(s string) any {
	if !idgen.IsUUIDFold(s) {
		return nil
	}
	return s
}

// clip 把文本规整成能落进 varchar(n) 的样子：去掉 NUL 与非法 UTF-8，按字符数截断。
func clip(s string, n int) string {
	s = strings.ReplaceAll(strings.ToValidUTF8(s, ""), "\x00", "")
	if utf8.RuneCountInString(s) <= n {
		return s
	}
	return string([]rune(s)[:n])
}

// isRowRejection 报告错误是否是库因这一行的数据而拒绝（SQLSTATE 22 数据异常 / 23 约束）。
func isRowRejection(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && (strings.HasPrefix(pgErr.Code, "22") || strings.HasPrefix(pgErr.Code, "23"))
}

// List implements biz.AuditRepo。时间窗口恒有（用例已规整；这里缺了就不查），分区裁剪生效。
func (r *auditRepo) List(ctx context.Context, f biz.AuditFilter, page, pageSize int64) ([]*biz.QueryAudit, int64, error) {
	if f.Start == nil || f.End == nil {
		return nil, 0, errors.New("list telemetry query audits: time range is required")
	}
	cond := dbx.Where().And("time >= ?", *f.Start).And("time < ?", *f.End)
	if f.UserID != nil {
		cond.And("user_id = ?::uuid", *f.UserID)
	}
	if f.DatasourceID != nil {
		cond.And("datasource_id = ?::uuid", *f.DatasourceID)
	}
	if f.Signal != nil {
		cond.And("signal = ?", *f.Signal)
	}
	if f.Op != nil {
		cond.And("op = ?", *f.Op)
	}
	if f.Status != nil {
		cond.And("status = ?", *f.Status)
	}
	if f.Export != nil {
		cond.And("export = ?", *f.Export)
	}
	if f.Native != nil {
		cond.And("native = ?", *f.Native)
	}
	if f.Unmask != nil {
		cond.And("unmask = ?", *f.Unmask)
	}
	if f.Keyword != nil {
		cond.Keyword([]string{"username"}, *f.Keyword)
	}
	items := make([]*biz.QueryAudit, 0, pageSize)
	total, err := dbx.Page(ctx, r.data.Pool, dbx.PageQuery{
		Name: "telemetry query audits", Select: auditSelectColumns, From: "telemetry_query_audit",
		Where: cond, Sort: auditSort, Page: page, Size: pageSize,
		Scan: func(rows pgx.Rows) error {
			a, err := scanAudit(rows)
			if err == nil {
				items = append(items, a)
			}
			return err
		},
	})
	if err != nil {
		return nil, 0, err
	}
	return items, total, nil
}

func scanAudit(row pgx.Row) (*biz.QueryAudit, error) {
	var (
		a     biz.QueryAudit
		query []byte
	)
	if err := row.Scan(&a.ID, &a.Time, &a.UserID, &a.Username, &a.ClientIP, &a.DatasourceID, &a.DatasourceName,
		&a.Signal, &a.Op, &query, &a.FromTime, &a.ToTime, &a.Rows, &a.Dropped, &a.DurationMs, &a.Status, &a.Reason,
		&a.Export, &a.Native, &a.Unmask); err != nil {
		return nil, err
	}
	a.Query = query
	return &a, nil
}

// EnsurePartitions implements biz.AuditRepo.
func (r *auditRepo) EnsurePartitions(ctx context.Context, now time.Time) error {
	return auditPartitions.EnsureAhead(ctx, r.data.Pool, now, auditPartitionsAhead)
}

// DropPartitionsBefore implements biz.AuditRepo：删除整月都早于 cutoff 的分区。返回删掉的分区数。
// 没整月过期的分区（含 DEFAULT 分区）里早于 cutoff 的行由 PurgeBefore 逐批清。
func (r *auditRepo) DropPartitionsBefore(ctx context.Context, cutoff time.Time) (int, error) {
	return auditPartitions.DropBefore(ctx, r.data.Pool, cutoff)
}

// PurgeBefore implements biz.AuditRepo。从父表删：time < cutoff 落在哪些分区由分区裁剪决定——保留期边界所在的
// 那个月的分区，以及分区维护失效期间落进 DEFAULT 分区、又已过保留期的行（不会再有分区为它们建出来）。
// 主键是 (id, time)，用它圈定这一批；两个子句都带 time 条件，分区裁剪才生效。
func (r *auditRepo) PurgeBefore(ctx context.Context, cutoff time.Time, limit int) (int, error) {
	if limit <= 0 {
		return 0, errors.New("purge telemetry query audits: limit must be positive")
	}
	tag, err := r.data.Pool.Exec(ctx,
		`DELETE FROM telemetry_query_audit a
		 USING (SELECT id, time FROM telemetry_query_audit WHERE time < $1 ORDER BY time LIMIT $2) AS old
		 WHERE a.id = old.id AND a.time = old.time AND a.time < $1`, cutoff, limit)
	if err != nil {
		return 0, fmt.Errorf("purge telemetry query audits: %w", err)
	}
	return int(tag.RowsAffected()), nil
}
