package data

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync/atomic"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/system"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	"github.com/lanyulei/reborn/backend/kit/dbx"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

var (
	_ biz.OperationLogWriter = (*operationLogRepo)(nil)
	_ biz.OperationLogReader = (*operationLogRepo)(nil)
)

// operationLogRepo system_operation_log 的 PostgreSQL 实现：批量 COPY 写入；保留期清理随写入顺带触发
// （与登录日志同一做法）。
type operationLogRepo struct {
	data *basedata.Data
	// retention 保留期（data.audit_retention）：操作日志自己的，以及顺带清理的配置变更留痕的；0 = 永久保留。
	retention AuditRetention
	lastPurge atomic.Int64
}

// 写入与保留期参数。
const (
	operationLogPurgeInterval   = time.Hour
	operationLogPurgeBatch      = 5000
	operationLogPurgeMaxBatches = 40
	operationLogPurgeTimeout    = 30 * time.Second
)

// NewOperationLogRepo new an operationLogRepo.
func NewOperationLogRepo(data *basedata.Data, retention *AuditRetention) *operationLogRepo {
	return &operationLogRepo{data: data, retention: *retention}
}

var operationLogColumns = []string{"id", "user_id", "username", "operation", "code", "title", "target", "ip", "conversation_id", "status", "reason", "latency_ms", "request", "create_time"}

// WriteOperationLogs implements biz.OperationLogWriter：一批一次 COPY。COPY 是整批原子的——库因为某一行的数据
// 拒绝（如 jsonb / text 存不下的内容）时退化为逐行写，坏行跳过并记日志，不让一行拖垮同批其它人的审计。
func (r *operationLogRepo) WriteOperationLogs(ctx context.Context, logs []*biz.OperationLog) error {
	if len(logs) == 0 {
		return nil
	}
	defer r.maybePurge()
	rows := make([][]any, 0, len(logs))
	for _, l := range logs {
		var request any
		if l.Request != "" {
			request = l.Request
		}
		rows = append(rows, []any{
			l.ID, dbx.NilIfEmpty(l.UserID), l.Username, l.Operation, l.Code, l.Title, l.Target, dbx.NilIfEmpty(l.IP),
			dbx.NilIfEmpty(l.ConversationID), l.Status, l.Reason, int32(l.Latency / time.Millisecond), request, l.CreateTime, //nolint:gosec // 毫秒数远小于 int32 上限
		})
	}
	_, err := r.data.Pool.CopyFrom(ctx, pgx.Identifier{"system_operation_log"}, operationLogColumns, pgx.CopyFromRows(rows))
	if err == nil {
		return nil
	}
	// 只有库明确拒绝数据（SQLSTATE 22 数据异常 / 23 约束）才逐行重写；连接、超时类故障逐行也写不进，原样上抛。
	if !isRowRejection(err) {
		return fmt.Errorf("copy operation logs: %w", err)
	}
	skipped := 0
	for i, row := range rows {
		_, rowErr := r.data.Pool.Exec(ctx, operationLogInsertSQL, row...)
		if rowErr == nil {
			continue
		}
		// 逐行途中的连接 / 超时类故障不是坏行：立即上抛，不把剩下的行当成「被库拒绝」悄悄跳过。
		if !isRowRejection(rowErr) {
			return fmt.Errorf("insert operation logs row by row after copy failure (%d of %d left): %w", len(rows)-i, len(rows), rowErr)
		}
		skipped++
		slog.WarnContext(ctx, "operation log row rejected by database; skipped",
			"id", logs[i].ID, "operation", logs[i].Operation, "user_id", logs[i].UserID, "error", rowErr)
	}
	if skipped == len(rows) {
		return fmt.Errorf("copy operation logs: %w", err)
	}
	return nil
}

// isRowRejection 报告错误是否是库因这一行的数据而拒绝（SQLSTATE 22 数据异常 / 23 约束）。
func isRowRejection(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && (strings.HasPrefix(pgErr.Code, "22") || strings.HasPrefix(pgErr.Code, "23"))
}

// operationLogInsertSQL 逐行写入（COPY 失败后的退路）；列序同 operationLogColumns。主键已存在的行（这一批重写时
// 已经落过的）静默跳过，不算坏行。
const operationLogInsertSQL = `INSERT INTO system_operation_log
	(id, user_id, username, operation, code, title, target, ip, conversation_id, status, reason, latency_ms, request, create_time)
	VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)
	ON CONFLICT (id) DO NOTHING`

func (r *operationLogRepo) maybePurge() {
	now := time.Now().Unix()
	last := r.lastPurge.Load()
	if now-last < int64(operationLogPurgeInterval/time.Second) || !r.lastPurge.CompareAndSwap(last, now) {
		return
	}
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), operationLogPurgeTimeout)
		defer cancel()
		// 配置变更留痕（资源模型变更审计 / 插件审计 / 值班变更记录）没有自己的后台循环，借这里每小时一次的
		// 触发顺带清理；缺省不配置保留期，什么都不删。
		if err := purgeConfigChanges(ctx, r.data.Pool, r.retention.ConfigChange, time.Now()); err != nil {
			slog.WarnContext(ctx, "purge config change audits failed", "error", err)
		}
		// 保留期为 0 = 永久保留：绝不能落到下面的删除（「早于此刻」会把整张表删空）。
		if r.retention.OperationLog <= 0 {
			return
		}
		before := time.Now().Add(-r.retention.OperationLog)
		for range operationLogPurgeMaxBatches {
			tag, err := r.data.Pool.Exec(ctx,
				`DELETE FROM system_operation_log WHERE id IN (
				   SELECT id FROM system_operation_log WHERE create_time < $1 ORDER BY create_time LIMIT $2)`,
				before, operationLogPurgeBatch)
			if err != nil || tag.RowsAffected() < operationLogPurgeBatch {
				return
			}
		}
	}()
}

const operationLogSelectColumns = "id, user_id, username, operation, code, title, target, ip, conversation_id, status, reason, latency_ms, request::text, create_time"

// ListOperationLogs implements biz.OperationLogReader（dbx.Page）。
func (r *operationLogRepo) ListOperationLogs(ctx context.Context, filter biz.OperationLogFilter, page, pageSize int64) ([]*biz.OperationLog, int64, error) {
	cond := dbx.Where().Keyword([]string{"username"}, filter.Username)
	if filter.ID != "" {
		cond.And("id = ?::uuid", filter.ID) // 主键点查
	}
	if filter.UserID != "" {
		cond.And("user_id = ?::uuid", filter.UserID)
	}
	if filter.Operation != "" {
		cond.And("operation LIKE ?", dbx.LikePrefix(filter.Operation))
	}
	if filter.Target != "" {
		cond.And("target = ?", filter.Target)
	}
	if filter.Failed != nil {
		if *filter.Failed {
			cond.Raw("status <> 0")
		} else {
			cond.Raw("status = 0")
		}
	}
	if filter.StartTime != nil {
		cond.And("create_time >= ?", *filter.StartTime)
	}
	if filter.EndTime != nil {
		cond.And("create_time <= ?", *filter.EndTime)
	}
	out := make([]*biz.OperationLog, 0, pageSize)
	total, err := dbx.Page(ctx, r.data.Pool, dbx.PageQuery{
		Name: "operation logs", Select: operationLogSelectColumns, From: "system_operation_log", Where: cond,
		Sort: dbx.NewestFirst, Page: page, Size: pageSize,
		Scan: func(rows pgx.Rows) error {
			var (
				l                 biz.OperationLog
				userID, ip, cid   *string
				request           *string
				latencyMS, status int32
			)
			if err := rows.Scan(&l.ID, &userID, &l.Username, &l.Operation, &l.Code, &l.Title, &l.Target, &ip, &cid, &status, &l.Reason, &latencyMS, &request, &l.CreateTime); err != nil {
				return err
			}
			l.Status = status
			l.Latency = time.Duration(latencyMS) * time.Millisecond
			if userID != nil {
				l.UserID = *userID
			}
			if ip != nil {
				l.IP = *ip
			}
			if cid != nil {
				l.ConversationID = *cid
			}
			if request != nil {
				l.Request = *request
			}
			out = append(out, &l)
			return nil
		},
	})
	if err != nil || total == 0 {
		return nil, 0, err
	}
	return out, total, nil
}
