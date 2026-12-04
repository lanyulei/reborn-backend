package data

import (
	"context"
	"fmt"
	"sync/atomic"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/system"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	"github.com/lanyulei/reborn/backend/kit/dbx"

	"github.com/jackc/pgx/v5"
)

var (
	_ biz.OperationLogWriter = (*operationLogRepo)(nil)
	_ biz.OperationLogReader = (*operationLogRepo)(nil)
)

// operationLogRepo system_operation_log 的 PostgreSQL 实现：批量 COPY 写入；保留期清理随写入顺带触发
// （与登录日志同一做法）。
type operationLogRepo struct {
	data      *basedata.Data
	lastPurge atomic.Int64
}

// 写入与保留期参数。
const (
	operationLogRetention       = 180 * 24 * time.Hour
	operationLogPurgeInterval   = time.Hour
	operationLogPurgeBatch      = 5000
	operationLogPurgeMaxBatches = 40
	operationLogPurgeTimeout    = 30 * time.Second
)

// NewOperationLogRepo new an operationLogRepo.
func NewOperationLogRepo(data *basedata.Data) *operationLogRepo {
	return &operationLogRepo{data: data}
}

var operationLogColumns = []string{"id", "user_id", "username", "operation", "code", "title", "target", "ip", "conversation_id", "status", "reason", "latency_ms", "request", "create_time"}

// WriteOperationLogs implements biz.OperationLogWriter：一批一次 COPY。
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
	if _, err := r.data.Pool.CopyFrom(ctx, pgx.Identifier{"system_operation_log"}, operationLogColumns, pgx.CopyFromRows(rows)); err != nil {
		return fmt.Errorf("copy operation logs: %w", err)
	}
	return nil
}

func (r *operationLogRepo) maybePurge() {
	now := time.Now().Unix()
	last := r.lastPurge.Load()
	if now-last < int64(operationLogPurgeInterval/time.Second) || !r.lastPurge.CompareAndSwap(last, now) {
		return
	}
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), operationLogPurgeTimeout)
		defer cancel()
		before := time.Now().Add(-operationLogRetention)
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
