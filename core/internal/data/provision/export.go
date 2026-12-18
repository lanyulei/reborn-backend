package data

import (
	"context"
	"fmt"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/provision"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
)

var _ biz.ExportCounter = (*exportCounter)(nil)

// exportCounter 按用户限次的计数（状态导出、把孤儿资源导入状态）：数统一变更记录表 audit_event 里该用户最近的、
// 给定动作码的记录（本域不为它另建表）。
type exportCounter struct {
	data *basedata.Data
}

// NewExportCounter new an exportCounter.
func NewExportCounter(data *basedata.Data) *exportCounter { return &exportCounter{data: data} }

// RecentExports implements biz.ExportCounter。时间窗按数据库时钟算；至多数到 limit 条（内层 LIMIT），不随记录数
// 增长。走部分索引 ix_audit_event_operator（operator_id, create_time DESC）：先按操作人与时间窗取行，再筛模块
// 与动作——一个用户一小时内的变更记录有限。「引擎没有给出导出包」的补充说明（明细带 biz.ExportFailedKey）
// 与它说明的那一次是同一次导出，不重复计数。
//
// 调用方在按用户串行化的事务里调用（ctx 带事务句柄时在事务里读）。
func (r *exportCounter) RecentExports(ctx context.Context, userID, action string, window time.Duration, limit int) (int, error) {
	if limit <= 0 {
		return 0, nil
	}
	var n int
	err := queryer(ctx, r.data).QueryRow(ctx,
		`SELECT count(*) FROM (
		   SELECT 1 FROM audit_event
		    WHERE operator_id = $1::uuid AND create_time > now() - make_interval(secs => $2::float8)
		      AND module = $3 AND action = $4 AND NOT (detail ? $5)
		    LIMIT $6) recent`,
		userID, window.Seconds(), biz.AuditModule().Code(), action, biz.ExportFailedKey, limit).Scan(&n)
	if err != nil {
		return 0, fmt.Errorf("count recent provision %s records: %w", action, err)
	}
	return n, nil
}
