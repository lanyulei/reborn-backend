package data

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/lanyulei/reborn/backend/core/internal/conf"
	"github.com/lanyulei/reborn/backend/kit/auditevent"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/protobuf/types/known/durationpb"
)

// 审计类记录保留期的缺省值与下限。
const (
	// defaultLogRetention 操作日志 / 登录日志的缺省保留期（与这一项可配置之前写死的值相同）。
	defaultLogRetention = 180 * 24 * time.Hour
	// defaultConfigChangeRetention 配置变更留痕（configChangeTables）的缺省保留期。
	defaultConfigChangeRetention = 365 * 24 * time.Hour
	// minAuditRetention 非 0 保留期的下限：写错单位（把天数当秒数）不能把审计一次清空。
	minAuditRetention = 24 * time.Hour
)

// AuditRetention 审计类记录的保留期（配置 data.audit_retention）。0 = 永久保留。
type AuditRetention struct {
	// OperationLog 操作日志；LoginLog 登录日志。
	OperationLog, LoginLog time.Duration
	// ConfigChange 配置变更留痕（configChangeTables）；缺省 365 天。
	ConfigChange time.Duration
}

// NewAuditRetention 解析 data.audit_retention。整段或某一项不配置时取缺省值：操作日志 / 登录日志 180 天
// （与这一项出现之前相同），配置变更留痕 365 天（此前永久保留；要继续永久保留须显式配 0s）。
// 负值、或小于一天的非 0 值是配置错误，装配失败。
func NewAuditRetention(c *conf.Data) (*AuditRetention, error) {
	r := c.GetAuditRetention()
	out := &AuditRetention{}
	for _, item := range []struct {
		name string
		raw  *durationpb.Duration
		def  time.Duration
		dst  *time.Duration
	}{
		{"operation_log", r.GetOperationLog(), defaultLogRetention, &out.OperationLog},
		{"login_log", r.GetLoginLog(), defaultLogRetention, &out.LoginLog},
		{"config_change", r.GetConfigChange(), defaultConfigChangeRetention, &out.ConfigChange},
	} {
		if item.raw == nil {
			*item.dst = item.def
			continue
		}
		d := item.raw.AsDuration()
		if d < 0 || (d > 0 && d < minAuditRetention) {
			return nil, fmt.Errorf("data.audit_retention.%s = %s: must be 0s (keep forever) or at least %s", item.name, d, minAuditRetention)
		}
		*item.dst = d
	}
	return out, nil
}

// configChangeTables 按配置变更留痕的保留期清理的表（都有 id 主键与 create_time）。表名是这里的常量，不取自外部输入。
//   - audit_event：统一变更记录，各模块的配置变更都在这里；
//   - 其余四张是并入 audit_event 之前各模块自己的留痕表（迁移 0162 起不再读写，只有尚未下线的旧版本经触发器
//     转写）。它们留在库里期间照样按保留期清，过期数据不在旧表里滞留；以后的迁移删表之后这里自动跳过
//     （表不存在不算错误），届时把它们从清单里拿掉即可。
var configChangeTables = []string{auditevent.Table, "cmdb_schema_audit", "plugin_audit", "oncall_change_log", "cicd_identity_log"}

// 配置变更留痕的清理参数：每张表每轮至多 configChangePurgeMaxBatches 批，批间不持锁。
const (
	configChangePurgeBatch      = 2000
	configChangePurgeMaxBatches = 10
)

// purgeConfigChanges 删除早于保留期的配置变更留痕；retention <= 0 时什么都不做。分批的小事务，某张表出错
// 不影响其余表；返回第一个错误（调用方记日志，下一轮再来）。多实例同时清理是安全的：各自删到的行不重叠。
func purgeConfigChanges(ctx context.Context, pool *pgxpool.Pool, retention time.Duration, now time.Time) error {
	if retention <= 0 {
		return nil
	}
	before := now.Add(-retention)
	var first error
	for _, table := range configChangeTables {
		for range configChangePurgeMaxBatches {
			tag, err := pool.Exec(ctx,
				"DELETE FROM "+table+" WHERE id IN (SELECT id FROM "+table+" WHERE create_time < $1 ORDER BY create_time LIMIT $2)",
				before, configChangePurgeBatch)
			if err != nil {
				// 表不存在（旧留痕表已被后续迁移删除）不是故障。
				var pgErr *pgconn.PgError
				if !errors.As(err, &pgErr) || pgErr.Code != pgerrcode.UndefinedTable {
					if first == nil {
						first = fmt.Errorf("purge %s: %w", table, err)
					}
				}
				break
			}
			if tag.RowsAffected() < configChangePurgeBatch {
				break
			}
		}
	}
	return first
}
