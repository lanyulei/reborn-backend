// Package data 监控告警域仓储实现（pgx + PostgreSQL，手写参数化 SQL）。
//
// 表的读写分工（迁移 0069 以列级 GRANT 强制）：配置表与 monitor_notify_log 由 core 读写；运行表
// （评估任务 / 判定状态 / 告警事件 / 判定记录 / 发件箱）由评估引擎写，core 只读——例外只有
// monitor_alert 的 notify_count、last_notify_time 与 monitor_notify_outbox 的 status、attempts、
// last_error、done_time。本包不得写运行表的其他列。
//
// 配置表的写入同事务 bump monitor_cfg_version（引擎据此刷新只读缓存）；时间列一律用数据库 now()。
package data

import (
	"context"
	"fmt"

	"github.com/google/wire"
	"github.com/jackc/pgx/v5"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/monitor"
	"github.com/lanyulei/reborn/backend/kit/dbx"
)

// ProviderSet is 监控告警域 data providers。每个仓储只 wire.Bind 一次：biz 侧的仓储接口按聚合（一张主表 /
// 一个仓储）定义，全部绑定都收在这里，各仓储文件只保留编译期断言。
var ProviderSet = wire.NewSet(
	NewGroupRepo, NewRoleScopeRepo, NewDatasourceRepo, NewSecretBox, NewQueryClient, NewRuleRepo, NewRuleVersionRepo, NewEvalRepo,
	NewAlertRepo, NewNotifyLogRepo, NewMuteRepo, NewSubscriptionRepo, NewOutboxRepo,
	NewAlertOpsRepo, NewCIIndexRepo, NewCalendarRepo, NewActionRepo, NewEscalationRepo, NewEngineEventRepo,
	NewInhibitRepo, NewRecordRuleRepo, NewStatsRepo, NewEngineRepo, NewAlertViewRepo, NewAlertFeedRepo, NewCIUnmatchedRepo,
	wire.Bind(new(biz.CIUnmatchedRepo), new(*ciUnmatchedRepo)),
	wire.Bind(new(biz.GroupRepo), new(*groupRepo)),
	wire.Bind(new(biz.RoleScopeRepo), new(*roleScopeRepo)),
	wire.Bind(new(biz.DatasourceRepo), new(*datasourceRepo)),
	wire.Bind(new(biz.SecretCipher), new(*SecretBox)),
	wire.Bind(new(biz.QueryClient), new(*QueryClient)),
	wire.Bind(new(biz.RuleRepo), new(*ruleRepo)),
	wire.Bind(new(biz.RuleVersionReader), new(*ruleVersionRepo)),
	wire.Bind(new(biz.EvalReader), new(*evalRepo)),
	wire.Bind(new(biz.AlertRepo), new(*alertRepo)),
	wire.Bind(new(biz.NotifyLogRepo), new(*notifyLogRepo)),
	wire.Bind(new(biz.MuteRepo), new(*muteRepo)),
	wire.Bind(new(biz.SubscriptionRepo), new(*subscriptionRepo)),
	wire.Bind(new(biz.OutboxRepo), new(*outboxRepo)),
	wire.Bind(new(biz.AlertEventRepo), new(*alertOpsRepo)),
	wire.Bind(new(biz.AlertOpsRepo), new(*alertOpsRepo)),
	wire.Bind(new(biz.CIIndexRepo), new(*ciIndexRepo)),
	wire.Bind(new(biz.CalendarRepo), new(*calendarRepo)),
	wire.Bind(new(biz.ActionRepo), new(*actionRepo)),
	wire.Bind(new(biz.EscalationRepo), new(*escalationRepo)),
	wire.Bind(new(biz.EngineEventRepo), new(*engineEventRepo)),
	wire.Bind(new(biz.InhibitRepo), new(*inhibitRepo)),
	wire.Bind(new(biz.RecordRuleRepo), new(*recordRuleRepo)),
	wire.Bind(new(biz.StatsRepo), new(*statsRepo)),
	wire.Bind(new(biz.EngineRepo), new(*engineRepo)),
	wire.Bind(new(biz.SavedViewRepo), new(*alertViewRepo)),
	// 告警事件对外只读视图（故障管理域消费）。
	wire.Bind(new(biz.AlertFeedRepo), new(*alertFeedRepo)),
)

// 编译期断言：每个仓储实现 biz 侧对应的聚合接口。
var (
	_ biz.GroupRepo         = (*groupRepo)(nil)
	_ biz.RoleScopeRepo     = (*roleScopeRepo)(nil)
	_ biz.DatasourceRepo    = (*datasourceRepo)(nil)
	_ biz.SecretCipher      = (*SecretBox)(nil)
	_ biz.QueryClient       = (*QueryClient)(nil)
	_ biz.RuleRepo          = (*ruleRepo)(nil)
	_ biz.RuleVersionReader = (*ruleVersionRepo)(nil)
	_ biz.EvalReader        = (*evalRepo)(nil)
	_ biz.AlertRepo         = (*alertRepo)(nil)
	_ biz.NotifyLogRepo     = (*notifyLogRepo)(nil)
	_ biz.MuteRepo          = (*muteRepo)(nil)
	_ biz.SubscriptionRepo  = (*subscriptionRepo)(nil)
	_ biz.OutboxRepo        = (*outboxRepo)(nil)
	_ biz.AlertEventRepo    = (*alertOpsRepo)(nil)
	_ biz.AlertOpsRepo      = (*alertOpsRepo)(nil)
	_ biz.CIIndexRepo       = (*ciIndexRepo)(nil)
	_ biz.CIIndexTx         = ciIndexTx{}
	_ biz.CalendarRepo      = (*calendarRepo)(nil)
	_ biz.ActionRepo        = (*actionRepo)(nil)
	_ biz.EscalationRepo    = (*escalationRepo)(nil)
	_ biz.EngineEventRepo   = (*engineEventRepo)(nil)
	_ biz.InhibitRepo       = (*inhibitRepo)(nil)
	_ biz.RecordRuleRepo    = (*recordRuleRepo)(nil)
	_ biz.StatsRepo         = (*statsRepo)(nil)
	_ biz.EngineRepo        = (*engineRepo)(nil)
	_ biz.SavedViewRepo     = (*alertViewRepo)(nil)
	_ biz.AlertFeedRepo     = (*alertFeedRepo)(nil)
)

// lockCfg 行锁配置版本行：同一张配置表的写事务以它串行化（分组的层级 / 总数上限、缺省数据源的
// 唯一性都依赖「先查后写」，必须互斥）。事务结束前须调用 bumpCfg。
func lockCfg(ctx context.Context, tx pgx.Tx, name string) error {
	var v int64
	if err := tx.QueryRow(ctx, "SELECT version FROM monitor_cfg_version WHERE name = $1 FOR UPDATE", name).Scan(&v); err != nil {
		return fmt.Errorf("lock monitor cfg version %s: %w", name, err)
	}
	return nil
}

// bumpCfg 配置版本 +1（与配置写入同事务提交；评估引擎轮询比对后刷新缓存）。
func bumpCfg(ctx context.Context, tx pgx.Tx, name string) error {
	tag, err := tx.Exec(ctx, "UPDATE monitor_cfg_version SET version = version + 1, update_time = now() WHERE name = $1", name)
	if err != nil {
		return fmt.Errorf("bump monitor cfg version %s: %w", name, err)
	}
	if tag.RowsAffected() != 1 {
		return fmt.Errorf("bump monitor cfg version %s: row missing", name)
	}
	return nil
}

// 带乐观锁的表（表名为代码内常量，不接受外部输入）。
const (
	tableRule         = "monitor_rule"
	tableMute         = "monitor_mute"
	tableSubscription = "monitor_subscription"
)

// sqlArgs 动态条件的实参收集器：add 追加一个实参并返回其占位符（$n）。
type sqlArgs struct {
	args []any
}

func (a *sqlArgs) add(v any) string {
	a.args = append(a.args, v)
	return fmt.Sprintf("$%d", len(a.args))
}

// groupCond 把分组过滤翻译成条件：不限时返回空串；IDs 为空时恒假（调用方通常已提前返回）。
func groupCond(a *sqlArgs, column string, f biz.GroupFilter) string {
	if f.All {
		return ""
	}
	return " AND " + column + " = ANY(" + a.add(dbx.TextArray(f.IDs)) + "::uuid[])"
}

// int32Array nil 切片落空数组（pgx 会把 nil 编码为 NULL）；字符串数组用 dbx.TextArray。
func int32Array(items []int32) []int32 {
	if items == nil {
		return []int32{}
	}
	return items
}

// collectNames 读取 (id, name) 两列的结果集。
func collectNames(rows pgx.Rows, what string) (map[string]string, error) {
	defer rows.Close()
	out := map[string]string{}
	for rows.Next() {
		var id, name string
		if err := rows.Scan(&id, &name); err != nil {
			return nil, fmt.Errorf("scan %s: %w", what, err)
		}
		out[id] = name
	}
	return out, rows.Err()
}
