package biz

import (
	"context"

	"github.com/lanyulei/reborn/backend/kit/auditevent"
	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
	"github.com/lanyulei/reborn/backend/kit/txrun"
)

// 统一变更记录（audit_event，module = telemetry）的对象类型与动作。码发布后不改。
// 查询审计（谁查了什么数据）量大、按月分区，仍在 telemetry_query_audit（audit.go），不走这里；这里只记配置的增删改。
const (
	auditObjectDatasource = "datasource"
	auditObjectScopeRule  = "scope_rule"
	auditObjectLinkRule   = "link_rule"
	auditObjectMaskRule   = "mask_rule"
	auditObjectSavedQuery = "saved_query"
	auditObjectSetting    = "setting"

	auditCreate = "create"
	auditUpdate = "update"
	auditDelete = "delete"
)

var auditModule = auditevent.MustModule("telemetry", "日志与链路追踪",
	[]auditevent.Object{
		{Type: auditObjectDatasource, Name: "数据源"},
		{Type: auditObjectScopeRule, Name: "访问范围规则"},
		{Type: auditObjectLinkRule, Name: "关联规则"},
		{Type: auditObjectMaskRule, Name: "脱敏规则"},
		{Type: auditObjectSavedQuery, Name: "保存的查询"},
		{Type: auditObjectSetting, Name: "模块设置"},
	},
	[]auditevent.Action{
		{Code: auditCreate, Name: "新建"},
		{Code: auditUpdate, Name: "修改"},
		{Code: auditDelete, Name: "删除"},
	})

// AuditModule 日志与链路追踪的变更记录模块声明（组合根据此登记进审计中心）。
func AuditModule() auditevent.Module { return auditModule }

// ChangeLog 管理面各用例共用的变更记录写入口。仓储自己开事务（Pool.Exec），用例层拿不到事务句柄，所以一律在业务
// 提交之后旁路写（auditevent.RecordDetached：写失败只记日志，不向调用方报错）。nil 接收者或没有事务管理器时
// 不记（单测里的用例不接数据库）。
type ChangeLog struct {
	txs txrun.Manager
}

// NewChangeLog new a ChangeLog.
func NewChangeLog(txs txrun.Manager) *ChangeLog { return &ChangeLog{txs: txs} }

// record 记一条变更：before / after 是改动前后的快照（Diff 只留变化的键；两份相同不记；某一侧为 nil 表示新建 / 删除）。
func (cl *ChangeLog) record(ctx context.Context, objectType, id, name, action string, before, after map[string]any) {
	if cl == nil || cl.txs == nil {
		return
	}
	var detail any
	if before != nil || after != nil {
		d, changed := auditevent.Diff(before, after)
		if !changed {
			return
		}
		detail = d
	}
	auditModule.RecordDetached(ctx, cl.txs, auditevent.Entry{ObjectType: objectType, ObjectID: id, ObjectName: name, Action: action, Detail: detail})
}

// datasourceSnapshot 数据源进变更记录的样子：与详情接口同一口径——不含任何凭据，密码 / 令牌只记「是否已设置」，
// 请求头只记键名、值一律是掩码 HeaderMask。领域模型里本来就没有凭据明文或密文（repo 只选出 has_secret），这里再把
// 结构固定下来，免得以后给模型加了字段就顺手进了审计。
func datasourceSnapshot(ds *Datasource) map[string]any {
	if ds == nil {
		return nil
	}
	s := ds.Spec
	out := map[string]any{
		"name": ds.Name, "kind": ds.Kind, "signal": ds.Signal, "enabled": ds.Enabled, "description": ds.Description,
		"env": s.Env, "has_secret": ds.HasSecret, "k8s_scope": s.K8sScope, "k8s_cluster": s.K8sCluster,
	}
	if ds.Signal != tc.SignalLink {
		headers := make(map[string]string, len(s.Connection.HeaderNames))
		for _, name := range s.Connection.HeaderNames {
			headers[name] = HeaderMask
		}
		out["connection"] = map[string]any{
			"url": s.Connection.URL, "auth_type": s.Connection.AuthType, "username": s.Connection.Username,
			"headers": headers, "timeout_ms": s.Connection.TimeoutMs, "tls_skip_verify": s.Connection.TLSSkipVerify,
		}
		out["mapping"] = s.Mapping
		out["limits"] = s.Limits
	}
	if s.ES != nil {
		out["es"] = *s.ES
	}
	if s.Loki != nil {
		out["loki"] = *s.Loki
	}
	if s.ClickHouse != nil {
		out["clickhouse"] = *s.ClickHouse
	}
	if s.Jaeger != nil {
		out["jaeger"] = *s.Jaeger
	}
	if s.Tempo != nil {
		out["tempo"] = *s.Tempo
	}
	if s.Link != nil {
		out["link"] = *s.Link
	}
	return out
}

func scopeRuleSnapshot(r *ScopeRule) map[string]any {
	if r == nil {
		return nil
	}
	return map[string]any{
		"role_id": r.RoleID, "datasource_id": r.DatasourceID, "conditions": r.Conditions,
		"description": r.Description, "enabled": r.Enabled,
	}
}

func linkRuleSnapshot(r *LinkRule) map[string]any {
	if r == nil {
		return nil
	}
	return map[string]any{
		"name": r.Name, "signal": r.Signal, "priority": r.Priority, "match": r.Match,
		"datasource_id": r.DatasourceID, "field_map": r.FieldMap, "enabled": r.Enabled,
	}
}

func maskRuleSnapshot(r *MaskRule) map[string]any {
	if r == nil {
		return nil
	}
	return map[string]any{
		"name": r.Name, "pattern": r.Pattern, "mode": r.Mode, "keep_head": r.KeepHead, "keep_tail": r.KeepTail,
		"datasource_ids": r.DatasourceIDs, "fields": r.Fields, "enabled": r.Enabled, "builtin": r.Builtin,
	}
}

// savedQuerySnapshot 保存的查询：检索条件本身（至多 16KB 的 JSON）不进明细，只记形态与归属。
func savedQuerySnapshot(q *SavedQuery) map[string]any {
	if q == nil {
		return nil
	}
	return map[string]any{
		"name": q.Name, "shared": q.Shared, "signal": q.Signal, "datasource_id": q.DatasourceID, "query_bytes": len(q.Query),
	}
}

func settingSnapshot(s tc.Settings) map[string]any {
	return map[string]any{
		"default_range_minutes": s.DefaultRangeMinutes, "query_timeout_seconds": s.QueryTimeoutSeconds,
		"user_concurrency": s.UserConcurrency, "export_max_rows": s.ExportMaxRows,
		"audit_retention_days": s.AuditRetentionDays, "tail_max_minutes": s.TailMaxMinutes,
	}
}
