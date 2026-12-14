package biz

// 权限目录的一部分：见 catalog.go 的 permissionCatalog（各模块的文件按同一顺序拼接）。

// catalogAudit 审计中心的菜单与元素：各模块的审计查询页面收在这一个分组里（都是只读页面）。
// 菜单 / 元素码原先分属 system / cmdb / k8s / telemetry（system.operation_log、system.login_log、cmdb.audit、
// k8s.audit、k8s.audit.replay、telemetry.audit），迁移 0147 / 0162 把已有角色授权里的旧码改写成这里的码；
// 接口权限码没有变。
var catalogAudit = []MenuSpec{
	{
		Code: "audit.event",
		Name: "变更记录",
		// 各模块对配置类对象的增删改（统一变更记录表 audit_event）；一个权限看全部模块。
		DefaultOps: []string{
			"/audit.v1.AuditEventService/ListEvents",
			"/audit.v1.AuditEventService/ListModules",
		},
	},
	{
		Code: "audit.operation_log",
		Name: "操作日志",
		DefaultOps: []string{
			"/system.v1.OperationLogService/ListOperationLogs",
		},
		// 接口写操作审计：由授权中间件自动写入，页内无功能元素
	},
	{
		Code: "audit.login_log",
		Name: "登录日志",
		DefaultOps: []string{
			"/system.v1.LoginLogService/ListLoginLogs",
		},
		// 纯审计查询页：append-only 无写接口，页内无功能元素
	},
	{
		Code: "audit.cmdb",
		Name: "资源变更审计",
		DefaultOps: []string{
			"/cmdb.v1.CmdbCIService/ListHistory",
			"/cmdb.v1.CmdbCIService/GetCI",
			"/cmdb.v1.CmdbModelService/ListModels",
			"/cmdb.v1.CmdbInsightService/ListSchemaAudit",
			"/cmdb.v1.CmdbInsightService/GetOverview",
			"/cmdb.v1.CmdbInsightService/GetQuality",
			"/cmdb.v1.CmdbInsightService/ListModelGroups",
		},
	},
	{
		Code: "audit.k8s",
		Name: "容器操作审计",
		// 变更记录与终端会话记录；集群选项用于筛选。
		DefaultOps: []string{
			"/k8s.v1.K8sAuditService/ListAudits",
			"/k8s.v1.K8sAuditService/GetAudit",
			"/k8s.v1.K8sAuditService/ListExecSessions",
			"/k8s.v1.K8sClusterService/ListClusterOptions",
		},
		Elements: []ElementSpec{
			{
				Code: "audit.k8s.replay",
				Name: "回放终端录制",
				Ops: []string{
					"/k8s.v1.K8sGovernanceService/GetExecRecord",
				},
			},
		},
	},
	{
		Code: "audit.telemetry",
		Name: "日志链路查询审计",
		DefaultOps: []string{
			"/telemetry.v1.TelemetryAuditService/ListQueryAudits",
			"/telemetry.v1.TelemetryDatasourceService/ListTelemetryDatasourceNames",
		},
	},
}
