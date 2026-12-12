package biz

// 权限目录的一部分：见 catalog.go 的 permissionCatalog（各模块的文件按同一顺序拼接）。

// catalogTelemetry 日志与链路追踪的菜单与元素。菜单码与前端路由对齐（telemetry.*）。
// 模块可用状态（GetTelemetryStatus）免接口授权、不在此登记：任何登录用户都要调它来决定入口显隐。
var catalogTelemetry = []MenuSpec{
	{
		Code: "telemetry.log",
		Name: "日志检索",
		// 数据源选项、检索、直方图、字段与字段取值、上下文；保存的查询的读取；日志跳链路的关联解析。
		DefaultOps: []string{
			"/telemetry.v1.TelemetryDatasourceService/ListTelemetryDatasourceOptions",
			"/telemetry.v1.TelemetryLogService/SearchLogs",
			"/telemetry.v1.TelemetryLogService/GetLogHistogram",
			"/telemetry.v1.TelemetryLogService/ListLogFields",
			"/telemetry.v1.TelemetryLogService/ListLogFieldValues",
			"/telemetry.v1.TelemetryLogService/GetLogContext",
			"/telemetry.v1.TelemetrySavedQueryService/ListSavedQueries",
			"/telemetry.v1.TelemetryLinkService/ResolveTelemetryLink",
		},
		Elements: []ElementSpec{
			{
				Code: "telemetry.log.save",
				Name: "保存查询",
				Ops: []string{
					"/telemetry.v1.TelemetrySavedQueryService/CreateSavedQuery",
					"/telemetry.v1.TelemetrySavedQueryService/UpdateSavedQuery",
					"/telemetry.v1.TelemetrySavedQueryService/DeleteSavedQuery",
				},
			},
			{
				Code: "telemetry.log.native",
				Name: "原生查询",
				// 权限标记接口：持有它才能在检索请求里带原生查询语句（后端在检索时判定）。
				Ops: []string{"/telemetry.v1.TelemetryLogService/CheckLogNative"},
			},
			{
				Code: "telemetry.log.export",
				Name: "导出日志",
				// 权限标记接口：持有它才能发起导出（后端在检索时判定）。
				Ops: []string{"/telemetry.v1.TelemetryLogService/CheckLogExport"},
			},
			{
				Code: "telemetry.log.unmask",
				Name: "查看未脱敏内容",
				// 权限标记接口：持有它才能在检索请求里要求不脱敏（日志与链路共用同一个接口权限）。
				Ops: []string{"/telemetry.v1.TelemetryMaskService/CheckUnmask"},
			},
		},
	},
	{
		Code: "telemetry.trace",
		Name: "链路检索",
		DefaultOps: []string{
			"/telemetry.v1.TelemetryDatasourceService/ListTelemetryDatasourceOptions",
			"/telemetry.v1.TelemetryTraceService/SearchTraces",
			"/telemetry.v1.TelemetryTraceService/GetTrace",
			"/telemetry.v1.TelemetryTraceService/ListTraceServices",
			"/telemetry.v1.TelemetryTraceService/ListTraceOperations",
			"/telemetry.v1.TelemetrySavedQueryService/ListSavedQueries",
			"/telemetry.v1.TelemetryLinkService/ResolveTelemetryLink",
		},
		Elements: []ElementSpec{
			{
				Code: "telemetry.trace.save",
				Name: "保存查询",
				Ops: []string{
					"/telemetry.v1.TelemetrySavedQueryService/CreateSavedQuery",
					"/telemetry.v1.TelemetrySavedQueryService/UpdateSavedQuery",
					"/telemetry.v1.TelemetrySavedQueryService/DeleteSavedQuery",
				},
			},
			{
				Code: "telemetry.trace.unmask",
				Name: "查看未脱敏内容",
				Ops:  []string{"/telemetry.v1.TelemetryMaskService/CheckUnmask"},
			},
		},
	},
	{
		Code: "telemetry.datasource",
		Name: "日志链路数据源",
		DefaultOps: []string{
			"/telemetry.v1.TelemetryDatasourceService/ListTelemetryDatasources",
			"/telemetry.v1.TelemetryDatasourceService/GetTelemetryDatasource",
		},
		Elements: []ElementSpec{
			{
				Code: "telemetry.datasource.create",
				Name: "新建数据源",
				Ops: []string{
					"/telemetry.v1.TelemetryDatasourceService/CreateTelemetryDatasource",
					"/telemetry.v1.TelemetryDatasourceService/TestTelemetryDatasourceConfig",
				},
			},
			{
				Code: "telemetry.datasource.update",
				Name: "编辑数据源",
				Ops: []string{
					"/telemetry.v1.TelemetryDatasourceService/UpdateTelemetryDatasource",
					"/telemetry.v1.TelemetryDatasourceService/TestTelemetryDatasourceConfig",
				},
			},
			{
				Code: "telemetry.datasource.delete",
				Name: "删除数据源",
				Ops:  []string{"/telemetry.v1.TelemetryDatasourceService/DeleteTelemetryDatasource"},
			},
			{
				Code: "telemetry.datasource.test",
				Name: "测试连接",
				Ops:  []string{"/telemetry.v1.TelemetryDatasourceService/TestTelemetryDatasource"},
			},
		},
	},
	{
		Code: "telemetry.collect",
		Name: "采集接入",
		DefaultOps: []string{
			"/telemetry.v1.TelemetryCollectService/ListCollectCoverage",
			"/telemetry.v1.TelemetryDatasourceService/ListTelemetryDatasourceOptions",
		},
		Elements: []ElementSpec{
			{
				Code: "telemetry.collect.render",
				Name: "生成接入清单",
				Ops:  []string{"/telemetry.v1.TelemetryCollectService/RenderCollectManifest"},
			},
		},
	},
	{
		Code: "telemetry.scope",
		Name: "日志链路数据范围",
		DefaultOps: []string{
			"/telemetry.v1.TelemetryScopeService/ListScopeRules",
			"/telemetry.v1.TelemetryDatasourceService/ListTelemetryDatasources",
			"/system.v1.RoleService/ListRoles",
		},
		Elements: []ElementSpec{
			{
				Code: "telemetry.scope.manage",
				Name: "维护数据范围",
				Ops: []string{
					"/telemetry.v1.TelemetryScopeService/CreateScopeRule",
					"/telemetry.v1.TelemetryScopeService/UpdateScopeRule",
					"/telemetry.v1.TelemetryScopeService/DeleteScopeRule",
				},
			},
		},
	},
	{
		Code: "telemetry.audit",
		Name: "查询审计",
		DefaultOps: []string{
			"/telemetry.v1.TelemetryAuditService/ListQueryAudits",
		},
	},
	{
		Code: "telemetry.setting",
		Name: "日志链路设置",
		// 三个页签：关联规则、脱敏规则、限额。
		DefaultOps: []string{
			"/telemetry.v1.TelemetryLinkService/ListLinkRules",
			"/telemetry.v1.TelemetryMaskService/ListMaskRules",
			"/telemetry.v1.TelemetrySettingService/GetTelemetrySettings",
			"/telemetry.v1.TelemetryDatasourceService/ListTelemetryDatasources",
		},
		Elements: []ElementSpec{
			{
				Code: "telemetry.setting.link",
				Name: "维护关联规则",
				Ops: []string{
					"/telemetry.v1.TelemetryLinkService/CreateLinkRule",
					"/telemetry.v1.TelemetryLinkService/UpdateLinkRule",
					"/telemetry.v1.TelemetryLinkService/DeleteLinkRule",
				},
			},
			{
				Code: "telemetry.setting.mask",
				Name: "维护脱敏规则",
				Ops: []string{
					"/telemetry.v1.TelemetryMaskService/CreateMaskRule",
					"/telemetry.v1.TelemetryMaskService/UpdateMaskRule",
					"/telemetry.v1.TelemetryMaskService/DeleteMaskRule",
					"/telemetry.v1.TelemetryMaskService/TestMaskRule",
				},
			},
			{
				Code: "telemetry.setting.limits",
				Name: "修改限额",
				Ops:  []string{"/telemetry.v1.TelemetrySettingService/UpdateTelemetrySettings"},
			},
		},
	},
}
