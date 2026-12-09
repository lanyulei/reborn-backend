package biz

// 权限目录的一部分：见 catalog.go 的 permissionCatalog（各模块的文件按同一顺序拼接）。

// catalogMonitor 监控告警的菜单与元素。
var catalogMonitor = []MenuSpec{
	{
		Code: "monitor.alert",
		Name: "告警事件",
		// 分组树与数据源选项：列表的分组 / 数据源筛选。告警详情（GetAlert）免接口授权、不在此登记：
		// 通知收件人要能打开，访问控制在监控域内（收件人，或持有 ListAlerts 权限且在数据范围内）。
		// 值班班次告警数（ListShiftAlertCounts）同样免接口授权：值班日历页也要调，持有本菜单或值班日历的
		// 接口权限即可，判定在监控域内。
		DefaultOps: []string{
			"/monitor.v1.MonitorAlertService/ListAlerts",
			"/monitor.v1.MonitorAlertService/AggregateAlerts",
			"/monitor.v1.MonitorRuleGroupService/ListRuleGroups",
			"/monitor.v1.MonitorDatasourceService/ListDatasourceOptions",
			"/monitor.v1.MonitorAlertViewService/ListAlertViews",
			"/monitor.v1.MonitorAlertViewService/ListMonitorChangeMarks",
		},
		Elements: []ElementSpec{
			{
				Code: "monitor.alert.ack",
				Name: "认领 / 转交告警",
				Ops: []string{
					"/monitor.v1.MonitorAlertService/AckAlert",
					"/monitor.v1.MonitorAlertService/UnackAlert",
					"/monitor.v1.MonitorAlertService/TransferAlert",
					"/monitor.v1.MonitorAlertService/BatchAckAlerts",
					"/monitor.v1.MonitorRuleService/ListMonitorTargetOptions",
				},
			},
			{
				Code: "monitor.alert.comment",
				Name: "备注告警",
				Ops: []string{
					"/monitor.v1.MonitorAlertService/CommentAlert",
				},
			},
			{
				Code: "monitor.alert.close",
				Name: "手动关闭告警",
				Ops: []string{
					"/monitor.v1.MonitorAlertService/CloseAlert",
					"/monitor.v1.MonitorAlertService/BatchCloseAlerts",
				},
			},
			{
				Code: "monitor.alert.ticket",
				Name: "告警转工单",
				Ops: []string{
					"/monitor.v1.MonitorAlertService/CreateAlertTicket",
					"/monitor.v1.MonitorRuleService/ListMonitorRuleOptions",
				},
			},
			{
				Code: "monitor.alert.view",
				Name: "保存聚合视图",
				Ops: []string{
					"/monitor.v1.MonitorAlertViewService/CreateAlertView",
					"/monitor.v1.MonitorAlertViewService/UpdateAlertView",
					"/monitor.v1.MonitorAlertViewService/DeleteAlertView",
				},
			},
		},
	},
	{
		Code: "monitor.rule",
		Name: "告警规则",
		DefaultOps: []string{
			"/monitor.v1.MonitorRuleService/ListRules",
			"/monitor.v1.MonitorRuleService/GetRule",
			"/monitor.v1.MonitorRuleService/ListRuleVersions",
			"/monitor.v1.MonitorRuleService/GetRuleVersion",
			"/monitor.v1.MonitorRuleService/ListRuleEvalRecords",
			"/monitor.v1.MonitorRuleGroupService/ListRuleGroups",
			"/monitor.v1.MonitorDatasourceService/ListDatasourceOptions",
		},
		Elements: []ElementSpec{
			{
				Code: "monitor.rule.create",
				Name: "新建告警规则",
				Ops: []string{
					"/monitor.v1.MonitorRuleService/CreateRule",
					"/monitor.v1.MonitorRuleService/CloneRule",
					"/monitor.v1.MonitorRuleService/ValidateRuleExprs",
					"/monitor.v1.MonitorRuleService/ListMonitorTargetOptions",
					"/monitor.v1.MonitorRuleService/ListMonitorRuleOptions",
					"/monitor.v1.MonitorEscalationService/ListEscalationOptions",
					"/monitor.v1.MonitorDatasourceService/QueryDatasource",
					"/monitor.v1.MonitorDatasourceService/QueryDatasourceRange",
					"/monitor.v1.MonitorDatasourceService/ListMetricNames",
					"/monitor.v1.MonitorDatasourceService/ListLabelNames",
					"/monitor.v1.MonitorDatasourceService/ListLabelValues",
				},
			},
			{
				Code: "monitor.rule.edit",
				Name: "编辑 / 克隆 / 移动 / 回滚告警规则",
				Ops: []string{
					"/monitor.v1.MonitorRuleService/UpdateRule",
					"/monitor.v1.MonitorRuleService/BatchRules",
					"/monitor.v1.MonitorRuleService/RollbackRule",
					"/monitor.v1.MonitorRuleService/ValidateRuleExprs",
					"/monitor.v1.MonitorRuleService/ListMonitorTargetOptions",
					"/monitor.v1.MonitorRuleService/ListMonitorRuleOptions",
					"/monitor.v1.MonitorEscalationService/ListEscalationOptions",
					"/monitor.v1.MonitorDatasourceService/QueryDatasource",
					"/monitor.v1.MonitorDatasourceService/QueryDatasourceRange",
					"/monitor.v1.MonitorDatasourceService/ListMetricNames",
					"/monitor.v1.MonitorDatasourceService/ListLabelNames",
					"/monitor.v1.MonitorDatasourceService/ListLabelValues",
				},
			},
			{
				Code: "monitor.rule.delete",
				Name: "删除告警规则",
				Ops: []string{
					"/monitor.v1.MonitorRuleService/DeleteRule",
				},
			},
			{
				Code: "monitor.rule.toggle",
				Name: "启用 / 停用告警规则",
				Ops: []string{
					"/monitor.v1.MonitorRuleService/ToggleRule",
				},
			},
			{
				Code: "monitor.rule.import",
				Name: "导入告警规则",
				Ops: []string{
					"/monitor.v1.MonitorRuleService/PreviewImportRules",
					"/monitor.v1.MonitorRuleService/ImportRules",
					"/monitor.v1.MonitorRuleService/ListMonitorTargetOptions",
					"/monitor.v1.MonitorRuleService/ListRuleTemplatePacks",
					"/monitor.v1.MonitorRuleService/GetRuleTemplatePack",
				},
			},
			{
				Code: "monitor.rule.export",
				Name: "导出告警规则",
				Ops: []string{
					"/monitor.v1.MonitorRuleService/ExportRules",
				},
			},
			{
				Code: "monitor.rule.group",
				Name: "维护规则分组",
				Ops: []string{
					"/monitor.v1.MonitorRuleGroupService/CreateRuleGroup",
					"/monitor.v1.MonitorRuleGroupService/UpdateRuleGroup",
					"/monitor.v1.MonitorRuleGroupService/DeleteRuleGroup",
				},
			},
			{
				Code: "monitor.rule.scope",
				Name: "分组授权",
				Ops: []string{
					"/monitor.v1.MonitorRuleGroupService/ListGroupRoleScopes",
					"/monitor.v1.MonitorRuleGroupService/SetGroupRoleScopes",
				},
			},
			{
				Code: "monitor.rule.simulate",
				Name: "模拟触发告警规则",
				Ops: []string{
					"/monitor.v1.MonitorRuleService/SimulateRule",
					"/monitor.v1.MonitorDatasourceService/ListDatasourceOptions",
				},
			},
		},
	},
	{
		// 屏蔽规则与抑制规则两个页签。
		Code: "monitor.mute",
		Name: "降噪规则",
		DefaultOps: []string{
			"/monitor.v1.MonitorMuteService/ListMutes",
			"/monitor.v1.MonitorMuteService/GetMute",
			"/monitor.v1.MonitorInhibitService/ListInhibits",
			"/monitor.v1.MonitorInhibitService/GetInhibit",
			"/monitor.v1.MonitorRuleService/ListRules",
			"/monitor.v1.MonitorRuleGroupService/ListRuleGroups",
			"/monitor.v1.MonitorDatasourceService/ListDatasourceOptions",
		},
		Elements: []ElementSpec{
			{
				Code: "monitor.mute.create",
				Name: "新建屏蔽规则",
				Ops: []string{
					"/monitor.v1.MonitorMuteService/CreateMute",
					"/monitor.v1.MonitorMuteService/PreviewMute",
				},
			},
			{
				Code: "monitor.mute.edit",
				Name: "编辑屏蔽规则",
				Ops: []string{
					"/monitor.v1.MonitorMuteService/UpdateMute",
					"/monitor.v1.MonitorMuteService/PreviewMute",
				},
			},
			{
				Code: "monitor.mute.delete",
				Name: "删除屏蔽规则",
				Ops: []string{
					"/monitor.v1.MonitorMuteService/DeleteMute",
				},
			},
			{
				Code: "monitor.mute.inhibit_create",
				Name: "新建抑制规则",
				Ops: []string{
					"/monitor.v1.MonitorInhibitService/CreateInhibit",
					"/monitor.v1.MonitorInhibitService/PreviewInhibit",
				},
			},
			{
				Code: "monitor.mute.inhibit_edit",
				Name: "编辑抑制规则",
				Ops: []string{
					"/monitor.v1.MonitorInhibitService/UpdateInhibit",
					"/monitor.v1.MonitorInhibitService/PreviewInhibit",
				},
			},
			{
				Code: "monitor.mute.inhibit_delete",
				Name: "删除抑制规则",
				Ops: []string{
					"/monitor.v1.MonitorInhibitService/DeleteInhibit",
				},
			},
		},
	},
	{
		Code: "monitor.subscription",
		Name: "告警订阅",
		DefaultOps: []string{
			"/monitor.v1.MonitorSubscriptionService/ListAlertSubscriptions",
			"/monitor.v1.MonitorSubscriptionService/GetAlertSubscription",
			"/monitor.v1.MonitorRuleService/ListRules",
			"/monitor.v1.MonitorRuleGroupService/ListRuleGroups",
			"/monitor.v1.MonitorDatasourceService/ListDatasourceOptions",
		},
		Elements: []ElementSpec{
			{
				Code: "monitor.subscription.create",
				Name: "新建告警订阅",
				Ops: []string{
					"/monitor.v1.MonitorSubscriptionService/CreateAlertSubscription",
					"/monitor.v1.MonitorSubscriptionService/PreviewAlertSubscription",
					"/monitor.v1.MonitorRuleService/ListMonitorTargetOptions",
				},
			},
			{
				Code: "monitor.subscription.edit",
				Name: "编辑 / 启停告警订阅",
				Ops: []string{
					"/monitor.v1.MonitorSubscriptionService/UpdateAlertSubscription",
					"/monitor.v1.MonitorSubscriptionService/PreviewAlertSubscription",
					"/monitor.v1.MonitorRuleService/ListMonitorTargetOptions",
				},
			},
			{
				Code: "monitor.subscription.delete",
				Name: "删除告警订阅",
				Ops: []string{
					"/monitor.v1.MonitorSubscriptionService/DeleteAlertSubscription",
				},
			},
		},
	},
	{
		Code: "monitor.escalation",
		Name: "升级策略",
		DefaultOps: []string{
			"/monitor.v1.MonitorEscalationService/ListEscalations",
			"/monitor.v1.MonitorEscalationService/GetEscalation",
			"/monitor.v1.MonitorRuleGroupService/ListRuleGroups",
		},
		Elements: []ElementSpec{
			{
				Code: "monitor.escalation.create",
				Name: "新建升级策略",
				Ops: []string{
					"/monitor.v1.MonitorEscalationService/CreateEscalation",
					"/monitor.v1.MonitorEscalationService/EstimateEscalation",
					"/monitor.v1.MonitorRuleService/ListMonitorTargetOptions",
					"/monitor.v1.MonitorEscalationService/ListOncallGroupOptions",
				},
			},
			{
				Code: "monitor.escalation.edit",
				Name: "编辑升级策略",
				Ops: []string{
					"/monitor.v1.MonitorEscalationService/UpdateEscalation",
					"/monitor.v1.MonitorEscalationService/EstimateEscalation",
					"/monitor.v1.MonitorRuleService/ListMonitorTargetOptions",
					"/monitor.v1.MonitorEscalationService/ListOncallGroupOptions",
				},
			},
			{
				Code: "monitor.escalation.delete",
				Name: "删除升级策略",
				Ops: []string{
					"/monitor.v1.MonitorEscalationService/DeleteEscalation",
				},
			},
		},
	},
	{
		Code: "monitor.record",
		Name: "记录规则",
		DefaultOps: []string{
			"/monitor.v1.MonitorRecordRuleService/ListRecordRules",
			"/monitor.v1.MonitorRecordRuleService/GetRecordRule",
			"/monitor.v1.MonitorRuleGroupService/ListRuleGroups",
			"/monitor.v1.MonitorDatasourceService/ListDatasourceOptions",
		},
		Elements: []ElementSpec{
			{
				Code: "monitor.record.create",
				Name: "新建记录规则",
				Ops: []string{
					"/monitor.v1.MonitorRecordRuleService/CreateRecordRule",
					"/monitor.v1.MonitorRecordRuleService/ValidateRecordRule",
					"/monitor.v1.MonitorDatasourceService/QueryDatasource",
					"/monitor.v1.MonitorDatasourceService/QueryDatasourceRange",
					"/monitor.v1.MonitorDatasourceService/ListMetricNames",
					"/monitor.v1.MonitorDatasourceService/ListLabelNames",
					"/monitor.v1.MonitorDatasourceService/ListLabelValues",
				},
			},
			{
				Code: "monitor.record.edit",
				Name: "编辑 / 启停记录规则",
				Ops: []string{
					"/monitor.v1.MonitorRecordRuleService/UpdateRecordRule",
					"/monitor.v1.MonitorRecordRuleService/ToggleRecordRule",
					"/monitor.v1.MonitorRecordRuleService/ValidateRecordRule",
					"/monitor.v1.MonitorDatasourceService/QueryDatasource",
					"/monitor.v1.MonitorDatasourceService/QueryDatasourceRange",
					"/monitor.v1.MonitorDatasourceService/ListMetricNames",
					"/monitor.v1.MonitorDatasourceService/ListLabelNames",
					"/monitor.v1.MonitorDatasourceService/ListLabelValues",
				},
			},
			{
				Code: "monitor.record.delete",
				Name: "删除记录规则",
				Ops: []string{
					"/monitor.v1.MonitorRecordRuleService/DeleteRecordRule",
				},
			},
		},
	},
	{
		Code: "monitor.datasource",
		Name: "数据源管理",
		DefaultOps: []string{
			"/monitor.v1.MonitorDatasourceService/ListDatasources",
			"/monitor.v1.MonitorDatasourceService/GetDatasource",
		},
		Elements: []ElementSpec{
			{
				Code: "monitor.datasource.create",
				Name: "新建数据源",
				Ops: []string{
					"/monitor.v1.MonitorDatasourceService/CreateDatasource",
					"/monitor.v1.MonitorDatasourceService/TestDatasourceConfig",
				},
			},
			{
				Code: "monitor.datasource.edit",
				Name: "编辑数据源",
				Ops: []string{
					"/monitor.v1.MonitorDatasourceService/UpdateDatasource",
					"/monitor.v1.MonitorDatasourceService/TestDatasourceConfig",
				},
			},
			{
				Code: "monitor.datasource.delete",
				Name: "删除数据源",
				Ops: []string{
					"/monitor.v1.MonitorDatasourceService/DeleteDatasource",
				},
			},
			{
				Code: "monitor.datasource.test",
				Name: "测试数据源连接",
				Ops: []string{
					"/monitor.v1.MonitorDatasourceService/TestDatasource",
				},
			},
		},
	},
	{
		Code: "monitor.explore",
		Name: "即时查询",
		DefaultOps: []string{
			"/monitor.v1.MonitorDatasourceService/ListDatasourceOptions",
			"/monitor.v1.MonitorDatasourceService/QueryDatasource",
			"/monitor.v1.MonitorDatasourceService/QueryDatasourceRange",
			"/monitor.v1.MonitorDatasourceService/ListMetricNames",
			"/monitor.v1.MonitorDatasourceService/ListLabelNames",
			"/monitor.v1.MonitorDatasourceService/ListLabelValues",
		},
	},
	{
		Code: "monitor.stats",
		Name: "告警统计",
		DefaultOps: []string{
			"/monitor.v1.MonitorStatsService/GetAlertOverview",
			"/monitor.v1.MonitorStatsService/GetAlertTrend",
			"/monitor.v1.MonitorStatsService/GetAlertTop",
			"/monitor.v1.MonitorStatsService/GetAlertEfficiency",
			"/monitor.v1.MonitorStatsService/GetAlertNoise",
			"/monitor.v1.MonitorRuleGroupService/ListRuleGroups",
		},
	},
	{
		Code: "monitor.engine",
		Name: "引擎状态",
		DefaultOps: []string{
			"/monitor.v1.MonitorEngineService/GetEngineStatus",
		},
	},
}
