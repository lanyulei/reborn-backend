package biz

// 权限目录的一部分：见 catalog.go 的 permissionCatalog（各模块的文件按同一顺序拼接）。

// catalogCost 成本管理的菜单与元素。菜单码与前端路由对齐（cost.*）。
//
// 数据范围不是按菜单给的：能打开报表的人只看得到本人所在或负责的部门（含下级）名下的成本，
// 持有「查看全部成本」（cost.overview.view_all）的才看全部、未分摊的部分与账单账号维度。
var catalogCost = []MenuSpec{
	{
		Code: "cost.overview",
		Name: "成本概览",
		// 概览、走势、构成与筛选项；CMDB 资源详情里的成本卡片也用这里的接口。
		DefaultOps: []string{
			"/cost.v1.CostReportService/GetCostOverview",
			"/cost.v1.CostReportService/QueryCostTrend",
			"/cost.v1.CostReportService/QueryCostBreakdown",
			"/cost.v1.CostReportService/QueryCostCompare",
			"/cost.v1.CostReportService/ListCostFilterOptions",
			"/cost.v1.CostReportService/GetCostOfCI",
		},
		Elements: []ElementSpec{
			{
				Code: "cost.overview.view_all",
				Name: "查看全部成本",
				// 权限标记接口：持有它的不受部门范围限制（后端在每次查询时判定）。
				Ops: []string{"/cost.v1.CostReportService/CheckCostViewAll"},
			},
		},
	},
	{
		Code: "cost.resource",
		Name: "资源成本",
		DefaultOps: []string{
			"/cost.v1.CostReportService/ListCostResources",
			"/cost.v1.CostReportService/ListCostFilterOptions",
			"/cost.v1.CostReportService/GetCostOfCI",
		},
		Elements: []ElementSpec{
			{
				Code: "cost.resource.export",
				Name: "导出资源成本",
				// 数据范围与列表一致；每次导出记一条变更记录。
				Ops: []string{"/cost.v1.CostReportService/ExportCostResources"},
			},
		},
	},
	{
		Code: "cost.advisor",
		Name: "到期与闲置",
		// 数据范围与成本报表一致：没有「查看全部成本」的人只看到归属在本人部门名下的资源。设置只读可见（列表按它的口径展示）。
		DefaultOps: []string{
			"/cost.v1.CostAdvisorService/ListCostFindings",
			"/cost.v1.CostAdvisorService/GetCostFindingSummary",
			"/cost.v1.CostAdvisorService/GetCostAdvisorSetting",
		},
		Elements: []ElementSpec{
			{
				Code: "cost.advisor.manage",
				Name: "忽略与取消忽略",
				Ops: []string{
					"/cost.v1.CostAdvisorService/IgnoreCostFinding",
					"/cost.v1.CostAdvisorService/RestoreCostFinding",
				},
			},
			{
				Code: "cost.advisor.setting",
				Name: "修改设置",
				// 选提醒对象要用户候选。
				Ops: []string{
					"/cost.v1.CostAdvisorService/UpdateCostAdvisorSetting",
					"/system.v1.DeptService/ListUserCandidates",
				},
			},
		},
	},
	{
		Code: "cost.anomaly",
		Name: "成本异常",
		// 数据范围与成本报表一致：没有「查看全部成本」的人只看到部门维度里本人部门的异常。设置只读可见。
		DefaultOps: []string{
			"/cost.v1.CostAnomalyService/ListCostAnomalies",
			"/cost.v1.CostAnomalyService/GetCostAnomalySetting",
		},
		Elements: []ElementSpec{
			{
				Code: "cost.anomaly.manage",
				Name: "处理异常",
				Ops: []string{
					"/cost.v1.CostAnomalyService/HandleCostAnomaly",
					"/cost.v1.CostAnomalyService/ReopenCostAnomaly",
				},
			},
			{
				Code: "cost.anomaly.setting",
				Name: "修改设置",
				// 选提醒对象要用户候选。
				Ops: []string{
					"/cost.v1.CostAnomalyService/UpdateCostAnomalySetting",
					"/system.v1.DeptService/ListUserCandidates",
				},
			},
		},
	},
	{
		Code: "cost.budget",
		Name: "成本预算",
		// 预算是全局的管理视图：列表里的进度不按查看者的部门范围裁剪。
		DefaultOps: []string{
			"/cost.v1.CostBudgetService/ListCostBudgets",
		},
		Elements: []ElementSpec{
			{
				Code: "cost.budget.manage",
				Name: "维护预算",
				// 选范围要账号与部门的选项，选通知对象要用户候选。
				Ops: []string{
					"/cost.v1.CostBudgetService/CreateCostBudget",
					"/cost.v1.CostBudgetService/UpdateCostBudget",
					"/cost.v1.CostBudgetService/DeleteCostBudget",
					"/cost.v1.CostAccountService/ListCostAccounts",
					"/system.v1.DeptService/ListDepts",
					"/system.v1.DeptService/ListUserCandidates",
				},
			},
		},
	},
	{
		Code: "cost.allocation",
		Name: "分摊规则",
		// 账期（月份的锁定状态）与规则同页展示。
		DefaultOps: []string{
			"/cost.v1.CostAllocationService/ListCostAllocRules",
			"/cost.v1.CostAllocationService/ListCostPeriods",
			// 未分摊分析卡片（只有持「查看全部成本」的人看得到数据）。
			"/cost.v1.CostReportService/QueryCostUnallocated",
		},
		Elements: []ElementSpec{
			{
				Code: "cost.allocation.lock",
				Name: "锁定账期",
				Ops:  []string{"/cost.v1.CostAllocationService/LockCostPeriod"},
			},
			{
				// 解锁会让已定格的结算数字重新变动，单独授权。
				Code: "cost.allocation.unlock",
				Name: "解锁账期",
				Ops:  []string{"/cost.v1.CostAllocationService/UnlockCostPeriod"},
			},
			{
				Code: "cost.allocation.manage",
				Name: "维护分摊规则",
				// 条件里选账号要账号列表，目标部门要部门树；预览只读，但只有维护规则的人用得上。
				Ops: []string{
					"/cost.v1.CostAllocationService/CreateCostAllocRule",
					"/cost.v1.CostAllocationService/UpdateCostAllocRule",
					"/cost.v1.CostAllocationService/DeleteCostAllocRule",
					"/cost.v1.CostAllocationService/PreviewCostAllocRule",
					"/cost.v1.CostAccountService/ListCostAccounts",
					"/system.v1.DeptService/ListDepts",
				},
			},
		},
	},
	{
		Code: "cost.digest",
		Name: "成本报告",
		// 定期报告是全局的管理视图：内容按计划的范围算，不按查看者的部门范围裁剪，只该给能看全部成本的人。
		DefaultOps: []string{
			"/cost.v1.CostDigestService/ListCostReportPlans",
		},
		Elements: []ElementSpec{
			{
				Code: "cost.digest.manage",
				Name: "维护报告计划",
				// 选范围要部门树，选收件人要用户候选。
				Ops: []string{
					"/cost.v1.CostDigestService/CreateCostReportPlan",
					"/cost.v1.CostDigestService/UpdateCostReportPlan",
					"/cost.v1.CostDigestService/DeleteCostReportPlan",
					"/cost.v1.CostDigestService/SendCostReportPlan",
					"/system.v1.DeptService/ListDepts",
					"/system.v1.DeptService/ListUserCandidates",
				},
			},
		},
	},
	{
		Code: "cost.account",
		Name: "账单账号",
		DefaultOps: []string{
			"/cost.v1.CostAccountService/ListCostAccounts",
			"/cost.v1.CostAccountService/GetCostAccount",
			"/cost.v1.CostAccountService/ListCostSyncTasks",
			"/cost.v1.CostAccountService/ListCostMonthChecks",
		},
		Elements: []ElementSpec{
			{
				Code: "cost.account.create",
				Name: "新建账号",
				Ops:  []string{"/cost.v1.CostAccountService/CreateCostAccount"},
			},
			{
				Code: "cost.account.update",
				Name: "编辑账号",
				Ops:  []string{"/cost.v1.CostAccountService/UpdateCostAccount"},
			},
			{
				Code: "cost.account.delete",
				Name: "删除账号",
				Ops:  []string{"/cost.v1.CostAccountService/DeleteCostAccount"},
			},
			{
				Code: "cost.account.test",
				Name: "测试凭据",
				Ops:  []string{"/cost.v1.CostAccountService/TestCostAccount"},
			},
			{
				Code: "cost.account.sync",
				Name: "重拉账单",
				Ops:  []string{"/cost.v1.CostAccountService/SyncCostAccount"},
			},
			{
				Code: "cost.account.import",
				Name: "导入账单文件",
				Ops:  []string{"/cost.v1.CostAccountService/ImportCostBill"},
			},
		},
	},
}
