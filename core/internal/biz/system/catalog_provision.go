package biz

// 权限目录的一部分：见 catalog.go 的 permissionCatalog（各模块的文件按同一顺序拼接）。

// provisionSvc 资源编排各服务的 proto full method 前缀。
const (
	provisionStackSvc    = "/provision.v1.ProvisionStackService/"
	provisionRunSvc      = "/provision.v1.ProvisionRunService/"
	provisionPlanSvc     = "/provision.v1.ProvisionPlanService/"
	provisionPermitSvc   = "/provision.v1.ProvisionPermitService/"
	provisionTemplateSvc = "/provision.v1.ProvisionTemplateService/"
	provisionAccountSvc  = "/provision.v1.ProvisionAccountService/"
	provisionControlSvc  = "/provision.v1.ProvisionControlService/"
	provisionPendingSvc  = "/provision.v1.ProvisionPendingStateService/"
	provisionRunnerSvc   = "/provision.v1.ProvisionRunnerService/"
	provisionDriftSvc    = "/provision.v1.ProvisionDriftService/"
)

// catalogProvision 资源编排的菜单与元素。菜单码与前端路由对齐（provision.*）。
//
// 销毁相关的动作各自成一个元素：发起销毁、申请销毁许可、审批销毁许可互相独立，
// 便于把「能提变更」与「能放行销毁」分给不同的人（审批人不得是申请人，由后端判定）。
var catalogProvision = []MenuSpec{
	{
		Code: "provision.stack",
		Name: "资源栈",
		// 列表与详情（资源、版本、输出、状态历史、最近的执行与计划）；申请表单要读模板、云账号与可归属的交付项目。
		// 提交运行 / 生成计划之后页面直接进运行与计划的详情（含日志与进度），所以这几个读接口也随本页授予，
		// 不要求同时有「变更记录」页。
		DefaultOps: []string{
			provisionStackSvc + "ListProvisionStacks",
			provisionStackSvc + "ListProvisionProjects",
			provisionStackSvc + "GetProvisionStack",
			provisionStackSvc + "ListProvisionRevisions",
			provisionStackSvc + "ListProvisionStackResources",
			provisionStackSvc + "ListProvisionStateVersions",
			provisionStackSvc + "ListProvisionStateRestores",
			// 带外变更页签：漂移项、处理申请、已豁免的属性。
			provisionDriftSvc + "ListProvisionDrifts",
			provisionDriftSvc + "ListProvisionDriftResolutions",
			provisionDriftSvc + "ListProvisionWaivers",
			provisionRunSvc + "ListProvisionRuns",
			provisionRunSvc + "GetProvisionRun",
			provisionRunSvc + "ListProvisionRunLogs",
			provisionRunSvc + "ListProvisionRunEvents",
			provisionPlanSvc + "ListProvisionPlans",
			provisionPlanSvc + "GetProvisionPlan",
			provisionTemplateSvc + "ListProvisionTemplates",
			provisionTemplateSvc + "ListProvisionTemplateVersions",
			provisionTemplateSvc + "GetProvisionTemplateVersion",
			// 服务目录与表单里的实时候选项（申请页）；状态操作清单、栈迁移（栈详情的页签）。
			provisionTemplateSvc + "ListProvisionTemplateCatalog",
			provisionTemplateSvc + "ListProvisionVariableOptions",
			provisionStackSvc + "ListProvisionStateOps",
			provisionStackSvc + "ListProvisionTransfers",
			provisionStackSvc + "GetProvisionTransfer",
			provisionAccountSvc + "ListProvisionAccounts",
			provisionControlSvc + "GetProvisionControl",
		},
		Elements: []ElementSpec{
			{
				Code: "provision.stack.create",
				Name: "申请资源",
				Ops:  []string{provisionStackSvc + "CreateProvisionStack"},
			},
			{
				Code: "provision.stack.update",
				Name: "编辑资源栈",
				Ops:  []string{provisionStackSvc + "UpdateProvisionStack"},
			},
			{
				Code: "provision.stack.delete",
				Name: "删除资源栈",
				Ops:  []string{provisionStackSvc + "DeleteProvisionStack"},
			},
			{
				Code: "provision.stack.plan",
				Name: "提交变更",
				// 保存新版本、设置引用的栈、生成变更计划。
				Ops: []string{
					provisionStackSvc + "SaveProvisionRevision",
					provisionStackSvc + "SetProvisionReferences",
					provisionRunSvc + "SubmitProvisionPlan",
				},
			},
			{
				Code: "provision.stack.destroy",
				Name: "发起销毁",
				Ops:  []string{provisionRunSvc + "SubmitProvisionDestroyPlan"},
			},
			{
				Code: "provision.stack.check",
				Name: "核对与同步",
				Ops: []string{
					provisionRunSvc + "SubmitProvisionCheck",
					provisionRunSvc + "SubmitProvisionSync",
				},
			},
			{
				Code: "provision.stack.outputs",
				Name: "查看输出值",
				Ops:  []string{provisionStackSvc + "GetProvisionStackOutputs"},
			},
			// 恢复到旧的状态版本：申请与审批互相独立（审批人不得是申请人，由后端判定）。
			{
				Code: "provision.stack.restore_state",
				Name: "申请恢复状态版本",
				Ops:  []string{provisionStackSvc + "RequestProvisionStateRestore"},
			},
			{
				Code: "provision.stack.review_state_restore",
				Name: "审批状态版本恢复",
				Ops: []string{
					provisionStackSvc + "ApproveProvisionStateRestore",
					provisionStackSvc + "RejectProvisionStateRestore",
				},
			},
			// 带外变更的处理：申请与审批互相独立（审批人不得是申请人，由后端判定）。
			{
				Code: "provision.stack.resolve_drift",
				Name: "申请处理带外变更",
				// 采纳 / 回滚 / 豁免 / 关闭，以及撤回本人的申请。
				Ops: []string{
					provisionDriftSvc + "RequestProvisionDriftResolution",
					provisionDriftSvc + "CancelProvisionDriftResolution",
				},
			},
			{
				Code: "provision.stack.review_drift",
				Name: "审批带外变更的处理",
				Ops: []string{
					provisionDriftSvc + "ApproveProvisionDriftResolution",
					provisionDriftSvc + "RejectProvisionDriftResolution",
				},
			},
			{
				Code: "provision.stack.remove_waiver",
				Name: "取消属性豁免",
				Ops:  []string{provisionDriftSvc + "RemoveProvisionWaiver"},
			},
			// 存量资源导入与移出（只动状态，不改云上资源）：经变更计划审批后执行。
			{
				Code: "provision.stack.import",
				Name: "导入存量资源",
				// 登记导入、从疑似孤儿资源导入、删除还没进计划的状态操作。
				Ops: []string{
					provisionStackSvc + "ImportProvisionResource",
					provisionStackSvc + "ImportProvisionOrphan",
					provisionStackSvc + "DeleteProvisionStateOp",
				},
			},
			{
				Code: "provision.stack.forget",
				Name: "移出资源（不销毁）",
				// 删除还没进计划的状态操作：登记移出的人要能撤掉自己登记的那条（与「导入存量资源」共用同一个接口）。
				Ops: []string{
					provisionStackSvc + "ForgetProvisionResource",
					provisionStackSvc + "DeleteProvisionStateOp",
				},
			},
			// 状态文件含敏感值：导出、迁入各自单独授权。
			{
				Code: "provision.stack.export_state",
				Name: "导出资源栈",
				Ops:  []string{provisionStackSvc + "ExportProvisionStackState"},
			},
			{
				Code: "provision.stack.import_state",
				Name: "迁入状态文件",
				Ops: []string{
					provisionStackSvc + "InspectProvisionStackState",
					provisionStackSvc + "ImportProvisionStackState",
				},
			},
			// 不可逆的收尾操作：迁出平台（资源留在云上、平台不再管理）、拆分 / 合并栈。
			{
				Code: "provision.stack.detach",
				Name: "迁出平台",
				Ops:  []string{provisionRunSvc + "SubmitProvisionDetach"},
			},
			{
				Code: "provision.stack.transfer",
				Name: "拆分 / 合并资源栈",
				Ops:  []string{provisionStackSvc + "CreateProvisionTransfer", provisionStackSvc + "AbortProvisionTransfer"},
			},
		},
	},
	{
		Code: "provision.plan",
		Name: "变更记录",
		// 变更计划、执行记录（含日志与事件）、未采纳的状态。
		DefaultOps: []string{
			provisionPlanSvc + "ListProvisionPlans",
			provisionPlanSvc + "GetProvisionPlan",
			provisionRunSvc + "ListProvisionRuns",
			provisionRunSvc + "GetProvisionRun",
			provisionRunSvc + "ListProvisionRunLogs",
			provisionRunSvc + "ListProvisionRunEvents",
			provisionPendingSvc + "ListProvisionPendingStates",
			provisionPendingSvc + "GetProvisionPendingState",
			provisionStackSvc + "ListProvisionStacks",
		},
		Elements: []ElementSpec{
			{
				Code: "provision.plan.approve",
				Name: "审批变更",
				Ops: []string{
					provisionPlanSvc + "ApproveProvisionPlan",
					provisionPlanSvc + "RejectProvisionPlan",
				},
			},
			{
				Code: "provision.plan.approve_elevated",
				Name: "高级审批变更",
				Ops:  []string{provisionPlanSvc + "ApproveProvisionPlanElevated"},
			},
			{
				Code: "provision.plan.withdraw",
				Name: "撤回本人的变更",
				Ops:  []string{provisionPlanSvc + "WithdrawProvisionPlan"},
			},
			{
				Code: "provision.plan.withdraw_any",
				Name: "撤回任意变更",
				Ops:  []string{provisionPlanSvc + "WithdrawAnyProvisionPlan"},
			},
			{
				Code: "provision.plan.cancel_run",
				Name: "取消排队中的执行",
				Ops:  []string{provisionRunSvc + "CancelProvisionRun"},
			},
			{
				Code: "provision.plan.stop_run",
				Name: "中止执行中的任务",
				Ops:  []string{provisionRunSvc + "StopProvisionRun"},
			},
			{
				Code: "provision.plan.pending_state",
				Name: "处理未采纳的状态",
				Ops: []string{
					provisionPendingSvc + "ApproveProvisionPendingState",
					provisionPendingSvc + "DiscardProvisionPendingState",
				},
			},
		},
	},
	{
		Code: "provision.permit",
		Name: "销毁许可",
		DefaultOps: []string{
			provisionPermitSvc + "ListProvisionPermits",
			provisionPermitSvc + "GetProvisionPermit",
			provisionStackSvc + "ListProvisionStacks",
			provisionStackSvc + "ListProvisionStackResources",
		},
		Elements: []ElementSpec{
			{
				Code: "provision.permit.create",
				Name: "申请销毁许可",
				Ops:  []string{provisionPermitSvc + "CreateProvisionPermit"},
			},
			{
				Code: "provision.permit.approve",
				Name: "审批销毁许可",
				Ops: []string{
					provisionPermitSvc + "ApproveProvisionPermit",
					provisionPermitSvc + "RejectProvisionPermit",
				},
			},
			{
				Code: "provision.permit.approve_elevated",
				Name: "高级审批销毁许可",
				Ops:  []string{provisionPermitSvc + "ApproveProvisionPermitElevated"},
			},
			{
				Code: "provision.permit.revoke",
				Name: "作废销毁许可",
				Ops:  []string{provisionPermitSvc + "RevokeProvisionPermit"},
			},
		},
	},
	{
		Code: "provision.template",
		Name: "资源模板",
		DefaultOps: []string{
			provisionTemplateSvc + "ListProvisionTemplates",
			provisionTemplateSvc + "GetProvisionTemplate",
			provisionTemplateSvc + "ListProvisionTemplateVersions",
			provisionTemplateSvc + "GetProvisionTemplateVersion",
			provisionTemplateSvc + "ListProvisionTemplateCatalog",
			provisionTemplateSvc + "ListProvisionVariableOptions",
		},
		Elements: []ElementSpec{
			{
				Code: "provision.template.create",
				Name: "新建资源模板",
				Ops:  []string{provisionTemplateSvc + "CreateProvisionTemplate"},
			},
			{
				Code: "provision.template.update",
				Name: "编辑 / 启停资源模板",
				Ops:  []string{provisionTemplateSvc + "UpdateProvisionTemplate"},
			},
			{
				Code: "provision.template.delete",
				Name: "删除资源模板",
				Ops:  []string{provisionTemplateSvc + "DeleteProvisionTemplate"},
			},
			{
				Code: "provision.template.version",
				Name: "发布模板版本",
				Ops:  []string{provisionTemplateSvc + "CreateProvisionTemplateVersion"},
			},
			{
				Code: "provision.template.validate",
				Name: "重新校验模板版本",
				Ops:  []string{provisionTemplateSvc + "ValidateProvisionTemplateVersion"},
			},
			{
				Code: "provision.template.pricing",
				Name: "修改估价规则",
				Ops:  []string{provisionTemplateSvc + "SaveProvisionTemplatePricing"},
			},
		},
	},
	{
		Code: "provision.account",
		Name: "云账号",
		// 云账号与全局开关（暂停派发、宣布恢复）在同一页。
		DefaultOps: []string{
			provisionAccountSvc + "ListProvisionAccounts",
			provisionAccountSvc + "GetProvisionAccount",
			provisionDriftSvc + "ListProvisionAuditCursors",
			provisionControlSvc + "GetProvisionControl",
		},
		Elements: []ElementSpec{
			{
				Code: "provision.account.create",
				Name: "新建云账号",
				Ops:  []string{provisionAccountSvc + "CreateProvisionAccount"},
			},
			{
				Code: "provision.account.update",
				Name: "编辑 / 启停云账号",
				Ops:  []string{provisionAccountSvc + "UpdateProvisionAccount"},
			},
			{
				Code: "provision.account.verify",
				Name: "测试连接",
				Ops:  []string{provisionAccountSvc + "VerifyProvisionAccount"},
			},
			{
				Code: "provision.account.delete",
				Name: "删除云账号",
				Ops:  []string{provisionAccountSvc + "DeleteProvisionAccount"},
			},
			{
				Code: "provision.account.pause",
				Name: "暂停 / 恢复派发",
				Ops: []string{
					provisionControlSvc + "PauseProvision",
					provisionControlSvc + "ResumeProvision",
				},
			},
			{
				Code: "provision.account.recover",
				Name: "宣布数据恢复",
				// 声明恢复，以及恢复后给全部待核对的栈发起只读核对。
				Ops: []string{
					provisionControlSvc + "DeclareProvisionRecovery",
					provisionControlSvc + "SubmitProvisionRecoveryChecks",
				},
			},
		},
	},
	{
		Code: "provision.runner",
		Name: "执行节点",
		DefaultOps: []string{
			provisionRunnerSvc + "ListProvisionRunners",
			provisionRunnerSvc + "GetProvisionRunner",
		},
		Elements: []ElementSpec{
			{
				Code: "provision.runner.create",
				Name: "登记执行节点",
				Ops:  []string{provisionRunnerSvc + "CreateProvisionRunner"},
			},
			{
				Code: "provision.runner.update",
				Name: "编辑 / 启停执行节点",
				Ops:  []string{provisionRunnerSvc + "UpdateProvisionRunner"},
			},
			{
				Code: "provision.runner.delete",
				Name: "删除执行节点",
				Ops:  []string{provisionRunnerSvc + "DeleteProvisionRunner"},
			},
			{
				Code: "provision.runner.token",
				Name: "重置执行节点令牌",
				Ops:  []string{provisionRunnerSvc + "ResetProvisionRunnerToken"},
			},
		},
	},
}
