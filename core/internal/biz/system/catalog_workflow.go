package biz

// 权限目录的一部分：见 catalog.go 的 permissionCatalog（各模块的文件按同一顺序拼接）。

// catalogWorkflow 流程中心的菜单与元素。
var catalogWorkflow = []MenuSpec{
	{
		Code: "workflow.task",
		Name: "我的流程",
		// 个人工作台：待办 / 已办 / 抄送 / 我发起的；看得到待办即可处理，处理动作随页面默认授权。
		DefaultOps: []string{
			"/workflow.v1.WorkflowTaskService/ListTodoTasks",
			"/workflow.v1.WorkflowTaskService/ListDoneTasks",
			"/workflow.v1.WorkflowTaskService/ListCcTasks",
			"/workflow.v1.WorkflowInstanceService/ListMyInstances",
			"/workflow.v1.WorkflowInstanceService/GetInstance",
			"/workflow.v1.WorkflowInstanceService/CancelInstance",
			"/workflow.v1.WorkflowTaskService/ApproveTask",
			"/workflow.v1.WorkflowTaskService/RejectTask",
			"/workflow.v1.WorkflowTaskService/ReturnTask",
			"/workflow.v1.WorkflowTaskService/ListReturnTargets",
			"/workflow.v1.WorkflowTaskService/TransferTask",
			"/workflow.v1.WorkflowTaskService/AddSignTask",
			"/workflow.v1.WorkflowTaskService/DelegateTask",
			"/workflow.v1.WorkflowTaskService/ListUserCandidates",
			// 个人代理设置（请假期间把新到的待办交给代理人）。
			"/workflow.v1.WorkflowConfigService/ListMyDelegations",
			"/workflow.v1.WorkflowConfigService/CreateDelegation",
			"/workflow.v1.WorkflowConfigService/DeleteDelegation",
		},
		Elements: []ElementSpec{
			{
				Code: "workflow.task.start",
				Name: "发起流程",
				Ops: []string{
					"/workflow.v1.WorkflowInstanceService/StartInstance",
					"/workflow.v1.WorkflowDefinitionService/ListDefinitions",
				},
			},
		},
	},
	{
		Code: "workflow.definition",
		Name: "流程设计",
		DefaultOps: []string{
			"/workflow.v1.WorkflowDefinitionService/ListDefinitions",
		},
		Elements: []ElementSpec{
			{
				Code: "workflow.definition.create",
				Name: "新建流程",
				Ops:  []string{"/workflow.v1.WorkflowDefinitionService/CreateDefinition"},
			},
			{
				Code: "workflow.definition.edit",
				Name: "编辑流程",
				// 设计器需要：读写草稿、模拟运行、查看历史版本，以及选人 / 选角色 / 选部门 /
				// 选 Webhook 端点的候选数据。
				Ops: []string{
					"/workflow.v1.WorkflowDefinitionService/GetDefinition",
					"/workflow.v1.WorkflowDefinitionService/UpdateDefinition",
					"/workflow.v1.WorkflowDefinitionService/SaveDefinitionDraft",
					"/workflow.v1.WorkflowDefinitionService/SimulateDefinition",
					"/workflow.v1.WorkflowDefinitionService/ListDefinitionVersions",
					"/workflow.v1.WorkflowDefinitionService/GetDefinitionVersion",
					"/workflow.v1.WorkflowConfigService/ListWebhooks",
					"/workflow.v1.WorkflowTaskService/ListUserCandidates",
					"/system.v1.RoleService/ListRoles",
					"/system.v1.DeptService/ListDepts",
					// 值班人规则：选值班组与其下的值班表。
					"/oncall.v1.OncallGroupService/ListGroups",
					"/oncall.v1.OncallScheduleService/ListSchedules",
				},
			},
			{
				Code: "workflow.definition.publish",
				Name: "发布流程",
				Ops:  []string{"/workflow.v1.WorkflowDefinitionService/PublishDefinition"},
			},
			{
				Code: "workflow.definition.delete",
				Name: "删除流程",
				Ops:  []string{"/workflow.v1.WorkflowDefinitionService/DeleteDefinition"},
			},
		},
	},
	{
		Code: "workflow.instance",
		Name: "流程监控",
		// 管理视图：可查看全部流程实例（持有 ListInstances 即可看任意实例详情）。
		DefaultOps: []string{
			"/workflow.v1.WorkflowInstanceService/ListInstances",
			"/workflow.v1.WorkflowInstanceService/GetInstance",
		},
		Elements: []ElementSpec{
			{
				Code: "workflow.instance.terminate",
				Name: "终止流程",
				Ops:  []string{"/workflow.v1.WorkflowInstanceService/TerminateInstance"},
			},
			{
				Code: "workflow.instance.reassign",
				Name: "改派任务",
				Ops: []string{
					"/workflow.v1.WorkflowTaskService/ReassignTask",
					"/workflow.v1.WorkflowTaskService/ListUserCandidates",
				},
			},
			{
				Code: "workflow.instance.wait",
				Name: "处理等待节点",
				// 自动任务进入死信后的重试 / 跳过、跳过定时节点、投递外部信号。
				Ops: []string{
					"/workflow.v1.WorkflowInstanceService/RetryInstanceJob",
					"/workflow.v1.WorkflowInstanceService/SkipInstanceJob",
					"/workflow.v1.WorkflowInstanceService/SignalInstance",
				},
			},
			{
				Code: "workflow.instance.handover",
				Name: "交接待办",
				// 离职 / 调岗：把某人名下全部待办换给另一个人。
				Ops: []string{
					"/workflow.v1.WorkflowInstanceService/HandoverTasks",
					"/workflow.v1.WorkflowTaskService/ListUserCandidates",
				},
			},
		},
	},
	{
		Code: "workflow.config",
		Name: "流程配置",
		// 工作日历与自动任务可调用的 Webhook 端点。
		DefaultOps: []string{
			"/workflow.v1.WorkflowConfigService/GetCalendar",
			"/workflow.v1.WorkflowConfigService/ListWebhooks",
			"/workflow.v1.WorkflowConfigService/ListClients",
		},
		Elements: []ElementSpec{
			{
				Code: "workflow.config.calendar",
				Name: "编辑工作日历",
				Ops:  []string{"/workflow.v1.WorkflowConfigService/UpdateCalendar"},
			},
			{
				Code: "workflow.config.webhook",
				Name: "维护 Webhook 端点",
				Ops: []string{
					"/workflow.v1.WorkflowConfigService/CreateWebhook",
					"/workflow.v1.WorkflowConfigService/UpdateWebhook",
					"/workflow.v1.WorkflowConfigService/DeleteWebhook",
				},
			},
			{
				Code: "workflow.config.client",
				Name: "维护接入凭据",
				// 外部系统的接入令牌：创建 / 重置时令牌明文只返回一次。表单里要选代表用户与允许的流程。
				Ops: []string{
					"/workflow.v1.WorkflowConfigService/CreateClient",
					"/workflow.v1.WorkflowConfigService/UpdateClient",
					"/workflow.v1.WorkflowConfigService/RotateClientToken",
					"/workflow.v1.WorkflowConfigService/DeleteClient",
					"/workflow.v1.WorkflowTaskService/ListUserCandidates",
					"/workflow.v1.WorkflowDefinitionService/ListDefinitions",
				},
			},
		},
	},
}
