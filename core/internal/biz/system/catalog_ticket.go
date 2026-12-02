package biz

// 权限目录的一部分：见 catalog.go 的 permissionCatalog（各模块的文件按同一顺序拼接）。

// catalogTicket 工单系统的菜单与元素。
var catalogTicket = []MenuSpec{
	{
		Code: "ticket.mine",
		Name: "我的工单",
		// 个人视图：提单、我提交的、待我处理的；处理动作走流程引擎的任务接口，随页面默认授权。
		DefaultOps: []string{
			"/ticket.v1.TicketService/ListMyTickets",
			"/ticket.v1.TicketService/GetTicket",
			"/ticket.v1.TicketService/ListTicketComments",
			"/ticket.v1.TicketService/AddTicketComment",
			"/ticket.v1.TicketService/UpdateTicketForm",
			// 表单里平台数据字段（资源 / 角色 / 集群 / 值班表）的候选项：提单与处理人改表单都要用。
			"/ticket.v1.TicketService/ListFieldOptions",
			"/ticket.v1.TicketService/RateTicket",
			"/workflow.v1.WorkflowTaskService/ListTodoTasks",
			"/workflow.v1.WorkflowTaskService/ListDoneTasks",
			// 抄送给我的工单（工单列表的「抄送我的」页签）。
			"/workflow.v1.WorkflowTaskService/ListCcTasks",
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
			// 个人代理设置（工单列表里的入口；请假期间把新到的待办交给代理人）。
			"/workflow.v1.WorkflowConfigService/ListMyDelegations",
			"/workflow.v1.WorkflowConfigService/CreateDelegation",
			"/workflow.v1.WorkflowConfigService/DeleteDelegation",
			// 处理人修改表单里的部门字段时要加载部门树（不只是提单时）。
			"/system.v1.DeptService/ListDepts",
		},
		Elements: []ElementSpec{
			{
				Code: "ticket.mine.create",
				Name: "提交工单",
				// 提单页需要：服务目录、模板表单，以及表单里选部门 / 选人的候选数据。
				Ops: []string{
					"/ticket.v1.TicketService/CreateTicket",
					"/ticket.v1.TicketCatalogService/ListCatalog",
					"/ticket.v1.TicketCatalogService/GetTemplate",
					"/system.v1.DeptService/ListDepts",
				},
			},
		},
	},
	{
		Code: "ticket.catalog",
		Name: "服务目录",
		// 管理页看完整目录（含已停用的模板）。
		DefaultOps: []string{
			"/ticket.v1.TicketCatalogService/ListManagedCatalog",
		},
		Elements: []ElementSpec{
			{
				Code: "ticket.catalog.category",
				Name: "维护工单分类",
				Ops: []string{
					"/ticket.v1.TicketCatalogService/CreateCategory",
					"/ticket.v1.TicketCatalogService/UpdateCategory",
					"/ticket.v1.TicketCatalogService/DeleteCategory",
				},
			},
			{
				Code: "ticket.catalog.template",
				Name: "维护工单模板",
				// 模板表单里要选择所绑定的流程，以及 SLA 超时的升级通知对象（选人）。
				Ops: []string{
					"/ticket.v1.TicketCatalogService/GetTemplate",
					"/ticket.v1.TicketCatalogService/CreateTemplate",
					"/ticket.v1.TicketCatalogService/UpdateTemplate",
					"/ticket.v1.TicketCatalogService/DeleteTemplate",
					// 平台数据字段的数据来源与可限定的资源类型（只有编码与名称）。
					"/ticket.v1.TicketCatalogService/ListFieldSources",
					"/workflow.v1.WorkflowDefinitionService/ListDefinitions",
					// 改字段码 / 删字段前提醒「所绑定的流程里哪些节点引用了它」：需要读流程图。
					"/workflow.v1.WorkflowDefinitionService/GetDefinition",
					"/workflow.v1.WorkflowTaskService/ListUserCandidates",
				},
			},
		},
	},
	{
		Code: "ticket.all",
		Name: "全部工单",
		// 管理视图：持有 ListTickets 即可查看任意工单（详情、评论、附件）。
		DefaultOps: []string{
			"/ticket.v1.TicketService/ListTickets",
			"/ticket.v1.TicketService/GetTicket",
			"/ticket.v1.TicketService/ListTicketComments",
			"/ticket.v1.TicketService/AddTicketComment",
			"/ticket.v1.TicketCatalogService/ListManagedCatalog",
			"/workflow.v1.WorkflowInstanceService/GetInstance",
		},
	},
	{
		Code: "ticket.stats",
		Name: "工单统计",
		DefaultOps: []string{
			"/ticket.v1.TicketService/GetTicketStats",
		},
	},
}
