package biz

// 权限目录的一部分：见 catalog.go 的 permissionCatalog（各模块的文件按同一顺序拼接）。

// catalogJob 作业中心的菜单与元素。
var catalogJob = []MenuSpec{
	{
		Code: "job.adhoc",
		Name: "快速执行",
		// 表单要选凭据、脚本库脚本、执行节点区域，并从 CMDB 选资源类型 / 地址字段 / 资源；提交前检查不落库。
		DefaultOps: []string{
			"/job.v1.JobExecutionService/CheckJobAdhoc",
			"/job.v1.JobTemplateService/PreviewJobTarget",
			"/job.v1.JobCredentialService/ListJobCredentialOptions",
			"/job.v1.JobRunnerService/ListJobRunnerZones",
			"/job.v1.JobScriptService/ListJobScripts",
			"/job.v1.JobScriptService/GetJobScript",
			"/cmdb.v1.CmdbModelService/ListModels",
			"/cmdb.v1.CmdbModelService/GetModel",
			"/cmdb.v1.CmdbCIService/ListCIs",
		},
		Elements: []ElementSpec{
			{
				Code: "job.adhoc.run",
				Name: "快速执行（命令 / 脚本 / 分发文件）",
				// 提交后跳到执行详情：能执行的人也要能看到自己这次执行的状态、主机结果与日志。
				Ops: []string{
					"/job.v1.JobExecutionService/SubmitJobAdhoc",
					"/job.v1.JobExecutionService/GetJobExecution",
					"/job.v1.JobExecutionService/ListJobExecutionHosts",
					"/job.v1.JobExecutionService/GetJobExecutionLog",
				},
			},
		},
	},
	{
		Code: "job.script",
		Name: "脚本库",
		DefaultOps: []string{
			"/job.v1.JobScriptService/ListJobScripts",
			"/job.v1.JobScriptService/GetJobScript",
		},
		Elements: []ElementSpec{
			{
				Code: "job.script.create",
				Name: "新建脚本",
				Ops: []string{
					"/job.v1.JobScriptService/CreateJobScript",
				},
			},
			{
				Code: "job.script.edit",
				Name: "编辑脚本",
				Ops: []string{
					"/job.v1.JobScriptService/UpdateJobScript",
				},
			},
			{
				Code: "job.script.delete",
				Name: "删除脚本",
				Ops: []string{
					"/job.v1.JobScriptService/DeleteJobScript",
				},
			},
		},
	},
	{
		Code: "job.schedule",
		Name: "定时作业",
		// 模板列表：列表的模板筛选。
		DefaultOps: []string{
			"/job.v1.JobScheduleService/ListJobSchedules",
			"/job.v1.JobTemplateService/ListJobTemplates",
		},
		Elements: []ElementSpec{
			{
				Code: "job.schedule.create",
				Name: "新建定时作业",
				Ops: []string{
					"/job.v1.JobScheduleService/CreateJobSchedule",
					"/job.v1.JobScheduleService/PreviewJobSchedule",
					"/job.v1.JobTemplateService/ListJobTemplates",
					"/job.v1.JobTemplateService/GetJobTemplate",
				},
			},
			{
				Code: "job.schedule.edit",
				Name: "编辑 / 启停定时作业",
				Ops: []string{
					"/job.v1.JobScheduleService/UpdateJobSchedule",
					"/job.v1.JobScheduleService/PreviewJobSchedule",
					"/job.v1.JobTemplateService/ListJobTemplates",
					"/job.v1.JobTemplateService/GetJobTemplate",
				},
			},
			{
				Code: "job.schedule.delete",
				Name: "删除定时作业",
				Ops: []string{
					"/job.v1.JobScheduleService/DeleteJobSchedule",
				},
			},
		},
	},
	{
		Code: "job.trigger",
		Name: "触发器",
		DefaultOps: []string{
			"/job.v1.JobTriggerService/ListJobTriggers",
			"/job.v1.JobTriggerService/ListJobTriggerFires",
			"/job.v1.JobTemplateService/ListJobTemplates",
		},
		Elements: []ElementSpec{
			{
				Code: "job.trigger.create",
				Name: "新建触发器",
				// 告警触发器的表单要选告警规则。
				Ops: []string{
					"/job.v1.JobTriggerService/CreateJobTrigger",
					"/job.v1.JobTemplateService/ListJobTemplates",
					"/job.v1.JobTemplateService/GetJobTemplate",
					"/monitor.v1.MonitorRuleService/ListRules",
					"/monitor.v1.MonitorRuleGroupService/ListRuleGroups",
				},
			},
			{
				Code: "job.trigger.edit",
				Name: "编辑 / 启停触发器",
				Ops: []string{
					"/job.v1.JobTriggerService/UpdateJobTrigger",
					"/job.v1.JobTemplateService/ListJobTemplates",
					"/job.v1.JobTemplateService/GetJobTemplate",
					"/monitor.v1.MonitorRuleService/ListRules",
					"/monitor.v1.MonitorRuleGroupService/ListRuleGroups",
				},
			},
			{
				Code: "job.trigger.delete",
				Name: "删除触发器",
				Ops: []string{
					"/job.v1.JobTriggerService/DeleteJobTrigger",
				},
			},
			{
				Code: "job.trigger.token",
				Name: "重置触发器令牌",
				Ops: []string{
					"/job.v1.JobTriggerService/ResetJobTriggerToken",
				},
			},
		},
	},
	{
		Code: "job.policy",
		Name: "安全策略",
		DefaultOps: []string{
			"/job.v1.JobPolicyService/ListJobRiskRules",
			"/job.v1.JobPolicyService/GetJobPolicy",
			"/job.v1.JobPolicyService/TestJobRiskRules",
		},
		Elements: []ElementSpec{
			{
				Code: "job.policy.rule",
				Name: "维护高危命令规则",
				Ops: []string{
					"/job.v1.JobPolicyService/CreateJobRiskRule",
					"/job.v1.JobPolicyService/UpdateJobRiskRule",
					"/job.v1.JobPolicyService/DeleteJobRiskRule",
				},
			},
			{
				Code: "job.policy.edit",
				Name: "修改全局策略",
				// 审批流程从流程定义里选。
				Ops: []string{
					"/job.v1.JobPolicyService/UpdateJobPolicy",
					"/workflow.v1.WorkflowDefinitionService/ListDefinitions",
				},
			},
		},
	},
	{
		Code: "job.stats",
		Name: "执行统计",
		DefaultOps: []string{
			"/job.v1.JobExecutionService/GetJobStats",
		},
	},
	{
		Code: "job.template",
		Name: "作业模板",
		// 项目选项：列表的项目筛选。
		DefaultOps: []string{
			"/job.v1.JobTemplateService/ListJobTemplates",
			"/job.v1.JobTemplateService/GetJobTemplate",
			"/job.v1.JobProjectService/ListJobProjectOptions",
		},
		Elements: []ElementSpec{
			{
				Code: "job.template.create",
				Name: "新建作业模板",
				Ops: []string{
					"/job.v1.JobTemplateService/CreateJobTemplate",
					"/job.v1.JobTemplateService/PreviewJobTarget",
					"/job.v1.JobProjectService/ListJobProjectOptions",
					"/job.v1.JobCredentialService/ListJobCredentialOptions",
					"/job.v1.JobRunnerService/ListJobRunnerZones",
					"/cmdb.v1.CmdbModelService/ListModels",
					"/cmdb.v1.CmdbModelService/GetModel",
					"/cmdb.v1.CmdbCIService/ListCIs",
				},
			},
			{
				Code: "job.template.edit",
				Name: "编辑 / 启停作业模板",
				Ops: []string{
					"/job.v1.JobTemplateService/UpdateJobTemplate",
					"/job.v1.JobTemplateService/PreviewJobTarget",
					"/job.v1.JobProjectService/ListJobProjectOptions",
					"/job.v1.JobCredentialService/ListJobCredentialOptions",
					"/job.v1.JobRunnerService/ListJobRunnerZones",
					"/cmdb.v1.CmdbModelService/ListModels",
					"/cmdb.v1.CmdbModelService/GetModel",
					"/cmdb.v1.CmdbCIService/ListCIs",
				},
			},
			{
				Code: "job.template.delete",
				Name: "删除作业模板",
				Ops: []string{
					"/job.v1.JobTemplateService/DeleteJobTemplate",
				},
			},
			{
				Code: "job.template.run",
				Name: "执行作业",
				// 提交后跳到执行详情：能执行的人也要能看到自己这次执行的状态、主机结果与日志。
				Ops: []string{
					"/job.v1.JobExecutionService/SubmitJobExecution",
					"/job.v1.JobTemplateService/GetJobTemplate",
					"/job.v1.JobTemplateService/ListJobTemplateHosts",
					"/job.v1.JobExecutionService/GetJobExecution",
					"/job.v1.JobExecutionService/ListJobExecutionHosts",
					"/job.v1.JobExecutionService/GetJobExecutionLog",
				},
			},
		},
	},
	{
		Code: "job.execution",
		Name: "执行记录",
		// 模板列表：列表的模板筛选。
		DefaultOps: []string{
			"/job.v1.JobExecutionService/ListJobExecutions",
			"/job.v1.JobExecutionService/GetJobExecution",
			"/job.v1.JobExecutionService/ListJobExecutionHosts",
			"/job.v1.JobExecutionService/GetJobExecutionLog",
			"/job.v1.JobTemplateService/ListJobTemplates",
		},
		Elements: []ElementSpec{
			{
				Code: "job.execution.cancel",
				Name: "取消执行",
				Ops: []string{
					"/job.v1.JobExecutionService/CancelJobExecution",
				},
			},
		},
	},
	{
		Code: "job.project",
		Name: "项目",
		DefaultOps: []string{
			"/job.v1.JobProjectService/ListJobProjects",
			"/job.v1.JobProjectService/GetJobProject",
		},
		Elements: []ElementSpec{
			{
				Code: "job.project.create",
				Name: "新建项目",
				Ops: []string{
					"/job.v1.JobProjectService/CreateJobProject",
				},
			},
			{
				Code: "job.project.edit",
				Name: "编辑项目",
				Ops: []string{
					"/job.v1.JobProjectService/UpdateJobProject",
				},
			},
			{
				Code: "job.project.delete",
				Name: "删除项目",
				Ops: []string{
					"/job.v1.JobProjectService/DeleteJobProject",
				},
			},
		},
	},
	{
		Code: "job.credential",
		Name: "凭据",
		DefaultOps: []string{
			"/job.v1.JobCredentialService/ListJobCredentials",
			"/job.v1.JobCredentialService/GetJobCredential",
		},
		Elements: []ElementSpec{
			{
				Code: "job.credential.create",
				Name: "新建凭据",
				Ops: []string{
					"/job.v1.JobCredentialService/CreateJobCredential",
				},
			},
			{
				Code: "job.credential.edit",
				Name: "编辑凭据",
				Ops: []string{
					"/job.v1.JobCredentialService/UpdateJobCredential",
				},
			},
			{
				Code: "job.credential.delete",
				Name: "删除凭据",
				Ops: []string{
					"/job.v1.JobCredentialService/DeleteJobCredential",
				},
			},
		},
	},
	{
		Code: "job.runner",
		Name: "执行节点",
		DefaultOps: []string{
			"/job.v1.JobRunnerService/ListJobRunners",
			"/job.v1.JobRunnerService/ListJobRunnerZones",
		},
		Elements: []ElementSpec{
			{
				Code: "job.runner.create",
				Name: "登记执行节点",
				Ops: []string{
					"/job.v1.JobRunnerService/CreateJobRunner",
				},
			},
			{
				Code: "job.runner.edit",
				Name: "编辑 / 启停执行节点",
				Ops: []string{
					"/job.v1.JobRunnerService/UpdateJobRunner",
				},
			},
			{
				Code: "job.runner.delete",
				Name: "删除执行节点",
				Ops: []string{
					"/job.v1.JobRunnerService/DeleteJobRunner",
				},
			},
			{
				Code: "job.runner.token",
				Name: "重置执行节点令牌",
				Ops: []string{
					"/job.v1.JobRunnerService/ResetJobRunnerToken",
				},
			},
		},
	},
}
