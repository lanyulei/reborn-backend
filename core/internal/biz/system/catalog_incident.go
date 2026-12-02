package biz

// 权限目录的一部分：见 catalog.go 的 permissionCatalog（各模块的文件按同一顺序拼接）。

// catalogIncident 故障管理的菜单与元素。
var catalogIncident = []MenuSpec{
	{
		Code: "incident.list",
		Name: "故障列表",
		// 列表、候选故障与详情页各页签的只读接口。告警所属故障（ListIncidentsByAlert）免接口授权、不在此登记：
		// 告警详情页要展示它，访问控制在故障域内按成员 / 接口权限过滤。
		DefaultOps: []string{
			"/incident.v1.IncidentService/ListIncidents",
			"/incident.v1.IncidentService/GetIncident",
			"/incident.v1.IncidentService/SearchIncidents",
			"/incident.v1.IncidentService/ListCandidates",
			"/incident.v1.IncidentService/ListTimeline",
			"/incident.v1.IncidentService/ListIncidentAlerts",
			"/incident.v1.IncidentService/GetImpact",
			"/incident.v1.IncidentService/ListChanges",
			"/incident.v1.IncidentService/GetIncidentContext",
			"/incident.v1.IncidentService/ListIncidentOptions",
			"/incident.v1.IncidentProposalService/ListProposals",
			"/incident.v1.IncidentUpdateService/ListUpdates",
			"/incident.v1.IncidentUpdateService/ListShareLinks",
			"/incident.v1.IncidentPostmortemService/GetPostmortem",
			"/incident.v1.IncidentPostmortemService/ListPostmortemVersions",
			"/incident.v1.IncidentPostmortemService/ListActionItems",
			"/incident.v1.IncidentStatsService/GetOverview",
			// 故障详情「AI 诊断」页签：运维 Agent 的运行摘要（完整转录另由 agent.task 菜单控制）。
			"/agent.v1.AgentTaskService/ListIncidentRuns",
			"/agent.v1.AgentTaskService/GetRun",
		},
		Elements: []ElementSpec{
			{
				Code: "incident.list.diagnose",
				Name: "让 Agent 分析",
				Ops: []string{
					"/agent.v1.AgentTaskService/RunForIncident",
					"/agent.v1.AgentTaskService/CancelTask",
					"/agent.v1.AgentTaskService/RateRun",
				},
			},
			{
				Code: "incident.list.create",
				Name: "新建 / 升级为故障",
				Ops: []string{
					"/incident.v1.IncidentService/CreateIncident",
					"/incident.v1.IncidentService/PromoteCandidate",
					"/incident.v1.IncidentService/DismissCandidate",
				},
			},
			{
				Code: "incident.list.handle",
				Name: "处置",
				// 状态流转、改等级、改指挥官 / 成员、评论、关联告警与变更、合并、开工单、重生成 AI 摘要；
				// 是否有权操作这一条由故障域按角色（指挥官 / 处理人 / 管理员）再判一次。
				Ops: []string{
					"/incident.v1.IncidentService/UpdateIncident",
					"/incident.v1.IncidentService/TransitionIncident",
					"/incident.v1.IncidentService/ChangeSeverity",
					"/incident.v1.IncidentService/AssignCommander",
					"/incident.v1.IncidentService/UpdateMembers",
					"/incident.v1.IncidentService/AddComment",
					"/incident.v1.IncidentService/PinEvent",
					"/incident.v1.IncidentService/AttachAlerts",
					"/incident.v1.IncidentService/DetachAlert",
					"/incident.v1.IncidentService/MarkChange",
					"/incident.v1.IncidentService/MergeIncident",
					"/incident.v1.IncidentService/CreateIncidentTicket",
					"/incident.v1.IncidentService/RegenerateSummary",
				},
			},
			{
				Code: "incident.list.proposal",
				Name: "处置建议",
				Ops: []string{
					"/incident.v1.IncidentProposalService/CreateProposal",
					"/incident.v1.IncidentProposalService/DecideProposal",
					"/incident.v1.IncidentProposalService/CancelProposal",
					"/incident.v1.IncidentProposalService/ResetAutoApprove",
					"/incident.v1.IncidentConfigService/ListPlaybookTargets",
				},
			},
			{
				Code: "incident.list.update",
				Name: "发布公告",
				Ops: []string{
					"/incident.v1.IncidentUpdateService/CreateUpdate",
					"/incident.v1.IncidentUpdateService/DraftUpdate",
				},
			},
			{
				Code: "incident.list.share",
				Name: "分享链接",
				Ops: []string{
					"/incident.v1.IncidentUpdateService/CreateShareLink",
					"/incident.v1.IncidentUpdateService/GetShareLinkToken",
					"/incident.v1.IncidentUpdateService/ResetShareLink",
					"/incident.v1.IncidentUpdateService/DeleteShareLink",
				},
			},
			{
				Code: "incident.list.postmortem",
				Name: "编写复盘",
				Ops: []string{
					"/incident.v1.IncidentPostmortemService/SavePostmortem",
					"/incident.v1.IncidentPostmortemService/CompletePostmortem",
					"/incident.v1.IncidentPostmortemService/RevisePostmortem",
					"/incident.v1.IncidentPostmortemService/DraftPostmortem",
					"/incident.v1.IncidentPostmortemService/GenerateTimeline",
					"/incident.v1.IncidentPostmortemService/SaveActionItem",
					"/incident.v1.IncidentPostmortemService/DeleteActionItem",
					"/incident.v1.IncidentPostmortemService/CreateActionItemTicket",
				},
			},
			{
				Code: "incident.list.agent",
				Name: "AI Agent 接入",
				// 运维 AI Agent 的机器账号持有：占用 / 释放处置租约、写入发现。
				Ops: []string{
					"/incident.v1.IncidentService/AcquireAgentLease",
					"/incident.v1.IncidentService/ReleaseAgentLease",
					"/incident.v1.IncidentService/AddFinding",
				},
			},
		},
	},
	{
		Code: "incident.review",
		Name: "复盘看板",
		DefaultOps: []string{
			"/incident.v1.IncidentService/ListIncidents",
			"/incident.v1.IncidentService/ListIncidentOptions",
			"/incident.v1.IncidentPostmortemService/ListActionItems",
			"/incident.v1.IncidentPostmortemService/GetPostmortem",
		},
	},
	{
		Code: "incident.stats",
		Name: "故障统计",
		DefaultOps: []string{
			"/incident.v1.IncidentStatsService/GetOverview",
			"/incident.v1.IncidentStatsService/GetTrend",
			"/incident.v1.IncidentStatsService/GetEfficiency",
			"/incident.v1.IncidentStatsService/GetDistribution",
			"/incident.v1.IncidentConfigService/ListBusinesses",
		},
	},
	{
		Code: "incident.rule",
		Name: "触发规则",
		DefaultOps: []string{
			"/incident.v1.IncidentConfigService/ListRules",
			"/incident.v1.IncidentConfigService/GetRule",
			"/incident.v1.IncidentConfigService/ListBusinesses",
			"/incident.v1.IncidentConfigService/ListPlaybooks",
			"/incident.v1.IncidentService/ListIncidentOptions",
		},
		Elements: []ElementSpec{
			{Code: "incident.rule.create", Name: "新建规则", Ops: []string{"/incident.v1.IncidentConfigService/CreateRule"}},
			{Code: "incident.rule.update", Name: "编辑规则", Ops: []string{"/incident.v1.IncidentConfigService/UpdateRule"}},
			{Code: "incident.rule.delete", Name: "删除规则", Ops: []string{"/incident.v1.IncidentConfigService/DeleteRule"}},
			{Code: "incident.rule.test", Name: "回放测试", Ops: []string{"/incident.v1.IncidentConfigService/TestRule"}},
		},
	},
	{
		Code: "incident.playbook",
		Name: "处置预案",
		DefaultOps: []string{
			"/incident.v1.IncidentConfigService/ListPlaybooks",
			"/incident.v1.IncidentConfigService/GetPlaybook",
			"/incident.v1.IncidentConfigService/ListPlaybookTargets",
			"/incident.v1.IncidentConfigService/ListBusinesses",
			"/incident.v1.IncidentService/ListIncidentOptions",
		},
		Elements: []ElementSpec{
			{Code: "incident.playbook.create", Name: "新建预案", Ops: []string{"/incident.v1.IncidentConfigService/CreatePlaybook"}},
			{Code: "incident.playbook.update", Name: "编辑预案", Ops: []string{"/incident.v1.IncidentConfigService/UpdatePlaybook"}},
			{Code: "incident.playbook.delete", Name: "删除预案", Ops: []string{"/incident.v1.IncidentConfigService/DeletePlaybook"}},
		},
	},
	{
		Code: "incident.business",
		Name: "业务字典",
		DefaultOps: []string{
			"/incident.v1.IncidentConfigService/ListBusinesses",
			"/incident.v1.IncidentService/ListIncidentOptions",
		},
		Elements: []ElementSpec{
			{Code: "incident.business.create", Name: "新建业务", Ops: []string{"/incident.v1.IncidentConfigService/CreateBusiness"}},
			{Code: "incident.business.update", Name: "编辑业务", Ops: []string{"/incident.v1.IncidentConfigService/UpdateBusiness"}},
			{Code: "incident.business.delete", Name: "删除业务", Ops: []string{"/incident.v1.IncidentConfigService/DeleteBusiness"}},
		},
	},
	{
		Code: "incident.source",
		Name: "接入与 Webhook",
		// 开放接口本身（OpenCreateIncident 等）凭接入令牌认证、免接口授权，不在此登记。
		DefaultOps: []string{
			"/incident.v1.IncidentConfigService/ListSources",
			"/incident.v1.IncidentConfigService/ListWebhooks",
			"/incident.v1.IncidentConfigService/ListBusinesses",
		},
		Elements: []ElementSpec{
			{
				Code: "incident.source.manage",
				Name: "新建 / 编辑接入源",
				Ops: []string{
					"/incident.v1.IncidentConfigService/CreateSource",
					"/incident.v1.IncidentConfigService/UpdateSource",
				},
			},
			{Code: "incident.source.reset", Name: "重置接入令牌", Ops: []string{"/incident.v1.IncidentConfigService/ResetSourceToken"}},
			{Code: "incident.source.delete", Name: "删除接入源", Ops: []string{"/incident.v1.IncidentConfigService/DeleteSource"}},
			{
				Code: "incident.source.webhook",
				Name: "管理 Webhook",
				Ops: []string{
					"/incident.v1.IncidentConfigService/CreateWebhook",
					"/incident.v1.IncidentConfigService/UpdateWebhook",
					"/incident.v1.IncidentConfigService/DeleteWebhook",
				},
			},
		},
	},
	{
		Code: "incident.setting",
		Name: "故障设置",
		DefaultOps: []string{
			"/incident.v1.IncidentConfigService/GetSettings",
			"/incident.v1.IncidentService/ListIncidentOptions",
		},
		Elements: []ElementSpec{
			{Code: "incident.setting.update", Name: "保存设置", Ops: []string{"/incident.v1.IncidentConfigService/UpdateSettings"}},
		},
	},
}
