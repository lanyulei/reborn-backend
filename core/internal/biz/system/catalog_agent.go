package biz

// 权限目录的一部分：见 catalog.go 的 permissionCatalog（各模块的文件按同一顺序拼接）。

// catalogAgent 运维 Agent的菜单与元素。
var catalogAgent = []MenuSpec{
	{
		Code: "agent.task",
		Name: "Agent 运行记录",
		// 任务列表 / 详情 / 运行详情（含完整转录）；Profile 名称用于筛选。
		DefaultOps: []string{
			"/agent.v1.AgentTaskService/ListTasks",
			"/agent.v1.AgentTaskService/GetTask",
			"/agent.v1.AgentTaskService/GetRun",
			"/agent.v1.AgentTaskService/ListIncidentRuns",
			"/agent.v1.AgentProfileService/ListProfiles",
		},
		Elements: []ElementSpec{
			{
				Code: "agent.task.run",
				Name: "召唤 / 取消任务",
				Ops: []string{
					"/agent.v1.AgentTaskService/RunForIncident",
					"/agent.v1.AgentTaskService/CancelTask",
				},
			},
			{
				Code: "agent.task.rate",
				Name: "评价运行",
				Ops:  []string{"/agent.v1.AgentTaskService/RateRun"},
			},
		},
	},
	{
		Code: "agent.profile",
		Name: "Agent Profile",
		DefaultOps: []string{
			"/agent.v1.AgentProfileService/ListProfiles",
			"/agent.v1.AgentProfileService/GetProfile",
			"/agent.v1.AgentProfileService/ListProfileHistory",
			"/agent.v1.AgentProfileService/ListProfileTools",
			"/system.v1.UserService/ListUsers",
			"/incident.v1.IncidentConfigService/ListBusinesses",
		},
		Elements: []ElementSpec{
			{
				Code: "agent.profile.create",
				Name: "新建 Profile",
				Ops:  []string{"/agent.v1.AgentProfileService/CreateProfile"},
			},
			{
				Code: "agent.profile.update",
				Name: "编辑 Profile",
				Ops:  []string{"/agent.v1.AgentProfileService/UpdateProfile"},
			},
			{
				Code: "agent.profile.delete",
				Name: "删除 Profile",
				Ops:  []string{"/agent.v1.AgentProfileService/DeleteProfile"},
			},
			{
				Code: "agent.profile.test",
				Name: "干跑 Profile",
				Ops: []string{
					"/agent.v1.AgentProfileService/TestProfile",
					"/agent.v1.AgentTaskService/GetTask",
					"/incident.v1.IncidentService/ListIncidents",
				},
			},
		},
	},
	{
		Code: "agent.stats",
		Name: "Agent 统计",
		DefaultOps: []string{
			"/agent.v1.AgentStatsService/GetAgentOverview",
			"/agent.v1.AgentProfileService/ListProfiles",
		},
	},
}
