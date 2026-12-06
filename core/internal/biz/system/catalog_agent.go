package biz

// 权限目录的一部分：见 catalog.go 的 permissionCatalog（各模块的文件按同一顺序拼接）。

// catalogAgent 智能体（Agent）的菜单与元素：技能管理页、MCP 服务登记页、Agent 定义页、运行记录页、记忆复核页。
var catalogAgent = []MenuSpec{
	{
		Code: "agent.skill",
		Name: "智能体技能",
		DefaultOps: []string{
			"/agent.v1.AgentSkillService/ListSkills",
			"/agent.v1.AgentSkillService/GetSkill",
		},
		Elements: []ElementSpec{
			{
				Code: "agent.skill.create",
				Name: "新建技能",
				Ops:  []string{"/agent.v1.AgentSkillService/CreateSkill"},
			},
			{
				Code: "agent.skill.edit",
				Name: "编辑技能",
				Ops: []string{
					"/agent.v1.AgentSkillService/UpdateSkill",
					"/agent.v1.AgentSkillService/SetSkillEnabled",
				},
			},
			{
				Code: "agent.skill.delete",
				Name: "删除技能",
				Ops:  []string{"/agent.v1.AgentSkillService/DeleteSkill"},
			},
			{
				Code: "agent.skill.distill",
				Name: "从运行蒸馏技能",
				Ops:  []string{"/agent.v1.AgentSkillService/DistillSkill"},
			},
		},
	},
	{
		Code: "agent.mcp",
		Name: "MCP 服务",
		DefaultOps: []string{
			"/agent.v1.AgentMcpService/ListMcpServers",
			"/agent.v1.AgentMcpService/GetMcpServer",
		},
		Elements: []ElementSpec{
			{
				Code: "agent.mcp.create",
				Name: "登记 MCP 服务",
				Ops:  []string{"/agent.v1.AgentMcpService/CreateMcpServer"},
			},
			{
				Code: "agent.mcp.edit",
				Name: "编辑 MCP 服务",
				Ops: []string{
					"/agent.v1.AgentMcpService/UpdateMcpServer",
					"/agent.v1.AgentMcpService/SetMcpServerEnabled",
					"/agent.v1.AgentMcpService/SyncMcpServerTools",
					"/agent.v1.AgentMcpService/UpdateMcpServerTools",
				},
			},
			{
				Code: "agent.mcp.delete",
				Name: "删除 MCP 服务",
				Ops:  []string{"/agent.v1.AgentMcpService/DeleteMcpServer"},
			},
		},
	},
	{
		Code: "agent.agent",
		Name: "Agent 定义",
		DefaultOps: []string{
			"/agent.v1.AgentService/ListAgents",
			"/agent.v1.AgentService/GetAgent",
		},
		Elements: []ElementSpec{
			{
				Code: "agent.agent.create",
				Name: "新建 Agent",
				Ops:  []string{"/agent.v1.AgentService/CreateAgent", "/agent.v1.AgentService/CreateTrigger"},
			},
			{
				Code: "agent.agent.edit",
				Name: "编辑 Agent",
				Ops: []string{
					"/agent.v1.AgentService/UpdateAgent",
					"/agent.v1.AgentService/SetAgentEnabled",
					"/agent.v1.AgentService/UpdateTrigger",
					"/agent.v1.AgentService/DeleteTrigger",
				},
			},
			{
				Code: "agent.agent.delete",
				Name: "删除 Agent",
				Ops:  []string{"/agent.v1.AgentService/DeleteAgent"},
			},
		},
	},
	{
		Code: "agent.run",
		Name: "Agent 运行",
		DefaultOps: []string{
			"/agent.v1.AgentService/ListRuns",
			"/agent.v1.AgentService/GetRun",
			"/agent.v1.AgentService/GetRunMessages",
			"/agent.v1.AgentService/ListFollowups",
		},
		Elements: []ElementSpec{
			{
				Code: "agent.run.start",
				Name: "发起运行",
				Ops:  []string{"/agent.v1.AgentService/StartRun"},
			},
			{
				Code: "agent.run.decide",
				Name: "裁决写操作",
				Ops:  []string{"/agent.v1.AgentService/DecideRun"},
			},
			{
				Code: "agent.run.cancel",
				Name: "取消运行",
				Ops:  []string{"/agent.v1.AgentService/CancelRun", "/agent.v1.AgentService/CancelFollowup"},
			},
		},
	},
	{
		Code: "agent.memory",
		Name: "助手记忆",
		DefaultOps: []string{
			"/agent.v1.AgentMemoryService/ListMemories",
		},
		Elements: []ElementSpec{
			{
				Code: "agent.memory.review",
				Name: "复核记忆",
				Ops:  []string{"/agent.v1.AgentMemoryService/ReviewMemory"},
			},
			{
				Code: "agent.memory.delete",
				Name: "删除记忆",
				Ops:  []string{"/agent.v1.AgentMemoryService/DeleteMemory"},
			},
		},
	},
	{
		Code: "agent.insight",
		Name: "智能体洞察",
		DefaultOps: []string{
			"/agent.v1.AgentInsightService/GetToolStats",
			"/agent.v1.AgentInsightService/GetTurnStats",
		},
	},
}
