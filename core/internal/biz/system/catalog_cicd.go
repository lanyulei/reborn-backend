package biz

// 权限目录的一部分：见 catalog.go 的 permissionCatalog（各模块的文件按同一顺序拼接）。

// catalogCicd 持续交付的菜单与元素。菜单码与前端路由对齐（cicd.*）。
var catalogCicd = []MenuSpec{
	{
		Code: "cicd.workbench",
		Name: "交付工作台",
		// 我负责的应用、收藏的流水线、待我处理；卡片要能点进应用与运行。
		DefaultOps: []string{
			"/cicd.v1.CicdStatsService/GetCicdWorkbench",
			"/cicd.v1.CicdPipelineService/ListCicdPipelines",
			"/cicd.v1.CicdProjectService/ListCicdProjectOptions",
			"/cicd.v1.CicdForkService/ListCicdForkRequests",
		},
	},
	{
		Code: "cicd.app",
		Name: "应用",
		// 列表 / 详情（环境泳道、版本）；项目选项与代码源 / 镜像仓库选项给筛选与表单用。
		DefaultOps: []string{
			"/cicd.v1.CicdApplicationService/ListCicdApplications",
			"/cicd.v1.CicdApplicationService/GetCicdApplication",
			"/cicd.v1.CicdApplicationService/ListCicdVersions",
			"/cicd.v1.CicdProvenanceService/GetCicdVersionProvenance",
			"/cicd.v1.CicdProjectService/ListCicdProjectOptions",
			"/cicd.v1.CicdProjectService/ListCicdEnvironments",
			"/cicd.v1.CicdRunService/ListCicdRuns",
			"/cicd.v1.CicdReleaseService/ListCicdReleases",
			"/cicd.v1.CicdReleaseService/GetCicdRelease",
			"/cicd.v1.CicdPipelineService/ListCicdPipelines",
			"/cicd.v1.CicdDriftService/CheckCicdAppDrift",
		},
		Elements: []ElementSpec{
			{
				Code: "cicd.app.create",
				Name: "接入应用",
				// 向导：选代码源、搜仓库、识别语言、选模板并预览 YAML、绑定环境。
				Ops: []string{
					"/cicd.v1.CicdApplicationService/CreateCicdApplication",
					"/cicd.v1.CicdApplicationService/DetectCicdRepo",
					"/cicd.v1.CicdScmSourceService/ListCicdScmSources",
					"/cicd.v1.CicdScmSourceService/SearchCicdRepos",
					"/cicd.v1.CicdScmSourceService/ListCicdRepoBranches",
					"/cicd.v1.CicdRegistryService/ListCicdRegistries",
					"/cicd.v1.CicdPipelineService/ListCicdTemplates",
					"/cicd.v1.CicdPipelineService/RenderCicdTemplate",
					"/cicd.v1.CicdPipelineService/LintCicdPipeline",
				},
			},
			{
				Code: "cicd.app.edit",
				Name: "编辑应用 / 环境绑定",
				Ops: []string{
					"/cicd.v1.CicdApplicationService/UpdateCicdApplication",
					"/cicd.v1.CicdApplicationService/PutCicdAppEnv",
					"/cicd.v1.CicdApplicationService/DeleteCicdAppEnv",
					"/cicd.v1.CicdRegistryService/ListCicdRegistries",
				},
			},
			{
				Code: "cicd.app.gitops_external",
				Name: "绑定外部配置仓库",
				// GitOps 绑定指向应用自己仓库以外的配置仓库：提交用的是代码源令牌（集成身份），须单独授权。
				Ops: []string{"/cicd.v1.CicdApplicationService/CheckCicdExternalGitopsRepo"},
			},
			{
				Code: "cicd.app.delete",
				Name: "删除应用",
				Ops:  []string{"/cicd.v1.CicdApplicationService/DeleteCicdApplication"},
			},
			{
				Code: "cicd.app.release",
				Name: "发布 / 回滚",
				Ops: []string{
					"/cicd.v1.CicdReleaseService/PreviewCicdRelease",
					"/cicd.v1.CicdReleaseService/CreateCicdRelease",
					"/cicd.v1.CicdReleaseService/CancelCicdRelease",
				},
			},
			{
				Code: "cicd.app.lock",
				Name: "锁定 / 解锁环境",
				Ops:  []string{"/cicd.v1.CicdProjectService/LockCicdEnvironment"},
			},
		},
	},
	{
		Code: "cicd.pipeline",
		Name: "流水线",
		DefaultOps: []string{
			"/cicd.v1.CicdPipelineService/ListCicdPipelines",
			"/cicd.v1.CicdPipelineService/GetCicdPipeline",
			"/cicd.v1.CicdPipelineService/ListCicdPipelineRevisions",
			"/cicd.v1.CicdPipelineService/GetCicdPipelineRevision",
			"/cicd.v1.CicdPipelineService/FavoriteCicdPipeline",
			"/cicd.v1.CicdProjectService/ListCicdProjectOptions",
			"/cicd.v1.CicdApplicationService/ListCicdApplications",
			"/cicd.v1.CicdRunService/ListCicdRuns",
		},
		Elements: []ElementSpec{
			{
				Code: "cicd.pipeline.create",
				Name: "新建流水线",
				Ops: []string{
					"/cicd.v1.CicdPipelineService/CreateCicdPipeline",
					"/cicd.v1.CicdPipelineService/LintCicdPipeline",
					"/cicd.v1.CicdPipelineService/ListCicdTemplates",
					"/cicd.v1.CicdPipelineService/RenderCicdTemplate",
				},
			},
			{
				Code: "cicd.pipeline.edit",
				Name: "编辑流水线",
				Ops: []string{
					"/cicd.v1.CicdPipelineService/UpdateCicdPipeline",
					"/cicd.v1.CicdPipelineService/LintCicdPipeline",
					"/cicd.v1.CicdPipelineService/ListCicdTemplates",
					"/cicd.v1.CicdPipelineService/RenderCicdTemplate",
					"/cicd.v1.CicdPipelineService/UpgradeCicdPipelineTemplate",
				},
			},
			{
				Code: "cicd.pipeline.generate",
				Name: "AI 生成流水线",
				Ops:  []string{"/cicd.v1.CicdAssistService/GenerateCicdPipeline"},
			},
			{
				Code: "cicd.pipeline.delete",
				Name: "删除流水线",
				Ops:  []string{"/cicd.v1.CicdPipelineService/DeleteCicdPipeline"},
			},
			{
				Code: "cicd.pipeline.run",
				Name: "运行流水线",
				// 手动运行要选分支；运行后跳到运行详情。
				Ops: []string{
					"/cicd.v1.CicdPipelineService/RunCicdPipeline",
					"/cicd.v1.CicdScmSourceService/ListCicdRepoBranches",
					"/cicd.v1.CicdRunService/GetCicdRun",
				},
			},
			{
				Code: "cicd.pipeline.token",
				Name: "API 触发令牌",
				Ops:  []string{"/cicd.v1.CicdPipelineService/ResetCicdPipelineToken"},
			},
			{
				Code: "cicd.pipeline.fork_approve",
				Name: "放行 / 拒绝派生合并请求",
				// 来自派生仓库的合并请求缺省不触发；有此权限且在项目有开发档的人逐次放行 / 拒绝。
				Ops: []string{
					"/cicd.v1.CicdForkService/ListCicdForkRequests",
					"/cicd.v1.CicdForkService/DecideCicdForkRequest",
				},
			},
		},
	},
	{
		Code: "cicd.run",
		Name: "运行记录",
		DefaultOps: []string{
			"/cicd.v1.CicdRunService/ListCicdRuns",
			"/cicd.v1.CicdRunService/GetCicdRun",
			"/cicd.v1.CicdRunService/GetCicdJobLog",
			"/cicd.v1.CicdRunService/ListCicdRunArtifacts",
			"/cicd.v1.CicdDebugService/ListCicdDebugSessions",
			"/cicd.v1.CicdStreamService/StreamCicdJobLog",
			"/cicd.v1.CicdProjectService/ListCicdProjectOptions",
			"/cicd.v1.CicdPipelineService/ListCicdPipelines",
		},
		Elements: []ElementSpec{
			{
				Code: "cicd.run.cancel",
				Name: "取消运行",
				Ops:  []string{"/cicd.v1.CicdRunService/CancelCicdRun"},
			},
			{
				Code: "cicd.run.rerun",
				Name: "重跑",
				Ops:  []string{"/cicd.v1.CicdRunService/RerunCicdRun"},
			},
			{
				Code: "cicd.run.explain",
				Name: "AI 解释失败",
				Ops:  []string{"/cicd.v1.CicdAssistService/ExplainCicdRunFailure"},
			},
			{
				Code: "cicd.run.debug",
				Name: "调试终端",
				Ops:  []string{"/cicd.v1.CicdDebugService/OpenCicdDebugSession"},
			},
		},
	},
	{
		Code: "cicd.release",
		Name: "发布记录",
		DefaultOps: []string{
			"/cicd.v1.CicdReleaseService/ListCicdReleases",
			"/cicd.v1.CicdReleaseService/GetCicdRelease",
			"/cicd.v1.CicdReleaseTrainService/ListCicdReleaseTrains",
			"/cicd.v1.CicdReleaseTrainService/GetCicdReleaseTrain",
			"/cicd.v1.CicdRunService/GetCicdRun",
			"/cicd.v1.CicdRunService/GetCicdJobLog",
			"/cicd.v1.CicdStreamService/StreamCicdJobLog",
			"/cicd.v1.CicdProjectService/ListCicdProjectOptions",
			"/cicd.v1.CicdApplicationService/ListCicdApplications",
			"/cicd.v1.CicdProjectService/ListCicdEnvironments",
		},
		Elements: []ElementSpec{
			{
				Code: "cicd.release.cancel",
				Name: "取消发布",
				Ops:  []string{"/cicd.v1.CicdReleaseService/CancelCicdRelease"},
			},
			{
				Code: "cicd.release.resume",
				Name: "继续分批发布",
				Ops:  []string{"/cicd.v1.CicdReleaseService/ResumeCicdRelease"},
			},
			{
				Code: "cicd.release.promote",
				Name: "推进灰度 / 蓝绿",
				Ops:  []string{"/cicd.v1.CicdReleaseService/PromoteCicdRelease"},
			},
			{
				Code: "cicd.release.abort_rollout",
				Name: "中止灰度 / 蓝绿",
				Ops:  []string{"/cicd.v1.CicdReleaseService/AbortCicdRollout"},
			},
			{
				Code: "cicd.release.train",
				Name: "管理发布单",
				// 建单要选应用与版本；预览复用发布预览。
				Ops: []string{
					"/cicd.v1.CicdReleaseTrainService/CreateCicdReleaseTrain",
					"/cicd.v1.CicdReleaseTrainService/UpdateCicdReleaseTrain",
					"/cicd.v1.CicdReleaseTrainService/PreviewCicdReleaseTrain",
					"/cicd.v1.CicdReleaseTrainService/SubmitCicdReleaseTrain",
					"/cicd.v1.CicdReleaseTrainService/ResumeCicdReleaseTrain",
					"/cicd.v1.CicdReleaseTrainService/CancelCicdReleaseTrain",
					"/cicd.v1.CicdReleaseTrainService/RollbackCicdReleaseTrain",
					"/cicd.v1.CicdApplicationService/ListCicdVersions",
				},
			},
		},
	},
	{
		Code: "cicd.stats",
		Name: "交付统计",
		DefaultOps: []string{
			"/cicd.v1.CicdStatsService/GetCicdStats",
			"/cicd.v1.CicdDoraService/GetCicdDora",
			"/cicd.v1.CicdProjectService/ListCicdProjectOptions",
			// DORA 页按应用筛选（结果仍按项目档位过滤）。
			"/cicd.v1.CicdApplicationService/ListCicdApplications",
			"/cicd.v1.CicdPipelineService/ListCicdPipelines",
		},
	},
	{
		Code: "cicd.project",
		Name: "交付项目",
		// 项目与环境：环境的部署目标要选集群与审批模板。
		DefaultOps: []string{
			"/cicd.v1.CicdProjectService/ListCicdProjects",
			"/cicd.v1.CicdProjectService/GetCicdProject",
			"/cicd.v1.CicdProjectService/ListCicdEnvironments",
		},
		Elements: []ElementSpec{
			{
				Code: "cicd.project.create",
				Name: "新建项目",
				Ops:  []string{"/cicd.v1.CicdProjectService/CreateCicdProject"},
			},
			{
				Code: "cicd.project.edit",
				Name: "编辑项目",
				Ops:  []string{"/cicd.v1.CicdProjectService/UpdateCicdProject"},
			},
			{
				Code: "cicd.project.delete",
				Name: "删除项目",
				Ops:  []string{"/cicd.v1.CicdProjectService/DeleteCicdProject"},
			},
			{
				Code: "cicd.project.env",
				Name: "管理环境",
				Ops: []string{
					"/cicd.v1.CicdProjectService/CreateCicdEnvironment",
					"/cicd.v1.CicdProjectService/UpdateCicdEnvironment",
					"/cicd.v1.CicdProjectService/DeleteCicdEnvironment",
					"/cicd.v1.CicdProjectService/LockCicdEnvironment",
					"/k8s.v1.K8sClusterService/ListClusterOptions",
					"/ticket.v1.TicketCatalogService/ListCatalog",
					// 主机目标要选 job 域作业模板。
					"/job.v1.JobTemplateService/ListJobTemplates",
				},
			},
			{
				Code: "cicd.project.credential",
				Name: "项目凭据",
				Ops: []string{
					"/cicd.v1.CicdCredentialService/ListCicdCredentials",
					"/cicd.v1.CicdCredentialService/CreateCicdCredential",
					"/cicd.v1.CicdCredentialService/UpdateCicdCredential",
					"/cicd.v1.CicdCredentialService/DeleteCicdCredential",
				},
			},
			{
				Code: "cicd.project.scope",
				Name: "交付数据范围",
				// 在角色上设置项目档位：要列角色。
				Ops: []string{
					"/cicd.v1.CicdProjectService/GetCicdRoleScope",
					"/cicd.v1.CicdProjectService/ReplaceCicdRoleScope",
					"/cicd.v1.CicdProjectService/SetCicdProjectRoleScope",
					"/cicd.v1.CicdProjectService/DeleteCicdProjectRoleScope",
					"/system.v1.RoleService/ListRoles",
				},
			},
		},
	},
	{
		Code: "cicd.integration",
		Name: "交付集成",
		// 代码源 / 镜像仓库 / 全局凭据。
		DefaultOps: []string{
			"/cicd.v1.CicdScmSourceService/ListCicdScmSources",
			"/cicd.v1.CicdRegistryService/ListCicdRegistries",
			"/cicd.v1.CicdCredentialService/ListCicdCredentials",
		},
		Elements: []ElementSpec{
			{
				Code: "cicd.integration.scm",
				Name: "管理代码源",
				Ops: []string{
					"/cicd.v1.CicdScmSourceService/CreateCicdScmSource",
					"/cicd.v1.CicdScmSourceService/UpdateCicdScmSource",
					"/cicd.v1.CicdScmSourceService/DeleteCicdScmSource",
					"/cicd.v1.CicdScmSourceService/TestCicdScmSource",
				},
			},
			{
				Code: "cicd.integration.registry",
				Name: "管理镜像仓库",
				Ops: []string{
					"/cicd.v1.CicdRegistryService/CreateCicdRegistry",
					"/cicd.v1.CicdRegistryService/UpdateCicdRegistry",
					"/cicd.v1.CicdRegistryService/DeleteCicdRegistry",
				},
			},
			{
				Code: "cicd.integration.credential",
				Name: "管理全局凭据",
				Ops: []string{
					"/cicd.v1.CicdCredentialService/CreateCicdCredential",
					"/cicd.v1.CicdCredentialService/UpdateCicdCredential",
					"/cicd.v1.CicdCredentialService/DeleteCicdCredential",
				},
			},
			{
				Code: "cicd.integration.webhook",
				Name: "webhook 投递",
				Ops: []string{
					"/cicd.v1.CicdRunService/ListCicdWebhookDeliveries",
					"/cicd.v1.CicdRunService/ListCicdMrCommands",
					"/cicd.v1.CicdRunService/ReplayCicdWebhookDelivery",
				},
			},
			{
				Code: "cicd.integration.identity",
				Name: "管理代码平台账号绑定",
				// 查看谁绑定了哪个代码平台账号，并解除绑定（只解除，不代为绑定）。
				Ops: []string{
					"/cicd.v1.CicdStatsService/ListCicdIdentities",
					"/cicd.v1.CicdStatsService/ReleaseCicdIdentity",
				},
			},
		},
	},
	{
		Code: "cicd.runner",
		Name: "交付执行节点",
		DefaultOps: []string{
			"/cicd.v1.CicdRunnerService/ListCicdRunners",
			"/cicd.v1.CicdRunnerService/ListCicdRunnerZones",
			"/cicd.v1.CicdProjectService/ListCicdProjectOptions",
		},
		Elements: []ElementSpec{
			{
				Code: "cicd.runner.create",
				Name: "登记执行节点",
				Ops:  []string{"/cicd.v1.CicdRunnerService/CreateCicdRunner"},
			},
			{
				Code: "cicd.runner.edit",
				Name: "编辑执行节点",
				Ops:  []string{"/cicd.v1.CicdRunnerService/UpdateCicdRunner"},
			},
			{
				Code: "cicd.runner.token",
				Name: "重置接入令牌",
				Ops:  []string{"/cicd.v1.CicdRunnerService/ResetCicdRunnerToken"},
			},
			{
				Code: "cicd.runner.delete",
				Name: "删除执行节点",
				Ops:  []string{"/cicd.v1.CicdRunnerService/DeleteCicdRunner"},
			},
		},
	},
	{
		Code: "cicd.policy",
		Name: "交付策略",
		// 管理端：策略列表 / 详情 / 命中 / 统计 / 豁免记录；项目范围的策略另需该项目的管理档位。
		DefaultOps: []string{
			"/cicd.v1.CicdPolicyService/ListCicdPolicies",
			"/cicd.v1.CicdPolicyService/GetCicdPolicy",
			"/cicd.v1.CicdPolicyService/ListCicdPolicyHits",
			"/cicd.v1.CicdPolicyService/GetCicdPolicyStats",
			"/cicd.v1.CicdPolicyService/ListCicdPolicyExemptions",
			"/cicd.v1.CicdProjectService/ListCicdProjectOptions",
		},
		Elements: []ElementSpec{
			{
				Code: "cicd.policy.edit",
				Name: "新建 / 编辑 / 删除策略",
				Ops: []string{
					"/cicd.v1.CicdPolicyService/CreateCicdPolicy",
					"/cicd.v1.CicdPolicyService/UpdateCicdPolicy",
					"/cicd.v1.CicdPolicyService/DeleteCicdPolicy",
				},
			},
			{
				Code: "cicd.policy.exempt",
				Name: "新增 / 撤销豁免",
				// 新建豁免要选应用 / 流水线。
				Ops: []string{
					"/cicd.v1.CicdPolicyService/CreateCicdPolicyExemption",
					"/cicd.v1.CicdPolicyService/RevokeCicdPolicyExemption",
					"/cicd.v1.CicdApplicationService/ListCicdApplications",
					"/cicd.v1.CicdPipelineService/ListCicdPipelines",
				},
			},
		},
	},
	{
		Code: "cicd.overview",
		Name: "交付总览",
		DefaultOps: []string{
			"/cicd.v1.CicdStatsService/GetCicdOverview",
			"/cicd.v1.CicdStatsService/GetCicdStats",
			"/cicd.v1.CicdStatsService/GetCicdFeatures",
			"/cicd.v1.CicdStatsService/GetCicdProbe",
		},
		Elements: []ElementSpec{
			{
				Code: "cicd.overview.maintenance",
				Name: "维护模式 / 探针",
				Ops: []string{
					"/cicd.v1.CicdStatsService/SetCicdMaintenance",
					"/cicd.v1.CicdStatsService/SetCicdProbe",
					"/cicd.v1.CicdPipelineService/ListCicdPipelines",
				},
			},
			{
				Code: "cicd.overview.features",
				Name: "功能开关",
				Ops:  []string{"/cicd.v1.CicdStatsService/SetCicdFeatures"},
			},
		},
	},
	{
		Code: "cicd.template",
		Name: "模板版本",
		// 管理端：版本列表 / 详情 / 比较；渲染预览与 lint 复用流水线接口；灰度项目要选项目。
		DefaultOps: []string{
			"/cicd.v1.CicdTemplateService/ListCicdTemplateVersions",
			"/cicd.v1.CicdTemplateService/GetCicdTemplateVersion",
			"/cicd.v1.CicdTemplateService/DiffCicdTemplateVersion",
			"/cicd.v1.CicdPipelineService/ListCicdTemplates",
			"/cicd.v1.CicdPipelineService/RenderCicdTemplate",
			"/cicd.v1.CicdPipelineService/LintCicdPipeline",
			"/cicd.v1.CicdProjectService/ListCicdProjectOptions",
		},
		Elements: []ElementSpec{
			{
				Code: "cicd.template.edit",
				Name: "管理模板版本",
				Ops: []string{
					"/cicd.v1.CicdTemplateService/CreateCicdTemplateVersion",
					"/cicd.v1.CicdTemplateService/UpdateCicdTemplateVersion",
					"/cicd.v1.CicdTemplateService/SelfTestCicdTemplateVersion",
					"/cicd.v1.CicdTemplateService/PublishCicdTemplateVersion",
					"/cicd.v1.CicdTemplateService/WithdrawCicdTemplateVersion",
					"/cicd.v1.CicdPipelineService/ListCicdPipelines",
				},
			},
		},
	},
}
