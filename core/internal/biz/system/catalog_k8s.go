package biz

// 权限目录的一部分：见 catalog.go 的 permissionCatalog（各模块的文件按同一顺序拼接）。

// catalogK8s 容器平台的菜单与元素。
var catalogK8s = []MenuSpec{
	// 容器平台：下列接口由 core 完成登录与接口授权后转给数据面；能否对具体集群 / 命名空间里的资源操作成功，
	// 由集群按用户的数据范围判定（数据范围在「角色授权」里配置）。通用的预检 / 提交 / 删除接口被多个页面的元素共用。
	{
		Code: "k8s.cluster",
		Name: "集群列表",
		// 集群列表与详情，以及节点、命名空间两个页签的列表与详情。
		DefaultOps: []string{
			"/k8s.v1.K8sClusterService/ListClusters",
			"/k8s.v1.K8sClusterService/GetCluster",
			"/k8s.v1.K8sClusterService/ListClusterOptions",
			"/k8s.v1.K8sHelmReleaseService/ListNamespaceQuotas",
			"/k8s.v1.K8sResourceService/ListNamespaceOptions",
			"/k8s.v1.K8sResourceService/ListAPIResources",
			"/k8s.v1.K8sResourceService/ListResources",
			"/k8s.v1.K8sResourceService/GetObject",
			"/k8s.v1.K8sResourceService/ListObjectEvents",
			"/k8s.v1.K8sStreamService/WatchResources",
			"/k8s.v1.K8sInsightService/GetPodSelector",
			"/k8s.v1.K8sInsightService/QueryMetrics",
			"/k8s.v1.K8sInsightService/GetNodeHost",
		},
		Elements: []ElementSpec{
			{
				Code: "k8s.cluster.create",
				Name: "接入集群",
				Ops: []string{
					"/k8s.v1.K8sClusterService/CreateCluster",
					"/k8s.v1.K8sClusterService/ParseKubeconfig",
					"/monitor.v1.MonitorDatasourceService/ListDatasourceOptions",
					// 审批用的工单模板选项。
					"/ticket.v1.TicketCatalogService/ListCatalog",
					"/k8s.v1.K8sClusterService/TestCluster",
					// 列表操作列的「测试连接」：按已保存配置走实际接入路径校验。
					"/k8s.v1.K8sClusterService/CheckCluster",
				},
			},
			{
				Code: "k8s.cluster.edit",
				Name: "编辑集群",
				Ops: []string{
					"/k8s.v1.K8sClusterService/UpdateCluster",
					"/k8s.v1.K8sClusterService/ParseKubeconfig",
					"/monitor.v1.MonitorDatasourceService/ListDatasourceOptions",
					// 审批用的工单模板选项；自助申请所用模板的设置。
					"/ticket.v1.TicketCatalogService/ListCatalog",
					"/k8s.v1.K8sChangeService/GetChangeSettings",
					"/k8s.v1.K8sChangeService/UpdateChangeSettings",
					"/k8s.v1.K8sClusterService/TestCluster",
					"/k8s.v1.K8sClusterService/CheckCluster",
				},
			},
			{
				Code: "k8s.cluster.delete",
				Name: "移除集群",
				Ops: []string{
					"/k8s.v1.K8sClusterService/DeleteCluster",
				},
			},
			{
				Code: "k8s.cluster.agent",
				Name: "安装 / 吊销 Agent",
				// 生成安装命令（含一次性的注册令牌）与吊销令牌。
				Ops: []string{
					"/k8s.v1.K8sClusterService/InstallAgent",
					"/k8s.v1.K8sClusterService/RevokeAgent",
				},
			},
			{
				Code: "k8s.cluster.terminal",
				Name: "集群终端",
				// 在集群里临时起一个带 kubectl 的工具容器并进入；其中每条命令仍按用户的数据范围判定。
				// 与容器终端（k8s.workload.exec）是两项权限，互不连带。
				Ops: []string{
					"/k8s.v1.K8sClusterService/OpenClusterTerminal",
				},
			},
			{
				Code: "k8s.cluster.node_schedule",
				Name: "停止 / 恢复节点调度",
				Ops: []string{
					"/k8s.v1.K8sWorkloadService/CordonNode",
				},
			},
			{
				Code: "k8s.cluster.node_drain",
				Name: "排空节点",
				Ops: []string{
					"/k8s.v1.K8sWorkloadService/PreviewDrainNode",
					"/k8s.v1.K8sStreamService/DrainNode",
				},
			},
			{
				Code: "k8s.cluster.node_edit",
				Name: "编辑节点（标签与污点）",
				// 标签与污点。
				Ops: []string{
					"/k8s.v1.K8sResourceService/PreviewObject",
					"/k8s.v1.K8sResourceService/ApplyObject",
				},
			},
			{
				Code: "k8s.cluster.namespace_create",
				Name: "新建命名空间",
				// 可同时创建 ResourceQuota 与 LimitRange。
				Ops: []string{
					"/k8s.v1.K8sResourceService/PreviewObject",
					"/k8s.v1.K8sResourceService/ApplyObject",
					"/k8s.v1.K8sResourceService/PreviewManifest",
					"/k8s.v1.K8sResourceService/ApplyManifest",
				},
			},
			{
				Code: "k8s.cluster.namespace_edit",
				Name: "编辑命名空间",
				// 含配额的增删改。
				Ops: []string{
					"/k8s.v1.K8sResourceService/PreviewObject",
					"/k8s.v1.K8sResourceService/ApplyObject",
					"/k8s.v1.K8sResourceService/DeleteObject",
				},
			},
			{
				Code: "k8s.cluster.namespace_delete",
				Name: "删除命名空间",
				Ops: []string{
					"/k8s.v1.K8sResourceService/DeleteObject",
				},
			},
		},
	},
	{
		Code: "k8s.workload",
		Name: "工作负载",
		// Deployment / StatefulSet / DaemonSet / Job / CronJob / Pod 的列表、详情与历史版本。
		DefaultOps: []string{
			"/k8s.v1.K8sClusterService/ListClusterOptions",
			"/k8s.v1.K8sResourceService/ListNamespaceOptions",
			"/k8s.v1.K8sResourceService/ListAPIResources",
			"/k8s.v1.K8sResourceService/ListResources",
			"/k8s.v1.K8sResourceService/GetObject",
			"/k8s.v1.K8sResourceService/ListObjectEvents",
			"/k8s.v1.K8sStreamService/WatchResources",
			"/k8s.v1.K8sInsightService/GetPodSelector",
			"/k8s.v1.K8sInsightService/QueryMetrics",
			"/k8s.v1.K8sInsightService/DiagnosePod",
			"/k8s.v1.K8sInsightService/DiagnoseWorkload",
			"/k8s.v1.K8sWorkloadService/ListWorkloadRevisions",
		},
		Elements: []ElementSpec{
			{
				Code: "k8s.workload.create",
				Name: "创建工作负载 / 触发 CronJob",
				Ops: []string{
					"/k8s.v1.K8sResourceService/PreviewObject",
					"/k8s.v1.K8sResourceService/ApplyObject",
					"/k8s.v1.K8sResourceService/PreviewManifest",
					"/k8s.v1.K8sResourceService/ApplyManifest",
					// 手动触发 = 从 CronJob 模板创建一个 Job，与页面按钮的权限码一致；
					// 同时保留在 k8s.workload.edit 下，已有授权不受影响。
					"/k8s.v1.K8sWorkloadService/TriggerCronJob",
				},
			},
			{
				Code: "k8s.workload.edit",
				Name: "编辑工作负载（YAML、镜像、暂停发布）",
				// 编辑 YAML、更新镜像、暂停 / 恢复发布、CronJob 的暂停与手动触发。
				Ops: []string{
					"/k8s.v1.K8sResourceService/PreviewObject",
					"/k8s.v1.K8sResourceService/ApplyObject",
					"/k8s.v1.K8sWorkloadService/SetWorkloadImage",
					"/k8s.v1.K8sWorkloadService/PauseWorkload",
					"/k8s.v1.K8sWorkloadService/SuspendCronJob",
					"/k8s.v1.K8sWorkloadService/TriggerCronJob",
				},
			},
			{
				Code: "k8s.workload.delete",
				Name: "删除工作负载 / 驱逐 Pod",
				// 含删除与驱逐 Pod。
				Ops: []string{
					"/k8s.v1.K8sResourceService/DeleteObject",
					"/k8s.v1.K8sWorkloadService/EvictPod",
				},
			},
			{
				Code: "k8s.workload.scale",
				Name: "伸缩",
				// 含原地调整 Pod 的容器资源（纵向伸缩）。
				Ops: []string{
					"/k8s.v1.K8sWorkloadService/ScaleWorkload",
					"/k8s.v1.K8sWorkloadService/ResizePod",
				},
			},
			{
				Code: "k8s.workload.restart",
				Name: "重启",
				Ops: []string{
					"/k8s.v1.K8sWorkloadService/RestartWorkload",
				},
			},
			{
				Code: "k8s.workload.rollback",
				Name: "回滚",
				Ops: []string{
					"/k8s.v1.K8sWorkloadService/RollbackWorkload",
				},
			},
			{
				Code: "k8s.workload.log",
				Name: "查看日志",
				Ops: []string{
					"/k8s.v1.K8sStreamService/StreamPodLog",
					"/k8s.v1.K8sStreamService/StreamWorkloadLog",
				},
			},
			{
				Code: "k8s.workload.exec",
				Name: "Web 终端",
				// 签发终端票据；随后的 WebSocket 连接凭票据认证。
				Ops: []string{
					"/k8s.v1.K8sWorkloadService/OpenExecTicket",
				},
			},
			{
				Code: "k8s.workload.debug",
				Name: "调试容器",
				// 在 Pod 里启动临时容器并进入（同一个票据接口，kind = 2）；另需持有专门的调试容器权限接口。
				Ops: []string{
					"/k8s.v1.K8sWorkloadService/OpenExecTicket",
					"/k8s.v1.K8sGovernanceService/CheckDebugContainer",
				},
			},
			{
				Code: "k8s.workload.file",
				Name: "文件传输",
				Ops: []string{
					"/k8s.v1.K8sFileService/DownloadPodFile",
					"/k8s.v1.K8sFileService/UploadPodFile",
				},
			},
		},
	},
	{
		Code: "k8s.config",
		Name: "配置",
		// Service / Ingress / ConfigMap / Secret / 存储的列表与详情（Secret 的值恒为掩码）。
		DefaultOps: []string{
			"/k8s.v1.K8sClusterService/ListClusterOptions",
			"/k8s.v1.K8sResourceService/ListNamespaceOptions",
			"/k8s.v1.K8sResourceService/ListAPIResources",
			"/k8s.v1.K8sResourceService/ListResources",
			"/k8s.v1.K8sResourceService/GetObject",
			"/k8s.v1.K8sResourceService/ListObjectEvents",
			"/k8s.v1.K8sStreamService/WatchResources",
			"/k8s.v1.K8sInsightService/GetPodSelector",
			"/k8s.v1.K8sInsightService/GetRelations",
		},
		Elements: []ElementSpec{
			{
				Code: "k8s.config.create",
				Name: "创建网络与配置资源",
				Ops: []string{
					"/k8s.v1.K8sResourceService/PreviewObject",
					"/k8s.v1.K8sResourceService/ApplyObject",
					"/k8s.v1.K8sResourceService/PreviewManifest",
					"/k8s.v1.K8sResourceService/ApplyManifest",
				},
			},
			{
				Code: "k8s.config.edit",
				Name: "编辑网络与配置资源",
				// 修改配置后可重启引用它的工作负载。
				Ops: []string{
					"/k8s.v1.K8sWorkloadService/RestartWorkload",
					"/k8s.v1.K8sResourceService/PreviewObject",
					"/k8s.v1.K8sResourceService/ApplyObject",
					"/k8s.v1.K8sWorkloadService/RestartWorkload",
				},
			},
			{
				Code: "k8s.config.delete",
				Name: "删除网络与配置资源",
				Ops: []string{
					"/k8s.v1.K8sResourceService/DeleteObject",
				},
			},
			{
				Code: "k8s.config.secret_reveal",
				Name: "查看 Secret 明文",
				// 每次查看都记入审计。
				Ops: []string{
					"/k8s.v1.K8sResourceService/RevealSecret",
				},
			},
		},
	},
	{
		Code: "k8s.resource",
		Name: "资源浏览器",
		// 任意资源类型（含 CRD）的列表、详情与 YAML。
		DefaultOps: []string{
			"/k8s.v1.K8sClusterService/ListClusterOptions",
			"/k8s.v1.K8sResourceService/ListNamespaceOptions",
			"/k8s.v1.K8sResourceService/ListAPIResources",
			"/k8s.v1.K8sResourceService/ListResources",
			"/k8s.v1.K8sResourceService/GetObject",
			"/k8s.v1.K8sResourceService/ListObjectEvents",
			"/k8s.v1.K8sStreamService/WatchResources",
			"/k8s.v1.K8sInsightService/GetPodSelector",
			"/k8s.v1.K8sInsightService/GetRelations",
		},
		Elements: []ElementSpec{
			{
				Code: "k8s.resource.create",
				Name: "创建其它资源",
				Ops: []string{
					"/k8s.v1.K8sResourceService/PreviewObject",
					"/k8s.v1.K8sResourceService/ApplyObject",
					"/k8s.v1.K8sResourceService/PreviewManifest",
					"/k8s.v1.K8sResourceService/ApplyManifest",
				},
			},
			{
				Code: "k8s.resource.edit",
				Name: "编辑其它资源",
				Ops: []string{
					"/k8s.v1.K8sResourceService/PreviewObject",
					"/k8s.v1.K8sResourceService/ApplyObject",
				},
			},
			{
				Code: "k8s.resource.delete",
				Name: "删除其它资源",
				Ops: []string{
					"/k8s.v1.K8sResourceService/DeleteObject",
				},
			},
		},
	},
	{
		Code: "k8s.app",
		Name: "应用",
		// Helm Release 的列表与详情、Helm 仓库列表；Release 里的资源可跳到资源详情。
		DefaultOps: []string{
			"/k8s.v1.K8sClusterService/ListClusterOptions",
			"/k8s.v1.K8sResourceService/ListNamespaceOptions",
			"/k8s.v1.K8sHelmReleaseService/ListHelmReleases",
			"/k8s.v1.K8sHelmReleaseService/GetHelmRelease",
			"/k8s.v1.K8sHelmRepoService/ListHelmRepos",
			"/k8s.v1.K8sHelmRepoService/ListHelmRepoOptions",
			"/k8s.v1.K8sResourceService/GetObject",
			"/k8s.v1.K8sResourceService/ListObjectEvents",
		},
		Elements: []ElementSpec{
			{
				Code: "k8s.app.repo",
				Name: "管理 Helm 仓库",
				Ops: []string{
					"/k8s.v1.K8sHelmRepoService/CreateHelmRepo",
					"/k8s.v1.K8sHelmRepoService/UpdateHelmRepo",
					"/k8s.v1.K8sHelmRepoService/DeleteHelmRepo",
					"/k8s.v1.K8sHelmRepoService/TestHelmRepo",
					"/k8s.v1.K8sHelmRepoService/ListHelmCharts",
					"/k8s.v1.K8sHelmRepoService/GetHelmChart",
				},
			},
			{
				Code: "k8s.app.install",
				Name: "安装应用",
				Ops: []string{
					"/k8s.v1.K8sHelmRepoService/ListHelmRepoOptions",
					"/k8s.v1.K8sHelmRepoService/ListHelmCharts",
					"/k8s.v1.K8sHelmRepoService/GetHelmChart",
					"/k8s.v1.K8sHelmReleaseService/PreviewHelmRelease",
					"/k8s.v1.K8sHelmReleaseService/InstallHelmRelease",
				},
			},
			{
				Code: "k8s.app.upgrade",
				Name: "升级与回滚应用",
				Ops: []string{
					"/k8s.v1.K8sHelmRepoService/ListHelmRepoOptions",
					"/k8s.v1.K8sHelmRepoService/ListHelmCharts",
					"/k8s.v1.K8sHelmRepoService/GetHelmChart",
					"/k8s.v1.K8sHelmReleaseService/PreviewHelmRelease",
					"/k8s.v1.K8sHelmReleaseService/UpgradeHelmRelease",
					"/k8s.v1.K8sHelmReleaseService/RollbackHelmRelease",
				},
			},
			{
				Code: "k8s.app.uninstall",
				Name: "卸载应用",
				Ops: []string{
					"/k8s.v1.K8sHelmReleaseService/UninstallHelmRelease",
				},
			},
		},
	},
	{
		Code: "k8s.overview",
		Name: "总览",
		// 各集群的健康状态、资源水位摘要、最近的 Warning 事件与指标概览；集群的监控数据源选项。
		DefaultOps: []string{
			"/k8s.v1.K8sInsightService/GetOverview",
			"/k8s.v1.K8sInsightService/QueryMetrics",
			"/k8s.v1.K8sClusterService/ListClusterOptions",
		},
	},
	{
		Code: "k8s.event",
		Name: "事件",
		// 跨集群的 Warning 事件检索；集群选项用于筛选。
		DefaultOps: []string{
			"/k8s.v1.K8sInsightService/ListEvents",
			"/k8s.v1.K8sClusterService/ListClusterOptions",
		},
	},
	{
		Code: "k8s.change",
		Name: "变更单",
		// 变更单列表与详情；自助申请（命名空间 / 集群权限）的入口与提交。
		DefaultOps: []string{
			"/k8s.v1.K8sChangeService/ListChanges",
			"/k8s.v1.K8sChangeService/GetChange",
			"/k8s.v1.K8sChangeService/GetChangeSettings",
			"/k8s.v1.K8sChangeService/ListRequestClusters",
			"/k8s.v1.K8sChangeService/RequestNamespace",
			"/k8s.v1.K8sChangeService/RequestPermission",
			"/k8s.v1.K8sClusterService/ListClusterOptions",
		},
		Elements: []ElementSpec{
			{
				Code: "k8s.change.cancel",
				Name: "撤回变更单",
				Ops:  []string{"/k8s.v1.K8sChangeService/CancelChange"},
			},
			{
				Code: "k8s.change.bypass",
				Name: "紧急变更（免审批）",
				// 持有该接口权限即可在需审批的集群上直接执行，审计标记为紧急变更。
				Ops: []string{"/k8s.v1.K8sChangeService/CheckChangeBypass"},
			},
		},
	},
	{
		Code: "k8s.inspection",
		Name: "巡检",
		// 巡检记录与发现项；集群选项用于选择集群。
		DefaultOps: []string{
			"/k8s.v1.K8sGovernanceService/ListInspectionRuns",
			"/k8s.v1.K8sGovernanceService/GetInspectionRun",
			"/k8s.v1.K8sClusterService/ListClusterOptions",
		},
		Elements: []ElementSpec{
			{
				Code: "k8s.inspection.run",
				Name: "立即巡检",
				Ops: []string{
					"/k8s.v1.K8sGovernanceService/RunInspection",
				},
			},
		},
	},
	{
		Code: "k8s.kubeconfig",
		Name: "访问凭证",
		// 自己的限时 kubeconfig 列表与吊销；集群选项用于选择集群。吊销他人的令牌由用例限定为超管。
		DefaultOps: []string{
			"/k8s.v1.K8sGovernanceService/ListKubeTokens",
			"/k8s.v1.K8sGovernanceService/RevokeKubeToken",
			"/k8s.v1.K8sGovernanceService/RevokeUserKubeTokens",
			"/k8s.v1.K8sClusterService/ListClusterOptions",
		},
		Elements: []ElementSpec{
			{
				Code: "k8s.kubeconfig.issue",
				Name: "签发 kubeconfig",
				Ops: []string{
					"/k8s.v1.K8sGovernanceService/IssueKubeconfig",
				},
			},
		},
	},
}
