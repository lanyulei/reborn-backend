package biz

// 权限目录的一部分：见 catalog.go 的 permissionCatalog（各模块的文件按同一顺序拼接）。

// catalogCmdb 资源管理的菜单与元素。
var catalogCmdb = []MenuSpec{
	{
		Code: "cmdb.model",
		Name: "模型管理",
		DefaultOps: []string{
			"/cmdb.v1.CmdbModelService/ListModels",
			"/cmdb.v1.CmdbModelService/GetModel",
			"/cmdb.v1.CmdbModelService/ListRelationTypes",
			"/cmdb.v1.CmdbModelService/GetModelView",
			"/cmdb.v1.CmdbInsightService/ListModelGroups",
			"/cmdb.v1.CmdbInsightService/ListEnvs",
		},
		Elements: []ElementSpec{
			{Code: "cmdb.model.create", Name: "新建资源类型", Ops: []string{"/cmdb.v1.CmdbModelService/CreateModel", "/cmdb.v1.CmdbInsightService/CreateModelGroup", "/cmdb.v1.CmdbInsightService/CreateEnv"}},
			{Code: "cmdb.model.view", Name: "配置详情布局", Ops: []string{"/cmdb.v1.CmdbModelService/UpdateModelView"}},
			{
				Code: "cmdb.model.scope",
				Name: "配置数据范围",
				Ops: []string{
					"/cmdb.v1.CmdbScopeService/ListRoleScopes",
					"/cmdb.v1.CmdbScopeService/SetRoleScope",
				},
			},
			{Code: "cmdb.model.edit", Name: "编辑资源类型", Ops: []string{"/cmdb.v1.CmdbModelService/UpdateModel", "/cmdb.v1.CmdbInsightService/UpdateModelGroup", "/cmdb.v1.CmdbInsightService/UpdateEnv"}},
			{Code: "cmdb.model.delete", Name: "删除资源类型", Ops: []string{"/cmdb.v1.CmdbModelService/DeleteModel", "/cmdb.v1.CmdbInsightService/DeleteModelGroup", "/cmdb.v1.CmdbInsightService/DeleteEnv"}},
			{
				Code: "cmdb.model.field",
				Name: "维护类型字段",
				Ops: []string{
					"/cmdb.v1.CmdbModelService/CreateField",
					"/cmdb.v1.CmdbModelService/UpdateField",
					"/cmdb.v1.CmdbModelService/DeleteField",
					"/cmdb.v1.CmdbModelService/CreateUniqueRule",
					"/cmdb.v1.CmdbModelService/UpdateUniqueRule",
					"/cmdb.v1.CmdbModelService/DeleteUniqueRule",
					"/cmdb.v1.CmdbModelService/CheckUniqueRule",
				},
			},
			{
				Code: "cmdb.model.relation_type",
				Name: "维护关系类型",
				Ops: []string{
					"/cmdb.v1.CmdbModelService/CreateRelationType",
					"/cmdb.v1.CmdbModelService/UpdateRelationType",
					"/cmdb.v1.CmdbModelService/DeleteRelationType",
				},
			},
			{Code: "cmdb.model.export", Name: "导出模型定义", Ops: []string{"/cmdb.v1.CmdbModelService/ExportSchema"}},
			{Code: "cmdb.model.import", Name: "导入模型定义", Ops: []string{"/cmdb.v1.CmdbModelService/ImportSchema"}},
		},
	},
	{
		Code: "cmdb.ci",
		Name: "资源实例",
		DefaultOps: []string{
			"/cmdb.v1.CmdbCIService/ListCIs",
			"/cmdb.v1.CmdbCIService/GetCI",
			"/cmdb.v1.CmdbCIService/ListCIHistory",
			"/cmdb.v1.CmdbCIService/GetCIAt",
			"/cmdb.v1.CmdbCIService/SearchCIs",
			"/k8s.v1.K8sInsightService/LocateHost",
			"/cmdb.v1.CmdbCIService/ListOwnerCandidates",
			"/cmdb.v1.CmdbRelationService/ListRelated",
			"/cmdb.v1.CmdbRelationService/Neighbors",
			"/cmdb.v1.CmdbModelService/ListModels",
			"/cmdb.v1.CmdbModelService/GetModel",
			"/cmdb.v1.CmdbModelService/ListRelationTypes",
			"/cmdb.v1.CmdbModelService/GetModelView",
			"/cmdb.v1.CmdbScopeService/GetMyScope",
			"/cmdb.v1.CmdbInsightService/ListModelGroups",
			"/cmdb.v1.CmdbInsightService/ListFavorites",
			"/cmdb.v1.CmdbInsightService/SetFavorite",
			"/cmdb.v1.CmdbInsightService/ListCIViews",
			"/cmdb.v1.CmdbInsightService/SaveCIView",
			"/cmdb.v1.CmdbInsightService/DeleteCIView",
			"/cmdb.v1.CmdbInsightService/GetOverview",
			"/cmdb.v1.CmdbInsightService/GetQuality",
			"/cmdb.v1.CmdbInsightService/ListEnvs",
			"/cmdb.v1.CmdbInsightService/ListTagSuggestions",
		},
		Elements: []ElementSpec{
			{Code: "cmdb.ci.create", Name: "新建资源", Ops: []string{"/cmdb.v1.CmdbCIService/CreateCI"}},
			{Code: "cmdb.ci.edit", Name: "编辑资源", Ops: []string{"/cmdb.v1.CmdbCIService/UpdateCI", "/cmdb.v1.CmdbCIService/BatchUpdateCIs", "/cmdb.v1.CmdbCIService/UnclaimCI"}},
			{Code: "cmdb.ci.transition", Name: "变更资源状态", Ops: []string{"/cmdb.v1.CmdbCIService/TransitionCI", "/cmdb.v1.CmdbCIService/BatchTransitionCIs"}},
			{Code: "cmdb.ci.delete", Name: "删除资源", Ops: []string{"/cmdb.v1.CmdbCIService/DeleteCI", "/cmdb.v1.CmdbCIService/BatchDeleteCIs", "/cmdb.v1.CmdbCIService/RestoreCI"}},
			// 物理删除回收站里的资源，不可恢复：单独一项，不随「删除资源」授予；预置角色都不带。
			{Code: "cmdb.ci.purge", Name: "彻底删除资源", Ops: []string{"/cmdb.v1.CmdbCIService/PurgeCIs"}},
			{Code: "cmdb.ci.import", Name: "导入资源", Ops: []string{"/cmdb.v1.CmdbCIService/ImportCIs"}},
			{Code: "cmdb.ci.export", Name: "导出资源", Ops: []string{"/cmdb.v1.CmdbCIService/ExportCIs"}},
			{
				Code: "cmdb.ci.link",
				Name: "维护资源关联",
				Ops: []string{
					"/cmdb.v1.CmdbRelationService/LinkCIs",
					"/cmdb.v1.CmdbRelationService/UnlinkCI",
					"/cmdb.v1.CmdbRelationService/MoveCI",
				},
			},
		},
	},
	{
		Code: "cmdb.sync",
		Name: "资源同步",
		DefaultOps: []string{
			"/cmdb.v1.CmdbSyncService/ListSources",
			"/cmdb.v1.CmdbSyncService/GetSource",
			"/cmdb.v1.CmdbSyncService/ListRuns",
			"/cmdb.v1.CmdbSyncService/ListConflicts",
			"/cmdb.v1.CmdbSyncService/ListSyncProviders",
			"/cmdb.v1.CmdbModelService/ListModels",
			"/cmdb.v1.CmdbInsightService/ListEnvs",
		},
		Elements: []ElementSpec{
			{Code: "cmdb.sync.create", Name: "新建采集源", Ops: []string{"/cmdb.v1.CmdbSyncService/CreateSource"}},
			{Code: "cmdb.sync.edit", Name: "编辑采集源", Ops: []string{"/cmdb.v1.CmdbSyncService/UpdateSource", "/cmdb.v1.CmdbSyncService/ClaimConflict"}},
			{Code: "cmdb.sync.delete", Name: "删除采集源", Ops: []string{"/cmdb.v1.CmdbSyncService/DeleteSource"}},
			{Code: "cmdb.sync.trigger", Name: "触发同步", Ops: []string{"/cmdb.v1.CmdbSyncService/TriggerSync"}},
			{
				Code: "cmdb.sync.webhook",
				Name: "管理回调令牌",
				Ops: []string{
					"/cmdb.v1.CmdbSyncService/RotateWebhook",
					"/cmdb.v1.CmdbSyncService/DisableWebhook",
				},
			},
		},
	},
}
