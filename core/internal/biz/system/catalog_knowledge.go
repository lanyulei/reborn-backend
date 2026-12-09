package biz

// 权限目录的一部分：见 catalog.go 的 permissionCatalog（各模块的文件按同一顺序拼接）。

// catalogKnowledge 知识库的菜单与元素。
var catalogKnowledge = []MenuSpec{
	{
		Code: "knowledge",
		Name: "知识库首页",
		// 首页 / 搜索 / 空间与文档浏览 / 版本 / 相关知识 / 检索反馈：进知识库即需要。
		DefaultOps: []string{
			"/knowledge.v1.KnowledgeSpaceService/ListSpaces",
			"/knowledge.v1.KnowledgeSpaceService/GetSpace",
			"/knowledge.v1.KnowledgeService/Search",
			"/knowledge.v1.KnowledgeService/ListDocuments",
			"/knowledge.v1.KnowledgeService/GetDocument",
			"/knowledge.v1.KnowledgeService/ListVersions",
			"/knowledge.v1.KnowledgeService/GetVersion",
			"/knowledge.v1.KnowledgeService/ListRelated",
			"/knowledge.v1.KnowledgeService/GetOverview",
			"/knowledge.v1.KnowledgeService/SubmitSearchFeedback",
		},
		Elements: []ElementSpec{
			{
				Code: "knowledge.write",
				Name: "编写文档",
				Ops: []string{
					"/knowledge.v1.KnowledgeService/CreateDocument",
					"/knowledge.v1.KnowledgeService/UpdateDocument",
					"/knowledge.v1.KnowledgeService/PublishDocument",
					"/knowledge.v1.KnowledgeService/ConfirmDocumentReview",
					"/knowledge.v1.KnowledgeService/AddLink",
					"/knowledge.v1.KnowledgeService/RemoveLink",
					"/knowledge.v1.KnowledgeService/RollbackDocument",
					"/knowledge.v1.KnowledgeIngestService/CreateIngestJob",
					"/knowledge.v1.KnowledgeIngestService/ListIngestJobs",
					"/knowledge.v1.KnowledgeIngestService/RetryIngestJob",
				},
			},
			{
				Code: "knowledge.review",
				Name: "审核文档",
				Ops:  []string{"/knowledge.v1.KnowledgeService/ReviewDocument"},
			},
			{
				Code: "knowledge.archive",
				Name: "归档与恢复文档",
				Ops: []string{
					"/knowledge.v1.KnowledgeService/ArchiveDocument",
					"/knowledge.v1.KnowledgeService/RestoreDocument",
				},
			},
			{
				Code: "knowledge.delete",
				Name: "删除文档",
				Ops:  []string{"/knowledge.v1.KnowledgeService/DeleteDocument"},
			},
			{
				Code: "knowledge.space",
				Name: "管理知识空间",
				Ops: []string{
					"/knowledge.v1.KnowledgeSpaceService/CreateSpace",
					"/knowledge.v1.KnowledgeSpaceService/UpdateSpace",
					"/knowledge.v1.KnowledgeSpaceService/DeleteSpace",
					"/knowledge.v1.KnowledgeSpaceService/GetSpaceAcl",
					"/knowledge.v1.KnowledgeSpaceService/SetSpaceAcl",
				},
			},
		},
	},
	{
		Code: "knowledge.admin",
		Name: "知识库管理",
		DefaultOps: []string{
			"/knowledge.v1.KnowledgeAdminService/GetIndexStatus",
			"/knowledge.v1.KnowledgeAdminService/ListSearchLogs",
			"/knowledge.v1.KnowledgeAdminService/GetStats",
		},
		Elements: []ElementSpec{
			{
				Code: "knowledge.admin.rebuild",
				Name: "重建知识索引",
				Ops:  []string{"/knowledge.v1.KnowledgeAdminService/RebuildIndex"},
			},
		},
	},
}
