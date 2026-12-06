package biz

// 权限目录的一部分：见 catalog.go 的 permissionCatalog（各模块的文件按同一顺序拼接）。

// catalogAssistant 智能助手的菜单与元素。
var catalogAssistant = []MenuSpec{
	{
		Code: "assistant",
		Name: "智能助手",
		DefaultOps: []string{
			"/assistant.v1.AssistantChatService/Chat",
			"/assistant.v1.AssistantChatService/Confirm",
			"/assistant.v1.AssistantService/ListConversations",
			"/assistant.v1.AssistantService/ListMessages",
			"/assistant.v1.AssistantService/DeleteConversation",
			"/assistant.v1.AssistantService/Feedback",
		},
	},
}
