package service

import "github.com/google/wire"

// ProviderSet is assistant 域 service providers（工具目录由 core 下发，见 data/core）。
var ProviderSet = wire.NewSet(NewAssistantService, NewAssistantChatService)
