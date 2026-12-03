package service

import "github.com/google/wire"

// ProviderSet is assistant 域 service providers（转发器）。
var ProviderSet = wire.NewSet(NewAssistantService, NewAssistantChatService)
