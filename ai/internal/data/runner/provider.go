package data

import (
	"github.com/google/wire"

	bizassistant "github.com/lanyulei/reborn/backend/ai/internal/biz/assistant"
	"github.com/lanyulei/reborn/backend/ai/internal/biz/runner"
)

// ProviderSet is 自主运行（编排层）的 data providers：运行队列与跟进事项。
var ProviderSet = wire.NewSet(
	NewRunStore, NewFollowupStore,
	wire.Bind(new(runner.Store), new(*runStore)),
	wire.Bind(new(bizassistant.FollowupStore), new(*followupStore)),
)
