package biz

import (
	bizaiplane "github.com/lanyulei/reborn/backend/core/internal/biz/aiplane"
	bizcicd "github.com/lanyulei/reborn/backend/core/internal/biz/cicd"
)

// 持续交付域 → AI 网关域：cicd 定义的窄接口 Advisor 用 aiplane 的一次性补全实现（单向依赖 cicd → aiplane；
// 与监控 / 故障域的摘要适配器同一模式，purpose 由 cicd 用例按场景给出：cicd.generate / cicd.explain）。

// NewCicdAdvisor 构造 AI 辅助适配器。
func NewCicdAdvisor(uc *bizaiplane.Completer) bizcicd.Advisor { return uc }
