package biz

import (
	bizknowledge "github.com/lanyulei/reborn/backend/core/internal/biz/knowledge"
	bizmonitor "github.com/lanyulei/reborn/backend/core/internal/biz/monitor"
)

// NewKnowledgeSummarizer 知识库的 AI 摘要复用监控域的文本摘要适配器（同一模型客户端、同一并发名额）：
// 两个接口的方法集相同，直接转型。角色目录见 ports_system.go（NewRoleDirectories）。
func NewKnowledgeSummarizer(s bizmonitor.Summarizer) bizknowledge.Summarizer { return s }
