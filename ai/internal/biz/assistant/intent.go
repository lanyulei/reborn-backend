package biz

import (
	"context"
	"strings"
	"time"
)

// 写操作的执行说明：写工具挂起等确认之前，让模型用一句话说明「将对哪个对象做什么、依据是什么」。审批人看到的是有依据的
// 说明而不是裸参数；说明随审计记录保存。走快速档模型，失败不阻断（说明为空照常挂起）。
const (
	// intentTimeout 一次说明生成的上限；intentMaxRunes 说明长度上限（与列宽一致）。
	intentTimeout  = 15 * time.Second
	intentMaxRunes = 500
	// intentContextMessages 送去生成说明的最近消息条数。
	intentContextMessages = 12
	intentSystem          = "你是操作审批的助理。根据对话记录和即将执行的工具调用，用一句中文说明：将对哪个对象（名称 / ID）做什么操作，依据是对话里的哪条信息。" +
		"只陈述事实，不要建议、不要解释工具，不超过 120 字；信息不足时写明「依据不足」。"
)

// summarizeIntent 生成执行说明；任何失败返回空串（只记日志）。
func (r *run) summarizeIntent(ctx context.Context, tc *ToolCall) string {
	if dl, ok := ctx.Deadline(); ok && time.Until(dl) < intentTimeout {
		return ""
	}
	ictx, cancel := context.WithTimeout(ctx, intentTimeout)
	defer cancel()
	var b strings.Builder
	b.WriteString("对话记录（最近）：\n")
	b.WriteString(renderTranscript(tailMessages(r.messages, intentContextMessages)))
	if text := planText(r.plan); text != "" {
		b.WriteString("\n")
		b.WriteString(text)
	}
	b.WriteString("\n\n即将执行的操作：")
	b.WriteString(tc.Title)
	b.WriteString("（")
	b.WriteString(tc.ToolName)
	b.WriteString("）\n参数：")
	b.WriteString(truncateRunes(string(tc.Input), 1200))
	completion, err := r.uc.model.Stream(ictx, ChatRequest{
		System: intentSystem, Tier: TierFast,
		Messages: []*Message{{Role: RoleUser, Content: b.String()}},
	}, func(Delta) error { return nil })
	if err != nil {
		r.uc.logger.WarnContext(ctx, "assistant: summarize intent failed", "tool", tc.ToolName, "error", err)
		return ""
	}
	r.uc.metrics.ModelStep(ctx, completion.PromptTokens, completion.CompletionTokens)
	r.promptTokens += completion.PromptTokens
	r.completionTokens += completion.CompletionTokens
	return truncateRunes(strings.TrimSpace(strings.ReplaceAll(completion.Content, "\n", " ")), intentMaxRunes)
}

// tailMessages 最后 n 条消息。
func tailMessages(msgs []*Message, n int) []*Message {
	if len(msgs) <= n {
		return msgs
	}
	return msgs[len(msgs)-n:]
}
