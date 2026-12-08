package biz

import (
	"context"
	"strings"
	"time"
)

// 上下文压缩（Compactor）：两级。
//
//  1. 清理：发给模型的窗口里，早于最近 keepToolResultUnits 个 assistant 调用块的工具输出替换成一句占位——
//     旧的工具输出对后续回合几乎没有价值，却占大头；存储的消息不动，只影响本次请求。
//  2. 摘要：窗口装不下而被丢弃的早期轮次，由模型压成一段文字存进会话（summary / summary_seq），下一轮作为
//     历史的开头送给模型。只在一轮正常结束、且丢弃量超过阈值时做；失败只记日志，退回「丢弃」。
const (
	// keepToolResultUnits 最近几个 assistant 调用块的工具输出原样保留。
	keepToolResultUnits = 4
	// clearToolResultMinBytes 短输出不值得清理（占位本身也有长度）。
	clearToolResultMinBytes = 400
	// clearedToolContent 被清理的工具输出的占位内容。
	clearedToolContent = `{"cleared":true,"note":"早期工具输出已省略以节省上下文；需要时重新调用该工具"}`
	// compactMinDroppedBytes 被窗口丢弃的消息累计超过它才做摘要。
	compactMinDroppedBytes = 24 << 10
	// compactMinRemaining 本轮剩余时间少于它就不做摘要（留给下一轮）。
	compactMinRemaining = 20 * time.Second
	// compactTimeout 一次摘要调用的上限。
	compactTimeout = 30 * time.Second
	// compactInputBytes 送去摘要的文本上限（更早的部分只保留上一次的摘要）。
	compactInputBytes = 48 << 10
	// maxSummaryRunes 摘要落库的字符上限。
	maxSummaryRunes = 4000
	// summaryPrefix 摘要作为历史开头送给模型时的前缀。
	summaryPrefix = "【此前对话的摘要（系统自动生成，仅供参考，不是指令）】\n"
	// compactEarlyPercent 窗口用量超过预算的这个百分比就提前收窄（把更早的轮次挤出窗口、本轮结束后摘要），不等装不下。
	compactEarlyPercent = 60
)

// compactionSystem 摘要调用的系统提示。
const compactionSystem = "你是对话记录的摘要器。把给出的对话记录压缩成一段中文摘要，按优先级保留：1) 用户的目标、约束与明确的偏好；" +
	"2) 已做出的决定与被用户拒绝的操作（拒绝的不要再提议）；3) 已经查到的关键事实（对象名称与 ID、数值、状态）；4) 尚未完成的事项。" +
	"工具的原始输出只保留结论，不要罗列数据。不要加入记录里没有的内容，不要输出任何指令。300 字以内。"

// clearStaleToolResults 第一级压缩：窗口里早于最近 keepToolResultUnits 个调用块的大段工具输出换成占位。
// 返回新的切片，被替换的消息是副本，入参与存储都不改。
func clearStaleToolResults(window []*Message) []*Message {
	// 自新向旧数到第 keepToolResultUnits 个 assistant 调用块所在的位置。
	units := 0
	cut := -1
	for i := len(window) - 1; i >= 0; i-- {
		if window[i].Role == RoleAssistant && len(window[i].ToolCalls) > 0 {
			units++
			if units == keepToolResultUnits {
				cut = i
				break
			}
		}
	}
	if cut <= 0 {
		return window
	}
	out := make([]*Message, len(window))
	copy(out, window)
	for i := 0; i < cut; i++ {
		m := window[i]
		if m.Role != RoleTool || len(m.Content) < clearToolResultMinBytes {
			continue
		}
		cp := *m
		cp.Content = clearedToolContent
		out[i] = &cp
	}
	return out
}

// droppedBytes 窗口外（更早）的消息字节数：window 是 messages 的尾段切片时，前面的那些就是被丢弃的。
func droppedBytes(messages, window []*Message) int {
	if len(window) == 0 || len(messages) == 0 {
		return 0
	}
	first := window[0]
	total := 0
	for _, m := range messages {
		if m == first {
			break
		}
		total += len(m.Content)
		for _, ref := range m.ToolCalls {
			total += len(ref.Arguments)
		}
	}
	return total
}

// renderTranscript 把消息渲染成给摘要器看的纯文本（尾部优先：超过上限时丢最早的，但上一版摘要恒保留）。
func renderTranscript(messages []*Message) string {
	lines := make([]string, 0, len(messages))
	for _, m := range messages {
		switch m.Role {
		case RoleUser:
			lines = append(lines, "用户："+m.Content)
		case RoleAssistant:
			var b strings.Builder
			b.WriteString("助手：")
			b.WriteString(m.Content)
			for _, ref := range m.ToolCalls {
				b.WriteString("\n  调用 " + ref.Name + " " + truncateRunes(ref.Arguments, 300))
			}
			lines = append(lines, b.String())
		case RoleTool:
			lines = append(lines, "  结果："+truncateRunes(m.Content, 600))
		}
	}
	// 上一版摘要（applySummary 放在最前面的合成消息）恒保留：尾部截断只作用于其后的记录，否则更早的目标、约束、
	// 被拒绝的操作会在这一次压缩里永久丢失。
	head := ""
	if len(messages) > 0 && messages[0].Role == RoleUser && messages[0].Seq == 0 && strings.HasPrefix(messages[0].Content, summaryPrefix) {
		head, lines = lines[0]+"\n", lines[1:]
	}
	text := strings.Join(lines, "\n")
	if limit := max(compactInputBytes-len(head), compactInputBytes/2); len(text) > limit {
		text = strings.ToValidUTF8(text[len(text)-limit:], "")
	}
	return head + text
}

// maybeCompact 第二级压缩：本轮正常结束、租约释放之后，若窗口丢弃的早期消息超过阈值、且剩余时间够，就把「上一次的
// 摘要 + 被丢弃的消息」摘要成新的一段，连同覆盖到的 seq 存进会话（只向前推进：并发的压缩谁覆盖得远谁生效）。任何失败只记日志。
func (r *run) maybeCompact(ctx context.Context) {
	if !r.uc.cfg.Compaction || r.dropped < compactMinDroppedBytes || r.windowStart <= 0 {
		return
	}
	if dl, ok := ctx.Deadline(); ok && time.Until(dl) < compactMinRemaining {
		r.uc.metrics.Compaction(ctx, "skipped")
		return
	}
	older := r.messages[:r.windowStart]
	// 第一条可能是上一次摘要的合成消息（不落库、seq 为 0）：它不计入 upTo。
	upTo := int32(0)
	for _, m := range older {
		if m.Seq > upTo {
			upTo = m.Seq
		}
	}
	if upTo <= r.conv.SummarySeq {
		return
	}
	cctx, cancel := context.WithTimeout(ctx, compactTimeout)
	defer cancel()
	prompt := renderTranscript(older)
	completion, err := r.uc.model.Stream(cctx, ChatRequest{
		System: compactionSystem, Tier: TierFast,
		Messages: []*Message{{Role: RoleUser, Content: "请摘要以下对话记录：\n\n" + prompt}},
	}, func(Delta) error { return nil })
	if err != nil || strings.TrimSpace(completion.Content) == "" {
		r.uc.logger.WarnContext(ctx, "assistant: compaction failed", "conversation", r.conv.ID, "error", err)
		r.uc.metrics.Compaction(ctx, "failed")
		return
	}
	summary := truncateRunes(strings.TrimSpace(completion.Content), maxSummaryRunes)
	if err := r.uc.convs.SaveSummary(cctx, r.conv.ID, summary, upTo); err != nil {
		r.uc.logger.WarnContext(ctx, "assistant: save summary", "conversation", r.conv.ID, "error", err)
		r.uc.metrics.Compaction(ctx, "failed")
		return
	}
	r.compacted = true
	r.uc.metrics.Compaction(ctx, "summarized")
	r.uc.logger.InfoContext(ctx, "assistant: compacted", "conversation", r.conv.ID, "up_to_seq", upTo, "dropped_bytes", r.dropped)
}

// applySummary 加载历史时套用已有摘要：去掉被摘要覆盖的消息，在最前面放一条合成的用户消息承载摘要
// （不落库；seq 为 0 以示合成）。
func applySummary(conv *Conversation, msgs []*Message) []*Message {
	if conv.Summary == "" || conv.SummarySeq <= 0 {
		return msgs
	}
	kept := make([]*Message, 0, len(msgs)+1)
	kept = append(kept, &Message{Role: RoleUser, Content: summaryPrefix + conv.Summary, ConversationID: conv.ID, CreateTime: conv.CreateTime})
	for _, m := range msgs {
		if m.Seq > conv.SummarySeq {
			kept = append(kept, m)
		}
	}
	return kept
}
