package biz

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"unicode/utf8"

	"github.com/lanyulei/reborn/backend/kit/aicontract"
)

// 大结果外置：工具输出超过回灌上限时，完整内容（已脱敏）存进审计记录的 output_full，回灌给模型的只是一段预览与读取
// 提示；模型需要时用内置工具 read_result 按偏移分页读取。原始数据不进上下文，上下文不被一次查询撑爆。
const (
	// ReadResultName 内置工具名。
	ReadResultName = "read_result"
	// maxFullOutputBytes 外置保存的上限（再大也不存：MCP 结果本身 ≤ 1MiB，平台接口更小）。
	maxFullOutputBytes = 1 << 20
	// readResultMaxBytes 单次读取的字节上限；readResultDefaultBytes 缺省读取长度。
	readResultMaxBytes     = 8 << 10
	readResultDefaultBytes = 4 << 10
	// fullOutputPreviewBytes 回灌预览的长度。
	fullOutputPreviewBytes = 1024
)

// readResultSchema 内置工具入参。
var readResultSchema = json.RawMessage(`{"type":"object","properties":{"tool_call_id":{"type":"string","description":"被截断的工具调用的 tool_call_id（截断提示里给出）"},"offset":{"type":"integer","description":"从第几个字节开始读（缺省 0）","minimum":0},"limit":{"type":"integer","description":"读多少字节（缺省 4096，最多 8192）","minimum":1,"maximum":8192}},"required":["tool_call_id"],"additionalProperties":false}`)

// readResultSpec 内置工具定义（静态；读的是本会话自己的审计记录，不建新审计记录）。
var readResultSpec = ToolSpec{
	Name:        ReadResultName,
	Module:      "builtin",
	Operation:   builtinOperation + ReadResultName,
	Code:        builtinCode,
	Title:       "读取被截断的工具结果",
	Description: "工具结果过长被截断时，按字节偏移分页读取完整内容。先从预览判断需不需要读，只读需要的那一段；能用更精确的查询条件时优先重新查询。",
	Source:      aicontract.ToolSourceBuiltin,
	Resident:    true,
	InputSchema: readResultSchema,
}

// stepToolOutputBudget 模型一步发出的全部工具调用合计回灌的字节上限。单条上限是 maxToolOutputBytes，但一步可以
// 并行发出十几二十个读调用：合计几百 KB 的结果属于「最新一个单位」，窗口预算裁不掉，模型接口会直接拒绝这一轮。
// 超出后的结果只回灌预览（完整内容照常保存，read_result 可读）。
const stepToolOutputBudget = 128 << 10

// outputLimit 本步剩余预算下，下一条工具结果原样回灌的上限（不低于两倍预览长度：小结果不值得外置）。
func (r *run) outputLimit() int {
	return max(min(maxToolOutputBytes, stepToolOutputBudget-r.stepOutputBytes), 2*fullOutputPreviewBytes)
}

// externalizeOutput 回灌前的处理：超过 limit 的输出保存完整内容、返回预览。调用方已脱敏。
func externalizeOutput(tc *ToolCall, raw json.RawMessage, limit int) json.RawMessage {
	if len(raw) <= limit {
		return raw
	}
	full := raw
	if len(full) > maxFullOutputBytes {
		full = json.RawMessage(strings.ToValidUTF8(string(full[:maxFullOutputBytes]), ""))
	}
	tc.FullOutput = full
	preview := map[string]any{
		"truncated":    true,
		"tool_call_id": tc.ID,
		"total_bytes":  len(raw),
		"preview":      strings.ToValidUTF8(string(raw[:fullOutputPreviewBytes]), ""),
		"message":      fmt.Sprintf("结果共 %d 字节，已保存；需要时用 %s 按偏移读取，或缩小查询条件后重试", len(raw), ReadResultName),
	}
	out, _ := json.Marshal(preview)
	return out
}

// readResultArgs 入参。
type readResultArgs struct {
	ToolCallID string `json:"tool_call_id"`
	Offset     int    `json:"offset"`
	Limit      int    `json:"limit"`
}

// readResult 执行内置工具：从本会话的审计记录取完整输出的一段回灌。
func (r *run) readResult(ctx context.Context, ref ToolCallRef) error {
	var args readResultArgs
	if ref.Invalid || json.Unmarshal([]byte(ref.Arguments), &args) != nil || args.ToolCallID == "" {
		return r.append(ctx, &Message{Role: RoleTool, Content: toolErrorContent(ToolStatusFailed, invalidArgumentsMessage), ToolCallID: ref.ID})
	}
	if args.Limit <= 0 || args.Limit > readResultMaxBytes {
		if args.Limit <= 0 {
			args.Limit = readResultDefaultBytes
		} else {
			args.Limit = readResultMaxBytes
		}
	}
	if args.Offset < 0 {
		args.Offset = 0
	}
	full, err := r.uc.calls.GetOutput(ctx, args.ToolCallID, r.conv.ID)
	if err != nil || len(full) == 0 {
		return r.append(ctx, &Message{Role: RoleTool, Content: toolErrorContent(ToolStatusFailed, "没有这条工具调用的完整结果（只有本会话内被截断的结果可读）"), ToolCallID: ref.ID})
	}
	if args.Offset >= len(full) {
		content, _ := json.Marshal(map[string]any{"tool_call_id": args.ToolCallID, "offset": args.Offset, "total_bytes": len(full), "data": "", "eof": true})
		return r.append(ctx, &Message{Role: RoleTool, Content: string(content), ToolCallID: ref.ID})
	}
	end := min(args.Offset+args.Limit, len(full))
	// 不切断 UTF-8 字符。
	for end < len(full) && !utf8.RuneStart(full[end]) {
		end++
	}
	chunk := strings.ToValidUTF8(string(full[args.Offset:end]), "")
	content, _ := json.Marshal(map[string]any{
		"tool_call_id": args.ToolCallID, "offset": args.Offset, "next_offset": end, "total_bytes": len(full), "eof": end >= len(full), "data": chunk,
	})
	return r.append(ctx, &Message{Role: RoleTool, Content: string(content), ToolCallID: ref.ID})
}
