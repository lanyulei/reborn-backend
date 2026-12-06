package biz

import (
	"context"
	"encoding/json"
	"strconv"
	"strings"

	"github.com/lanyulei/reborn/backend/kit/aicontract"
)

// 计划清单（内置工具 update_plan）：多步任务开始时模型先列出步骤，每完成一步更新状态。清单始终渲染在系统提示末尾，
// 不随历史窗口与摘要压缩丢失，也随会话持久化——下一轮、中断后的续跑都从清单接着做（天然的检查点）。
const (
	// UpdatePlanName 内置工具名。
	UpdatePlanName = "update_plan"
	// maxPlanSteps 清单步骤数上限；maxPlanTitleRunes 单步标题字符上限。
	maxPlanSteps      = 20
	maxPlanTitleRunes = 120
	// 步骤状态。
	PlanTodo    = "todo"
	PlanDoing   = "doing"
	PlanDone    = "done"
	PlanSkipped = "skipped"
)

// PlanStep 计划清单里的一步。
type PlanStep struct {
	Title  string `json:"title"`
	Status string `json:"status"`
}

// PlanPayload plan 事件载荷（客户端据此展示进度）。
type PlanPayload struct {
	Steps []PlanStep `json:"steps"`
}

// updatePlanSchema 内置工具入参：整组替换。
var updatePlanSchema = json.RawMessage(`{"type":"object","properties":{"steps":{"type":"array","description":"完整的计划清单（整组替换）：按顺序列出步骤，更新时把已完成的标为 done、正在做的标为 doing、放弃的标为 skipped","items":{"type":"object","properties":{"title":{"type":"string","description":"一句话说明这一步做什么"},"status":{"type":"string","enum":["todo","doing","done","skipped"]}},"required":["title","status"],"additionalProperties":false},"maxItems":20}},"required":["steps"],"additionalProperties":false}`)

// updatePlanSpec 内置工具定义（静态；不是写操作，不建审计记录）。
var updatePlanSpec = ToolSpec{
	Name:        UpdatePlanName,
	Module:      "builtin",
	Operation:   builtinOperation + UpdatePlanName,
	Code:        builtinCode,
	Title:       "更新计划清单",
	Description: "需要多步才能完成的任务先用它列出计划（3 步以上的任务都应该先列计划），每完成一步就更新状态；一步一步照计划做，不要跳步、不要重复查询。清单会一直显示在系统提示里，中断后也能接着做。",
	Source:      aicontract.ToolSourceBuiltin,
	Resident:    true,
	InputSchema: updatePlanSchema,
}

// planArguments 解析入参：规整状态、截断标题、去掉空标题；超过上限的步骤丢弃。
func planArguments(arguments string) ([]PlanStep, bool) {
	var args struct {
		Steps []PlanStep `json:"steps"`
	}
	if err := json.Unmarshal([]byte(arguments), &args); err != nil {
		return nil, false
	}
	out := make([]PlanStep, 0, len(args.Steps))
	for _, s := range args.Steps {
		title := truncateRunes(strings.TrimSpace(s.Title), maxPlanTitleRunes)
		if title == "" {
			continue
		}
		switch s.Status {
		case PlanTodo, PlanDoing, PlanDone, PlanSkipped:
		default:
			s.Status = PlanTodo
		}
		out = append(out, PlanStep{Title: title, Status: s.Status})
		if len(out) == maxPlanSteps {
			break
		}
	}
	return out, true
}

// updatePlan 执行内置工具：替换清单、持久化到会话、推送 plan 事件、回灌结果。不涉及业务数据，不建审计记录。
func (r *run) updatePlan(ctx context.Context, ref ToolCallRef) error {
	steps, ok := planArguments(ref.Arguments)
	if ref.Invalid || !ok {
		return r.append(ctx, &Message{Role: RoleTool, Content: toolErrorContent(ToolStatusFailed, invalidArgumentsMessage), ToolCallID: ref.ID})
	}
	r.plan = steps
	raw, _ := json.Marshal(steps)
	if len(steps) == 0 {
		raw = nil
	}
	wctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cleanupTimeout)
	defer cancel()
	if err := r.uc.convs.SavePlan(wctx, r.conv.ID, raw); err != nil {
		r.uc.logger.WarnContext(ctx, "assistant: save plan", "conversation", r.conv.ID, "error", err)
	}
	if err := r.emit(Event{Type: EventPlan, Payload: PlanPayload{Steps: steps}}); err != nil {
		return err
	}
	done := 0
	for _, s := range steps {
		if s.Status == PlanDone || s.Status == PlanSkipped {
			done++
		}
	}
	content, _ := json.Marshal(map[string]any{"ok": true, "total": len(steps), "finished": done, "message": "计划已更新；按清单继续，完成一步更新一步"})
	return r.append(ctx, &Message{Role: RoleTool, Content: string(content), ToolCallID: ref.ID})
}

// loadPlan 从会话恢复清单。
func (r *run) loadPlan() {
	if len(r.conv.Plan) == 0 {
		return
	}
	var steps []PlanStep
	if err := json.Unmarshal(r.conv.Plan, &steps); err == nil {
		r.plan = steps
	}
}

// planText 系统提示末尾的计划清单（空 = 没有计划）。
func planText(steps []PlanStep) string {
	if len(steps) == 0 {
		return ""
	}
	var b strings.Builder
	b.WriteString("\n当前计划清单（用 " + UpdatePlanName + " 更新；全部完成前不要宣称任务已完成）：\n")
	for i, s := range steps {
		mark := "[ ]"
		switch s.Status {
		case PlanDoing:
			mark = "[>]"
		case PlanDone:
			mark = "[x]"
		case PlanSkipped:
			mark = "[-]"
		}
		b.WriteString(mark)
		b.WriteString(" ")
		b.WriteString(strconv.Itoa(i + 1))
		b.WriteString(". ")
		b.WriteString(s.Title)
		b.WriteString("\n")
	}
	return b.String()
}
