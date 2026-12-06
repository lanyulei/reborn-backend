package biz

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"unicode/utf8"
)

// 技能蒸馏：从一次成功的自主运行轨迹（任务、工具调用序列、结论）让模型总结出一份技能草稿——处置手册的雏形。草稿停用、
// 来源 distilled、记下来源运行；管理员复核改写后启用。这是「跑过的任务沉淀成能力」的入口，不自动生效。
const (
	// distillPurpose 一次性补全的用途标签（预算与指标按用途计）。
	distillPurpose = "agent.skill.distill"
	// distillMaxTranscriptRunes 送去总结的轨迹上限；distillMaxOutputBytes 模型输出上限。
	distillMaxTranscriptRunes = 24000
	distillMaxOutputBytes     = 64 << 10
	// SkillSourceManual / SkillSourceDistilled 技能来源。
	SkillSourceManual    = "manual"
	SkillSourceDistilled = "distilled"
	distillSystem        = "你是运维知识工程师。根据一次 AI 自主运行的完整轨迹（任务、按顺序调用的工具及其要点、最终结论），" +
		"把它总结成一份可复用的处置手册（技能）。要求：只写可以复用的步骤与判断依据，不要写这次的具体数值；" +
		"步骤里引用工具时用工具名；语言简洁。只输出一个 JSON 对象，字段：name（小写字母开头，只含小写字母 / 数字 / 下划线，2-40 字符，英文）、" +
		"title（中文标题，≤ 30 字）、description（一句话说明适用场景，≤ 120 字）、body（Markdown 正文：适用场景、前置检查、步骤、结论怎么写）、" +
		"tools（用到的工具名数组）。不要输出任何其它文字。"
)

// SkillCompleter 跨域窄接口：一次性补全（AI 网关域 Completer）。
type SkillCompleter interface {
	Complete(ctx context.Context, purpose, system, prompt string, maxBytes int) (string, error)
}

// DistillDeps 蒸馏用例的依赖。
type DistillDeps struct {
	Runs      *RunUsecase
	Skills    *SkillUsecase
	Completer SkillCompleter
}

// DistillUsecase 技能蒸馏。
type DistillUsecase struct {
	d *DistillDeps
}

// NewDistillUsecase new a DistillUsecase（Completer 为 nil 时蒸馏接口返回不可用）。
func NewDistillUsecase(d *DistillDeps) (*DistillUsecase, error) {
	if d.Runs == nil || d.Skills == nil {
		return nil, fmt.Errorf("distill usecase: Runs and Skills are required")
	}
	return &DistillUsecase{d: d}, nil
}

// distilledSkill 模型输出的草稿。
type distilledSkill struct {
	Name        string   `json:"name"`
	Title       string   `json:"title"`
	Description string   `json:"description"`
	Body        string   `json:"body"`
	Tools       []string `json:"tools"`
}

var distilledNamePattern = regexp.MustCompile(`^[a-z][a-z0-9_]{1,39}$`)

// Distill 从运行蒸馏技能草稿：运行须已成功；草稿停用；名字冲突时加序号。
func (uc *DistillUsecase) Distill(ctx context.Context, runID string) (*Skill, error) {
	if uc.d.Completer == nil {
		return nil, agentInvalidf("AI completion is not available")
	}
	run, err := uc.d.Runs.Get(ctx, runID)
	if err != nil {
		return nil, err
	}
	if run.Status != RunSucceeded {
		return nil, agentInvalidf("only succeeded runs can be distilled")
	}
	messages, err := uc.d.Runs.Messages(ctx, runID)
	if err != nil {
		return nil, err
	}
	transcript := renderRunTranscript(run, messages)
	if strings.TrimSpace(transcript) == "" {
		return nil, agentInvalidf("run has no conversation to distill")
	}
	raw, err := uc.d.Completer.Complete(ctx, distillPurpose, distillSystem, transcript, distillMaxOutputBytes)
	if err != nil {
		return nil, err
	}
	draft, err := parseDistilled(raw)
	if err != nil {
		return nil, agentInvalidf("model output is not a valid skill draft: %v", err)
	}
	body := "> 由运行 " + run.ID + " 蒸馏生成，启用前请复核。\n\n" + draft.Body
	// 模型写出的工具名只保留目录里真实存在的（它可能把工具名写错或臆造）。
	draft.Tools = uc.d.Skills.knownTools(draft.Tools)
	name := draft.Name
	for i := 1; ; i++ {
		skill, err := uc.d.Skills.Create(ctx, SkillInput{
			Name: name, Title: draft.Title, Description: draft.Description, Body: body, Tools: draft.Tools,
			Enabled: false, Source: SkillSourceDistilled, OriginRunID: run.ID,
		})
		if err == nil {
			return skill, nil
		}
		if !errors.Is(err, ErrSkillNameExists) || i >= 20 {
			return nil, err
		}
		name = fmt.Sprintf("%s_%d", draft.Name, i+1)
	}
}

// renderRunTranscript 运行轨迹的文本：任务、每条消息的要点（工具调用名与截断的入参、结果状态）、结论。
func renderRunTranscript(run *Run, messages []RunMessage) string {
	var b strings.Builder
	b.WriteString("任务：")
	b.WriteString(run.Prompt)
	b.WriteString("\n\n轨迹：\n")
	for _, m := range messages {
		switch m.Role {
		case "user":
			b.WriteString("- 用户：" + clip(m.Content, 400) + "\n")
		default:
			if strings.TrimSpace(m.Content) != "" {
				b.WriteString("- 助手：" + clip(m.Content, 600) + "\n")
			}
			for _, tc := range m.ToolCalls {
				b.WriteString("  - 调用 " + tc.ToolName + "（" + tc.Status + "）入参 " + clip(tc.Input, 300))
				if tc.Error != "" {
					b.WriteString(" 错误：" + clip(tc.Error, 200))
				}
				b.WriteString("\n")
			}
		}
	}
	if run.Result != "" {
		b.WriteString("\n结论：")
		b.WriteString(clip(run.Result, 2000))
	}
	text := b.String()
	if utf8.RuneCountInString(text) > distillMaxTranscriptRunes {
		rs := []rune(text)
		text = string(rs[:distillMaxTranscriptRunes]) + "\n…（轨迹过长已截断）"
	}
	return text
}

func clip(s string, n int) string {
	s = strings.TrimSpace(s)
	if utf8.RuneCountInString(s) <= n {
		return s
	}
	return string([]rune(s)[:n]) + "…"
}

// parseDistilled 解析模型输出（容忍 ```json 包裹）并校验。
func parseDistilled(raw string) (*distilledSkill, error) {
	s := strings.TrimSpace(raw)
	if i := strings.Index(s, "```json"); i >= 0 {
		s = s[i+len("```json"):]
		if j := strings.Index(s, "```"); j >= 0 {
			s = s[:j]
		}
	} else if i := strings.Index(s, "{"); i > 0 {
		s = s[i:]
		if j := strings.LastIndex(s, "}"); j >= 0 {
			s = s[:j+1]
		}
	}
	var d distilledSkill
	if err := json.Unmarshal([]byte(strings.TrimSpace(s)), &d); err != nil {
		return nil, err
	}
	d.Name = strings.ToLower(strings.TrimSpace(d.Name))
	if !distilledNamePattern.MatchString(d.Name) {
		return nil, fmt.Errorf("name %q is invalid", d.Name)
	}
	if strings.TrimSpace(d.Title) == "" || strings.TrimSpace(d.Description) == "" || strings.TrimSpace(d.Body) == "" {
		return nil, fmt.Errorf("title, description and body are required")
	}
	d.Title, d.Description = clip(d.Title, maxSkillTitleLen), clip(d.Description, maxSkillDescriptionLen)
	if len(d.Tools) > 32 {
		d.Tools = d.Tools[:32]
	}
	return &d, nil
}
