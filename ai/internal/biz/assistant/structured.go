package biz

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/google/jsonschema-go/jsonschema"
)

// 结构化结论：自主运行加载了带 output_schema 的技能后，最终回答必须是符合该 schema 的 JSON。不符合时把校验错误
// 回灌一次让模型改；再不符合按失败结束。通过的结论随 done 事件带回（宿主写进运行记录的 result_json），故障域等消费方
// 才能按字段使用，而不是解析一段散文。
const (
	// maxOutputSchemaBytes schema 大小上限；structuredRetryLimit 不符合 schema 时的重试次数。
	maxOutputSchemaBytes = 16 << 10
	structuredRetryLimit = 1
)

// compileOutputSchema 编译技能声明的 schema；非法的返回 nil（只记日志，按自由文本处理）。
func compileOutputSchema(raw json.RawMessage) (*jsonschema.Resolved, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	if len(raw) > maxOutputSchemaBytes {
		return nil, fmt.Errorf("output schema exceeds %d bytes", maxOutputSchemaBytes)
	}
	var schema jsonschema.Schema
	if err := json.Unmarshal(raw, &schema); err != nil {
		return nil, fmt.Errorf("decode output schema: %w", err)
	}
	resolved, err := schema.Resolve(nil)
	if err != nil {
		return nil, fmt.Errorf("resolve output schema: %w", err)
	}
	return resolved, nil
}

// extractJSON 从模型回答里取出 JSON：整段是 JSON 直接用；否则取第一个 ```json 代码块或首个 { 到末尾 } 的片段。
func extractJSON(text string) (json.RawMessage, bool) {
	s := strings.TrimSpace(text)
	if json.Valid([]byte(s)) {
		return json.RawMessage(s), true
	}
	if i := strings.Index(s, "```json"); i >= 0 {
		rest := s[i+len("```json"):]
		if j := strings.Index(rest, "```"); j >= 0 {
			candidate := strings.TrimSpace(rest[:j])
			if json.Valid([]byte(candidate)) {
				return json.RawMessage(candidate), true
			}
		}
	}
	start, end := strings.Index(s, "{"), strings.LastIndex(s, "}")
	if start >= 0 && end > start {
		candidate := s[start : end+1]
		if json.Valid([]byte(candidate)) {
			return json.RawMessage(candidate), true
		}
	}
	return nil, false
}

// validateStructured 校验回答是否符合 schema；返回解析出的 JSON 或错误说明。
func (r *run) validateStructured(text string) (json.RawMessage, string) {
	raw, ok := extractJSON(text)
	if !ok {
		return nil, "回答不是合法的 JSON"
	}
	var value any
	if err := json.Unmarshal(raw, &value); err != nil {
		return nil, "回答不是合法的 JSON"
	}
	if err := r.outputSchema.Validate(value); err != nil {
		return nil, truncateRunes(err.Error(), 500)
	}
	return raw, ""
}

// structuredRetryMessage 不符合 schema 时回灌模型的要求。
func structuredRetryMessage(problem string) string {
	return "结论不符合要求的 JSON Schema（" + problem + "）。请只输出一个符合 schema 的 JSON 对象，不要任何其它文字。"
}

// structuredInstruction 系统提示里的结构化要求。
func structuredInstruction(raw json.RawMessage) string {
	return "\n本次任务的最终回答必须是一个符合下面 JSON Schema 的 JSON 对象（不要 Markdown、不要解释文字）：\n<output_schema>\n" +
		truncateRunes(string(raw), maxOutputSchemaBytes) + "\n</output_schema>\n"
}

var _ = context.Background
