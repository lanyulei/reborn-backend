package biz_test

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	biz "github.com/lanyulei/reborn/backend/ai/internal/biz/assistant"
	"github.com/lanyulei/reborn/backend/kit/aicontract"
)

// fakeMCP biz.MCPTools 的桩：按服务名给工具，记录调用。
type fakeMCP struct {
	tools  map[string][]biz.ToolSpec
	calls  []string
	result *biz.InvokeResult
	err    error
}

func (f *fakeMCP) Tools(_ context.Context, servers []string) ([]biz.ToolSpec, error) {
	if f.err != nil {
		return nil, f.err
	}
	var out []biz.ToolSpec
	for _, s := range servers {
		out = append(out, f.tools[s]...)
	}
	return out, nil
}

func (f *fakeMCP) Invoke(_ context.Context, spec biz.ToolSpec, _ json.RawMessage, _ string) (*biz.InvokeResult, error) {
	f.calls = append(f.calls, spec.Name)
	return f.result, nil
}

func mcpSpec(server, tool string, write bool) biz.ToolSpec {
	return biz.ToolSpec{
		Name: aicontract.MCPToolName(server, tool), Module: "mcp", Operation: "mcp/" + server + "/" + tool, Code: aicontract.ToolSourceMCP,
		Title: tool, Description: "d", Write: write, Source: aicontract.ToolSourceMCP, External: true, InputSchema: json.RawMessage(`{"type":"object"}`),
	}
}

// MCP 工具只在运行规格放行的服务上出现；读工具直接经 MCP 执行器执行，输出按外部数据包装；之后的写操作（平台的也一样）
// 强制人工确认；没放行的服务其工具对模型等同不存在。
func TestMCP_ToolsGatedBySpecAndTainting(t *testing.T) {
	t.Parallel()
	h := newRunHarness()
	mcpFake := &fakeMCP{tools: map[string][]biz.ToolSpec{
		"demo":  {mcpSpec("demo", "search", false), mcpSpec("demo", "create", true)},
		"other": {mcpSpec("other", "x", false)},
	}, result: &biz.InvokeResult{StatusCode: 200, Body: json.RawMessage(`{"hits":[{"id":1}],"api_key":"zzz"}`)}}
	h.mcp = mcpFake
	h.rebuild(h.model)

	// 没有放行任何服务：模型看不到 MCP 工具，调用也不执行。
	h.model.Call("c1", aicontract.MCPToolName("demo", "search"), map[string]any{}).Reply("没有这个工具")
	if err := h.run(context.Background(), biz.RunInput{Content: "搜"}); err != nil {
		t.Fatal(err)
	}
	if len(mcpFake.calls) != 0 || !strings.Contains(h.lastToolMessage(t).Content, "未知工具") {
		t.Fatalf("ungated mcp tool must not run: calls = %v", mcpFake.calls)
	}

	// 放行 demo：工具出现在定义里；读工具执行、输出包装；接着的平台写操作要确认，原因是读过外部数据。
	h2 := newRunHarness()
	h2.mcp = mcpFake
	h2.rebuild(h2.model)
	h2.model.Call("c1", aicontract.MCPToolName("demo", "search"), map[string]any{"q": "x"}).Call("c2", "T_Write", map[string]any{"name": "x"})
	spec := &biz.RunSpec{MCPServers: []string{"demo"}}
	if err := h2.run(context.Background(), biz.RunInput{Content: "搜后改", Spec: spec}); err != nil {
		t.Fatal(err)
	}
	offered := h2.model.Requests()[0].Tools
	names := make([]string, 0, len(offered))
	for _, tl := range offered {
		names = append(names, tl.Name)
	}
	joined := strings.Join(names, ",")
	if !strings.Contains(joined, "mcp__demo__search") || !strings.Contains(joined, "mcp__demo__create") || strings.Contains(joined, "mcp__other__x") {
		t.Fatalf("offered tools = %v", names)
	}
	if len(mcpFake.calls) != 1 || mcpFake.calls[0] != "mcp__demo__search" {
		t.Fatalf("mcp calls = %v", mcpFake.calls)
	}
	// 外部输出：包装、脱敏。
	var wrapped struct {
		Source string         `json:"source"`
		Data   map[string]any `json:"data"`
	}
	msgs := h2.model.Requests()[1].Messages
	var toolMsg string
	for _, m := range msgs {
		if m.Role == biz.RoleTool {
			toolMsg = m.Content
		}
	}
	if err := json.Unmarshal([]byte(toolMsg), &wrapped); err != nil || wrapped.Source != "external" || wrapped.Data["api_key"] != "***" {
		t.Fatalf("external output = %s", toolMsg)
	}
	confirm := h2.find(biz.EventToolConfirmRequired)
	if confirm == nil || len(h2.invoker.calls) != 0 {
		t.Fatal("platform write after external read must wait for confirmation")
	}
	// MCP 写工具同样要确认。
	h2.model.Call("c3", aicontract.MCPToolName("demo", "create"), map[string]any{"name": "x"})
	if err := h2.run(context.Background(), biz.RunInput{ConversationID: h2.conversationID(t), Content: "再建一个", Spec: spec}); err != nil {
		t.Fatal(err)
	}
	if len(mcpFake.calls) != 1 || h2.find(biz.EventToolConfirmRequired) == nil {
		t.Fatalf("mcp write must wait for confirmation, calls = %v", mcpFake.calls)
	}
}

// MCP 来源不可用（取工具失败）：对话照常进行，只是没有 MCP 工具。
func TestMCP_SourceFailureDegrades(t *testing.T) {
	t.Parallel()
	h := newRunHarness()
	h.mcp = &fakeMCP{err: context.DeadlineExceeded}
	h.rebuild(h.model)
	h.model.Reply("好")
	if err := h.run(context.Background(), biz.RunInput{Content: "hi", Spec: &biz.RunSpec{MCPServers: []string{"demo"}}}); err != nil {
		t.Fatal(err)
	}
	for _, tl := range h.model.Requests()[0].Tools {
		if strings.HasPrefix(tl.Name, aicontract.MCPToolPrefix) {
			t.Fatal("no mcp tools expected when the source fails")
		}
	}
}

// 工具名派生：前缀、规整、截断；两边共用同一函数。
func TestMCPToolName(t *testing.T) {
	t.Parallel()
	if got := aicontract.MCPToolName("demo", "list.items"); got != "mcp__demo__list_items" {
		t.Fatalf("MCPToolName = %q", got)
	}
	if got := aicontract.MCPToolName("s", strings.Repeat("a", 100)); len(got) != aicontract.MaxToolNameLen {
		t.Fatalf("len = %d", len(got))
	}
	if got := aicontract.MCPToolName("s", "中文"); got != "mcp__s________" {
		t.Fatalf("MCPToolName(中文) = %q", got)
	}
}
