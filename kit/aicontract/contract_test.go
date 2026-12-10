package aicontract

import (
	"encoding/json"
	"sort"
	"strings"
	"testing"
)

func TestEnvelopeRoundTrip(t *testing.T) {
	in := Envelope{Request: json.RawMessage(`{"conversationId":"c1"}`), Delegated: "tok", AllowedTools: []string{"A_B"}, CatalogVersion: "v1", Actor: &Actor{Username: "u", IsAdmin: true}, Context: &ContextText{Module: "incident", Text: "t"}}
	raw, err := json.Marshal(in)
	if err != nil {
		t.Fatal(err)
	}
	var out Envelope
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatal(err)
	}
	if string(out.Request) != string(in.Request) || out.Delegated != "tok" || out.Actor == nil || !out.Actor.IsAdmin || out.Context.Module != "incident" {
		t.Fatalf("round trip = %+v", out)
	}
}

func TestRoutes(t *testing.T) {
	for _, p := range []string{InternalOpPath, InternalStreamPath} {
		if !strings.HasPrefix(p, "/internal/v1/ai/") || !strings.HasSuffix(p, "/") {
			t.Fatalf("bad route %q", p)
		}
	}
	for _, p := range []string{PlaneToolCatalogPath, PlaneActorPath} {
		if !strings.HasPrefix(p, PlanePrefix) || strings.HasSuffix(p, "/") {
			t.Fatalf("bad plane route %q", p)
		}
	}
}

// 自动放行的口径：只有点名清单里的追加性写操作；关闭 / 批准 / 删除 / 批量 / 外部来源 / 读操作一律不行。
func TestAutoApprovable(t *testing.T) {
	t.Parallel()
	cases := []struct {
		spec ToolSpec
		want bool
	}{
		{ToolSpec{Name: "MonitorAlertService_AckAlert", Write: true, HTTPMethod: "POST"}, true},
		{ToolSpec{Name: "IncidentProposalService_CreateProposal", Write: true, HTTPMethod: "POST"}, true},
		{ToolSpec{Name: "TicketService_CreateTicket", Write: true, HTTPMethod: "POST", Source: ToolSourcePlatform}, true},
		{ToolSpec{Name: "MonitorAlertService_GetAlert", HTTPMethod: "GET"}, false},
		{ToolSpec{Name: "MonitorAlertService_BatchCloseAlerts", Write: true, HTTPMethod: "POST"}, false},
		{ToolSpec{Name: "KnowledgeService_DeleteDocument", Write: true, HTTPMethod: "DELETE"}, false},
		{ToolSpec{Name: "KnowledgeService_RollbackDocument", Write: true, HTTPMethod: "POST"}, false},
		{ToolSpec{Name: "IncidentService_AddComment", Write: true, HTTPMethod: "DELETE"}, false},
		{ToolSpec{Name: "IncidentService_TransitionIncident", Write: true, HTTPMethod: "POST"}, false},
		{ToolSpec{Name: "IncidentProposalService_DecideProposal", Write: true, HTTPMethod: "POST"}, false},
		{ToolSpec{Name: "MonitorAlertService_CloseAlert", Write: true, HTTPMethod: "POST"}, false},
		{ToolSpec{Name: "KnowledgeService_PublishDocument", Write: true, HTTPMethod: "POST"}, false},
		{ToolSpec{Name: "UserService_BindUserRoles", Write: true, HTTPMethod: "PUT"}, false},
		{ToolSpec{Name: "MonitorRuleService_UpdateRule", Write: true, HTTPMethod: "PUT"}, false},
		{ToolSpec{Name: "JobExecutionService_SubmitJobExecution", Write: true, HTTPMethod: "POST"}, false},
		{ToolSpec{Name: "mcp__x__TicketService_CreateTicket", Write: true, HTTPMethod: "POST", Source: ToolSourceMCP, External: true}, false},
		{ToolSpec{Name: "TicketService_CreateTicket", Write: true, HTTPMethod: "POST", External: true}, false},
		{ToolSpec{Name: "noseparator", Write: true, HTTPMethod: "POST"}, false},
	}
	for _, c := range cases {
		if got := AutoApprovable(c.spec); got != c.want {
			t.Errorf("AutoApprovable(%s) = %v, want %v", c.spec.Name, got, c.want)
		}
	}
	names := AutoApprovableTools()
	if len(names) != 14 || !sort.StringsAreSorted(names) {
		t.Fatalf("AutoApprovableTools = %v", names)
	}
}

// 跟进链上的位置：只有序号小于上限、上限不超过硬顶、带着链的起点时才能再登记。
func TestFollowupSpecCanSchedule(t *testing.T) {
	t.Parallel()
	cases := []struct {
		spec *FollowupSpec
		want bool
	}{
		{nil, false},
		{&FollowupSpec{Seq: 0, Max: 3, RootRunID: "r"}, true},
		{&FollowupSpec{Seq: 2, Max: 3, RootRunID: "r"}, true},
		{&FollowupSpec{Seq: 3, Max: 3, RootRunID: "r"}, false},
		{&FollowupSpec{Seq: 0, Max: 0, RootRunID: "r"}, false},
		{&FollowupSpec{Seq: 0, Max: 3}, false},
		{&FollowupSpec{Seq: 0, Max: FollowupMaxPerChain + 1, RootRunID: "r"}, false},
	}
	for i, c := range cases {
		if got := c.spec.CanSchedule(); got != c.want {
			t.Errorf("case %d: CanSchedule = %v, want %v", i, got, c.want)
		}
	}
}

// 用户内容的口径：点名清单里的平台读工具，或目录里标了 UserContent 的平台读工具；写工具、MCP / 内置工具、清单外的不算。
func TestReturnsUserContent(t *testing.T) {
	t.Parallel()
	cases := []struct {
		spec ToolSpec
		want bool
	}{
		{ToolSpec{Name: "TicketService_GetTicket", HTTPMethod: "GET"}, true},
		{ToolSpec{Name: "TicketService_ListTicketComments", HTTPMethod: "GET", Source: ToolSourcePlatform}, true},
		{ToolSpec{Name: "IncidentService_ListTimeline", HTTPMethod: "GET"}, true},
		{ToolSpec{Name: "KnowledgeService_Search", HTTPMethod: "POST"}, true},
		{ToolSpec{Name: "KnowledgeService_GetDocument", HTTPMethod: "GET"}, true},
		// 目录显式标注的（清单之外，新版 core 追加）：照样算。
		{ToolSpec{Name: "SomeService_GetNote", HTTPMethod: "GET", UserContent: true}, true},
		// 清单外的读工具：不算。
		{ToolSpec{Name: "TicketService_ListTickets", HTTPMethod: "GET"}, false},
		{ToolSpec{Name: "MonitorAlertService_ListAlerts", HTTPMethod: "GET"}, false},
		{ToolSpec{Name: "CmdbCIService_SearchCIs", HTTPMethod: "GET"}, false},
		// 写工具、非平台来源：不算（MCP 另按 External 处理）。
		{ToolSpec{Name: "TicketService_GetTicket", HTTPMethod: "POST", Write: true}, false},
		{ToolSpec{Name: "TicketService_GetTicket", Source: ToolSourceMCP, External: true}, false},
		{ToolSpec{Name: "TicketService_GetTicket", Source: ToolSourceBuiltin}, false},
	}
	for _, c := range cases {
		if got := ReturnsUserContent(c.spec); got != c.want {
			t.Errorf("ReturnsUserContent(%s, source=%q, write=%v) = %v, want %v", c.spec.Name, c.spec.Source, c.spec.Write, got, c.want)
		}
	}
	names := UserContentTools()
	if len(names) == 0 || !sort.StringsAreSorted(names) {
		t.Fatalf("UserContentTools() = %v, want a non-empty sorted list", names)
	}
	for _, n := range names {
		if !UserContentTool(n) {
			t.Errorf("UserContentTool(%q) = false for a listed tool", n)
		}
		// 两张清单不相交：自动放行的是写工具，用户内容的是读工具。
		if AutoApprovable(ToolSpec{Name: n, Write: true, HTTPMethod: "POST"}) {
			t.Errorf("%q is on both the auto-approve list and the user-content list", n)
		}
	}
}

// 运行规格的 Untrusted / 工具的 UserContent 都是可省略字段：旧版对端发来的 JSON 没有它们时为 false，为 false 时不出现在线上。
func TestUntrustedFieldsAreOptionalOnTheWire(t *testing.T) {
	t.Parallel()
	var spec RunSpec
	if err := json.Unmarshal([]byte(`{"writePolicy":"propose","skills":null,"tainted":true}`), &spec); err != nil || spec.Untrusted || !spec.Tainted {
		t.Fatalf("legacy RunSpec = %+v, %v", spec, err)
	}
	raw, _ := json.Marshal(RunSpec{WritePolicy: WritePolicyPropose})
	if strings.Contains(string(raw), "untrusted") {
		t.Fatalf("zero RunSpec must not carry untrusted: %s", raw)
	}
	raw, _ = json.Marshal(RunSpec{Untrusted: true})
	if !strings.Contains(string(raw), `"untrusted":true`) {
		t.Fatalf("RunSpec{Untrusted} = %s", raw)
	}
	var tool ToolSpec
	if err := json.Unmarshal([]byte(`{"name":"A_B","httpMethod":"GET"}`), &tool); err != nil || tool.UserContent {
		t.Fatalf("legacy ToolSpec = %+v, %v", tool, err)
	}
	raw, _ = json.Marshal(ToolSpec{Name: "A_B"})
	if strings.Contains(string(raw), "userContent") {
		t.Fatalf("zero ToolSpec must not carry userContent: %s", raw)
	}
}
