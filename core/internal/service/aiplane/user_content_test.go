package service

import (
	"testing"

	"github.com/lanyulei/reborn/backend/kit/aicontract"
)

// 「返回用户可写自由文本」的点名清单（kit/aicontract）与工具目录对得上：清单里的每个名字都在目录里、是读工具、目录里
// 标了 UserContent（接口改名 / 下线 / 变成写接口时这里先报错，而不是悄悄失效）；清单之外的工具、所有写工具都不带标记。
func TestToolCatalog_UserContentTools(t *testing.T) {
	t.Parallel()
	catalog, err := NewToolCatalog()
	if err != nil {
		t.Fatal(err)
	}
	listed := map[string]bool{}
	for _, name := range aicontract.UserContentTools() {
		listed[name] = true
		spec := catalog.Find(name)
		switch {
		case spec == nil:
			t.Errorf("user-content tool %q is not in the tool catalog", name)
		case spec.Write:
			t.Errorf("user-content tool %q is a write tool; the list is for read tools", name)
		case !spec.UserContent:
			t.Errorf("user-content tool %q is not flagged in the catalog", name)
		case !aicontract.ReturnsUserContent(*spec):
			t.Errorf("ReturnsUserContent(%q) = false for a flagged catalog tool", name)
		}
	}
	if len(listed) < 10 {
		t.Fatalf("only %d user-content tools listed: the list shrank unexpectedly", len(listed))
	}
	for _, spec := range catalog.Tools() {
		if spec.UserContent && (spec.Write || !listed[spec.Name]) {
			t.Errorf("tool %q carries UserContent but is a write tool or not on the list", spec.Name)
		}
	}
	// 清单从紧：只带标题的列表、告警事件、资源查询不带标记（读它们不影响自动放行）。
	for _, name := range []string{"TicketService_ListTickets", "IncidentService_ListIncidents", "MonitorAlertService_ListAlerts", "CmdbCIService_SearchCIs"} {
		if spec := catalog.Find(name); spec == nil || spec.UserContent {
			t.Errorf("tool %q: spec = %v, want present and not flagged", name, spec != nil)
		}
	}
}
