package events

import (
	"reflect"
	"slices"
	"testing"
)

// TestTemplateKeyExtraction 模板引用提取覆盖 if / range / with / index / $ / 嵌套下钻 / 相对引用；路径解析按 json tag、
// 能进嵌入 struct、map、切片元素。
func TestTemplateKeyExtraction(t *testing.T) {
	t.Parallel()
	text := `{{.Payload.a}} {{if .Payload.b.c}}x{{end}} {{range .Payload.issues}}{{.type}}{{end}}` +
		` {{index .Payload "labels" "env"}} {{range $k, $v := .Payload.labels}}{{$k}}{{end}} {{with .Payload.x}}{{.y}}{{end}}` +
		` {{range .Samples}}{{.Payload.z}}{{end}} {{$.Payload.q}} {{.Title}} {{.Payload.n | printf "%d"}} {{(index .Payload "m").k}}`
	got := templateKeys(t, text)
	for _, want := range [][]string{
		{"a"}, {"b", "c"}, {"issues"}, {"issues", "[]", "type"}, {"labels", "env"}, {"labels"}, {"x"}, {"x", "y"}, {"z"}, {"q"}, {"n"}, {"m", "k"},
	} {
		if !slices.ContainsFunc(got, func(p []string) bool { return slices.Equal(p, want) }) {
			t.Errorf("templateKeys misses %v (got %v)", want, got)
		}
	}
	for _, p := range got {
		if p[0] == "Title" || p[0] == "Samples" {
			t.Errorf("non-payload path recorded: %v", p)
		}
	}

	cases := []struct {
		p    Payload
		path []string
		want bool
	}{
		{OncallIssueDetected{}, []string{"issues", "[]", "type"}, true},
		{OncallIssueDetected{}, []string{"issues", "[]", "nope"}, false},
		{OncallIssueDetected{}, []string{"issues"}, true},
		{MonitorAlert{}, []string{"labels", "env"}, true},
		{MonitorAlert{}, []string{"rule_name"}, true},
		{MonitorAlert{}, []string{"Event"}, false},
		{&IncidentStale{}, []string{"text"}, true},
		{&IncidentStale{}, []string{"incident_id"}, true},
		{&IncidentStale{}, []string{"bogus"}, false},
		{K8sEvent{}, []string{"cluster_name"}, true},
		{WorkflowTaskCC{}, []string{"instanceId"}, true},
		{PermissionChange{}, []string{"operator"}, true},
		{PermissionChange{}, []string{"role_id", "x"}, false},
	}
	for _, tc := range cases {
		if got := hasPath(reflect.TypeOf(tc.p), tc.path); got != tc.want {
			t.Errorf("hasPath(%T, %v) = %v, want %v", tc.p, tc.path, got, tc.want)
		}
	}
}

// TestMigrationTemplateCoverage 守护测试确实看到了各域的预置模板（防止 SQL 扫描悄悄漏掉某种写法）。
func TestMigrationTemplateCoverage(t *testing.T) {
	t.Parallel()
	rows := loadInsertRows(t, "notify_template")
	seen := map[string]bool{}
	selectForms := 0
	for _, row := range rows {
		if row.values != nil {
			seen[row.values["event_type"]] = true
			continue
		}
		selectForms++
	}
	for _, want := range []string{
		OncallShiftRemindEvent, WorkflowTaskAssignedEvent, TicketSLABreachedEvent, TicketActionFailedEvent, MonitorAlertFiringEvent,
		MonitorEngineRuleFailingEvent, K8sClusterUnreachableEvent, K8sInspectionReportEvent, K8sChangeFailedEvent, JobExecutionFinishedEvent,
	} {
		if !seen[want] {
			t.Errorf("preset template for %s was not scanned", want)
		}
	}
	// 0073（k8s.event.<原因>）与 0080（incident.<等级>.<动作>）是 INSERT ... SELECT 形式。
	if selectForms < 2 {
		t.Errorf("expected the k8s.event.* and incident.* SELECT-form template inserts, found %d", selectForms)
	}
}
