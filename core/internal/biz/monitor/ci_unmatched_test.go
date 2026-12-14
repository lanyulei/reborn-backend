package biz

import (
	"context"
	"testing"
	"time"

	mc "github.com/lanyulei/reborn/backend/kit/monitorcontract"
)

type unmatchedStub struct {
	alerts  []*UnmatchedAlert
	indexed map[string][]string // by|attr → 归一后的键
	asked   map[string][]string
}

func (s *unmatchedStub) UnmatchedAlerts(context.Context, time.Time, int) ([]*UnmatchedAlert, error) {
	return s.alerts, nil
}

func (s *unmatchedStub) IndexedKeys(_ context.Context, by, attr string, keys []string) (map[string]struct{}, error) {
	if s.asked == nil {
		s.asked = map[string][]string{}
	}
	s.asked[by+"|"+attr] = append(s.asked[by+"|"+attr], keys...)
	out := map[string]struct{}{}
	for _, k := range s.indexed[by+"|"+attr] {
		out[k] = struct{}{}
	}
	return out, nil
}

// 登记完整性核对：缺省关联取 instance（去端口、小写），其次 ident；自定义关联取规则指定的标签；关闭关联的
// 不参与；索引里已有的（告警之后登记的）不列出；按取值聚合并按告警数排序、规则名去重封顶。
func TestCIUnmatchedUsecase_List(t *testing.T) {
	t.Parallel()
	at := time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC)
	custom := mc.CIMatch{Label: "host", By: mc.CIMatchByName}
	stub := &unmatchedStub{
		alerts: []*UnmatchedAlert{
			{RuleName: "cpu", Labels: map[string]string{"instance": "10.0.0.1:9100"}, FirstTime: at, LastTime: at.Add(time.Hour)},
			{RuleName: "mem", Labels: map[string]string{"instance": "10.0.0.1"}, FirstTime: at.Add(-time.Hour), LastTime: at},
			{RuleName: "cpu", Labels: map[string]string{"instance": "10.0.0.1:9100"}, FirstTime: at, LastTime: at},
			{RuleName: "disk", Labels: map[string]string{"ident": "Web-02", "instance": "10.0.0.2:9100"}, FirstTime: at, LastTime: at},
			{RuleName: "ping", Labels: map[string]string{"ident": "db-01"}, FirstTime: at, LastTime: at},
			{RuleName: "custom", Labels: map[string]string{"host": "App-03", "instance": "10.0.0.3"}, CIMatch: custom, FirstTime: at, LastTime: at},
			{RuleName: "off", Labels: map[string]string{"instance": "10.0.0.9"}, CIMatch: mc.CIMatch{Disabled: true}, FirstTime: at, LastTime: at},
			{RuleName: "nolabel", Labels: map[string]string{"job": "x"}, FirstTime: at, LastTime: at},
		},
		indexed: map[string][]string{"attr|ip": {"10.0.0.2"}},
	}
	uc := NewCIUnmatchedUsecase(stub)
	got, err := uc.List(context.Background(), at.Add(-24*time.Hour), 100, 10)
	if err != nil {
		t.Fatal(err)
	}
	want := []struct {
		value, label, by, attr string
		alerts                 int64
		rules                  []string
	}{
		{"10.0.0.1", "instance", "attr", "ip", 3, []string{"cpu", "mem"}},
		{"app-03", "host", "name", "", 1, []string{"custom"}},
		{"db-01", "ident", "name", "", 1, []string{"ping"}},
	}
	if len(got) != len(want) {
		t.Fatalf("got %d targets, want %d: %+v", len(got), len(want), got)
	}
	for i, w := range want {
		g := got[i]
		if g.Value != w.value || g.Label != w.label || g.By != w.by || g.Attr != w.attr || g.Alerts != w.alerts {
			t.Errorf("#%d = %+v, want %+v", i, g, w)
		}
		if len(g.RuleNames) != len(w.rules) {
			t.Errorf("#%d rules = %v, want %v", i, g.RuleNames, w.rules)
		}
	}
	if got[0].FirstTime != at.Add(-time.Hour) || got[0].LastTime != at.Add(time.Hour) {
		t.Errorf("first/last = %v / %v, want %v / %v", got[0].FirstTime, got[0].LastTime, at.Add(-time.Hour), at.Add(time.Hour))
	}
	if keys := stub.asked["attr|ip"]; len(keys) != 2 {
		t.Errorf("ip keys asked = %v, want 10.0.0.1 and 10.0.0.2", keys)
	}
	// 上限生效。
	got, err = uc.List(context.Background(), at, 100, 1)
	if err != nil || len(got) != 1 || got[0].Value != "10.0.0.1" {
		t.Errorf("limit 1 = %+v, %v", got, err)
	}
}
