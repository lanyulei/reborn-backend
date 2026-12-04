package dbx

import (
	"testing"
	"time"
)

func TestPartitionerNamesAndBounds(t *testing.T) {
	t.Parallel()
	at := time.Date(2026, 3, 15, 10, 30, 0, 0, time.FixedZone("CST", 8*3600))
	monthly := Partitioner{Table: "notify_event", Column: "create_time"}
	if got := monthly.Name(at); got != "notify_event_2026_03" {
		t.Fatalf("monthly Name = %q", got)
	}
	lo, hi := monthly.Bounds(at)
	if !lo.Equal(time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)) || !hi.Equal(time.Date(2026, 4, 1, 0, 0, 0, 0, time.UTC)) {
		t.Fatalf("monthly Bounds = %v, %v", lo, hi)
	}
	if monthly.Default() != "notify_event_default" {
		t.Fatalf("Default = %q", monthly.Default())
	}
	daily := Partitioner{Table: "monitor_eval_record", Column: "eval_time", Granularity: Daily}
	// 02:30 UTC（CST 10:30）：日界按 UTC 算。
	if got := daily.Name(at); got != "monitor_eval_record_2026_03_15" {
		t.Fatalf("daily Name = %q", got)
	}
	lo, hi = daily.Bounds(at)
	if !lo.Equal(time.Date(2026, 3, 15, 0, 0, 0, 0, time.UTC)) || !hi.Equal(lo.AddDate(0, 0, 1)) {
		t.Fatalf("daily Bounds = %v, %v", lo, hi)
	}
	// 分区名解析只认本表、本粒度的命名。
	for name, want := range map[string]bool{
		"notify_event_2026_03":        true,
		"notify_event_default":        false,
		"notify_event_2026_03_15":     false,
		"notify_event_x_2026_03":      false,
		"notify_dispatch_2026_03":     false,
		"monitor_eval_record_2026_03": false,
	} {
		if _, ok := monthly.parse(name); ok != want {
			t.Errorf("monthly parse(%q) = %v, want %v", name, ok, want)
		}
	}
	if start, ok := daily.parse("monitor_eval_record_2026_03_15"); !ok || !start.Equal(time.Date(2026, 3, 15, 0, 0, 0, 0, time.UTC)) {
		t.Fatalf("daily parse = %v, %v", start, ok)
	}
	if _, ok := daily.parse("monitor_eval_record_2026_03"); ok {
		t.Fatal("daily parse must reject monthly names")
	}
}

func TestPartitionerValidate(t *testing.T) {
	t.Parallel()
	ok := Partitioner{Table: "cmdb_ci_history", Column: "create_time"}
	if err := ok.validate(); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []Partitioner{
		{Table: "cmdb_ci_history; DROP TABLE cmdb_ci", Column: "create_time"},
		{Table: "Public.t", Column: "create_time"},
		{Table: "", Column: "create_time"},
		{Table: "t", Column: "create_time--"},
		{Table: "t", Column: ""},
		{Table: "t", Column: "c", Owner: "role\"; DROP"},
	} {
		if err := bad.validate(); err == nil {
			t.Errorf("validate(%+v) must fail", bad)
		}
	}
}
