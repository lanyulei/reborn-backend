//go:build integration

package data

import (
	"context"
	"slices"
	"testing"
	"time"
)

// TestIntegration_NotifyLogEventLookup 通知事件 ID ↔ 告警事件的双向查找（电话按键认领、认领 / 恢复后的通知撤回用）。
func TestIntegration_NotifyLogEventLookup(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	const (
		alertA = "018f3e1a-0161-7000-8000-00000000a001"
		alertB = "018f3e1a-0161-7000-8000-00000000a002"
		ev1    = "018f3e1a-0161-7000-8000-00000000e001"
		ev2    = "018f3e1a-0161-7000-8000-00000000e002"
		ev3    = "018f3e1a-0161-7000-8000-00000000e003"
		evOld  = "018f3e1a-0161-7000-8000-00000000e004"
	)
	seed := func(id, alert string, events string, age time.Duration) {
		t.Helper()
		if _, err := e.d.Pool.Exec(ctx,
			`INSERT INTO monitor_notify_log (id, alert_id, kind, seq, source, recipients, notify_event_ids, create_time)
			 VALUES ($1, $2, 1, 1, 1, '[]', $3::jsonb, now() - $4::interval)`, id, alert, events, age); err != nil {
			t.Fatalf("seed notify log %s: %v", id, err)
		}
	}
	seed("018f3e1a-0161-7000-8000-00000000b001", alertA, `["`+ev1+`","`+ev2+`"]`, time.Minute)
	seed("018f3e1a-0161-7000-8000-00000000b002", alertA, `["`+ev2+`"]`, 2*time.Minute) // 去重命中：同一事件 ID 再次出现
	seed("018f3e1a-0161-7000-8000-00000000b003", alertB, `["`+ev3+`"]`, time.Minute)
	seed("018f3e1a-0161-7000-8000-00000000b004", alertA, `["`+evOld+`"]`, 10*24*time.Hour)
	seed("018f3e1a-0161-7000-8000-00000000b005", alertB, `[]`, time.Minute)

	since := time.Now().Add(-3 * 24 * time.Hour)
	for event, want := range map[string]string{ev1: alertA, ev2: alertA, ev3: alertB, evOld: "", "018f3e1a-0161-7000-8000-00000000eeee": ""} {
		got, err := e.logs.AlertOfNotifyEvent(ctx, event, since)
		if err != nil || got != want {
			t.Errorf("AlertOfNotifyEvent(%s) = %q, %v; want %q", event, got, err, want)
		}
	}
	ids, err := e.logs.NotifyEventIDs(ctx, alertA, since)
	slices.Sort(ids)
	if err != nil || !slices.Equal(ids, []string{ev1, ev2}) {
		t.Fatalf("NotifyEventIDs(A) = %v, %v; want the two recent distinct events", ids, err)
	}
	if ids, err = e.logs.NotifyEventIDs(ctx, "018f3e1a-0161-7000-8000-00000000a0ff", since); err != nil || len(ids) != 0 {
		t.Fatalf("NotifyEventIDs(unknown) = %v, %v", ids, err)
	}
}
