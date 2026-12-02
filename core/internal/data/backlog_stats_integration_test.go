//go:build integration

package data

import (
	"context"
	"testing"
)

// 积压查询对着真实的表结构跑得通，且每个队列都有一行；只读（不清表），可以与别的包并行跑在同一个库上。
func TestIntegration_LoopBacklogs(t *testing.T) {
	d := newCatalogIntegrationData(t)
	ctx := context.Background()
	counts, oldest, err := NewBacklogStatsRepo(d).LoopBacklogs(ctx)
	if err != nil {
		t.Fatalf("LoopBacklogs() error = %v", err)
	}
	for _, q := range []string{
		"ticket-action", "incident-action", "incident-webhook", "monitor-action", "monitor-action-ai", "monitor-notify",
		"monitor-engine-notify", "agent-runner", "knowledge-ingest", "knowledge-index", "job-signal",
	} {
		if _, ok := counts[q]; !ok {
			t.Errorf("queue %s missing from the result", q)
		}
	}
	for q, n := range counts {
		if n < 0 || oldest[q] < 0 {
			t.Fatalf("queue %s reported %d / %.0fs", q, n, oldest[q])
		}
		if n == 0 && oldest[q] != 0 {
			t.Fatalf("empty queue %s must report age 0, got %.0fs", q, oldest[q])
		}
	}
}
