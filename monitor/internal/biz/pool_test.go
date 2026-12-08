package biz

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lanyulei/reborn/backend/kit/promclient"
	"github.com/lanyulei/reborn/backend/monitor/internal/promtest"
)

// queueRepo 按领取上限发任务，并记下每次领取要了多少。
type queueRepo struct {
	TaskRepo
	mu     sync.Mutex
	due    []*Task
	limits []int
}

func (r *queueRepo) Claim(_ context.Context, token string, limit int, _, _, _ time.Duration) ([]*Task, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.limits = append(r.limits, limit)
	n := min(limit, len(r.due))
	out := r.due[:n]
	r.due = r.due[n:]
	for _, t := range out {
		t.Token = token
	}
	return out, nil
}

// 工作池空出槽位就再领取：一个慢任务占着一格时，其余任务照常被领取、执行，在途数不超过槽数；每次领取
// 只要空闲槽数那么多；Drain 等到慢任务结束。
func TestTaskPoolClaimsAsSlotsFreeUp(t *testing.T) {
	const size = 3
	repo := &queueRepo{}
	for i := range 10 {
		repo.due = append(repo.due, &Task{RuleID: "r", DatasourceID: string(rune('a' + i))})
	}
	slow := repo.due[0]
	var (
		mu               sync.Mutex
		running, peak, n int
		release          = make(chan struct{})
	)
	log, _ := captureLogger()
	opts := EvaluatorOptions{Batch: size, Lease: time.Minute, QueryTimeoutMax: promclient.MaxTimeout}
	pool := newTaskPool(size, func(ctx context.Context, p *TaskPool) (int, error) {
		return p.claimAndRun(ctx, repo, "tok", opts, log, func(_ context.Context, task *Task) {
			mu.Lock()
			running++
			peak = max(peak, running)
			mu.Unlock()
			if task == slow {
				<-release
			}
			mu.Lock()
			running--
			n++
			mu.Unlock()
		})
	})
	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, err := pool.RunOnce(context.Background()); err != nil {
			t.Fatalf("RunOnce() error = %v", err)
		}
		mu.Lock()
		done := n
		mu.Unlock()
		if done == 9 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("fast tasks stuck behind the slow one: finished = %d", done)
		}
		time.Sleep(time.Millisecond)
	}
	if peak > size {
		t.Fatalf("peak concurrency = %d, want ≤ %d", peak, size)
	}
	for _, limit := range repo.limits {
		if limit < 1 || limit > size {
			t.Fatalf("claim limits = %v, want each within the free slots", repo.limits)
		}
	}
	drained := make(chan struct{})
	go func() { pool.Drain(context.Background()); close(drained) }()
	select {
	case <-drained:
		t.Fatal("Drain() returned while a task was still running")
	case <-time.After(20 * time.Millisecond):
	}
	close(release)
	select {
	case <-drained:
	case <-time.After(5 * time.Second):
		t.Fatal("Drain() did not return after the last task finished")
	}
	if n != 10 {
		t.Fatalf("finished = %d", n)
	}
}

// 一条规则一轮触发的序列数超过事件动作上限：事件照常全部建立，只有上限之内的入队动作；其余计数、记日志、
// 写进判定记录的说明，不静默丢。
func TestEvaluatorCapsActionFanOutPerRound(t *testing.T) {
	h := newHarness(t, baseRule(func(r *Rule) { r.For, r.Actions.AISummary = 0, true }), nil)
	h.uc.WithOptions(EvaluatorOptions{MaxActionAlerts: 2})
	h.prom.Set("cpu > 85", promtest.S(91, "instance", "a"), promtest.S(92, "instance", "b"), promtest.S(93, "instance", "c"),
		promtest.S(94, "instance", "d"), promtest.S(95, "instance", "e"))
	h.run(at(0))
	r := h.store.last()
	if len(r.Transition.AlertInserts) != 5 || len(r.Transition.Actions) != 2 || r.Transition.ActionsSkipped != 3 {
		t.Fatalf("alerts = %d, actions = %d, skipped = %d", len(r.Transition.AlertInserts), len(r.Transition.Actions), r.Transition.ActionsSkipped)
	}
	if h.obs.actionsSkipped != 3 || !strings.HasPrefix(r.Error, actionLimitPrefix) || !strings.Contains(h.logs.String(), "action limit") {
		t.Fatalf("skipped metric = %d, round error = %q, logs = %s", h.obs.actionsSkipped, r.Error, h.logs.String())
	}
}
