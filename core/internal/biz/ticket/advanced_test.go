package biz

import (
	"context"
	stderrors "errors"
	"io"
	"log/slog"
	"slices"
	"testing"
	"time"

	biznotify "github.com/lanyulei/reborn/backend/core/internal/biz/notify"
	bizworkflow "github.com/lanyulei/reborn/backend/core/internal/biz/workflow"
	"github.com/lanyulei/reborn/backend/kit/txrun"

	"github.com/go-kratos/kratos/v3/errors"
)

// txStub 直接执行回调的事务管理器（回调返回错误即「回滚」，由桩自己撤销写入）。
type txStub struct{}

func (m *txStub) WithinTx(_ context.Context, fn func(tx txrun.Tx) error) error {
	return fn(nil)
}

// insightStub 待通知的 SLA 超时与统计的调用计数。复刻表里的暂缓状态：领取时打标记（done），处理失败回滚后
// ParkBreach 撤掉标记、记一次失败；暂缓中的（parked > 0 且 retryDue 为假）不领取；次数到上限即按已通知放弃。
type insightStub struct {
	TicketInsight
	breaches   []*SLABreach
	claims     [][]string
	done       map[string]bool
	parked     map[string]int32
	dropped    []string
	failures   int
	retryDue   bool
	statsCalls int
}

func newInsightStub(breaches ...*SLABreach) *insightStub {
	return &insightStub{breaches: breaches, done: map[string]bool{}, parked: map[string]int32{}}
}

func (s *insightStub) ClaimBreachesTx(_ context.Context, _ txrun.Tx, limit int, skip []string) ([]*SLABreach, error) {
	s.claims = append(s.claims, slices.Clone(skip))
	var out []*SLABreach
	for _, b := range s.breaches {
		if len(out) >= limit {
			break
		}
		if s.done[b.TicketID] || slices.Contains(skip, b.TicketID) || (s.parked[b.TicketID] > 0 && !s.retryDue) {
			continue
		}
		s.done[b.TicketID] = true
		out = append(out, b)
	}
	return out, nil
}

func (s *insightStub) ParkBreach(_ context.Context, b *SLABreach, _ time.Duration, maxAttempts int32, _ string) (bool, error) {
	delete(s.done, b.TicketID) // 标记随事务回滚
	s.failures++
	s.parked[b.TicketID]++
	if s.parked[b.TicketID] >= maxAttempts {
		s.dropped = append(s.dropped, b.TicketID)
		s.done[b.TicketID] = true
		delete(s.parked, b.TicketID)
		return true, nil
	}
	return false, nil
}

func (s *insightStub) Stats(_ context.Context, since time.Time, zone string) (*Stats, error) {
	s.statsCalls++
	return &Stats{Total: int64(s.statsCalls), Trend: []TrendPoint{{Day: since.Format(time.DateOnly)}}}, nil
}

// flowsStub 流程侧：各实例当前待处理的人、流程管理员；broken 中的实例一读就报错。
type flowsStub struct {
	WorkflowForms
	pending, admins map[string][]string
	broken          map[string]bool
}

func (f flowsStub) PendingUsers(_ context.Context, instanceID string) ([]string, error) {
	if f.broken[instanceID] {
		return nil, stderrors.New("instance state is unreadable")
	}
	return f.pending[instanceID], nil
}

func (f flowsStub) Admins(_ context.Context, instanceID string) ([]string, error) {
	return f.admins[instanceID], nil
}

// notifyStub 记录写入的通知事件；标题为 reject 的按业务错误拒收。
type notifyStub struct{ events []biznotify.Event }

func (n *notifyStub) NotifyEvent(_ context.Context, _ txrun.Tx, notice biznotify.Notice) (*biznotify.Event, error) {
	if notice.Title == "N4 reject" {
		return nil, errors.BadRequest("NOTIFY_INVALID", "rejected")
	}
	ev, err := notice.Event()
	if err != nil {
		return nil, err
	}
	n.events = append(n.events, ev)
	return &ev, nil
}

func newSLAUsecase(insight *insightStub, flows flowsStub, notify *notifyStub, txs *txStub) *Usecase {
	return &Usecase{txs: txs, ext: Extensions{
		Insight: insight, Flows: flows, Notify: notify, Log: slog.New(slog.NewTextHandler(io.Discard, nil)),
	}}
}

// 逐行事务：一张工单处理失败只回滚它自己并记一次失败，其余照常通知；无人待处理时落到流程管理员；
// 实在无人可通知的不报错；事件带明确收件人、不设分组键（否则会被通知域聚合掉收件人）。
func TestNotifySLA(t *testing.T) {
	insight := newInsightStub(
		&SLABreach{TicketID: "t1", Number: "N1", Title: "a", InstanceID: "i1", Kind: "response", Escalate: []string{"boss"}},
		&SLABreach{TicketID: "t2", Number: "N2", Title: "b", InstanceID: "broken", Kind: "resolve"},
		&SLABreach{TicketID: "t3", Number: "N3", Title: "c", InstanceID: "i3", Kind: "resolve"},
		&SLABreach{TicketID: "t4", Number: "N4", Title: "reject", InstanceID: "i1", Kind: "resolve"},
		&SLABreach{TicketID: "t5", Number: "N5", Title: "e", InstanceID: "i5", Kind: "resolve"},
	)
	flows := flowsStub{
		pending: map[string][]string{"i1": {"handler", "boss"}},
		admins:  map[string][]string{"i3": {"admin"}},
		broken:  map[string]bool{"broken": true},
	}
	notify, txs := &notifyStub{}, &txStub{}
	uc := newSLAUsecase(insight, flows, notify, txs)
	n, err := uc.NotifySLA(context.Background())
	if err != nil {
		t.Fatalf("NotifySLA() error = %v", err)
	}
	// t2 的事务回滚、记一次失败；本轮余下的领取都绕开它。
	if insight.failures != 1 || insight.parked["t2"] != 1 || len(insight.claims) != 6 || !slices.Equal(insight.claims[5], []string{"t2"}) {
		t.Fatalf("failures = %d, parked = %v, claims = %v; want one failure, t2 parked once and skipped afterwards", insight.failures, insight.parked, insight.claims)
	}
	if n != 4 {
		t.Fatalf("NotifySLA() = %d, want 4 (everything but the broken ticket)", n)
	}
	want := map[string][]string{"N1 a": {"boss", "handler"}, "N3 c": {"admin"}}
	if len(notify.events) != len(want) {
		t.Fatalf("events = %+v, want %d", notify.events, len(want))
	}
	for _, ev := range notify.events {
		if !slices.Equal(ev.Recipients, want[ev.Title]) || ev.GroupKey != "" || ev.EventType != EventSLABreached {
			t.Errorf("event %q: recipients %v group %q", ev.Title, ev.Recipients, ev.GroupKey)
		}
	}
}

// 处理失败的工单再多也不拖住其余的：连续失败到上限即收手报错（系统性故障）；暂缓状态在表里，下一轮直接绕开
// 已知有问题的，最终把正常的那张通知出去；暂缓到期再试、次数用尽即按已通知放弃。
func TestNotifySLAParksFailures(t *testing.T) {
	insight := newInsightStub()
	for _, id := range []string{"a", "b", "c", "d", "e", "f", "g", "h"} {
		insight.breaches = append(insight.breaches, &SLABreach{TicketID: id, InstanceID: "broken", Kind: "resolve"})
	}
	insight.breaches = append(insight.breaches, &SLABreach{TicketID: "z", Number: "N9", Title: "ok", InstanceID: "i1", Kind: "resolve"})
	txs, notify := &txStub{}, &notifyStub{}
	flows := flowsStub{broken: map[string]bool{"broken": true}, pending: map[string][]string{"i1": {"handler"}}}
	uc := newSLAUsecase(insight, flows, notify, txs)
	if _, err := uc.NotifySLA(context.Background()); err == nil || insight.failures != slaMaxSkips {
		t.Fatalf("round 1: error = %v after %d failures, want an error after %d consecutive failures", err, insight.failures, slaMaxSkips)
	}
	if n, err := uc.NotifySLA(context.Background()); err != nil || n != 1 {
		t.Fatalf("round 2: = %d, %v; want the remaining failures parked and the healthy ticket notified", n, err)
	}
	if len(notify.events) != 1 || notify.events[0].Title != "N9 ok" {
		t.Fatalf("events = %+v, want the healthy ticket notified once", notify.events)
	}
	before := insight.failures
	if n, err := uc.NotifySLA(context.Background()); err != nil || n != 0 || insight.failures != before {
		t.Fatalf("round 3: = %d, %v, failures %d -> %d; parked tickets must not be claimed", n, err, before, insight.failures)
	}
	// 暂缓到期：再试；次数用尽的那张按已通知放弃（原因留在表里），不再领取。
	insight.retryDue = true
	insight.parked["a"] = slaMaxAttempts - 1
	if _, err := uc.NotifySLA(context.Background()); err == nil {
		t.Fatal("round 4: want an error again (the broken tickets still fail)")
	}
	if !slices.Equal(insight.dropped, []string{"a"}) || insight.parked["b"] != 2 {
		t.Fatalf("dropped = %v, parked = %v; want a given up after %d attempts and b retried", insight.dropped, insight.parked, slaMaxAttempts)
	}
}

// 统计结果短时缓存：同一窗口与时区的重复查询不再落到数据库；时区不同各算各的；未知时区拒绝。
func TestStatsCache(t *testing.T) {
	insight := newInsightStub()
	uc := &Usecase{ext: Extensions{Insight: insight}}
	ctx := context.Background()
	first, err := uc.Stats(ctx, 7, "Asia/Shanghai")
	if err != nil {
		t.Fatalf("Stats() error = %v", err)
	}
	if again, _ := uc.Stats(ctx, 7, "Asia/Shanghai"); again != first || insight.statsCalls != 1 {
		t.Fatalf("second Stats() hit the store again (calls = %d)", insight.statsCalls)
	}
	if first.Timezone != "Asia/Shanghai" {
		t.Errorf("Timezone = %q", first.Timezone)
	}
	// 窗口从该时区 6 天前的零点起算。
	loc, _ := time.LoadLocation("Asia/Shanghai")
	if want := time.Now().In(loc).AddDate(0, 0, -6).Format(time.DateOnly); first.Trend[0].Day != want {
		t.Errorf("window starts on %s, want %s", first.Trend[0].Day, want)
	}
	if _, err := uc.Stats(ctx, 7, "UTC"); err != nil || insight.statsCalls != 2 {
		t.Fatalf("Stats(other zone) calls = %d, err %v", insight.statsCalls, err)
	}
	if _, err := uc.Stats(ctx, 30, ""); err != nil || insight.statsCalls != 3 {
		t.Fatalf("Stats(other window) calls = %d, err %v", insight.statsCalls, err)
	}
	if _, err := uc.Stats(ctx, 7, "Mars/Olympus"); !errors.Is(err, ErrTimezoneUnknown) {
		t.Fatalf("Stats(unknown zone) error = %v, want ErrTimezoneUnknown", err)
	}
}

var _ bizworkflow.VariableOwner = (*StatusSyncer)(nil)
