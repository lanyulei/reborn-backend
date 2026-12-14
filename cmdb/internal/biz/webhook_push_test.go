package biz

import (
	"context"
	"crypto/sha256"
	"errors"
	"testing"
	"time"

	"github.com/lanyulei/reborn/backend/kit/cmdbcontract"
)

type fakePushes struct {
	stored  [][]byte
	modes   []string
	batch   *PushBatch
	nothing bool
}

func (f *fakePushes) Store(_ context.Context, _ string, payload []byte, _ int32, mode string) (string, error) {
	f.stored = append(f.stored, payload)
	f.modes = append(f.modes, mode)
	return "p1", nil
}

func (f *fakePushes) Take(context.Context, string) (*PushBatch, error) {
	if f.nothing {
		return nil, ErrPushNothing
	}
	return f.batch, nil
}

func (f *fakePushes) Purge(context.Context, time.Duration) (int, error) { return 0, nil }

func TestWebhookUsecase_Push(t *testing.T) {
	t.Parallel()
	sum := sha256.Sum256([]byte("tok"))
	target := &WebhookTarget{ID: "s", Provider: cmdbcontract.ProviderPush, Config: []byte(`{"models":["host"]}`), Enabled: true, TokenHash: sum[:]}
	repo := &fakeWebhook{target: target, queued: true}
	pushes := &fakePushes{}
	uc := NewWebhookUsecase(repo, pushes)
	ctx := context.Background()
	ok := []cmdbcontract.PluginResource{{ModelCode: "host", ExternalID: "h1", Name: "web-1", Attrs: map[string]any{"ip": "10.0.0.1"}}}

	if _, _, err := uc.Push(ctx, "s", "bad", "", ok); !errors.Is(err, ErrWebhookUnauthorized) {
		t.Fatalf("bad token: %v", err)
	}
	if id, queued, err := uc.Push(ctx, "s", "tok", "", ok); err != nil || id != "t1" || !queued || len(pushes.stored) != 1 || pushes.modes[0] != cmdbcontract.PushModeFull {
		t.Fatalf("ok push: %s %v %v stored=%d modes=%v", id, queued, err, len(pushes.stored), pushes.modes)
	}
	// 增量：不过全量的限流门闩，但至少要有一条资源；未知模式拒绝。
	repo.limited = true
	if _, _, err := uc.Push(ctx, "s", "tok", cmdbcontract.PushModeMerge, ok); err != nil || pushes.modes[1] != cmdbcontract.PushModeMerge {
		t.Fatalf("merge push: err=%v modes=%v", err, pushes.modes)
	}
	if _, _, err := uc.Push(ctx, "s", "tok", cmdbcontract.PushModeMerge, nil); !isReason(err, "WEBHOOK_PUSH_INVALID") {
		t.Fatalf("empty merge: %v", err)
	}
	if _, _, err := uc.Push(ctx, "s", "tok", "delta", ok); !isReason(err, "WEBHOOK_PUSH_INVALID") {
		t.Fatalf("unknown mode: %v", err)
	}
	repo.limited = false
	// 类型不在登记范围内 / 重复 / 形状不对：整份拒绝，不存。
	for _, bad := range [][]cmdbcontract.PluginResource{
		{{ModelCode: "switch", ExternalID: "x", Name: "x"}},
		{ok[0], ok[0]},
		{{ModelCode: "host", ExternalID: " h2", Name: "x"}},
	} {
		if _, _, err := uc.Push(ctx, "s", "tok", "", bad); !errors.Is(err, ErrWebhookPushInvalid) && !isReason(err, "WEBHOOK_PUSH_INVALID") {
			t.Fatalf("invalid snapshot %v: err=%v", bad, err)
		}
	}
	if len(pushes.stored) != 2 {
		t.Fatalf("invalid snapshots must not be stored: %d", len(pushes.stored))
	}
	// 非推送型采集源不收快照。
	repo.target.Provider = cmdbcontract.ProviderAliyun
	if _, _, err := uc.Push(ctx, "s", "tok", "", ok); !errors.Is(err, ErrWebhookNotPushSource) {
		t.Fatalf("non-push source: %v", err)
	}
	// 全量限流。
	repo.target.Provider = cmdbcontract.ProviderPush
	repo.limited = true
	if _, _, err := uc.Push(ctx, "s", "tok", "", ok); !errors.Is(err, ErrWebhookRateLimited) {
		t.Fatalf("rate limit: %v", err)
	}
}

func isReason(err error, reason string) bool {
	type reasoner interface{ GetReason() string }
	var r reasoner
	return errors.As(err, &r) && r.GetReason() == reason
}

// 推送采集器：取快照 → 写 sink（一批按顺序）；只有增量时向 sink 声明增量；类型越界整次失败；从没推过返回 ErrPushNothing。
func TestPushCollector_Discover(t *testing.T) {
	t.Parallel()
	src := &Source{ID: "s", Provider: cmdbcontract.ProviderPush, Config: []byte(`{"models":["host"]}`)}
	full := &PushSnapshot{ID: "p", Mode: cmdbcontract.PushModeFull, Payload: []byte(`[{"model_code":"host","external_id":"h1","name":"web-1"}]`)}
	merge := &PushSnapshot{ID: "m", Mode: cmdbcontract.PushModeMerge, Payload: []byte(`[{"model_code":"host","external_id":"h2","name":"web-2"}]`)}
	pushes := &fakePushes{batch: &PushBatch{Snapshots: []*PushSnapshot{full, merge}}}
	sink := &collectSink{}
	if err := (pushCollector{pushes: pushes}).Discover(context.Background(), src, "", sink); err != nil || len(sink.items) != 2 || sink.partial {
		t.Fatalf("discover: err=%v items=%d partial=%v", err, len(sink.items), sink.partial)
	}
	pushes.batch = &PushBatch{Snapshots: []*PushSnapshot{merge}, Partial: true}
	sink = &collectSink{}
	if err := (pushCollector{pushes: pushes}).Discover(context.Background(), src, "", sink); err != nil || len(sink.items) != 1 || !sink.partial {
		t.Fatalf("merge-only discover: err=%v items=%d partial=%v", err, len(sink.items), sink.partial)
	}
	pushes.batch = &PushBatch{Snapshots: []*PushSnapshot{{ID: "x", Payload: []byte(`[{"model_code":"switch","external_id":"x","name":"x"}]`)}}}
	if err := (pushCollector{pushes: pushes}).Discover(context.Background(), src, "", &collectSink{}); err == nil {
		t.Fatal("model outside the registered list must fail the run")
	}
	pushes.nothing = true
	if err := (pushCollector{pushes: pushes}).Discover(context.Background(), src, "", &collectSink{}); !errors.Is(err, ErrPushNothing) {
		t.Fatalf("nothing pushed: %v", err)
	}
}

type collectSink struct {
	items   []*Resource
	partial bool
}

func (s *collectSink) Put(_ context.Context, r *Resource) error {
	s.items = append(s.items, r)
	return nil
}

func (s *collectSink) MarkPartial() { s.partial = true }
