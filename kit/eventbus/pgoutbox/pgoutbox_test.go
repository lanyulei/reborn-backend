package pgoutbox

import (
	"context"
	"testing"

	"github.com/lanyulei/reborn/backend/kit/dbx"

	"github.com/lanyulei/reborn/backend/kit/eventbus"
)

type nopLocker struct{}

func (nopLocker) TryLock(context.Context, string) (func(), bool, error) { return func() {}, true, nil }

type nopPub struct{}

func (nopPub) Publish(context.Context, *eventbus.Event) error { return nil }

// Ordered 必须给出选主锁与锁键；不保序的 relay 不需要。
func TestNewRelayOptions(t *testing.T) {
	t.Parallel()
	store := Standard(nil, "t")
	if _, err := NewRelay("r", store, nopPub{}, nil, RelayOptions{}); err != nil {
		t.Fatalf("unordered relay: %v", err)
	}
	if _, err := NewRelay("r", store, nopPub{}, nil, RelayOptions{Ordered: true}); err == nil {
		t.Fatal("ordered relay without a locker must be rejected")
	}
	if _, err := NewRelay("r", store, nopPub{}, nil, RelayOptions{Ordered: true, Locker: nopLocker{}}); err == nil {
		t.Fatal("ordered relay without a lock key must be rejected")
	}
	if _, err := NewRelay("r", store, nopPub{}, nil, RelayOptions{Ordered: true, Locker: nopLocker{}, LockKey: "t:relay"}); err != nil {
		t.Fatalf("ordered relay: %v", err)
	}
	// 自定义发件箱没给排序列：保序会按 next_time 领取而失去顺序保证，装配期拒绝。
	custom := Custom(nil, dbx.LeaseQueue{Table: "x", Pending: 1, DoneCol: "-"}, 4, "t.id", nil)
	if _, err := NewRelay("r", custom, nopPub{}, nil, RelayOptions{Ordered: true, Locker: nopLocker{}, LockKey: "t:relay"}); err == nil {
		t.Fatal("ordered relay over a queue without OrderCol must be rejected")
	}
}
