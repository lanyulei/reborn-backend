package audit

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

type memSink struct {
	mu      sync.Mutex
	batches [][]int
	fail    bool
}

func (m *memSink) WriteBatch(_ context.Context, entries []int) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.fail {
		return errors.New("down")
	}
	m.batches = append(m.batches, append([]int(nil), entries...))
	return nil
}

func (m *memSink) total() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	n := 0
	for _, b := range m.batches {
		n += len(b)
	}
	return n
}

func TestBufferBatchesAndFlushesOnClose(t *testing.T) {
	sink := &memSink{}
	b := New[int](sink, Options{Queue: 100, Batch: 3, FlushInterval: time.Hour})
	for i := range 7 {
		b.Record(i)
	}
	if err := b.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if sink.total() != 7 {
		t.Fatalf("written = %d, want 7 (batches %v)", sink.total(), sink.batches)
	}
	if written, dropped, failed := b.Stats(); written != 7 || dropped != 0 || failed != 0 {
		t.Fatalf("stats = %d %d %d", written, dropped, failed)
	}
	b.Record(99) // 关闭后丢弃，不阻塞
	if _, dropped, _ := b.Stats(); dropped != 1 {
		t.Fatalf("dropped after close = %d", dropped)
	}
}

func TestBufferDropsWhenFull(t *testing.T) {
	block := make(chan struct{})
	sink := SinkFunc[int](func(ctx context.Context, _ []int) error {
		select {
		case <-block:
		case <-ctx.Done():
		}
		return nil
	})
	b := New[int](sink, Options{Queue: 2, Batch: 1, FlushInterval: time.Hour, WriteTimeout: time.Minute})
	for i := range 10 {
		b.Record(i)
	}
	if _, dropped, _ := b.Stats(); dropped == 0 {
		t.Fatal("expected drops when the sink is stuck and the queue is full")
	}
	close(block)
	_ = b.Close(context.Background())
}

func TestBufferCountsFailures(t *testing.T) {
	sink := &memSink{fail: true}
	b := New[int](sink, Options{Queue: 10, Batch: 10, FlushInterval: 10 * time.Millisecond})
	b.Record(1)
	time.Sleep(50 * time.Millisecond)
	_ = b.Close(context.Background())
	if _, _, failed := b.Stats(); failed != 1 {
		t.Fatalf("failed = %d, want 1", failed)
	}
}
