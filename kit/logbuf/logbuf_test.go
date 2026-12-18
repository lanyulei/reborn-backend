package logbuf

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"
)

func newBuffer(target, limit int) *Buffer {
	return New(Options{Target: target, Limit: limit, MaxChunk: 256 << 10})
}

func TestCutPoint(t *testing.T) {
	cases := []struct {
		buf    string
		target int
		want   int
	}{
		{"short", 10, 5},
		{"line1\nline2\nline3", 14, 12}, // 最后一个换行之后
		{"abcdefghij", 4, 4},            // 没有换行：按目标大小切
		{"ab中文字", 4, 2},                 // 不把字符切成两半（"中" 占第 2-4 字节）
		{"ab中文字", 5, 5},
		{"\n" + strings.Repeat("x", 20), 8, 1},
	}
	for _, c := range cases {
		if got := CutPoint([]byte(c.buf), c.target); got != c.want {
			t.Errorf("CutPoint(%q, %d) = %d, want %d", c.buf, c.target, got, c.want)
		}
	}
}

func TestChunking(t *testing.T) {
	ctx := context.Background()
	b := newBuffer(64, 1<<20)
	var want strings.Builder
	for i := range 40 {
		line := strings.Repeat(string(rune('a'+i%26)), 10+i%7) + " 行尾中文\n"
		want.WriteString(line)
		if err := b.Append(ctx, 0, line); err != nil {
			t.Fatal(err)
		}
	}
	b.Flush()
	b.Flush() // 没有新内容时是空操作
	chunks, more := b.Pending(1000, 1<<30)
	if more {
		t.Fatal("everything fits, more must be false")
	}
	var got strings.Builder
	for i, c := range chunks {
		if c.Seq != int64(i+1) {
			t.Fatalf("chunk %d has seq %d", i, c.Seq)
		}
		if len(c.Content) == 0 || len(c.Content) > 64 {
			t.Fatalf("chunk %d size %d", c.Seq, len(c.Content))
		}
		if !utf8.ValidString(c.Content) {
			t.Fatalf("chunk %d is not valid UTF-8", c.Seq)
		}
		if i < len(chunks)-1 && !strings.HasSuffix(c.Content, "\n") {
			t.Fatalf("chunk %d not cut on a line boundary: %q", c.Seq, c.Content)
		}
		got.WriteString(c.Content)
	}
	if got.String() != want.String() {
		t.Fatal("chunks do not reassemble into the original output")
	}
}

func TestTargetCappedAtProtocolLimit(t *testing.T) {
	b := New(Options{Target: 10 << 20, Limit: 1 << 20, MaxChunk: 64 << 10})
	if b.Target() != 64<<10 {
		t.Fatalf("target must be capped at the protocol limit, got %d", b.Target())
	}
	// 一行 1MiB、没有换行的输出：每块不超过上限且仍是合法 UTF-8。
	if err := b.Append(context.Background(), 0, strings.Repeat("长", (1<<20)/3)); err != nil {
		t.Fatal(err)
	}
	b.Flush()
	chunks, _ := b.Pending(1000, 1<<30)
	for _, c := range chunks {
		if len(c.Content) > 64<<10 || !utf8.ValidString(c.Content) {
			t.Fatalf("chunk %d: %d bytes, valid=%v", c.Seq, len(c.Content), utf8.ValidString(c.Content))
		}
	}
	if tiny := New(Options{Target: 1, Limit: 8}); tiny.Target() != utf8.UTFMax {
		t.Fatalf("target below a rune must be raised, got %d", tiny.Target())
	}
}

func TestStepsSealOnSwitch(t *testing.T) {
	ctx := context.Background()
	b := newBuffer(1<<10, 1<<20)
	_ = b.Append(ctx, 0, "prepare\n")
	_ = b.Append(ctx, 1, "step one\n")
	_ = b.Append(ctx, 1, "still one\n")
	_ = b.Append(ctx, 2, "step two\n")
	b.Flush()
	chunks, _ := b.Pending(100, 1<<30)
	if len(chunks) != 3 || chunks[0].Step != 0 || chunks[1].Step != 1 || chunks[2].Step != 2 {
		t.Fatalf("chunks: %+v", chunks)
	}
	if chunks[1].Content != "step one\nstill one\n" {
		t.Fatalf("same step must stay in one chunk: %q", chunks[1].Content)
	}
}

func TestAckAndPending(t *testing.T) {
	ctx := context.Background()
	b := newBuffer(11, 1<<20) // 一行正好一块
	for range 6 {
		if err := b.Append(ctx, 0, "0123456789\n"); err != nil {
			t.Fatal(err)
		}
	}
	b.Flush()
	chunks, more := b.Pending(2, 1<<30)
	if len(chunks) != 2 || !more || chunks[0].Seq != 1 {
		t.Fatalf("pending: %d chunks, more=%v", len(chunks), more)
	}
	// 字节上限：第一块总是给，第二块超过上限就不给。
	if got, _ := b.Pending(100, 1); len(got) != 1 {
		t.Fatalf("maxBytes must still return one chunk, got %d", len(got))
	}
	b.Ack(3)
	b.Ack(2) // 不前进：空操作
	if chunks, _ = b.Pending(100, 1<<30); chunks[0].Seq != 4 || b.Acked() != 3 {
		t.Fatalf("after ack: seq %d acked %d", chunks[0].Seq, b.Acked())
	}
	b.Ack(1_000_000) // 确认了尚未产生的序号：按已产生的算
	if !b.Drained() || b.Size() != 0 {
		t.Fatal("everything acked must be drained")
	}
	_ = b.Append(ctx, 0, "tail")
	if b.Drained() {
		t.Fatal("unsealed content must count as not drained")
	}
	b.Flush()
	if got, _ := b.Pending(100, 1<<30); len(got) != 1 || got[0].Seq != 7 || got[0].Content != "tail" {
		t.Fatalf("tail chunk: %+v", got)
	}
}

// 背压：缓冲满时 Append 阻塞而不是丢弃，确认后继续。
func TestBackpressure(t *testing.T) {
	ctx := context.Background()
	b := newBuffer(16, 64)
	for b.Size() < 64 {
		if err := b.Append(ctx, 0, strings.Repeat("x", 15)+"\n"); err != nil {
			t.Fatal(err)
		}
	}
	appended := make(chan error, 1)
	go func() { appended <- b.Append(ctx, 0, "blocked-line-01\n") }()
	select {
	case <-b.Full():
	case <-time.After(5 * time.Second):
		t.Fatal("a blocked writer must signal Full")
	}
	select {
	case err := <-appended:
		t.Fatalf("Append must block while the buffer is full (returned %v)", err)
	case <-time.After(50 * time.Millisecond):
	}
	b.Ack(1)
	select {
	case err := <-appended:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Append still blocked after space was freed")
	}
	b.Flush()
	var total int
	for {
		chunks, _ := b.Pending(100, 1<<30)
		if len(chunks) == 0 {
			break
		}
		for _, c := range chunks {
			total += len(c.Content)
		}
		b.Ack(chunks[len(chunks)-1].Seq)
	}
	if total != 4*16+16-16 { // 首块已在 Ack(1) 时确认
		t.Fatalf("remaining bytes = %d", total)
	}

	// 阻塞中的 Append 响应 ctx 取消与丢弃。
	full := newBuffer(16, 16)
	_ = full.Append(ctx, 0, strings.Repeat("y", 16))
	cctx, cancel := context.WithCancel(ctx)
	go func() { appended <- full.Append(cctx, 0, "more") }()
	cancel()
	if err := <-appended; !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v, want context.Canceled", err)
	}
	go func() { appended <- full.Append(ctx, 0, "more") }()
	time.Sleep(20 * time.Millisecond)
	full.Discard()
	if err := <-appended; !errors.Is(err, ErrDiscarded) {
		t.Fatalf("got %v, want ErrDiscarded", err)
	}
	if err := full.Append(ctx, 0, "after"); !errors.Is(err, ErrDiscarded) {
		t.Fatalf("append after discard: %v", err)
	}
	full.Ack(5) // 丢弃后迟到的确认不越过现有块数
	if full.Size() != 0 {
		t.Fatal("size must stay 0 after discard")
	}
}

// 取消后的宽限：期间腾出空间则写入成功；否则按取消处理。
func TestCancelGrace(t *testing.T) {
	ctx := context.Background()
	b := New(Options{Target: 16, Limit: 16, CancelGrace: 2 * time.Second})
	_ = b.Append(ctx, 0, strings.Repeat("y", 16))
	cctx, cancel := context.WithCancel(ctx)
	cancel()
	appended := make(chan error, 1)
	go func() { appended <- b.Append(cctx, 0, "late") }()
	time.Sleep(20 * time.Millisecond)
	b.Flush()
	chunks, _ := b.Pending(10, 1<<30)
	b.Ack(chunks[len(chunks)-1].Seq)
	if err := <-appended; err != nil {
		t.Fatalf("space freed within the grace: %v", err)
	}
	none := New(Options{Target: 16, Limit: 16, CancelGrace: 20 * time.Millisecond})
	_ = none.Append(ctx, 0, strings.Repeat("y", 16))
	if err := none.Append(cctx, 0, "late"); !errors.Is(err, context.Canceled) {
		t.Fatalf("grace expired: %v", err)
	}
}

// 多个写入方同时被背压阻塞时，腾出空间后全部都能继续（信号不丢）。
func TestWakesAllWaiters(t *testing.T) {
	ctx := context.Background()
	b := newBuffer(8, 8)
	_ = b.Append(ctx, 0, "12345678")
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = b.Append(ctx, 0, "ab")
		}()
	}
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	deadline := time.After(10 * time.Second)
	for {
		b.Flush()
		if chunks, _ := b.Pending(100, 1<<30); len(chunks) > 0 {
			b.Ack(chunks[len(chunks)-1].Seq)
		}
		select {
		case <-done:
			return
		case <-deadline:
			t.Fatal("waiters still blocked")
		case <-time.After(5 * time.Millisecond):
		}
	}
}
