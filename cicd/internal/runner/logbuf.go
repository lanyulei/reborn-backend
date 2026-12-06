package runner

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"time"
	"unicode/utf8"

	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
)

const (
	// chunkTarget 日志块的目标大小：攒够即封块。
	chunkTarget = 32 << 10
	// bufferLimit 未确认日志的内存上限（每个作业）：到达后 Append 阻塞，背压传给容器输出。
	bufferLimit = 4 << 20
	// reportMaxBytes 单次上报携带的日志字节数上限。
	reportMaxBytes = 1 << 20
	// appendCancelGrace ctx 已取消而缓冲仍满时再等空间的宽限：引擎可达时上报循环的确认很快会腾出空间，别把这段日志丢了。
	appendCancelGrace = 2 * time.Second
)

// errDiscarded 缓冲已被丢弃（租约失效，作业作废）。
var errDiscarded = errors.New("log buffer discarded")

// logBuffer 作业日志的有界缓冲：输出先攒进 cur（按步骤分组），攒够或定时封成带序号的块；封好的块保留到引擎确认为止。
type logBuffer struct {
	target int
	limit  int

	mu        sync.Mutex
	cur       []byte
	curStep   int32
	sealed    []cc.LogChunk
	size      int
	nextSeq   int64
	acked     int64
	discarded bool

	space chan struct{}
	ready chan struct{}
}

func newLogBuffer(target, limit int) *logBuffer {
	return &logBuffer{
		target: min(max(target, utf8.UTFMax), cc.MaxLogChunkBytes), limit: limit, nextSeq: 1,
		space: make(chan struct{}, 1), ready: make(chan struct{}, 1),
	}
}

func signal(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}

// Ready 有新块可上报时可读。
func (b *logBuffer) Ready() <-chan struct{} { return b.ready }

// Append 追加一段已掩码的文本到某个步骤。缓冲已满时阻塞到有空间为止；ctx 取消后再宽限 appendCancelGrace 一次，
// 仍没有空间才放弃。步骤切换时先把上一步的内容封块。
func (b *logBuffer) Append(ctx context.Context, step int32, text string) error {
	if text == "" {
		return nil
	}
	graced := false
	for {
		b.mu.Lock()
		if b.discarded {
			b.mu.Unlock()
			return errDiscarded
		}
		if b.size < b.limit {
			sealed := false
			if step != b.curStep && len(b.cur) > 0 {
				sealed = b.sealLocked(true)
			}
			b.curStep = step
			b.cur = append(b.cur, text...)
			b.size += len(text)
			if b.sealLocked(false) {
				sealed = true
			}
			if b.size < b.limit {
				signal(b.space)
			}
			b.mu.Unlock()
			if sealed {
				signal(b.ready)
			}
			return nil
		}
		b.mu.Unlock()
		select {
		case <-b.space:
		case <-ctx.Done():
			if graced {
				return ctx.Err()
			}
			graced = true
			t := time.NewTimer(appendCancelGrace)
			select {
			case <-b.space:
				t.Stop()
			case <-t.C:
				return ctx.Err()
			}
		}
	}
}

// Flush 把尚未封块的内容封成块。
func (b *logBuffer) Flush() {
	b.mu.Lock()
	sealed := b.sealLocked(true)
	b.mu.Unlock()
	if sealed {
		signal(b.ready)
	}
}

func (b *logBuffer) sealLocked(force bool) bool {
	sealed := false
	for len(b.cur) >= b.target || (force && len(b.cur) > 0) {
		n := cutPoint(b.cur, b.target)
		b.sealed = append(b.sealed, cc.LogChunk{Seq: b.nextSeq, Step: b.curStep, Content: string(b.cur[:n])})
		b.nextSeq++
		b.cur = b.cur[n:]
		sealed = true
	}
	if len(b.cur) == 0 {
		b.cur = nil
	}
	return sealed
}

func cutPoint(buf []byte, target int) int {
	if len(buf) <= target {
		return len(buf)
	}
	if i := bytes.LastIndexByte(buf[:target], '\n'); i >= 0 {
		return i + 1
	}
	n := target
	for n > 0 && !utf8.RuneStart(buf[n]) {
		n--
	}
	if n == 0 {
		return target
	}
	return n
}

// Pending 返回待上报的块（至多 maxChunks 块、约 maxBytes 字节，至少一块）。
func (b *logBuffer) Pending(maxChunks, maxBytes int) []cc.LogChunk {
	b.mu.Lock()
	defer b.mu.Unlock()
	total, n := 0, 0
	for n < len(b.sealed) && n < maxChunks {
		total += len(b.sealed[n].Content)
		if n > 0 && total > maxBytes {
			break
		}
		n++
	}
	return append([]cc.LogChunk(nil), b.sealed[:n]...)
}

// Ack 引擎已确认到 seq。
func (b *logBuffer) Ack(seq int64) {
	b.mu.Lock()
	if seq > b.nextSeq-1 {
		seq = b.nextSeq - 1
	}
	if seq <= b.acked {
		b.mu.Unlock()
		return
	}
	// Discard 之后 sealed 已清空而 acked 没动：迟到的确认不能越过现有块数。
	drop := min(max(int(seq-b.acked), 0), len(b.sealed))
	for _, c := range b.sealed[:drop] {
		b.size -= len(c.Content)
	}
	b.sealed = append([]cc.LogChunk(nil), b.sealed[drop:]...)
	b.acked = seq
	b.mu.Unlock()
	signal(b.space)
}

// Drained 报告是否全部日志都已封块并被确认。
func (b *logBuffer) Drained() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.cur) == 0 && len(b.sealed) == 0
}

// Discard 丢弃全部内容并让此后的 Append 立即失败。
func (b *logBuffer) Discard() {
	b.mu.Lock()
	b.discarded = true
	b.cur, b.sealed, b.size = nil, nil, 0
	b.mu.Unlock()
	signal(b.space)
}
