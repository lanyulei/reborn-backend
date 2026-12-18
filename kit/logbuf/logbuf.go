// Package logbuf 执行节点上报日志的有界缓冲：输出先攒进当前块，攒够或定时封成带序号的块；封好的块保留到
// 引擎确认为止，失败后从确认序号之后重传。缓冲满时 Append 阻塞（背压），绝不丢弃日志。
//
// 作业、持续交付、资源编排三个域的节点共用这一份骨架（根 AGENTS.md §4.5：可复用骨架，不复用节点）；各域的
// 协议块类型不同，上报前用 Chunk 的字段各自转换。
package logbuf

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"time"
	"unicode/utf8"
)

// ErrDiscarded 缓冲已被丢弃（租约失效、运行作废或节点硬停止）：这些日志已无处可交。
var ErrDiscarded = errors.New("log buffer discarded")

// Chunk 一个封好的日志块。
type Chunk struct {
	// Seq 块序号，从 1 开始连续递增。
	Seq int64
	// Step 封块时所属的步骤序号（没有步骤概念的域恒为 0）。
	Step    int32
	Content string
}

// Options 缓冲参数。
type Options struct {
	// Target 日志块的目标大小：攒够即封块。夹在 [utf8.UTFMax, MaxChunk] 之内。
	Target int
	// Limit 未确认日志的内存上限：到达后 Append 阻塞。
	Limit int
	// MaxChunk 协议允许的单块字节数上限（各域契约的 MaxLogChunkBytes）；≤0 时不设上限。
	MaxChunk int
	// CancelGrace ctx 已取消而缓冲仍满时再等空间的宽限：引擎可达时上报循环的确认很快会腾出空间，别把这段日志
	// 丢了。0 = 取消即放弃。
	CancelGrace time.Duration
}

// Buffer 有界日志缓冲。零值不可用，用 New 构造。
type Buffer struct {
	target      int
	limit       int
	cancelGrace time.Duration

	// mu 保护以下全部字段。不变式：sealed 按 Seq 连续递增，首块 Seq = acked + 1（非空时），
	// 末块 Seq = nextSeq − 1；size = len(cur) + Σ len(sealed[i].Content)。
	mu        sync.Mutex
	cur       []byte
	curStep   int32
	sealed    []Chunk
	size      int
	nextSeq   int64
	acked     int64
	discarded bool

	// space 有空间腾出（或缓冲被丢弃）时得到一个信号；ready 有新块封好时得到一个信号；
	// full 写入方被背压挡住时得到一个信号（催上报）。容量均为 1。
	space chan struct{}
	ready chan struct{}
	full  chan struct{}
}

// New 构造缓冲。
func New(o Options) *Buffer {
	target := max(o.Target, utf8.UTFMax)
	if o.MaxChunk > 0 {
		target = min(target, o.MaxChunk)
	}
	return &Buffer{
		target: target, limit: o.Limit, cancelGrace: o.CancelGrace, nextSeq: 1,
		space: make(chan struct{}, 1), ready: make(chan struct{}, 1), full: make(chan struct{}, 1),
	}
}

func signal(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}

// Target 封块的目标大小（已按协议上限夹过）。
func (b *Buffer) Target() int { return b.target }

// Ready 有新块可上报时可读。
func (b *Buffer) Ready() <-chan struct{} { return b.ready }

// Full 有写入方被背压挡住时可读（上报循环据此提前一轮上报）。
func (b *Buffer) Full() <-chan struct{} { return b.full }

// Append 追加一段已掩码的文本（须为合法 UTF-8）到某个步骤。缓冲已满时阻塞到有空间为止；ctx 取消（过了
// CancelGrace 仍没有空间）返回其错误，缓冲被丢弃返回 ErrDiscarded。步骤切换时先把上一步的内容封块。
// 单次追加允许越过上限（软上限，超出量以一次追加为界）。
func (b *Buffer) Append(ctx context.Context, step int32, text string) error {
	return b.append(ctx.Done(), ctx.Err, step, text)
}

// AppendUntil 同 Append，但以 abort 通道代替 ctx：abort 关闭时返回 ErrDiscarded（不等宽限）。给没有 ctx、
// 以「硬停止」通道收尾的节点用。
func (b *Buffer) AppendUntil(abort <-chan struct{}, step int32, text string) error {
	return b.append(abort, func() error { return ErrDiscarded }, step, text)
}

// append Append / AppendUntil 的共同实现：done 可读时返回 cause()；cause 返回 ErrDiscarded 时不做取消宽限。
func (b *Buffer) append(done <-chan struct{}, cause func() error, step int32, text string) error {
	if text == "" {
		return nil
	}
	graced := false
	for {
		b.mu.Lock()
		if b.discarded {
			b.mu.Unlock()
			signal(b.space) // 把信号传给其他等待者
			return ErrDiscarded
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
				signal(b.space) // 仍有空间：把信号传给其他等待者
			}
			b.mu.Unlock()
			if sealed {
				signal(b.ready)
			}
			return nil
		}
		b.mu.Unlock()
		signal(b.full)
		select {
		case <-b.space:
		case <-done:
			err := cause()
			if graced || b.cancelGrace <= 0 || errors.Is(err, ErrDiscarded) {
				return err
			}
			graced = true
			t := time.NewTimer(b.cancelGrace)
			select {
			case <-b.space:
				t.Stop()
			case <-t.C:
				return err
			}
		}
	}
}

// Flush 把尚未封块的内容封成块（定时调用与收尾时调用）。
func (b *Buffer) Flush() {
	b.mu.Lock()
	sealed := b.sealLocked(true)
	b.mu.Unlock()
	if sealed {
		signal(b.ready)
	}
}

// sealLocked 封块：cur 达到目标大小时切出一块；force 时把剩余内容也封掉。调用方持锁。
func (b *Buffer) sealLocked(force bool) bool {
	sealed := false
	for len(b.cur) >= b.target || (force && len(b.cur) > 0) {
		n := CutPoint(b.cur, b.target)
		b.sealed = append(b.sealed, Chunk{Seq: b.nextSeq, Step: b.curStep, Content: string(b.cur[:n])})
		b.nextSeq++
		b.cur = b.cur[n:]
		sealed = true
	}
	if len(b.cur) == 0 {
		b.cur = nil // 释放底层数组（切片前移后旧内容仍被引用）
	}
	return sealed
}

// CutPoint 在 buf 的前 target 字节里选切点：优先最后一个换行之后；没有换行则退到字符边界，
// 不把一个 UTF-8 字符切成两半。len(buf) ≤ target 时整段切出。
func CutPoint(buf []byte, target int) int {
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
		return target // 不是合法 UTF-8（不应出现）：按字节切，保证前进
	}
	return n
}

// Pending 返回待上报的块（从最早未确认的块起，至多 maxChunks 块、约 maxBytes 字节，至少一块）；
// more 报告是否还有没装下的块。返回值是拷贝。
func (b *Buffer) Pending(maxChunks, maxBytes int) (chunks []Chunk, more bool) {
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
	return append([]Chunk(nil), b.sealed[:n]...), n < len(b.sealed)
}

// Ack 引擎已确认到 seq：丢弃不大于它的块并唤醒被背压阻塞的写入方。seq 不前进时是空操作。
func (b *Buffer) Ack(seq int64) {
	b.mu.Lock()
	if seq > b.nextSeq-1 {
		seq = b.nextSeq - 1 // 引擎确认了尚未产生的序号（不应出现）：按已产生的算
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
	b.sealed = append([]Chunk(nil), b.sealed[drop:]...)
	b.acked = seq
	b.mu.Unlock()
	signal(b.space)
}

// Acked 已确认的最大序号。
func (b *Buffer) Acked() int64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.acked
}

// Size 未确认内容（含尚未封块的）的字节数。
func (b *Buffer) Size() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.size
}

// Drained 报告是否全部日志都已封块并被确认。
func (b *Buffer) Drained() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.cur) == 0 && len(b.sealed) == 0
}

// Discard 丢弃全部内容并让此后的 Append 立即失败（租约失效：这些日志已无处可交）。
func (b *Buffer) Discard() {
	b.mu.Lock()
	b.discarded = true
	b.cur, b.sealed, b.size = nil, nil, 0
	b.mu.Unlock()
	signal(b.space)
}
