package runner

import (
	"bytes"
	"errors"
	"sync"
	"time"
	"unicode/utf8"

	pc "github.com/lanyulei/reborn/backend/kit/provisioncontract"
)

const (
	// chunkTarget 日志块的目标大小：攒够即封块（远小于协议上限 MaxLogChunkBytes）。
	chunkTarget = 32 << 10
	// bufferLimit 未确认日志的内存上限（每个运行）：到达后 appendLog 阻塞，背压经管道传给执行器。
	bufferLimit = 4 << 20
)

// errDiscarded 缓冲已被丢弃（租约失效，运行作废）或节点硬停止。
var errDiscarded = errors.New("output buffer discarded")

// clock 单调时钟：只用来量时间间隔，绝不拿读数与引擎的时间比较。测试用假实现替换。
type clock interface {
	// Now 当前读数（含单调分量），只用于 Sub。
	Now() time.Time
	// After d 之后可读。
	After(d time.Duration) <-chan time.Time
}

// realClock 系统时钟。
type realClock struct{}

func (realClock) Now() time.Time                         { return time.Now() }
func (realClock) After(d time.Duration) <-chan time.Time { return time.After(d) }

// outbox 一次运行待上报的日志与进度事件：日志先攒进 cur，攒够或上报前封成带序号的块；封好的块与事件保留到
// 引擎确认为止，失败后从确认序号之后重传。日志缓冲满时 appendLog 阻塞（背压），不丢日志。
//
// dup: 日志块的封块 / 重传 / 背压与 job、cicd 节点的 logBuffer 同构（各自绑在本域的 LogChunk 类型上，
// 这里还多管一路进度事件）。三份收敛到 kit 要动 job / cicd，随它们切到 kit/secretmask 的那次改动一起做。
type outbox struct {
	target int
	limit  int

	// mu 保护以下全部字段。不变式：chunks 按 Seq 连续递增，首块 Seq = acked + 1（非空时）；
	// size = len(cur) + Σ len(chunks[i].Content)；events 按 Seq 连续递增，首个 Seq = ackedEvent + 1。
	mu         sync.Mutex
	cur        []byte
	chunks     []pc.LogChunk
	size       int
	nextSeq    int64
	acked      int64
	events     []pc.ProgressEvent
	nextEvent  int64
	ackedEvent int64
	discarded  bool

	// space 有空间腾出（或缓冲被丢弃）时得到一个信号；full 写入方被背压挡住时得到一个信号（催上报）。容量均为 1。
	space chan struct{}
	full  chan struct{}
}

func newOutbox(target, limit int) *outbox {
	return &outbox{
		target: min(max(target, utf8.UTFMax), pc.MaxLogChunkBytes), limit: limit, nextSeq: 1, nextEvent: 1,
		space: make(chan struct{}, 1), full: make(chan struct{}, 1),
	}
}

func signal(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}

// appendLog 追加一段已掩码的文本（须为合法 UTF-8）。缓冲已满时阻塞到有空间为止；abort 关闭或缓冲被丢弃
// 返回 errDiscarded。单次追加允许越过上限（软上限，超出量以一次追加为界）。
func (b *outbox) appendLog(abort <-chan struct{}, text string) error {
	if text == "" {
		return nil
	}
	for {
		b.mu.Lock()
		if b.discarded {
			b.mu.Unlock()
			signal(b.space) // 把信号传给其他等待者
			return errDiscarded
		}
		if b.size < b.limit {
			b.cur = append(b.cur, text...)
			b.size += len(text)
			b.sealLocked(false)
			if b.size < b.limit {
				signal(b.space) // 仍有空间：把信号传给其他等待者
			}
			b.mu.Unlock()
			return nil
		}
		b.mu.Unlock()
		signal(b.full)
		select {
		case <-b.space:
		case <-abort:
			return errDiscarded
		}
	}
}

// addEvent 登记一条进度事件并编上序号。缓冲已丢弃时是空操作。
func (b *outbox) addEvent(e pc.ProgressEvent) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.discarded {
		return
	}
	e.Seq = b.nextEvent
	b.nextEvent++
	b.events = append(b.events, e)
}

// sealLocked 封块：cur 达到目标大小时切出一块；force 时把剩余内容也封掉。调用方持锁。
func (b *outbox) sealLocked(force bool) {
	for len(b.cur) >= b.target || (force && len(b.cur) > 0) {
		n := cutPoint(b.cur, b.target)
		b.chunks = append(b.chunks, pc.LogChunk{Seq: b.nextSeq, Content: string(b.cur[:n])})
		b.nextSeq++
		b.cur = b.cur[n:]
	}
	if len(b.cur) == 0 {
		b.cur = nil // 释放底层数组（切片前移后旧内容仍被引用）
	}
}

// cutPoint 在 buf 的前 target 字节里选切点：优先最后一个换行之后；没有换行则退到字符边界，
// 不把一个 UTF-8 字符切成两半。len(buf) ≤ target 时整段切出。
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
		return target // 不是合法 UTF-8（不应出现）：按字节切，保证前进
	}
	return n
}

// pending 把尚未封块的日志封掉，返回待上报的内容：从最早未确认的起，日志至多 MaxLogChunks 块、
// 事件至多 MaxEvents 条。more 报告是否还有没装下的。
func (b *outbox) pending() (chunks []pc.LogChunk, events []pc.ProgressEvent, more bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.sealLocked(true)
	nc := min(len(b.chunks), pc.MaxLogChunks)
	ne := min(len(b.events), pc.MaxEvents)
	more = nc < len(b.chunks) || ne < len(b.events)
	return append([]pc.LogChunk(nil), b.chunks[:nc]...), append([]pc.ProgressEvent(nil), b.events[:ne]...), more
}

// ack 引擎已确认到日志序号 seq、事件序号 eventSeq：丢弃不大于它们的内容并唤醒被背压阻塞的写入方。
// 序号不前进时是空操作。
func (b *outbox) ack(seq, eventSeq int64) {
	b.mu.Lock()
	// 引擎确认了尚未产生的序号（不应出现）：按已产生的算。
	seq = min(seq, b.nextSeq-1)
	eventSeq = min(eventSeq, b.nextEvent-1)
	freed := false
	if seq > b.acked {
		drop := min(int(seq-b.acked), len(b.chunks))
		for _, c := range b.chunks[:drop] {
			b.size -= len(c.Content)
		}
		b.chunks = append([]pc.LogChunk(nil), b.chunks[drop:]...)
		b.acked = seq
		freed = true
	}
	if eventSeq > b.ackedEvent {
		drop := min(int(eventSeq-b.ackedEvent), len(b.events))
		b.events = append([]pc.ProgressEvent(nil), b.events[drop:]...)
		b.ackedEvent = eventSeq
	}
	b.mu.Unlock()
	if freed {
		signal(b.space)
	}
}

// confirmed 引擎已确认的日志块数与事件数之和：只增不减，用来判断一次上报有没有进展。
func (b *outbox) confirmed() int64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.acked + b.ackedEvent
}

// drained 报告是否全部日志与事件都已被确认。
func (b *outbox) drained() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.cur) == 0 && len(b.chunks) == 0 && len(b.events) == 0
}

// discard 丢弃全部内容并让此后的 appendLog 立即失败（租约失效：这些内容已无处可交）。
func (b *outbox) discard() {
	b.mu.Lock()
	b.discarded = true
	b.cur, b.chunks, b.events, b.size = nil, nil, nil, 0
	b.mu.Unlock()
	signal(b.space)
}
