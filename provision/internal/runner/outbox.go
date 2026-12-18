package runner

import (
	"sync"
	"time"

	"github.com/lanyulei/reborn/backend/kit/logbuf"
	pc "github.com/lanyulei/reborn/backend/kit/provisioncontract"
)

const (
	// chunkTarget 日志块的目标大小：攒够即封块（远小于协议上限 MaxLogChunkBytes）。
	chunkTarget = 32 << 10
	// bufferLimit 未确认日志的内存上限（每个运行）：到达后 appendLog 阻塞，背压经管道传给执行器。
	bufferLimit = 4 << 20
)

// errDiscarded 缓冲已被丢弃（租约失效，运行作废）或节点硬停止。
var errDiscarded = logbuf.ErrDiscarded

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

// outbox 一次运行待上报的日志与进度事件：日志的封块 / 重传 / 背压是 kit/logbuf 的骨架（与作业、持续交付的节点
// 共用），这里多管一路带序号的进度事件；两者都保留到引擎确认为止，失败后从确认序号之后重传。
type outbox struct {
	logs *logbuf.Buffer

	// mu 保护 events 与两个序号。不变式：events 按 Seq 连续递增，首个 Seq = ackedEvent + 1（非空时）。
	mu         sync.Mutex
	events     []pc.ProgressEvent
	nextEvent  int64
	ackedEvent int64
	discarded  bool
}

func newOutbox(target, limit int) *outbox {
	return &outbox{
		logs:      logbuf.New(logbuf.Options{Target: target, Limit: limit, MaxChunk: pc.MaxLogChunkBytes}),
		nextEvent: 1,
	}
}

// full 写入方被背压挡住时可读（催上报）。
func (b *outbox) full() <-chan struct{} { return b.logs.Full() }

// appendLog 追加一段已掩码的文本（须为合法 UTF-8）。缓冲已满时阻塞到有空间为止；abort 关闭或缓冲被丢弃
// 返回 errDiscarded。单次追加允许越过上限（软上限，超出量以一次追加为界）。
func (b *outbox) appendLog(abort <-chan struct{}, text string) error {
	return b.logs.AppendUntil(abort, 0, text)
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

// pending 把尚未封块的日志封掉，返回待上报的内容：从最早未确认的起，日志至多 MaxLogChunks 块、
// 事件至多 MaxEvents 条。more 报告是否还有没装下的。
func (b *outbox) pending() (chunks []pc.LogChunk, events []pc.ProgressEvent, more bool) {
	b.logs.Flush()
	raw, moreLogs := b.logs.Pending(pc.MaxLogChunks, pc.MaxLogChunks*pc.MaxLogChunkBytes)
	chunks = make([]pc.LogChunk, len(raw))
	for i, c := range raw {
		chunks[i] = pc.LogChunk{Seq: c.Seq, Content: c.Content}
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	ne := min(len(b.events), pc.MaxEvents)
	return chunks, append([]pc.ProgressEvent(nil), b.events[:ne]...), moreLogs || ne < len(b.events)
}

// ack 引擎已确认到日志序号 seq、事件序号 eventSeq：丢弃不大于它们的内容并唤醒被背压阻塞的写入方。
// 序号不前进时是空操作。
func (b *outbox) ack(seq, eventSeq int64) {
	b.logs.Ack(seq)
	b.mu.Lock()
	defer b.mu.Unlock()
	// 引擎确认了尚未产生的序号（不应出现）：按已产生的算。
	eventSeq = min(eventSeq, b.nextEvent-1)
	if eventSeq > b.ackedEvent {
		drop := min(int(eventSeq-b.ackedEvent), len(b.events))
		b.events = append([]pc.ProgressEvent(nil), b.events[drop:]...)
		b.ackedEvent = eventSeq
	}
}

// confirmed 引擎已确认的日志块数与事件数之和：只增不减，用来判断一次上报有没有进展。
func (b *outbox) confirmed() int64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.logs.Acked() + b.ackedEvent
}

// drained 报告是否全部日志与事件都已被确认。
func (b *outbox) drained() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.logs.Drained() && len(b.events) == 0
}

// discard 丢弃全部内容并让此后的 appendLog 立即失败（租约失效：这些内容已无处可交）。
func (b *outbox) discard() {
	b.mu.Lock()
	b.discarded = true
	b.events = nil
	b.mu.Unlock()
	b.logs.Discard()
}

// signal 往容量为 1 的通道投一个信号；已有信号待取时不阻塞。
func signal(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}
