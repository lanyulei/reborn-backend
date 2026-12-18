package runner

import (
	"context"

	"github.com/lanyulei/reborn/backend/kit/jobcontract"
	"github.com/lanyulei/reborn/backend/kit/logbuf"
)

const (
	// chunkTarget 日志块的目标大小：攒够即封块（远小于协议上限 MaxLogChunkBytes）。
	chunkTarget = 32 << 10
	// bufferLimit 未确认日志的内存上限（每个作业）：到达后 Append 阻塞，背压经管道传给子进程。
	bufferLimit = 4 << 20
	// reportMaxBytes 单次上报携带的日志字节数上限（控制请求体大小，远低于引擎的 8MiB 上限）。
	reportMaxBytes = 1 << 20
)

// errDiscarded 缓冲已被丢弃（租约失效，作业作废）。
var errDiscarded = logbuf.ErrDiscarded

// logBuffer 作业日志的有界缓冲：封块 / 重传 / 背压的骨架在 kit/logbuf，这里只把块转成本域的协议类型。
type logBuffer struct {
	*logbuf.Buffer
}

func newLogBuffer(target, limit int) *logBuffer {
	return &logBuffer{Buffer: logbuf.New(logbuf.Options{Target: target, Limit: limit, MaxChunk: jobcontract.MaxLogChunkBytes})}
}

// Append 追加一段已掩码的文本（须为合法 UTF-8）。缓冲已满时阻塞到有空间为止；
// ctx 取消返回其错误，缓冲被丢弃返回 errDiscarded。
func (b *logBuffer) Append(ctx context.Context, text string) error {
	return b.Buffer.Append(ctx, 0, text)
}

// Pending 返回待上报的块（从最早未确认的块起，至多 maxChunks 块、约 maxBytes 字节，至少一块）。
func (b *logBuffer) Pending(maxChunks, maxBytes int) []jobcontract.LogChunk {
	chunks, _ := b.Buffer.Pending(maxChunks, maxBytes)
	out := make([]jobcontract.LogChunk, len(chunks))
	for i, c := range chunks {
		out[i] = jobcontract.LogChunk{Seq: c.Seq, Content: c.Content}
	}
	return out
}
