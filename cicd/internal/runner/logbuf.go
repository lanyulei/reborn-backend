package runner

import (
	"context"
	"time"

	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
	"github.com/lanyulei/reborn/backend/kit/logbuf"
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

// logBuffer 作业日志的有界缓冲（按步骤分组）：封块 / 重传 / 背压的骨架在 kit/logbuf，这里只把块转成本域的协议类型。
type logBuffer struct {
	*logbuf.Buffer
}

func newLogBuffer(target, limit int) *logBuffer {
	return &logBuffer{Buffer: logbuf.New(logbuf.Options{
		Target: target, Limit: limit, MaxChunk: cc.MaxLogChunkBytes, CancelGrace: appendCancelGrace,
	})}
}

// Append 追加一段已掩码的文本到某个步骤。缓冲已满时阻塞到有空间为止；ctx 取消后再宽限 appendCancelGrace 一次，
// 仍没有空间才放弃。步骤切换时先把上一步的内容封块。
func (b *logBuffer) Append(ctx context.Context, step int32, text string) error {
	return b.Buffer.Append(ctx, step, text)
}

// Pending 返回待上报的块（至多 maxChunks 块、约 maxBytes 字节，至少一块）。
func (b *logBuffer) Pending(maxChunks, maxBytes int) []cc.LogChunk {
	chunks, _ := b.Buffer.Pending(maxChunks, maxBytes)
	out := make([]cc.LogChunk, len(chunks))
	for i, c := range chunks {
		out[i] = cc.LogChunk{Seq: c.Seq, Step: c.Step, Content: c.Content}
	}
	return out
}
