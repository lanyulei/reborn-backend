package runner

import (
	"bytes"
	"strconv"
	"strings"

	"github.com/lanyulei/reborn/backend/kit/secretmask"
)

// 执行器输出的去向：切行、掩码、进待上报缓冲；标准错误另留一段尾部拼失败原因。

// logLine 一行日志：掩码后进待上报缓冲。缓冲满时阻塞（背压）；运行被中断、作废或节点硬停止之后不再阻塞，
// 缓冲满就丢（见 logMasked）。
func (s *session) logLine(line string) {
	s.logMasked(s.mask.Mask(line))
}

// logMasked 把一段已掩码的文本作为一行送进待上报缓冲。s.mute 关闭之前缓冲满了就阻塞；关闭之后（运行被中断、
// 节点硬停止）不等空间：引擎不可达时缓冲腾不出来，执行器卡在写标准输出上就收不了尾、写不出最终状态，最后被
// 强杀。丢掉的行数记下来，缓冲一有空间就在日志里注明。可并发调用（标准输出、标准错误各一个 goroutine）。
func (s *session) logMasked(text string) {
	s.noteDropped()
	if err := s.out.appendLog(s.mute, strings.ToValidUTF8(text, "�")+"\n"); err != nil {
		// 缓冲已满且不再背压，或运行已作废（日志无处可交）。
		s.dropped.Add(1)
	}
}

// noteDropped 有因缓冲已满而丢掉的日志行时，在日志里补一行说明（缓冲仍满就留到下次）。
func (s *session) noteDropped() {
	n := s.dropped.Load()
	if n == 0 {
		return
	}
	note := "==> log truncated: " + strconv.FormatInt(n, 10) + " line(s) dropped after the run was interrupted (the log buffer was full)\n"
	if s.out.appendLog(s.mute, note) == nil {
		s.dropped.Add(-n)
	}
}

// longLine 返回一条输出流里超长行的处理函数：超长行按 maxLineBytes 切成段送来，这里用流式掩码处理——切点落在
// 某个凭据中间时，前半截留到下一段到来再一起判断，不会把半截凭据各自送出去。掩码器在第一次用到时才建
// （超长行少见）。返回的函数只由读这条流的那一个 goroutine 调用。
func (s *session) longLine() func(piece []byte, end bool) {
	var m *secretmask.Masker
	return func(piece []byte, end bool) {
		if m == nil {
			m = secretmask.New(s.secrets...)
		}
		out := m.Write(piece)
		if end {
			out += m.Flush()
		}
		if out != "" {
			s.logMasked(out)
		}
	}
}

// lineWriter 把写入切成行交给 fn（不含换行符）。只由一个 goroutine 写。
//
// 超过 maxLineBytes 的行按这个长度切成段：设了 long 时各段交给 long（end 标出这一行的最后一段，可以是空段），
// 不再交给 fn——切点可能落在凭据中间，逐段各自掩码会把两个半截都放出去，long 用带状态的流式掩码处理；
// 没设 long 时各段照旧交给 fn。
type lineWriter struct {
	fn   func(line []byte)
	long func(piece []byte, end bool)
	buf  []byte
	// inLong 当前这一行已经切出去过至少一段。
	inLong bool
}

func newLineWriter(fn func(line []byte)) *lineWriter { return &lineWriter{fn: fn} }

func (w *lineWriter) Write(p []byte) (int, error) {
	w.buf = append(w.buf, p...)
	for {
		i := bytes.IndexByte(w.buf, '\n')
		if i < 0 {
			if len(w.buf) < maxLineBytes {
				break
			}
			// 过长的行：按上限切开
			w.piece(w.buf[:maxLineBytes], false)
			w.inLong = true
			w.buf = w.buf[maxLineBytes:]
			continue
		}
		line := bytes.TrimSuffix(w.buf[:i], []byte("\r"))
		if w.inLong {
			w.piece(line, true)
			w.inLong = false
		} else {
			w.fn(line)
		}
		w.buf = w.buf[i+1:]
	}
	if len(w.buf) == 0 {
		w.buf = nil
	}
	return len(p), nil
}

// piece 交出超长行的一段。
func (w *lineWriter) piece(b []byte, end bool) {
	switch {
	case w.long != nil:
		w.long(b, end)
	case len(b) > 0:
		w.fn(b)
	}
}

// flush 把没有换行结尾的尾巴交出去。
func (w *lineWriter) flush() {
	switch {
	case w.inLong:
		w.piece(w.buf, true)
		w.inLong = false
	case len(w.buf) > 0:
		w.fn(w.buf)
	}
	w.buf = nil
}

// tailBuffer 只保留最后约 tailLimit 字节的写入缓冲，只用于拼失败原因。只由一个 goroutine 写，命令结束后才读。
//
// 内容出去之前要整段掩码，所以保留的必须是完整的行：从中间截开的那一行可能正好截在凭据中间，剩下的后半截
// 掩码器认不出来。截断之后丢到下一个换行为止；窗口里没有换行（一行比 tailLimit 还长）就整段换成 tailTruncated，
// 并把这一行此后到来的部分一并丢掉。
type tailBuffer struct {
	buf []byte
	// skip 正在丢弃一行的剩余部分（它的开头已经被截掉）。
	skip bool
}

func (b *tailBuffer) Write(p []byte) (int, error) {
	n := len(p)
	if b.skip {
		i := bytes.IndexByte(p, '\n')
		if i < 0 {
			return n, nil
		}
		p, b.skip = p[i+1:], false
	}
	b.buf = append(b.buf, p...)
	if len(b.buf) > tailLimit {
		window := b.buf[len(b.buf)-tailLimit:]
		if i := bytes.IndexByte(window, '\n'); i >= 0 {
			b.buf = append(b.buf[:0], window[i+1:]...)
		} else {
			b.buf = append(b.buf[:0], tailTruncated...)
			b.skip = true
		}
	}
	return n, nil
}

func (b *tailBuffer) String() string { return strings.ToValidUTF8(string(b.buf), "�") }
