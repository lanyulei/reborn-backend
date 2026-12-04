package plugin

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/signal"
	"runtime/debug"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/lanyulei/reborn/backend/kit/plugin/internal/protocol"
)

// Handler 一个插件的处理函数：method 是方法名，req 是调用方给的原始字节（编码由双方约定，通常是 JSON）。
// ctx 在调用方取消或超时后结束。返回 *Error 表示业务错误。可被并发调用。
type Handler func(ctx context.Context, method string, req []byte) ([]byte, error)

// ErrNotLaunchedByHost 可执行文件不是由宿主拉起的（被手工执行了）。
var ErrNotLaunchedByHost = errors.New("plugin: this binary is a plugin and must be launched by its host")

// shutdownGrace 收到停止信号后等待在途请求结束的时长。
const shutdownGrace = 5 * time.Second

// ServeOption Serve 的可选项。
type ServeOption func(*serveOptions)

type serveOptions struct {
	meta any
}

// WithMeta 给插件附上自描述（任意可序列化为 JSON 的值，至多 32KB）：握手时报给宿主，由宿主决定怎么核对
// （见 Spec.Verify）；以 MetaFlag 为参数执行插件程序时打印出来。
func WithMeta(meta any) ServeOption {
	return func(o *serveOptions) { o.meta = meta }
}

// Serve 在插件进程里提供 plugins（插件名 → 处理函数），阻塞到宿主要求停止为止；正常停止返回 nil。
// 在插件的 main 函数里调用，返回后进程应当退出。
//
// 程序的唯一参数是 MetaFlag 时不提供服务：把自描述打印到标准输出后返回 nil。
func Serve(plugins map[string]Handler, opts ...ServeOption) error {
	var o serveOptions
	for _, opt := range opts {
		opt(&o)
	}
	var meta json.RawMessage
	if o.meta != nil {
		raw, err := json.Marshal(o.meta)
		if err != nil {
			return fmt.Errorf("plugin: encode meta: %w", err)
		}
		if len(raw) > protocol.MaxMetaBytes {
			return fmt.Errorf("plugin: meta is larger than %d bytes", protocol.MaxMetaBytes)
		}
		meta = raw
	}
	if len(os.Args) == 2 && os.Args[1] == MetaFlag {
		if meta == nil {
			return errors.New("plugin: this plugin has no meta (Serve was called without WithMeta)")
		}
		var out bytes.Buffer
		if err := json.Indent(&out, meta, "", "  "); err != nil {
			return err
		}
		out.WriteByte('\n')
		_, err := os.Stdout.Write(out.Bytes())
		return err
	}
	if os.Getenv(protocol.EnvMagic) != protocol.MagicValue {
		return ErrNotLaunchedByHost
	}
	if v := os.Getenv(protocol.EnvProtocol); v != strconv.Itoa(ProtocolVersion) {
		return fmt.Errorf("plugin: host protocol %q, this plugin speaks %d", v, ProtocolVersion)
	}
	if len(plugins) == 0 {
		return errors.New("plugin: no plugins to serve")
	}
	names := make([]string, 0, len(plugins))
	for name, h := range plugins {
		if !protocol.NamePattern.MatchString(name) || h == nil {
			return fmt.Errorf("plugin: invalid plugin %q", name)
		}
		names = append(names, name)
	}
	sort.Strings(names)
	maxReq := int64(protocol.DefaultMaxMessage)
	if n, err := strconv.ParseInt(os.Getenv(protocol.EnvMaxRequest), 10, 64); err == nil && n > 0 {
		maxReq = n
	}

	lf := os.NewFile(protocol.ListenerFD, "plugin-listener")
	ln, err := net.FileListener(lf)
	_ = lf.Close()
	if err != nil {
		return fmt.Errorf("plugin: inherit listener: %w", err)
	}
	srv := &http.Server{
		Handler:           &server{plugins: plugins, maxReq: maxReq},
		ReadHeaderTimeout: 5 * time.Second,
		MaxHeaderBytes:    16 << 10,
	}

	// 握手：标准输出的第一行。之后的标准输出与标准错误都只是日志。
	line, err := json.Marshal(protocol.Handshake{Protocol: ProtocolVersion, Plugins: names, Meta: meta})
	if err != nil {
		return err
	}
	if _, err := os.Stdout.Write(append(line, '\n')); err != nil {
		return fmt.Errorf("plugin: write handshake: %w", err)
	}

	// 停止信号有两个：SIGTERM，或标准输入关闭（宿主主动关闭它，或宿主进程已经不在了）。
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	// 这个 goroutine 在标准输入关闭时结束；进程先退出的话随进程一起结束。
	go func() {
		_, _ = io.Copy(io.Discard, os.Stdin)
		stop()
	}()
	served := make(chan error, 1)
	// 这个 goroutine 在 srv.Shutdown / srv.Close 之后结束。
	go func() { served <- srv.Serve(ln) }()

	select {
	case err := <-served:
		return err
	case <-ctx.Done():
	}
	sctx, cancel := context.WithTimeout(context.Background(), shutdownGrace)
	defer cancel()
	if err := srv.Shutdown(sctx); err != nil {
		_ = srv.Close()
	}
	if err := <-served; err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

// server 插件进程里的 HTTP 处理器。
type server struct {
	plugins map[string]Handler
	maxReq  int64
}

// ServeHTTP implements http.Handler.
func (s *server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	rest, ok := strings.CutPrefix(r.URL.Path, protocol.CallPath)
	name, method, ok2 := strings.Cut(rest, "/")
	h := s.plugins[name]
	if !ok || !ok2 || h == nil || r.Method != http.MethodPost {
		writeError(w, http.StatusNotFound, &Error{Code: CodeNotFound, Message: "no such plugin: " + name})
		return
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, s.maxReq))
	if err != nil {
		writeError(w, http.StatusRequestEntityTooLarge, &Error{Code: CodeTooLarge, Message: err.Error()})
		return
	}
	resp, err := invoke(r.Context(), h, method, body)
	if err != nil {
		var pe *Error
		if !errors.As(err, &pe) {
			pe = &Error{Code: CodeInternal, Message: err.Error()}
		}
		writeError(w, http.StatusUnprocessableEntity, pe)
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	_, _ = w.Write(resp) //nolint:gosec // 响应只经本机 socket 回到宿主，不会被浏览器渲染
}

// invoke 调用处理函数；panic 转成错误（堆栈写到标准错误，由宿主收进日志），进程继续服务。
func invoke(ctx context.Context, h Handler, method string, req []byte) (resp []byte, err error) {
	defer func() {
		if r := recover(); r != nil {
			_, _ = fmt.Fprintf(os.Stderr, "plugin handler panic: %v\n%s", r, debug.Stack())
			resp, err = nil, &Error{Code: CodePanic, Message: fmt.Sprint(r)}
		}
	}()
	return h(ctx, method, req)
}

func writeError(w http.ResponseWriter, status int, e *Error) {
	w.Header().Set(protocol.HeaderError, "1")
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(e)
}
