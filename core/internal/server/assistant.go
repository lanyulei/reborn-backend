package server

import (
	"context"
	"io"
	"net/http"
	"time"

	assistantv1 "github.com/lanyulei/reborn/backend/core/api/assistant/v1"
	assistantservice "github.com/lanyulei/reborn/backend/core/internal/service/assistant"

	"github.com/go-kratos/kratos/v3/errors"
	khttp "github.com/go-kratos/kratos/v3/transport/http"
	"google.golang.org/protobuf/proto"
)

// SSE 中继参数（数据面产出事件，core 原样转给浏览器；与容器平台的日志流共用 relaySSE）。
const (
	// ssePingInterval 注释行心跳间隔：探测客户端断开并防止代理空闲断连。
	ssePingInterval = 15 * time.Second
	// sseMaxDuration 单个流的硬上限（数据面另有可配置的单轮 timeout，此为兜底）。
	sseMaxDuration = 15 * time.Minute
	// sseWriteTimeout 单次写出的时限：客户端连着却不读时 Write 会一直阻塞；到点即判定断开并取消中继。
	sseWriteTimeout = 30 * time.Second
)

// registerAssistantStream 以原生路由绑定 AssistantChatService 的 Chat/Confirm。
//
// 这是 protoc-gen-go-http 表达不了的 SSE 流式输出（AGENTS §5 的有意偏离）：契约仍由 proto 定义（路径与注解
// 一致、进入授权枚举、生成 Operation 常量与 swagger），handler 复刻生成代码流程：Bind → SetOperation → 中间件链
// （recovery/tracing/logging/validate/ratelimit/auth/authz）。中间件链只包裹一次毫秒级"预检"并立即返回，
// 之后向 AI 数据面建立流并逐事件中继——限流/日志/tracing 看到的是短请求，分钟级长连接不会拉偏它们的统计。
func registerAssistantStream(srv *khttp.Server, chat *assistantservice.AssistantChatService) {
	base, stop := context.WithCancel(context.Background())
	srv.RegisterOnShutdown(stop)
	r := srv.Route("/api/v1/assistant")
	r.POST("/chat", assistantStreamHandler(base, assistantv1.OperationAssistantChatServiceChat,
		func() *assistantv1.ChatRequest { return &assistantv1.ChatRequest{} }, chat.OpenChat))
	r.POST("/confirm", assistantStreamHandler(base, assistantv1.OperationAssistantChatServiceConfirm,
		func() *assistantv1.ConfirmRequest { return &assistantv1.ConfirmRequest{} }, chat.OpenConfirm))
}

// assistantStreamHandler 构造 SSE 中继处理函数：预检（鉴权/授权/校验）→ 向数据面建立流 → 中继。
// 数据面在轮次开始前的失败（停用/会话不存在/忙/未部署）仍以标准 JSON 错误与 HTTP 状态码返回；
// 响应头在流建立成功后才写出，流式开始后的失败由数据面以 error 事件下发。
func assistantStreamHandler[T proto.Message](base context.Context, operation string, newReq func() T,
	open func(ctx context.Context, req T) (io.ReadCloser, error),
) khttp.HandlerFunc {
	return func(ctx khttp.Context) error {
		in := newReq()
		if err := ctx.Bind(in); err != nil {
			return err
		}
		khttp.SetOperation(ctx, operation)
		var authed context.Context
		preflight := ctx.Middleware(func(c context.Context, _ any) (any, error) {
			authed = c
			return nil, nil
		})
		if _, err := preflight(ctx, in); err != nil {
			return err
		}
		if authed == nil {
			return errors.InternalServer("ASSISTANT_UNSPECIFIED", "authorization context missing")
		}
		flusher, ok := ctx.Response().(http.Flusher)
		if !ok {
			return errors.InternalServer("ASSISTANT_UNSPECIFIED", "streaming not supported by response writer")
		}
		// 流式阶段脱离请求 ctx（它带着服务器的请求超时），改挂停机信号与硬上限；身份等值仍沿用预检后的 ctx。
		runCtx, cancel := context.WithTimeout(context.WithoutCancel(authed), sseMaxDuration)
		defer cancel()
		stopOnShutdown := context.AfterFunc(base, cancel)
		defer stopOnShutdown()
		body, err := open(runCtx, in)
		if err != nil {
			return err
		}
		defer func() { _ = body.Close() }()
		// 请求体已读完：清除连接读截止时间（Server.ReadTimeout），否则它在流式期间到点会让 net/http 后台读报错
		// 并取消请求 ctx。
		_ = http.NewResponseController(ctx.Response()).SetReadDeadline(time.Time{})
		w := ctx.Response()
		h := w.Header()
		h.Set("Content-Type", "text/event-stream; charset=utf-8")
		// no-transform：禁止中间层（开发服务器、网关的 gzip 等）改写响应体——压缩会把整条流攒到结束才下发。
		h.Set("Cache-Control", "no-cache, no-transform")
		h.Set("Connection", "keep-alive")
		h.Set("X-Accel-Buffering", "no")
		w.WriteHeader(http.StatusOK)
		flusher.Flush()
		relaySSE(runCtx, cancel, body, w, flusher)
		// 本服务不设全局 WriteTimeout：流结束后清掉连接上的写截止时间，免得连接复用时误伤后续响应。
		_ = http.NewResponseController(w).SetWriteDeadline(time.Time{})
		return nil
	}
}
