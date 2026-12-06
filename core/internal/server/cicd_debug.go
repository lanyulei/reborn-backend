package server

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"time"

	cicdv1 "github.com/lanyulei/reborn/backend/core/api/cicd/v1"
	bizcicd "github.com/lanyulei/reborn/backend/core/internal/biz/cicd"
	cicdservice "github.com/lanyulei/reborn/backend/core/internal/service/cicd"
	systemservice "github.com/lanyulei/reborn/backend/core/internal/service/system"
	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
	"github.com/lanyulei/reborn/backend/kit/throttle"

	"github.com/coder/websocket"
	kerrors "github.com/go-kratos/kratos/v3/errors"
	khttp "github.com/go-kratos/kratos/v3/transport/http"
)

const (
	// cicdDebugConnectTimeout 核销票据、等执行节点接入并连上引擎的时限（契约：节点接入等待 60s + 建连余量）。
	cicdDebugConnectTimeout = cc.DebugAttachWait + 20*time.Second
	// cicdDebugMaxDuration 终端连接在 core 侧的硬上限（引擎的会话上限是 1 小时）。
	cicdDebugMaxDuration = cc.DebugMaxDuration + 5*time.Minute
	// cicdDebugMaxFailuresPerMinute 同一来源每分钟允许的无效票据次数，超过后一分钟内 429。
	cicdDebugMaxFailuresPerMinute = 20
	cicdDebugReadLimit            = cc.DebugMaxFrameSize + 16
)

// registerCicdDebug 调试终端的 WebSocket 入口：GET /api/v1/cicd/debug?ticket=<一次性票据>。
//
// 与容器平台 Web 终端（registerK8sStreams 里的 /k8s/exec）同一做法：匿名入口（见 opcode.CicdDebugConnect），票据在用例层核销；
// 帧格式相同，core 只做二进制帧的双向中继（relayExec）。停机时取消全部在途连接。
func registerCicdDebug(srv *khttp.Server, debug *cicdservice.DebugService, allowedOrigins []string, logger *slog.Logger) {
	base, stop := context.WithCancel(context.Background())
	srv.RegisterOnShutdown(stop)
	limit := throttle.NewWindow(throttle.WindowOptions{MaxFailures: cicdDebugMaxFailuresPerMinute})
	srv.Route("/api/v1/cicd").GET("/debug", func(ctx khttp.Context) error {
		khttp.SetOperation(ctx, systemservice.OperationCicdDebugConnect)
		var authed context.Context
		// 预检不带请求内容：票据不进请求日志。
		preflight := ctx.Middleware(func(c context.Context, _ any) (any, error) {
			authed = c
			return nil, nil
		})
		if _, err := preflight(ctx, nil); err != nil {
			return err
		}
		if authed == nil {
			return cicdv1.ErrorCicdDebugUnavailable("request context missing")
		}
		ticket := ctx.Request().URL.Query().Get("ticket")
		if ticket == "" {
			return bizcicd.ErrDebugTicketInvalid
		}
		clientIP := systemservice.ClientIP(authed)
		if !limit.Allow(clientIP) {
			return errK8sExecThrottled
		}
		_ = http.NewResponseController(ctx.Response()).SetReadDeadline(time.Time{})
		client, err := websocket.Accept(ctx.Response(), ctx.Request(), &websocket.AcceptOptions{
			OriginPatterns:  allowedOrigins,
			CompressionMode: websocket.CompressionDisabled,
		})
		if err != nil {
			// Accept 已写出错误响应（Origin 不符为 403，非 WebSocket 请求为 400/426）。
			return nil
		}
		client.SetReadLimit(cicdDebugReadLimit)
		defer func() { _ = client.CloseNow() }()

		runCtx, cancel := context.WithTimeout(context.WithoutCancel(authed), cicdDebugMaxDuration)
		defer cancel()
		stopOnShutdown := context.AfterFunc(base, cancel)
		defer stopOnShutdown()

		connectCtx, connectCancel := context.WithTimeout(runCtx, cicdDebugConnectTimeout)
		plane, err := debug.Connect(connectCtx, ticket, clientIP)
		connectCancel()
		if err != nil {
			ke := kerrors.FromError(err)
			if ke.Code == http.StatusUnauthorized {
				limit.Fail(clientIP)
			}
			if ke.Code >= 500 {
				logger.WarnContext(runCtx, "cicd debug connect failed", "reason", ke.Reason, "error", err)
			}
			status, _ := json.Marshal(cc.DebugStatus{State: cc.DebugStateClosed, Reason: ke.Reason, Message: ke.Message})
			wctx, wcancel := context.WithTimeout(runCtx, 5*time.Second)
			_ = client.Write(wctx, websocket.MessageBinary, append([]byte{cc.DebugFrameStatus}, status...))
			wcancel()
			_ = client.Close(websocket.StatusPolicyViolation, ke.Reason)
			return nil
		}
		defer func() { _ = plane.Close() }()

		relayExec(runCtx, cancel, client, plane)
		_ = client.Close(websocket.StatusNormalClosure, "")
		return nil
	})
}
