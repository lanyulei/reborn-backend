package server

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	cicdv1 "github.com/lanyulei/reborn/backend/core/api/cicd/v1"
	bizcicd "github.com/lanyulei/reborn/backend/core/internal/biz/cicd"
	cicdservice "github.com/lanyulei/reborn/backend/core/internal/service/cicd"
	systemservice "github.com/lanyulei/reborn/backend/core/internal/service/system"

	khttp "github.com/go-kratos/kratos/v3/transport/http"
)

// cicdOpenMaxBody 开放入口的请求体上限：代码平台的 push 事件带提交列表，GitLab 单次至多 20 条提交，2MiB 足够。
const cicdOpenMaxBody = 2 << 20

// cicdStreamMaxDuration 单个日志流在 core 侧的硬上限（服务层另有内容上限）。
const cicdStreamMaxDuration = 2*time.Hour + time.Minute

// registerCicdOpen 以原生路由绑定持续交付的两个开放入口：
//
//	POST /api/v1/open/cicd/webhook/{source_id}   代码平台 webhook（按来源密钥对原始请求体验签）
//	POST /api/v1/open/cicd/pipeline/{id}/run     API 触发（Bearer 调用令牌）
//
// 不经生成代码绑定的原因：签名对「原始请求体」计算，而生成的绑定只给出解码后的消息。两个入口不走用户登录
// （见 authExempt），认证在用例层完成；其余中间件照常经过。
func registerCicdOpen(srv *khttp.Server, open *cicdservice.OpenService) {
	r := srv.Route("/api/v1/open/cicd")
	r.POST("/webhook/{source_id}", func(ctx khttp.Context) error {
		khttp.SetOperation(ctx, systemservice.OperationCicdWebhook)
		req := ctx.Request()
		body, err := io.ReadAll(io.LimitReader(req.Body, cicdOpenMaxBody+1))
		if err != nil || len(body) > cicdOpenMaxBody {
			return cicdv1.ErrorCicdWebhookInvalid("request body is unreadable or larger than 2MiB")
		}
		h := bizcicd.WebhookHeaders{
			GitlabToken: req.Header.Get("X-Gitlab-Token"), GitlabEvent: req.Header.Get("X-Gitlab-Event"), GitlabUUID: req.Header.Get("X-Gitlab-Event-UUID"),
			GithubSignature: req.Header.Get("X-Hub-Signature-256"), GithubEvent: req.Header.Get("X-GitHub-Event"), GithubDelivery: req.Header.Get("X-GitHub-Delivery"),
			GiteaSignature: req.Header.Get("X-Gitea-Signature"), GiteaEvent: req.Header.Get("X-Gitea-Event"), GiteaDelivery: req.Header.Get("X-Gitea-Delivery"),
			GiteeToken: req.Header.Get("X-Gitee-Token"), GiteeEvent: req.Header.Get("X-Gitee-Event"),
		}
		sourceID := ctx.Vars().Get("source_id")
		handler := ctx.Middleware(func(c context.Context, _ any) (any, error) { return open.Webhook(c, sourceID, h, body) })
		out, err := handler(ctx, nil)
		if err != nil {
			return err
		}
		return writeJSON(ctx.Response(), out)
	})
	r.POST("/pipeline/{id}/run", func(ctx khttp.Context) error {
		khttp.SetOperation(ctx, systemservice.OperationCicdOpenRun)
		req := ctx.Request()
		body, err := io.ReadAll(io.LimitReader(req.Body, cicdOpenMaxBody+1))
		if err != nil || len(body) > cicdOpenMaxBody {
			return cicdv1.ErrorCicdInputsInvalid("request body is unreadable or larger than 2MiB")
		}
		id := ctx.Vars().Get("id")
		authorization := req.Header.Get("Authorization")
		handler := ctx.Middleware(func(c context.Context, _ any) (any, error) { return open.Fire(c, id, authorization, body) })
		out, err := handler(ctx, nil)
		if err != nil {
			return err
		}
		return writeJSON(ctx.Response(), out)
	})
}

// registerCicdBadge 流水线状态徽章：GET /api/v1/cicd/pipeline/{id}/badge.svg?t=<令牌>[&branch=<分支>]。匿名（见 opcode.CicdBadge），
// 令牌校验在用例层；不存在 / 令牌不符一律 404，不泄露流水线是否存在。响应禁止缓存：徽章要反映最近一次运行。
func registerCicdBadge(srv *khttp.Server, badges *cicdservice.BadgeService) {
	srv.Route("/api/v1/cicd").GET("/pipeline/{id}/badge.svg", func(ctx khttp.Context) error {
		khttp.SetOperation(ctx, systemservice.OperationCicdBadge)
		q := ctx.Request().URL.Query()
		id, token, branch := ctx.Vars().Get("id"), q.Get("t"), q.Get("branch")
		handler := ctx.Middleware(func(c context.Context, _ any) (any, error) { return badges.Render(c, id, token, branch) })
		out, err := handler(ctx, nil)
		if err != nil {
			if errors.Is(err, bizcicd.ErrPipelineNotFound) || bizcicd.Rejected(err) {
				return cicdv1.ErrorCicdPipelineNotFound("badge not found")
			}
			return err
		}
		svg, _ := out.([]byte)
		w := ctx.Response()
		h := w.Header()
		h.Set("Content-Type", "image/svg+xml; charset=utf-8")
		h.Set("Cache-Control", "no-cache, no-store, max-age=0, must-revalidate")
		h.Set("X-Content-Type-Options", "nosniff")
		h.Set("Content-Security-Policy", "default-src 'none'; style-src 'unsafe-inline'")
		w.WriteHeader(http.StatusOK)
		_, err = w.Write(svg)
		return err
	})
}

func writeJSON(w http.ResponseWriter, v any) error {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	return json.NewEncoder(w).Encode(v)
}

// registerCicdStream 以原生路由绑定作业日志跟随（SSE）：GET /api/v1/cicd/run/{id}/job/{job_id}/log:stream。
// protoc-gen-go-http 只支持一元响应；契约仍由 proto 定义（CicdStreamService：路径一致、进入授权枚举）。
// 预检（鉴权 / 授权 / 校验）通过后才写响应头；之后由服务层轮询热表推送事件，这里只负责 SSE 线路格式、心跳与写超时。
func registerCicdStream(srv *khttp.Server, streams *cicdservice.StreamService, logger *slog.Logger) {
	base, stop := context.WithCancel(context.Background())
	srv.RegisterOnShutdown(stop)
	srv.Route("/api/v1/cicd").GET("/run/{id}/job/{job_id}/log:stream", func(ctx khttp.Context) error {
		in := &cicdv1.StreamCicdJobLogRequest{}
		if err := ctx.Bind(in); err != nil {
			return err
		}
		if err := ctx.BindQuery(in); err != nil {
			return err
		}
		if err := ctx.BindVars(in); err != nil {
			return err
		}
		// Last-Event-ID 续接（浏览器自动重连时带上）。
		if last := ctx.Request().Header.Get("Last-Event-ID"); last != "" {
			var seq int64
			if _, err := fmtSscan(last, &seq); err == nil && seq > in.GetAfterSeq() {
				in.AfterSeq = seq
			}
		}
		khttp.SetOperation(ctx, cicdv1.OperationCicdStreamServiceStreamCicdJobLog)
		var authed context.Context
		preflight := ctx.Middleware(func(c context.Context, _ any) (any, error) {
			authed = c
			return nil, nil
		})
		if _, err := preflight(ctx, in); err != nil {
			return err
		}
		if authed == nil {
			return cicdv1.ErrorCicdUnspecified("authorization context missing")
		}
		flusher, ok := ctx.Response().(http.Flusher)
		if !ok {
			return cicdv1.ErrorCicdUnspecified("streaming not supported by response writer")
		}
		runCtx, cancel := context.WithTimeout(context.WithoutCancel(authed), cicdStreamMaxDuration)
		defer cancel()
		stopOnShutdown := context.AfterFunc(base, cancel)
		defer stopOnShutdown()
		watchIdentity(runCtx, cancel, authed, streams.Revalidate, logger)

		w := ctx.Response()
		_ = http.NewResponseController(w).SetReadDeadline(time.Time{})
		var mu sync.Mutex
		rc := http.NewResponseController(w)
		write := func(b []byte) error {
			mu.Lock()
			defer mu.Unlock()
			_ = rc.SetWriteDeadline(time.Now().Add(sseWriteTimeout))
			if _, err := w.Write(b); err != nil {
				return err
			}
			flusher.Flush()
			return nil
		}
		// headersSent 在写完响应头之后、持 mu 时才置真：心跳协程只在置真后才写，不会抢在响应头之前发出
		// 一个隐式的 text/plain 200。
		var headersSent atomic.Bool
		sendHeaders := func() {
			mu.Lock()
			defer mu.Unlock()
			if headersSent.Load() {
				return
			}
			h := w.Header()
			h.Set("Content-Type", "text/event-stream; charset=utf-8")
			h.Set("Cache-Control", "no-cache, no-transform")
			h.Set("Connection", "keep-alive")
			h.Set("X-Accel-Buffering", "no")
			w.WriteHeader(http.StatusOK)
			flusher.Flush()
			headersSent.Store(true)
		}
		// 心跳：防代理空闲断连，也借写失败发现浏览器已断开。
		go func() {
			ticker := time.NewTicker(ssePingInterval)
			defer ticker.Stop()
			for {
				select {
				case <-runCtx.Done():
					return
				case <-ticker.C:
					if headersSent.Load() {
						if err := write([]byte(": ping\n\n")); err != nil {
							cancel()
							return
						}
					}
				}
			}
		}()
		err := streams.Follow(runCtx, in, func(ev cicdservice.LogEvent) error {
			sendHeaders()
			data, err := json.Marshal(ev.Data)
			if err != nil {
				return err
			}
			frame := "event: " + ev.Event + "\n"
			if ev.ID != "" {
				frame += "id: " + ev.ID + "\n"
			}
			frame += "data: " + string(data) + "\n\n"
			return write([]byte(frame))
		})
		if err != nil && !headersSent.Load() {
			// 预检之后、首个事件之前的失败（无权限、作业不存在）以标准 JSON 错误返回。
			return err
		}
		if err != nil && runCtx.Err() == nil {
			logger.WarnContext(runCtx, "cicd log stream ended with error", "error", err)
		}
		cancel()
		_ = rc.SetWriteDeadline(time.Time{})
		return nil
	})
}

// fmtSscan 解析十进制整数（Last-Event-ID）；超过 18 位视为非法（防溢出）。
func fmtSscan(s string, out *int64) (int, error) {
	if s == "" || len(s) > 18 {
		return 0, io.ErrUnexpectedEOF
	}
	var n int64
	for _, c := range s {
		if c < '0' || c > '9' {
			return 0, io.ErrUnexpectedEOF
		}
		n = n*10 + int64(c-'0')
	}
	*out = n
	return 1, nil
}
