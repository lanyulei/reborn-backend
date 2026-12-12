package server

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/netip"
	"strings"
	"time"

	"github.com/lanyulei/reborn/backend/kit/httpx"
	"github.com/lanyulei/reborn/backend/kit/notifycontract"
	"github.com/lanyulei/reborn/backend/kit/throttle"
	"github.com/lanyulei/reborn/backend/notify/internal/biz"

	khttp "github.com/go-kratos/kratos/v3/transport/http"
)

// 语音供应商回调入口：POST /callback/v1/voice/<provider>/<channel_id>/<token>。
//
// 供应商的回调不带签名，入口凭地址最后一段的令牌认证（渠道的回调令牌，常量时间比较）。因此：
//   - 这条路由不经 kratos 中间件，访问日志与链路追踪都不会记下带令牌的地址；本处理器的日志只记渠道 ID；
//   - 认证失败一律 403、同一个应答体，不区分「渠道不存在 / 令牌不对」，并按来源地址限量（与 ingress 的认证
//     失败窗口同一口径，各计各的）；
//   - 请求体有上限；处理有时限；回执按（任务, 种类）唯一，重复推送不会重复生效。
const (
	callbackPrefix    = notifycontract.VoiceCallbackPrefix
	callbackBodyLimit = 256 << 10
	callbackTimeout   = 5 * time.Second
)

// callbackFailureFilter 回调入口的认证失败限量：只对回调路径生效（键为空 = 不限），只计 403。
func callbackFailureFilter(window *throttle.Window, trusted []netip.Prefix) khttp.FilterFunc {
	source := httpx.SourceKey(trusted)
	return httpx.AuthFailureFilter(window, func(r *http.Request) string {
		if !strings.HasPrefix(r.URL.Path, callbackPrefix) {
			return ""
		}
		if addr := source(r); addr != "" {
			return "cb|" + addr
		}
		return ""
	}, http.StatusForbidden)
}

// voiceCallbackHandler 回调处理器。
func voiceCallbackHandler(uc *biz.ReceiptUsecase, logger *slog.Logger) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.NotFound(w, r)
			return
		}
		parts := strings.Split(strings.TrimPrefix(r.URL.Path, callbackPrefix), "/")
		if len(parts) != 3 || parts[0] == "" || parts[1] == "" || parts[2] == "" {
			http.NotFound(w, r)
			return
		}
		provider, channelID, token := parts[0], parts[1], parts[2]
		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, callbackBodyLimit))
		if err != nil {
			http.Error(w, "request body too large", http.StatusRequestEntityTooLarge)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), callbackTimeout)
		defer cancel()
		reply, err := uc.HandleCallback(ctx, provider, channelID, token, body)
		switch {
		case errors.Is(err, biz.ErrCallbackDenied):
			http.Error(w, "forbidden", http.StatusForbidden)
		case errors.Is(err, biz.ErrCallbackMalformed):
			logger.WarnContext(ctx, "voice callback body rejected", "provider", provider, "channel_id", channelID, "error", err)
			http.Error(w, "bad request", http.StatusBadRequest)
		case err != nil:
			// 5xx：供应商会重推；回执幂等，重推安全。
			logger.ErrorContext(ctx, "voice callback failed", "provider", provider, "channel_id", channelID, "error", err)
			http.Error(w, "temporarily unavailable", http.StatusServiceUnavailable)
		default:
			w.Header().Set("Content-Type", "application/json; charset=utf-8")
			_, _ = w.Write(reply) //nolint:gosec // 应答体是适配器里的固定常量（各供应商约定的成功应答），不含请求内容
		}
	}
}
