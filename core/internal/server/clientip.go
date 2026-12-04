package server

import (
	"log/slog"
	"net/http"

	"github.com/lanyulei/reborn/backend/core/internal/conf"
	"github.com/lanyulei/reborn/backend/core/internal/pkg/clientip"

	khttp "github.com/go-kratos/kratos/v3/transport/http"
)

// NewTrustedProxies 由配置 server.trusted_proxies 构造可信代理清单（未配置为 nil：沿用既有口径）。
// 进程里只有这一份，由 wire 注入 HTTP 服务器；service 层经 ctx 拿到判定结果。
func NewTrustedProxies(c *conf.Server, logger *slog.Logger) *clientip.Proxies {
	return clientip.New(c.GetTrustedProxies(), logger)
}

// clientIPFilter 对每个请求判定一次来源地址并放进请求 ctx：登录审计 / 登录失败限速、匿名接口限速、写操作审计
// 都读这一个值（systemservice.ClientIP）；判定口径只在 internal/pkg/clientip 一处。
func clientIPFilter(proxies *clientip.Proxies) khttp.FilterFunc {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			ip := proxies.ClientIP(r.RemoteAddr, r.Header.Values("X-Forwarded-For"))
			next.ServeHTTP(w, r.WithContext(clientip.WithIP(r.Context(), ip)))
		})
	}
}
