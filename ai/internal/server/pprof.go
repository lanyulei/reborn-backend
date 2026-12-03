package server

import (
	"net"
	"net/http"
	"net/http/pprof"
	"os"

	khttp "github.com/go-kratos/kratos/v3/transport/http"
)

// pprofEnv 置为 1 时在内部接口监听上挂出 /debug/pprof/*。缺省关闭，且只应答来自本机回环地址的请求：
// 堆转储里有委托令牌、模型 API Key 与对话内容。
const pprofEnv = "AI_PPROF"

func loopbackOnly(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		host, _, err := net.SplitHostPort(r.RemoteAddr)
		if ip := net.ParseIP(host); err != nil || ip == nil || !ip.IsLoopback() {
			http.Error(w, "pprof is only available from the loopback interface", http.StatusForbidden)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func registerPprof(srv *khttp.Server) {
	if os.Getenv(pprofEnv) != "1" {
		return
	}
	srv.Handle("/debug/pprof/", loopbackOnly(http.HandlerFunc(pprof.Index)))
	srv.Handle("/debug/pprof/profile", loopbackOnly(http.HandlerFunc(pprof.Profile)))
	srv.Handle("/debug/pprof/trace", loopbackOnly(http.HandlerFunc(pprof.Trace)))
	srv.Handle("/debug/pprof/symbol", loopbackOnly(http.HandlerFunc(pprof.Symbol)))
	for _, name := range []string{"heap", "allocs", "goroutine", "mutex", "block", "threadcreate"} {
		srv.Handle("/debug/pprof/"+name, loopbackOnly(pprof.Handler(name)))
	}
}
