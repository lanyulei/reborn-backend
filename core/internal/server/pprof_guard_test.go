package server

import (
	"net/http"
	"testing"
)

// 进程里有包 import 了 net/http/pprof（kit/httpx 为数据面挂 pprof），它会把 /debug/pprof/* 注册到 DefaultServeMux；
// kratos 对未匹配路径的缺省回退就是 DefaultServeMux。core 必须切断这个回退：pprof 与任何未注册路径一律 404。
func TestUnregisteredPathsAreNotServedByDefaultMux(t *testing.T) {
	t.Parallel()
	ts, _ := newTestHTTPServer(t)
	for _, path := range []string{"/debug/pprof/", "/debug/pprof/heap", "/debug/pprof/cmdline", "/no/such/path"} {
		if code, _ := doRequest(t, http.MethodGet, ts.URL+path, ""); code != http.StatusNotFound {
			t.Fatalf("GET %s = %d, want 404 (DefaultServeMux fallback must be cut off)", path, code)
		}
	}
}
