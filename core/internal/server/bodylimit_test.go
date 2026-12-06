package server

import (
	"net/http"
	"strings"
	"testing"
)

func TestBodyLimitRules(t *testing.T) {
	t.Parallel()
	re := routeTemplateRegexp("/api/v1/k8s/cluster/{cluster_id}/pod/file:upload")
	if !re.MatchString("/api/v1/k8s/cluster/abc/pod/file:upload") || re.MatchString("/api/v1/k8s/cluster/abc/x/pod/file:upload") {
		t.Fatalf("template regexp = %s", re)
	}
	if re := routeTemplateRegexp("/api/v1/k8s/proxy/{cluster_id}/{path=**}"); !re.MatchString("/api/v1/k8s/proxy/c1/api/v1/pods") {
		t.Fatalf("wildcard template regexp = %s", re)
	}
	var upload *bodyLimitRule
	for i := range bodyLimitRules {
		if bodyLimitRules[i].method == http.MethodPost && bodyLimitRules[i].path.MatchString("/api/v1/k8s/cluster/c1/pod/file:upload") {
			upload = &bodyLimitRules[i]
		}
	}
	if upload == nil || upload.limit != -1 {
		t.Fatalf("pod file upload must be declared as streamed (body_limit_bytes = -1): %+v", upload)
	}
}

// 通用请求体上限必须真的挂在服务器上（kratos 的 http.Filter 是整体赋值：多次调用会互相覆盖）。
func TestBodyLimitIsEnforcedEndToEnd(t *testing.T) {
	t.Parallel()
	ts, signer := newTestHTTPServer(t)
	admin := testBearer(t, signer, e2eActorID)
	big := `{"username":"x","password":"` + strings.Repeat("a", 9<<20) + `"}`
	if code, _ := doRequestWithToken(t, http.MethodPost, ts.URL+"/api/v1/system/user", admin, big); code != http.StatusRequestEntityTooLarge {
		t.Fatalf("9MiB body = %d, want 413", code)
	}
	// 来源地址过滤器也在同一条链上：登录审计 / 限速用的 IP 仍取得到（这里只验证服务仍正常应答）。
	if code, _ := doRequestWithToken(t, http.MethodGet, ts.URL+"/api/v1/system/user?page=1&page_size=1", admin, ""); code != http.StatusOK {
		t.Fatalf("list users after a 413 = %d", code)
	}
}
