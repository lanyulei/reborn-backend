package server

import (
	"net/http"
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
