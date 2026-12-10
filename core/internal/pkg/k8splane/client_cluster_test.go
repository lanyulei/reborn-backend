package k8splane

import (
	"encoding/base64"
	"encoding/json"
	"log/slog"
	"net/http"
	"strings"
	"testing"

	"github.com/lanyulei/reborn/backend/core/internal/conf"
	kc "github.com/lanyulei/reborn/backend/kit/k8scontract"
	"github.com/lanyulei/reborn/backend/kit/planeid"
)

// headers 把目标集群签进身份载荷，并与集群头同值；与集群无关的请求两者都不带。
func TestHeadersBindCluster(t *testing.T) {
	c := New(nil, &conf.K8S{InternalKey: strings.Repeat("k", 32)}, slog.Default())
	payloadCluster := func(h http.Header) (string, bool) {
		raw, err := base64.RawURLEncoding.DecodeString(h.Get(kc.IdentityHeader))
		if err != nil {
			t.Fatal(err)
		}
		var m map[string]any
		if err := json.Unmarshal(raw, &m); err != nil {
			t.Fatal(err)
		}
		v, ok := m["cluster"].(string)
		return v, ok
	}
	h, err := c.headers(kc.Identity{UserID: "u1"}, "c1", http.MethodPost, "/x", planeid.HashBody(nil))
	if err != nil {
		t.Fatal(err)
	}
	if got, _ := payloadCluster(h); got != "c1" || h.Get(kc.ClusterHeader) != "c1" {
		t.Fatalf("payload cluster = %q, header = %q, want c1 / c1", got, h.Get(kc.ClusterHeader))
	}
	// 调用方自带的 Cluster 不作数：一律以本次请求的目标集群为准。
	h, err = c.headers(kc.Identity{UserID: "u1", Cluster: "other"}, "", http.MethodPost, "/x", planeid.HashBody(nil))
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := payloadCluster(h); ok || h.Get(kc.ClusterHeader) != "" {
		t.Fatalf("clusterless request must carry neither payload cluster nor header")
	}
}
