package k8scontract

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/lanyulei/reborn/backend/kit/planeid"
)

// 目标集群绑定进签名：改集群头转投别的集群被拒；旧版本（身份里没有集群）签出的请求照旧接受。
func TestIdentityClusterBinding(t *testing.T) {
	keys := planeid.KeyringOf([]byte(strings.Repeat("k", 32)))
	now := time.Unix(1_800_000_000, 0)
	signer := planeid.NewSigner(keys)
	newVerifier := func() *planeid.Verifier {
		v := planeid.NewVerifier(keys)
		v.Now = func() time.Time { return now }
		return v
	}
	build := func(signed, header string) *http.Request {
		body := []byte(`{"a":1}`)
		req := httptest.NewRequest(http.MethodPost, "http://plane/internal/v1/op/list", bytes.NewReader(body))
		id := Identity{UserID: "u1", Username: "alice", IssuedAt: now.Unix(), Cluster: signed}
		if err := SignRequest(req, signer, id, body); err != nil {
			t.Fatal(err)
		}
		if header != "" {
			req.Header.Set(ClusterHeader, header)
		}
		return req
	}
	cases := []struct {
		name, signed, header string
		want                 error
	}{
		{"same cluster", "c1", "c1", nil},
		{"header swapped to another cluster", "c1", "c2", ErrIdentityInvalid},
		{"header stripped", "c1", "", ErrIdentityInvalid},
		{"legacy signature without cluster", "", "c1", nil},
		{"clusterless operation", "", "", nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := VerifyIdentity(build(tc.signed, tc.header), newVerifier())
			if err != tc.want {
				t.Fatalf("err = %v, want %v", err, tc.want)
			}
			if err == nil && (got.UserID != "u1" || got.Cluster != "") {
				t.Fatalf("identity = %+v, want user u1 with cluster cleared", got)
			}
		})
	}
}
