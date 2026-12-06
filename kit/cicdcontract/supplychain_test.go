package cicdcontract

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func TestBuildProvenance(t *testing.T) {
	digest := "sha256:" + strings.Repeat("ab", 32)
	st := BuildProvenance(ProvenanceFacts{ //nolint:gosec // 测试用的假令牌：验证地址里的用户信息会被去掉
		Image: "registry.example.com/team/app:1.2.3", Digest: digest,
		RepoURL: "https://oauth2:tok3n@git.example.com/team/app.git", Ref: "main", Commit: "0123abcd",
		Pipeline: "build", Job: "image", BuilderBase: "https://cicd.example.com/", RunnerID: "r1", InvocationID: "run-1",
		StartedOn: time.Date(2026, 12, 6, 8, 0, 0, 5, time.FixedZone("x", 8*3600)),
	})
	raw, err := json.Marshal(st)
	if err != nil {
		t.Fatal(err)
	}
	got := string(raw)
	for _, want := range []string{
		`"_type":"https://in-toto.io/Statement/v1"`, `"predicateType":"https://slsa.dev/provenance/v1"`,
		`"name":"registry.example.com/team/app"`, `"sha256":"` + strings.Repeat("ab", 32) + `"`,
		`"uri":"git+https://git.example.com/team/app.git@main"`, `"gitCommit":"0123abcd"`,
		`"id":"https://cicd.example.com/runner/r1"`, `"invocationId":"run-1"`, `"startedOn":"2026-12-06T00:00:00Z"`,
	} {
		if !strings.Contains(got, want) {
			t.Errorf("statement lacks %s:\n%s", want, got)
		}
	}
	if strings.Contains(got, "tok3n") || strings.Contains(got, "finishedOn") {
		t.Errorf("statement leaks userinfo or has a zero finishedOn:\n%s", got)
	}
}

func TestValidateSupplyChainStep(t *testing.T) {
	cases := []struct {
		name string
		with map[string]string
		ok   bool
	}{
		{BuiltinSBOM, nil, true},
		{BuiltinSBOM, map[string]string{"image": "${IMAGE}@${IMAGE_DIGEST}", "artifact": "sbom-api", "format": "cyclonedx-json"}, true},
		{BuiltinSBOM, map[string]string{"format": "spdx"}, false},
		{BuiltinSBOM, map[string]string{"output": "x"}, false},
		{BuiltinSign, map[string]string{"key": "COSIGN_KEY", "key_password": "COSIGN_PASSWORD", "tlog": "false"}, true},
		{BuiltinSign, map[string]string{}, false},
		{BuiltinSign, map[string]string{"key": "-----BEGIN PRIVATE KEY-----"}, false},
		{BuiltinSign, map[string]string{"key": "K", "attest_sbom": "yes"}, false},
		{BuiltinTrivy, map[string]string{"anything": "goes"}, true},
	}
	for _, c := range cases {
		if err := ValidateSupplyChainStep(c.name, c.with); (err == nil) != c.ok {
			t.Errorf("%s %v: err = %v, want ok = %v", c.name, c.with, err, c.ok)
		}
	}
	if ref := ImageDigestRef("127.0.0.1:5000/a/b:v1", "sha256:"+strings.Repeat("0", 64)); ref != "127.0.0.1:5000/a/b@sha256:"+strings.Repeat("0", 64) {
		t.Errorf("ImageDigestRef = %q", ref)
	}
	if _, _, ok := SplitDigestRef("127.0.0.1:5000/a/b:v1"); ok {
		t.Error("SplitDigestRef accepted a tag-only reference")
	}
}
