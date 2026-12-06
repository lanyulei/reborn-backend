package biz

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
)

// TestAttestation 汇总只认「成功作业、针对版本摘要」的输出；合并单调（不丢已有签名）；两种策略按汇总结果判定。
func TestAttestation(t *testing.T) {
	t.Parallel()
	digest, other := "sha256:"+strings.Repeat("ab", 32), "sha256:"+strings.Repeat("cd", 32)
	fp := strings.Repeat("0f", 32)
	signed := map[string]string{
		cc.OutputSBOMImageDigest: digest, cc.OutputSBOMSha256: strings.Repeat("11", 32), cc.OutputSBOMArtifact: "sbom", cc.OutputSBOMComponents: "42",
		cc.OutputSBOMFormat: cc.SBOMFormatCycloneDX, cc.OutputSBOMAttested: "true",
		cc.OutputSignedDigest: digest, cc.OutputSignKeyFingerprint: fp, cc.OutputSignCredential: "COSIGN_KEY", cc.OutputSignProvenance: "true",
		cc.OutputSignedAt: "2026-12-06T08:00:00Z",
	}
	wrongDigest := map[string]string{cc.OutputSignedDigest: other, cc.OutputSignKeyFingerprint: fp, cc.OutputSBOMImageDigest: other, cc.OutputSBOMSha256: strings.Repeat("11", 32), cc.OutputSBOMArtifact: "sbom"}
	cases := []struct {
		name            string
		jobs            []*Job
		wantSBOM, wantS bool
	}{
		{"signed and sbom", []*Job{{Kind: cc.JobKindRunner, Status: cc.JobSucceeded, Outputs: signed}}, true, true},
		{"failed job ignored", []*Job{{Kind: cc.JobKindRunner, Status: cc.JobFailed, Outputs: signed}}, false, false},
		{"other digest ignored", []*Job{{Kind: cc.JobKindRunner, Status: cc.JobSucceeded, Outputs: wrongDigest}}, false, false},
		{"platform job ignored", []*Job{{Kind: cc.JobKindPlatform, Status: cc.JobSucceeded, Outputs: signed}}, false, false},
		{"bad fingerprint ignored", []*Job{{Kind: cc.JobKindRunner, Status: cc.JobSucceeded, Outputs: map[string]string{cc.OutputSignedDigest: digest, cc.OutputSignKeyFingerprint: "nope"}}}, false, false},
	}
	for _, c := range cases {
		got := collectAttestation(c.jobs, digest)
		if (got.SBOM != nil) != c.wantSBOM || (got.Signature != nil) != c.wantS {
			t.Errorf("%s: attestation = %+v", c.name, got)
		}
	}
	full := collectAttestation(cases[0].jobs, digest)
	if full.SBOM.Components != 42 || !full.SBOM.Attested || !full.Signature.Provenance || full.Signature.SignedAt != "2026-12-06T08:00:00Z" {
		t.Fatalf("attestation = %+v / %+v", full.SBOM, full.Signature)
	}

	// 合并：重跑没带签名步骤不丢签名；内容相同不算变化；重新生成同一份 SBOM 不丢「已附」。
	if merged, changed := mergeAttestation(full, cc.Attestation{}); changed || merged.Signature == nil {
		t.Errorf("merge with empty: changed %v, %+v", changed, merged)
	}
	if _, changed := mergeAttestation(full, full); changed {
		t.Error("merge with identical attestation reports a change")
	}
	regenerated := *full.SBOM
	regenerated.Attested = false
	if merged, changed := mergeAttestation(full, cc.Attestation{SBOM: &regenerated}); changed || !merged.SBOM.Attested || merged.Signature == nil {
		t.Errorf("merge regenerated sbom: changed %v, %+v", changed, merged.SBOM)
	}

	// 策略判定。
	v := &Version{Name: "1.0", Kind: cc.VersionImage, Digest: digest}
	sig, sbom := &policySignatureParams{}, &policySBOMParams{}
	if sig.violation(v) == "" || sbom.violation(v) == "" {
		t.Error("an unsigned version without SBOM passed the rules")
	}
	v.Attestation = full
	if msg := sig.violation(v); msg != "" {
		t.Errorf("signed version blocked: %s", msg)
	}
	if msg := sbom.violation(v); msg != "" {
		t.Errorf("version with SBOM blocked: %s", msg)
	}
	if msg := (&policySignatureParams{KeyFingerprints: []string{strings.Repeat("aa", 32)}}).violation(v); msg == "" {
		t.Error("a signature by a key outside the allowlist passed")
	}
	v.Digest = other // 签名的摘要与版本摘要不一致：不算已签名
	if sig.violation(v) == "" {
		t.Error("a signature for a different digest counted as signed")
	}
}

// TestProvenanceFacts 登记的事实 → statement：作业的节点与起止优先于运行的；合并请求取源分支；记录缺失时对应字段留空。
func TestProvenanceFacts(t *testing.T) {
	t.Parallel()
	digest := "sha256:" + strings.Repeat("ab", 32)
	v := &Version{Name: "1.0", Kind: cc.VersionImage, Image: "registry.example.com/team/app:1.0", Digest: digest, CommitSHA: "0123abcd", Ref: "refs/heads/main"}
	app := &Application{RepoURL: "https://git.example.com/team/app.git", DefaultBranch: "main"}
	start, finish := time.Date(2026, 12, 6, 8, 0, 0, 0, time.UTC), time.Date(2026, 12, 6, 8, 5, 0, 0, time.UTC)
	run := &Run{ID: "run-1", PipelineName: "build", Event: cc.Event{Branch: "main"}, StartTime: &start}
	job := &Job{Name: "image", RunnerID: "runner-1", Status: cc.JobSucceeded, Outputs: map[string]string{cc.OutputImageDigest: digest}, StartTime: &start, FinishTime: &finish}
	if buildJob([]*Job{{Status: cc.JobSucceeded}, job}, digest) != job {
		t.Fatal("buildJob did not pick the job that produced the digest")
	}
	raw, err := json.Marshal(cc.BuildProvenance(provenanceFacts(v, app, run, job)))
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		`"uri":"git+https://git.example.com/team/app.git@main"`, `"gitCommit":"0123abcd"`, `"id":"reborn-cicd/runner/runner-1"`,
		`"invocationId":"run-1"`, `"job":"image"`, `"pipeline":"build"`, `"finishedOn":"2026-12-06T08:05:00Z"`,
	} {
		if !strings.Contains(string(raw), want) {
			t.Errorf("statement lacks %s:\n%s", want, raw)
		}
	}
	if !protectedSource(run, app) || protectedSource(&Run{Event: cc.Event{Branch: "main", MR: &cc.MergeRequest{}}}, app) {
		t.Error("protectedSource: default branch must be protected, merge requests must not")
	}
	bare := cc.BuildProvenance(provenanceFacts(v, app, nil, nil))
	if bare.Predicate.RunDetails.Builder.ID != "reborn-cicd" || bare.Predicate.RunDetails.Metadata.InvocationID != "" {
		t.Errorf("statement without run = %+v", bare.Predicate.RunDetails)
	}
	if verify, att := verifyCommands(v); !strings.HasSuffix(verify, "registry.example.com/team/app@"+digest) || att != "" {
		t.Errorf("verify commands = %q / %q", verify, att)
	}
}
