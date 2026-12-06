package runner

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
)

// fakeToolDocker 一个冒充 docker CLI 的脚本：把每次调用的参数与 COSIGN_PASSWORD 记到自己旁边的 calls.log，并按子命令给出 trivy / cosign
// 的典型输出；签名时确认密钥文件已在挂载目录里且权限是 0600。
const fakeToolDocker = `#!/bin/sh
FAKE_LOG="$(dirname "$0")/calls.log"
echo "ARGS $*" >> "$FAKE_LOG"
echo "PASSWORD=[$COSIGN_PASSWORD]" >> "$FAKE_LOG"
keydir=""
prev=""
for a in "$@"; do
  if [ "$prev" = "--volume" ]; then case "$a" in *:/keys:ro) keydir="${a%%:/keys:ro}";; esac; fi
  prev="$a"
done
case "$*" in
  *"--format cyclonedx"*)
    printf '{"bomFormat":"CycloneDX","components":[{"name":"a"},{"name":"b"},{"name":"c"}]}' ;;
  *" public-key "*)
    echo "KEYMODE $(ls -l "$keydir/cosign.key" | cut -c1-10)" >> "$FAKE_LOG"
    printf -- '-----BEGIN PUBLIC KEY-----\nMFkwEwYHKoZIzj0CAQYIKoZIzj0DAQcDQgAEPzDYmpp3CvT44W7fphnMawMQ5/2r\n37rZHCtcB7XETcTXdkJSi0naAweqYpvH3rd8LJrq7uvmG1i78f83o6NUiw==\n-----END PUBLIC KEY-----\n' ;;
  *"slsaprovenance1"*)
    cp "$keydir/provenance.json" "$FAKE_LOG.provenance" ;;
esac
exit 0
`

// TestSupplyChainSteps sbom → sign 走一遍（docker CLI 用脚本冒充）：SBOM 作为制品上传并按摘要留给 sign；私钥只以 0600
// 文件出现在挂载目录里、不进命令行，口令经 CLI 环境传入，密钥目录在步骤结束后删除；输出齐全；不带摘要的镜像拒签；
// 脚本写不了保留的输出键。
func TestSupplyChainSteps(t *testing.T) {
	ctx := t.Context()
	work := t.TempDir()
	bin := filepath.Join(work, "fake-docker")
	if err := os.WriteFile(bin, []byte(fakeToolDocker), 0o755); err != nil { //nolint:gosec // 测试脚本须可执行
		t.Fatal(err)
	}
	logFile := filepath.Join(work, "calls.log")
	eng := &fakeArtifactEngine{store: map[string][]byte{}}
	j := artifactTestJob(t, eng, filepath.Join(work, "wd"))
	j.cfg.Docker, j.cfg.EngineURL, j.cfg.RunnerID = bin, "https://cicd.example.com", "r1"
	const privateKey = "-----BEGIN ENCRYPTED SIGSTORE PRIVATE KEY-----\nc2VjcmV0LWtleS1tYXRlcmlhbC1saW5l\n-----END ENCRYPTED SIGSTORE PRIVATE KEY-----"
	j.task.Secrets = map[string]string{"COSIGN_KEY": privateKey, "COSIGN_PW": "hunter2-pass"}
	j.task.Registries = []cc.RegistryAuth{{Server: "registry.example.com", Username: "u", Password: "registry-pass", Insecure: true}}
	j.task.Checkout = &cc.Checkout{URL: "https://git.example.com/team/app.git", Ref: "main", SHA: "0123abcd"}
	j.mask = newMasker(taskSecrets(j.task)...)
	digest := "sha256:" + strings.Repeat("ab", 32)
	outputs := map[string]string{cc.OutputImage: "registry.example.com/team/app:1.0", cc.OutputImageDigest: digest}

	if code, _, err := j.sbom(ctx, 1, &cc.StepSpec{Uses: "builtin/sbom@1"}, outputs); err != nil || code != 0 {
		t.Fatalf("sbom: code %d, err %v", code, err)
	}
	if outputs[cc.OutputSBOMComponents] != "3" || outputs[cc.OutputSBOMImageDigest] != digest || outputs[cc.OutputSBOMArtifact] != "sbom" || len(outputs[cc.OutputSBOMSha256]) != 64 {
		t.Fatalf("sbom outputs = %v", outputs)
	}
	if got := untarSingle(t, eng.store["sbom"]); !strings.Contains(got, `"bomFormat":"CycloneDX"`) {
		t.Fatalf("sbom artifact content = %q", got)
	}

	sign := &cc.StepSpec{Uses: "builtin/sign@1", With: map[string]string{"key": "COSIGN_KEY", "key_password": "COSIGN_PW"}}
	if code, _, err := j.sign(ctx, 2, sign, outputs); err != nil || code != 0 {
		t.Fatalf("sign: code %d, err %v", code, err)
	}
	for k, want := range map[string]string{
		cc.OutputSignedDigest: digest, cc.OutputSignCredential: "COSIGN_KEY", cc.OutputSignProvenance: "true", cc.OutputSBOMAttested: "true",
		cc.OutputSignKeyFingerprint: "d2aded9b0f7b4d4f31026aabf23ab6d4d32c6a1c6df4368ecc14e00eee9c6e54",
	} {
		if outputs[k] != want {
			t.Errorf("output %s = %q, want %q", k, outputs[k], want)
		}
	}
	raw, err := os.ReadFile(logFile) //nolint:gosec // 测试临时文件
	if err != nil {
		t.Fatal(err)
	}
	calls := string(raw)
	ref := "registry.example.com/team/app@" + digest
	for _, want := range []string{
		"sign --yes --key /keys/cosign.key --tlog-upload=false --allow-insecure-registry --allow-http-registry " + ref,
		"--type cyclonedx --predicate /in/sbom.cdx.json " + ref, "--type slsaprovenance1 --predicate /keys/provenance.json " + ref,
		"--read-only", "--cap-drop ALL", "--env COSIGN_PASSWORD ", "PASSWORD=[hunter2-pass]", "KEYMODE -rw-------",
	} {
		if !strings.Contains(calls, want) {
			t.Errorf("docker calls lack %q:\n%s", want, calls)
		}
	}
	for _, line := range strings.Split(calls, "\n") {
		if strings.HasPrefix(line, "ARGS ") && (strings.Contains(line, "hunter2-pass") || strings.Contains(line, "c2VjcmV0") || strings.Contains(line, "registry-pass")) {
			t.Errorf("a secret reached the command line: %s", line)
		}
	}
	prov, err := os.ReadFile(logFile + ".provenance") //nolint:gosec // 测试临时文件
	if err != nil || !bytes.Contains(prov, []byte(`"gitCommit":"0123abcd"`)) || !bytes.Contains(prov, []byte(`"id":"https://cicd.example.com/runner/r1"`)) {
		t.Errorf("provenance predicate = %s (err %v)", prov, err)
	}
	if entries, _ := filepath.Glob(filepath.Join(j.supplyChainDir(), "sign-*")); len(entries) != 0 {
		t.Errorf("signing key dir was not removed: %v", entries)
	}

	// 只有标签、没有摘要：拒签。受保护的凭据没有下发：说明原因。
	if _, _, err := j.sign(ctx, 3, &cc.StepSpec{With: map[string]string{"key": "COSIGN_KEY", "image": "registry.example.com/team/app:1.0"}}, map[string]string{}); err == nil || !strings.Contains(err.Error(), "拒绝对标签签名") {
		t.Errorf("sign by tag: err = %v", err)
	}
	if _, _, err := j.sign(ctx, 3, &cc.StepSpec{With: map[string]string{"key": "MISSING"}}, outputs); err == nil || !strings.Contains(err.Error(), "受保护") {
		t.Errorf("sign with a missing credential: err = %v", err)
	}
	// 脚本伪造供应链输出：丢弃。
	forged := map[string]string{}
	j.parseOutputs(ctx, 4, []byte("SIGNED_DIGEST="+digest+"\nSBOM_SHA256=x\nFOO=bar\n"), forged)
	if len(forged) != 1 || forged["FOO"] != "bar" {
		t.Errorf("script outputs = %v, want only FOO", forged)
	}
}

// untarSingle 解出单条目 tar.gz 归档的内容（条目名须是 SBOMFileName）。
func untarSingle(t *testing.T, archive []byte) string {
	t.Helper()
	gz, err := gzip.NewReader(bytes.NewReader(archive))
	if err != nil {
		t.Fatal(err)
	}
	tr := tar.NewReader(gz)
	hdr, err := tr.Next()
	if err != nil || hdr.Name != cc.SBOMFileName {
		t.Fatalf("archive entry = %v, err %v", hdr, err)
	}
	raw, err := io.ReadAll(tr)
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}
