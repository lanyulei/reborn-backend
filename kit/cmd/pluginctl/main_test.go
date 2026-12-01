package main

import (
	"bytes"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/base64"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/lanyulei/reborn/backend/kit/plugin"
	"github.com/lanyulei/reborn/backend/kit/pluginhost"
)

func TestKeygenSignVerify(t *testing.T) {
	dir := t.TempDir()
	var out bytes.Buffer
	if err := run([]string{"keygen"}, &out); err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	if len(lines) != 2 || !strings.HasPrefix(lines[0], "public:") || !strings.HasPrefix(lines[1], "private:") {
		t.Fatalf("keygen output = %q", out.String())
	}
	pub := strings.TrimSpace(strings.TrimPrefix(lines[0], "public:"))
	keyFile := filepath.Join(dir, "key")
	if err := os.WriteFile(keyFile, []byte(lines[1]+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	bin := filepath.Join(dir, "collector")
	content := []byte("binary content")
	if err := os.WriteFile(bin, content, 0o600); err != nil {
		t.Fatal(err)
	}

	// 没有清单：verify 失败并提示怎么生成。
	if err := run([]string{"verify", bin}, &out); err == nil || !strings.Contains(err.Error(), "-plugin-meta") {
		t.Fatalf("verify without manifest: %v", err)
	}
	// 没有清单不能签名：签名要覆盖清单。
	if err := run([]string{"sign", "-key", keyFile, bin}, &out); err == nil || !strings.Contains(err.Error(), "-plugin-meta") {
		t.Fatalf("sign without manifest: %v", err)
	}
	if _, err := os.Stat(bin + pluginhost.SignatureSuffix); err == nil {
		t.Fatal("a signature file was written although signing failed")
	}
	manifest := `{"bundle":"demo_pack","group":"cmdb","version":"1.0.0","plugins":[{"name":"demo_hosts","models":["cloud_host"]}]}`
	if err := os.WriteFile(bin+pluginhost.ManifestSuffix, []byte(manifest), 0o600); err != nil {
		t.Fatal(err)
	}
	out.Reset()
	if err := run([]string{"verify", bin}, &out); err != nil || !strings.Contains(out.String(), "signature: none") || !strings.Contains(out.String(), "demo_pack (cmdb) 1.0.0") {
		t.Fatalf("verify unsigned: %v %q", err, out.String())
	}
	if err := run([]string{"verify", "-pub", pub, bin}, &out); err == nil {
		t.Fatal("verify -pub without a signature must fail")
	}

	if err := run([]string{"sign", "-key", keyFile, bin}, &out); err != nil {
		t.Fatal(err)
	}
	// 写出的签名与宿主的验证方式一致：ed25519 对「摘要 + 清单的规范字节」。
	raw, err := os.ReadFile(bin + pluginhost.SignatureSuffix) //nolint:gosec // 测试自己的临时目录
	if err != nil {
		t.Fatal(err)
	}
	sig, err := base64.StdEncoding.DecodeString(strings.TrimSpace(string(raw)))
	if err != nil {
		t.Fatal(err)
	}
	key, _ := base64.StdEncoding.DecodeString(pub)
	sum := sha256.Sum256(content)
	parsed, err := pluginhost.DecodeManifest([]byte(manifest))
	if err != nil {
		t.Fatal(err)
	}
	if !ed25519.Verify(ed25519.PublicKey(key), plugin.SignedMessage(sum[:], parsed.Canonical()), sig) {
		t.Fatal("signature does not verify the way hosts check it")
	}
	if ed25519.Verify(ed25519.PublicKey(key), sum[:], sig) {
		t.Fatal("signature must not be a plain digest signature: it has to cover the manifest too")
	}
	out.Reset()
	if err := run([]string{"verify", "-pub", pub, bin}, &out); err != nil || !strings.Contains(out.String(), "signature: ok") {
		t.Fatalf("verify signed: %v %q", err, out.String())
	}

	// 签名之后清单被改动（哪怕只改展示名）：验不过；改回去又能过。
	relabelled := strings.Replace(manifest, `"name":"demo_hosts"`, `"name":"demo_hosts","title":"改过的展示名"`, 1)
	if err := os.WriteFile(bin+pluginhost.ManifestSuffix, []byte(relabelled), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := run([]string{"verify", "-pub", pub, bin}, &out); err == nil || !strings.Contains(err.Error(), "does NOT verify") {
		t.Fatalf("verify after the manifest changed: %v", err)
	}
	if err := os.WriteFile(bin+pluginhost.ManifestSuffix, []byte(manifest), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := run([]string{"verify", "-pub", pub, bin}, &out); err != nil {
		t.Fatalf("verify after restoring the manifest: %v", err)
	}

	// 文件被改动、换了公钥：都验不过。
	otherPub, _, _ := ed25519.GenerateKey(nil)
	if err := run([]string{"verify", "-pub", base64.StdEncoding.EncodeToString(otherPub), bin}, &out); err == nil {
		t.Fatal("verify with another key must fail")
	}
	if err := os.WriteFile(bin, []byte("tampered"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := run([]string{"verify", "-pub", pub, bin}, &out); err == nil || !strings.Contains(err.Error(), "does NOT verify") {
		t.Fatalf("verify tampered: %v", err)
	}

	for _, args := range [][]string{nil, {"nope"}, {"sign", bin}, {"sign", "-key", bin, bin}, {"verify"}} {
		if err := run(args, &out); err == nil {
			t.Errorf("run(%v) must fail", args)
		}
	}
}
