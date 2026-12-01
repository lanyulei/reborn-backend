package pluginhost

import (
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lanyulei/reborn/backend/kit/plugin"
)

func writeFile(t *testing.T, dir, name string, content []byte) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, name), content, 0o600); err != nil {
		t.Fatal(err)
	}
}

func manifestJSON(t *testing.T, m Manifest) []byte {
	t.Helper()
	raw, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func scanOnce(t *testing.T, s *scanner) map[string]Discovery {
	t.Helper()
	found, err := s.scan()
	if err != nil {
		t.Fatal(err)
	}
	out := make(map[string]Discovery, len(found))
	for _, d := range found {
		out[d.FileName] = d
	}
	return out
}

func TestScannerReportsStableFilesOnly(t *testing.T) {
	dir := t.TempDir()
	content := []byte("#!/bin/true\nplugin")
	sum := sha256.Sum256(content)
	writeFile(t, dir, "collector", content)
	writeFile(t, dir, "collector"+ManifestSuffix, manifestJSON(t, testManifest))
	s := newScanner(dir, nil)

	// 第一次见到：不上报（可能正在拷贝）。
	if got := scanOnce(t, s); len(got) != 0 {
		t.Fatalf("first scan reported %v", got)
	}
	got := scanOnce(t, s)
	d, ok := got["collector"]
	if !ok || len(got) != 1 {
		t.Fatalf("second scan = %v", got)
	}
	if d.SHA256 != hex.EncodeToString(sum[:]) || d.Size != int64(len(content)) || d.ManifestError != "" || d.Signature != nil || d.SignatureOK {
		t.Fatalf("discovery = %+v", d)
	}
	m, err := DecodeManifest(d.Manifest)
	if err != nil || m.Diff(&testManifest) != "" {
		t.Fatalf("reported manifest = %s, %v", d.Manifest, err)
	}

	// 文件变了（升级到一半）：先不上报，稳定后给出新摘要。
	grown := append(content, []byte(" v2")...)
	writeFile(t, dir, "collector", grown)
	if err := os.Chtimes(filepath.Join(dir, "collector"), time.Now(), time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	if got := scanOnce(t, s); len(got) != 0 {
		t.Fatalf("scan right after a change reported %v", got)
	}
	newSum := sha256.Sum256(grown)
	if d := scanOnce(t, s)["collector"]; d.SHA256 != hex.EncodeToString(newSum[:]) {
		t.Fatalf("digest after change = %s", d.SHA256)
	}

	// 删掉之后不再上报。
	if err := os.Remove(filepath.Join(dir, "collector")); err != nil {
		t.Fatal(err)
	}
	if got := scanOnce(t, s); len(got) != 0 {
		t.Fatalf("scan after removal reported %v", got)
	}
}

func TestScannerSkipsWhatIsNotAPluginBinary(t *testing.T) {
	dir := t.TempDir()
	writeFile(t, dir, "good", []byte("x"))
	writeFile(t, dir, "empty", nil)
	writeFile(t, dir, ".hidden", []byte("x"))
	writeFile(t, dir, "has space", []byte("x"))
	writeFile(t, dir, "good"+SignatureSuffix, []byte("x"))
	writeFile(t, dir, "uploading.tmp", []byte("x"))
	writeFile(t, dir, "collector.part", []byte("x"))
	writeFile(t, dir, "orphan"+ManifestSuffix, []byte("{}"))
	if err := os.Mkdir(filepath.Join(dir, "subdir"), 0o700); err != nil {
		t.Fatal(err)
	}
	outside := filepath.Join(t.TempDir(), "outside")
	if err := os.WriteFile(outside, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(dir, "link")); err != nil {
		t.Fatal(err)
	}
	s := newScanner(dir, nil)
	scanOnce(t, s)
	got := scanOnce(t, s)
	if len(got) != 1 || got["good"].FileName != "good" {
		t.Fatalf("scan = %v", got)
	}
	if _, err := newScanner(filepath.Join(dir, "missing"), nil).scan(); err == nil {
		t.Fatal("scanning a missing directory must fail")
	}
}

func TestScannerManifestProblems(t *testing.T) {
	dir := t.TempDir()
	writeFile(t, dir, "nomanifest", []byte("a"))
	writeFile(t, dir, "broken", []byte("b"))
	writeFile(t, dir, "broken"+ManifestSuffix, []byte(`{"bundle":"x"`))
	writeFile(t, dir, "invalid", []byte("c"))
	writeFile(t, dir, "invalid"+ManifestSuffix, []byte(`{"bundle":"Bad Name","group":"cmdb","version":"1","plugins":[]}`))
	writeFile(t, dir, "huge", []byte("d"))
	writeFile(t, dir, "huge"+ManifestSuffix, []byte(`{"bundle":"`+strings.Repeat("a", ManifestMaxBytes)+`"}`))
	s := newScanner(dir, nil)
	scanOnce(t, s)
	got := scanOnce(t, s)
	for name, want := range map[string]string{
		"nomanifest": "not found", "broken": "invalid manifest", "invalid": "bundle name", "huge": "larger than",
	} {
		d := got[name]
		if d.Manifest != nil || !strings.Contains(d.ManifestError, want) || d.SHA256 == "" {
			t.Errorf("%s: %+v, want an error mentioning %q", name, d, want)
		}
	}
	// 清单后来补上了：不用动可执行文件，下一轮就带上。
	writeFile(t, dir, "nomanifest"+ManifestSuffix, manifestJSON(t, testManifest))
	if d := scanOnce(t, s)["nomanifest"]; d.Manifest == nil || d.ManifestError != "" {
		t.Fatalf("after adding the manifest: %+v", d)
	}
}

func TestScannerVerifiesSignatures(t *testing.T) {
	pub, priv, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	_, otherPriv, _ := ed25519.GenerateKey(nil)
	dir := t.TempDir()
	// publish 写出可执行文件、清单与签名（签名覆盖两者）。
	publish := func(name string, key ed25519.PrivateKey, content []byte, m Manifest) {
		sum := sha256.Sum256(content)
		writeFile(t, dir, name, content)
		writeFile(t, dir, name+ManifestSuffix, manifestJSON(t, m))
		sig := ed25519.Sign(key, plugin.SignedMessage(sum[:], m.Canonical()))
		writeFile(t, dir, name+SignatureSuffix, []byte(base64.StdEncoding.EncodeToString(sig)+"\n"))
	}
	publish("trusted", priv, []byte("a"), testManifest)
	publish("untrusted", otherPriv, []byte("b"), testManifest)
	writeFile(t, dir, "garbage", []byte("c"))
	writeFile(t, dir, "garbage"+SignatureSuffix, []byte("not base64!"))
	writeFile(t, dir, "unsigned", []byte("d"))
	// 签名之后可执行文件被改动。
	publish("tampered", priv, []byte("e"), testManifest)
	writeFile(t, dir, "tampered", []byte("e-modified"))
	// 签名之后清单被改动（版本号）：可执行文件没变，也验不过。
	publish("relabelled", priv, []byte("f"), testManifest)
	changed := testManifest
	changed.Version = "9.9.9"
	writeFile(t, dir, "relabelled"+ManifestSuffix, manifestJSON(t, changed))
	// 清单只是换了字段顺序、多了空白和平台不认识的字段：规范字节不变，照样验得过。
	publish("reformatted", priv, []byte("g"), testManifest)
	writeFile(t, dir, "reformatted"+ManifestSuffix, []byte(`{
	  "plugins": [{"models": ["cloud_host"], "title": "测试采集器", "name": "alpha", "config_schema": {}}],
	  "version": "1", "group": "cmdb", "bundle": "alpha_pack", "min_host": "2.0"
	}`))
	// 只签了可执行文件摘要的旧式签名：不再认。
	old := []byte("h")
	oldSum := sha256.Sum256(old)
	writeFile(t, dir, "digestonly", old)
	writeFile(t, dir, "digestonly"+ManifestSuffix, manifestJSON(t, testManifest))
	writeFile(t, dir, "digestonly"+SignatureSuffix, []byte(base64.StdEncoding.EncodeToString(ed25519.Sign(priv, oldSum[:]))))
	// 有签名但没有清单：无从验证。
	bare := []byte("i")
	bareSum := sha256.Sum256(bare)
	writeFile(t, dir, "nomanifest", bare)
	writeFile(t, dir, "nomanifest"+SignatureSuffix, []byte(base64.StdEncoding.EncodeToString(ed25519.Sign(priv, bareSum[:]))))

	s := newScanner(dir, []ed25519.PublicKey{pub})
	scanOnce(t, s)
	got := scanOnce(t, s)
	for name, want := range map[string][2]bool{ // {有签名, 验证通过}
		"trusted": {true, true}, "untrusted": {true, false}, "garbage": {false, false}, "unsigned": {false, false},
		"tampered": {true, false}, "relabelled": {true, false}, "reformatted": {true, true},
		"digestonly": {true, false}, "nomanifest": {true, false},
	} {
		d := got[name]
		if (d.Signature != nil) != want[0] || d.SignatureOK != want[1] {
			t.Errorf("%s: signature present %v ok %v, want %v", name, d.Signature != nil, d.SignatureOK, want)
		}
	}
	// 没有配置公钥的实例：签名照报，但不算验证通过。
	plain := newScanner(dir, nil)
	scanOnce(t, plain)
	if d := scanOnce(t, plain)["trusted"]; d.Signature == nil || d.SignatureOK {
		t.Fatalf("without trusted keys: %+v", d)
	}
}

// 规范字节：与字段顺序、插件顺序、资源类型顺序无关；规格或展示名变了就变。
func TestManifestCanonical(t *testing.T) {
	a := Manifest{Bundle: "p", Group: GroupCMDB, Version: "1", Plugins: []ManifestPlugin{
		{Name: "x", Title: "X", Models: []string{"m2", "m1"}}, {Name: "a", Models: []string{"m1"}},
	}}
	b := Manifest{Bundle: "p", Group: GroupCMDB, Version: "1", Plugins: []ManifestPlugin{
		{Name: "a", Models: []string{"m1"}}, {Name: "x", Title: "X", Models: []string{"m1", "m2"}},
	}}
	want := `{"bundle":"p","group":"cmdb","version":"1","plugins":[{"name":"a","models":["m1"]},{"name":"x","title":"X","models":["m1","m2"]}]}`
	if got := string(a.Canonical()); got != want || string(b.Canonical()) != want {
		t.Fatalf("canonical = %s / %s", got, b.Canonical())
	}
	if a.Plugins[0].Name != "x" || a.Plugins[0].Models[0] != "m2" {
		t.Fatal("Canonical must not reorder the manifest it was called on")
	}
	// 没有资源类型的清单（非 cmdb 分组）：nil 与空切片给出同样的字节。
	n1 := Manifest{Bundle: "n", Group: GroupNotify, Version: "1", Plugins: []ManifestPlugin{{Name: "sms"}}}
	n2 := Manifest{Bundle: "n", Group: GroupNotify, Version: "1", Plugins: []ManifestPlugin{{Name: "sms", Models: []string{}}}}
	if string(n1.Canonical()) != string(n2.Canonical()) {
		t.Fatalf("nil vs empty models: %s / %s", n1.Canonical(), n2.Canonical())
	}
	for name, mutate := range map[string]func(*Manifest){
		"version": func(m *Manifest) { m.Version = "2" },
		"bundle":  func(m *Manifest) { m.Bundle = "q" },
		"title":   func(m *Manifest) { m.Plugins[0].Title = "Y" },
		"models":  func(m *Manifest) { m.Plugins[0].Models = []string{"m1"} },
		"plugin":  func(m *Manifest) { m.Plugins = m.Plugins[:1] },
	} {
		c := Manifest{Bundle: a.Bundle, Group: a.Group, Version: a.Version, Plugins: []ManifestPlugin{
			{Name: "x", Title: "X", Models: []string{"m2", "m1"}}, {Name: "a", Models: []string{"m1"}},
		}}
		mutate(&c)
		if string(c.Canonical()) == want {
			t.Errorf("%s change did not change the canonical bytes", name)
		}
	}
}

func TestManifestValidateAndDiff(t *testing.T) {
	valid := Manifest{Bundle: "p", Group: GroupNotify, Version: "1.0", Plugins: []ManifestPlugin{{Name: "sms"}}}
	if err := valid.Validate(); err != nil {
		t.Fatal(err)
	}
	for name, m := range map[string]Manifest{
		"bad bundle":          {Bundle: "P", Group: GroupNotify, Version: "1", Plugins: valid.Plugins},
		"unknown group":       {Bundle: "p", Group: "x", Version: "1", Plugins: valid.Plugins},
		"no version":          {Bundle: "p", Group: GroupNotify, Plugins: valid.Plugins},
		"padded version":      {Bundle: "p", Group: GroupNotify, Version: " 1", Plugins: valid.Plugins},
		"no plugins":          {Bundle: "p", Group: GroupNotify, Version: "1"},
		"duplicate plugin":    {Bundle: "p", Group: GroupNotify, Version: "1", Plugins: []ManifestPlugin{{Name: "a"}, {Name: "a"}}},
		"notify with models":  {Bundle: "p", Group: GroupNotify, Version: "1", Plugins: []ManifestPlugin{{Name: "a", Models: []string{"m"}}}},
		"cmdb without models": {Bundle: "p", Group: GroupCMDB, Version: "1", Plugins: []ManifestPlugin{{Name: "a"}}},
		"duplicate model":     {Bundle: "p", Group: GroupCMDB, Version: "1", Plugins: []ManifestPlugin{{Name: "a", Models: []string{"m", "m"}}}},
		"bad model":           {Bundle: "p", Group: GroupCMDB, Version: "1", Plugins: []ManifestPlugin{{Name: "a", Models: []string{"M"}}}},
		"long title":          {Bundle: "p", Group: GroupNotify, Version: "1", Plugins: []ManifestPlugin{{Name: "a", Title: strings.Repeat("t", 65)}}},
	} {
		if err := m.Validate(); err == nil {
			t.Errorf("%s: must be invalid", name)
		}
	}
	a := Manifest{Bundle: "p", Group: GroupCMDB, Version: "1", Plugins: []ManifestPlugin{{Name: "x", Models: []string{"m1", "m2"}}, {Name: "y", Title: "Y", Models: []string{"m1"}}}}
	b := Manifest{Bundle: "p", Group: GroupCMDB, Version: "1", Plugins: []ManifestPlugin{{Name: "y", Models: []string{"m1"}}, {Name: "x", Title: "X", Models: []string{"m2", "m1"}}}}
	if d := a.Diff(&b); d != "" {
		t.Fatalf("order and titles must not matter: %s", d)
	}
	if _, err := DecodeManifest([]byte(`{"bundle":"p","group":"notify","version":"1","plugins":[{"name":"a"}]} {}`)); err == nil {
		t.Fatal("trailing data must be rejected")
	}
}
