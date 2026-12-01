// Command pluginctl 插件发布用的小工具：生成签名密钥、给插件的可执行文件签名、发布前自检。
//
//	pluginctl keygen                         生成一对 ed25519 密钥：公钥填进各服务的 plugin.trusted_keys，私钥只放在构建流水线里
//	pluginctl sign   -key <私钥文件> <文件>   写出 <文件>.sig（签名同时覆盖 <文件> 与 <文件>.manifest.json，base64）
//	pluginctl verify -pub <公钥>     <文件>   按宿主的规则检查 <文件>、<文件>.manifest.json 与 <文件>.sig，打印摘要与清单
//
// 清单由插件自己生成：<文件> -plugin-meta > <文件>.manifest.json（见 kit/plugin.Serve）。先生成清单再签名；
// 之后可执行文件或清单有任何改动，都要重新签名。
// 三个文件一起放进各宿主实例的插件目录，宿主会自动发现并上报，在「插件管理」里确认即可。
package main

import (
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/lanyulei/reborn/backend/kit/plugin"
	"github.com/lanyulei/reborn/backend/kit/pluginhost"
)

func main() {
	if err := run(os.Args[1:], os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, "pluginctl:", err)
		os.Exit(1)
	}
}

func run(args []string, out io.Writer) error {
	if len(args) == 0 {
		return errors.New("usage: pluginctl keygen | sign -key <private key file> <binary> | verify [-pub <base64 public key>] <binary>")
	}
	switch args[0] {
	case "keygen":
		return keygen(out)
	case "sign":
		fs := flag.NewFlagSet("sign", flag.ContinueOnError)
		key := fs.String("key", "", "file holding the base64 private key printed by keygen")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		if *key == "" || fs.NArg() != 1 {
			return errors.New("usage: pluginctl sign -key <private key file> <binary>")
		}
		return sign(*key, fs.Arg(0), out)
	case "verify":
		fs := flag.NewFlagSet("verify", flag.ContinueOnError)
		pub := fs.String("pub", "", "base64 public key; without it the signature is not checked")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		if fs.NArg() != 1 {
			return errors.New("usage: pluginctl verify [-pub <base64 public key>] <binary>")
		}
		return verify(*pub, fs.Arg(0), out)
	}
	return fmt.Errorf("unknown command %q", args[0])
}

func keygen(out io.Writer) error {
	pub, priv, err := ed25519.GenerateKey(nil)
	if err != nil {
		return err
	}
	_, err = fmt.Fprintf(out, "public:  %s\nprivate: %s\n",
		base64.StdEncoding.EncodeToString(pub), base64.StdEncoding.EncodeToString(priv))
	return err
}

func digestOf(path string) ([]byte, error) {
	f, err := os.Open(path) //nolint:gosec // 路径来自命令行
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return nil, err
	}
	return h.Sum(nil), nil
}

// loadManifest 读取并校验 <binary>.manifest.json。
func loadManifest(binary string) (*pluginhost.Manifest, error) {
	raw, err := os.ReadFile(binary + pluginhost.ManifestSuffix) //nolint:gosec // 路径来自命令行
	if err != nil {
		return nil, fmt.Errorf("manifest: %w (generate it with: %s -plugin-meta > %s%s)", err, binary, binary, pluginhost.ManifestSuffix)
	}
	return pluginhost.DecodeManifest(raw)
}

func sign(keyFile, binary string, out io.Writer) error {
	raw, err := os.ReadFile(keyFile) //nolint:gosec // 路径来自命令行
	if err != nil {
		return err
	}
	// 容许直接把 keygen 的那一行（"private: …"）存成文件。
	text := strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(string(raw)), "private:"))
	priv, err := base64.StdEncoding.DecodeString(text)
	if err != nil || len(priv) != ed25519.PrivateKeySize {
		return errors.New("the key file does not hold a base64 ed25519 private key")
	}
	digest, err := digestOf(binary)
	if err != nil {
		return err
	}
	// 签名同时覆盖可执行文件与清单：先要有清单。之后改动任何一个都要重新签名。
	manifest, err := loadManifest(binary)
	if err != nil {
		return err
	}
	message := plugin.SignedMessage(digest, manifest.Canonical())
	sig := base64.StdEncoding.EncodeToString(ed25519.Sign(ed25519.PrivateKey(priv), message))
	target := binary + pluginhost.SignatureSuffix
	if err := os.WriteFile(target, []byte(sig+"\n"), 0o644); err != nil { //nolint:gosec // 签名是公开内容
		return err
	}
	_, err = fmt.Fprintf(out, "sha256:    %s\nsignature: %s\n", hex.EncodeToString(digest), target)
	return err
}

func verify(pub, binary string, out io.Writer) error {
	digest, err := digestOf(binary)
	if err != nil {
		return err
	}
	m, err := loadManifest(binary)
	if err != nil {
		return err
	}
	names := make([]string, len(m.Plugins))
	for i, p := range m.Plugins {
		names[i] = p.Name
	}
	if _, err := fmt.Fprintf(out, "sha256:   %s\nbundle:   %s (%s) %s\nplugins:  %s\n",
		hex.EncodeToString(digest), m.Bundle, m.Group, m.Version, strings.Join(names, ", ")); err != nil {
		return err
	}
	sigRaw, err := os.ReadFile(binary + pluginhost.SignatureSuffix) //nolint:gosec // 路径来自命令行
	if errors.Is(err, os.ErrNotExist) {
		if pub != "" {
			return errors.New("signature file not found")
		}
		_, err = fmt.Fprintln(out, "signature: none (hosts that require signatures will refuse this file)")
		return err
	}
	if err != nil {
		return err
	}
	sig, err := base64.StdEncoding.DecodeString(strings.TrimSpace(string(sigRaw)))
	if err != nil || len(sig) != ed25519.SignatureSize {
		return errors.New("signature file is not a base64 ed25519 signature")
	}
	if pub == "" {
		_, err = fmt.Fprintln(out, "signature: present, not checked (pass -pub to check it)")
		return err
	}
	key, err := base64.StdEncoding.DecodeString(pub)
	if err != nil || len(key) != ed25519.PublicKeySize {
		return errors.New("-pub is not a base64 ed25519 public key")
	}
	if !ed25519.Verify(ed25519.PublicKey(key), plugin.SignedMessage(digest, m.Canonical()), sig) {
		return errors.New("signature does NOT verify against this public key (the binary or its manifest changed after signing, or the key is wrong)")
	}
	_, err = fmt.Fprintln(out, "signature: ok")
	return err
}
