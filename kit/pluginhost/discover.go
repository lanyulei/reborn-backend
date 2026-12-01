package pluginhost

import (
	"bytes"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/lanyulei/reborn/backend/kit/plugin"
)

const (
	// discoveryMaxFiles 一轮上报的文件数上限（按文件名排序后截断）。
	discoveryMaxFiles = 256
	// discoveryMaxBinary 参与发现的可执行文件大小上限。
	discoveryMaxBinary = 1 << 30
	// signatureFileMax 签名文件的字节上限（64 字节签名的 base64 是 88 个字符）。
	signatureFileMax = 256
)

// Discovery 宿主在本机插件目录里发现的一个可执行文件（plugin_discovery 一行）。
type Discovery struct {
	FileName string
	SHA256   string
	Size     int64
	// Manifest 清单文件的内容（规范化后的 JSON）；没有清单文件或清单不合法时为 nil，原因在 ManifestError。
	Manifest      []byte
	ManifestError string
	// Signature 签名文件里的 ed25519 签名（64 字节，覆盖可执行文件与清单）；没有签名文件或格式不对时为 nil。
	Signature []byte
	// SignatureOK 签名通过了本实例某一把受信公钥的验证。
	SignatureOK bool
}

// equal 报告两条发现结果是否完全相同。
func (d Discovery) equal(o Discovery) bool {
	return d.FileName == o.FileName && d.SHA256 == o.SHA256 && d.Size == o.Size && d.ManifestError == o.ManifestError &&
		d.SignatureOK == o.SignatureOK && bytes.Equal(d.Manifest, o.Manifest) && bytes.Equal(d.Signature, o.Signature)
}

// temporarySuffixes 发布工具写到一半的文件常用的后缀：不当作插件文件。发布时应当先写成这样的临时名，
// 写完再改名（同一文件系统内改名是原子的）——这样宿主永远看不到半截的文件。
var temporarySuffixes = []string{".tmp", ".part", ".partial"}

func isTemporary(name string) bool {
	return slices.ContainsFunc(temporarySuffixes, func(suffix string) bool { return strings.HasSuffix(name, suffix) })
}

// scanned 上一轮扫描时一个文件的样子。
type scanned struct {
	size  int64
	mtime time.Time
	// sha256 文件稳定之后算出的摘要；空表示还没稳定（上一轮才第一次见到，或刚变过）。
	sha256 string
}

// scanner 扫描插件目录。文件要连续两轮大小与修改时间都不变才上报：正在拷贝的文件不会被算出一个
// 半截的摘要。摘要只在文件变化后重算一次。只由 Host.Sync 调用（已串行化）。
type scanner struct {
	dir     string
	trusted []ed25519.PublicKey
	seen    map[string]scanned
}

func newScanner(dir string, trusted []ed25519.PublicKey) *scanner {
	return &scanner{dir: dir, trusted: trusted, seen: make(map[string]scanned)}
}

// scan 扫描一轮，返回已经稳定的文件（按文件名排序）。目录读不了返回错误。
func (s *scanner) scan() ([]Discovery, error) {
	entries, err := os.ReadDir(s.dir)
	if err != nil {
		return nil, err
	}
	next := make(map[string]scanned, len(entries))
	var out []Discovery
	for _, e := range entries {
		name := e.Name()
		// 只看普通文件：符号链接可能指到目录之外，不跟随。清单与签名文件不是可执行文件。
		if !e.Type().IsRegular() || !FileNamePattern.MatchString(name) ||
			strings.HasSuffix(name, ManifestSuffix) || strings.HasSuffix(name, SignatureSuffix) || isTemporary(name) {
			continue
		}
		info, err := e.Info()
		if err != nil || info.Size() == 0 || info.Size() > discoveryMaxBinary {
			continue
		}
		cur := scanned{size: info.Size(), mtime: info.ModTime()}
		prev, ok := s.seen[name]
		if !ok || prev.size != cur.size || !prev.mtime.Equal(cur.mtime) {
			next[name] = cur // 第一次见到，或刚变过：等下一轮
			continue
		}
		cur.sha256 = prev.sha256
		if cur.sha256 == "" {
			sum, err := fileSHA256(filepath.Join(s.dir, name))
			if err != nil {
				continue // 读不了（权限、刚被删）：下一轮重新观察
			}
			cur.sha256 = sum
		}
		next[name] = cur
		if len(out) < discoveryMaxFiles {
			out = append(out, s.describe(name, cur))
		}
	}
	s.seen = next
	slices.SortFunc(out, func(a, b Discovery) int { return strings.Compare(a.FileName, b.FileName) })
	return out, nil
}

// describe 读取文件旁边的清单与签名。它们很小，每轮都重读：改了清单不用动可执行文件。
func (s *scanner) describe(name string, f scanned) Discovery {
	d := Discovery{FileName: name, SHA256: f.sha256, Size: f.size}
	var manifest *Manifest
	raw, err := readSmall(filepath.Join(s.dir, name+ManifestSuffix), ManifestMaxBytes)
	switch {
	case errors.Is(err, os.ErrNotExist):
		d.ManifestError = "manifest file " + name + ManifestSuffix + " not found"
	case err != nil:
		d.ManifestError = "read manifest: " + err.Error()
	default:
		m, err := DecodeManifest(raw)
		if err != nil {
			d.ManifestError = err.Error()
			break
		}
		if d.Manifest, err = json.Marshal(m); err != nil {
			d.Manifest, d.ManifestError = nil, err.Error()
			break
		}
		manifest = m
	}
	if raw, err := readSmall(filepath.Join(s.dir, name+SignatureSuffix), signatureFileMax); err == nil {
		sig, err := base64.StdEncoding.DecodeString(strings.TrimSpace(string(raw)))
		if err == nil && len(sig) == ed25519.SignatureSize {
			d.Signature = sig
			// 签名同时覆盖可执行文件与清单：没有可用的清单就无从验证。
			if manifest != nil {
				digest, _ := hex.DecodeString(f.sha256)
				message := plugin.SignedMessage(digest, manifest.Canonical())
				d.SignatureOK = slices.ContainsFunc(s.trusted, func(k ed25519.PublicKey) bool {
					return len(k) == ed25519.PublicKeySize && ed25519.Verify(k, message, sig)
				})
			}
		}
	}
	return d
}

func fileSHA256(path string) (string, error) {
	f, err := os.Open(path) //nolint:gosec // 路径是配置的插件目录加上校验过的文件名
	if err != nil {
		return "", err
	}
	defer func() { _ = f.Close() }()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

// readSmall 读取一个至多 limit 字节的小文件；更大则报错。
func readSmall(path string, limit int64) ([]byte, error) {
	f, err := os.Open(path) //nolint:gosec // 路径是配置的插件目录加上校验过的文件名
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	raw, err := io.ReadAll(io.LimitReader(f, limit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(raw)) > limit {
		return nil, fmt.Errorf("file is larger than %d bytes", limit)
	}
	return raw, nil
}
