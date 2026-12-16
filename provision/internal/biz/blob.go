package biz

import (
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"strings"
)

// errBlobCorrupt 存放的内容读不出来：解密失败、解压失败、超过上限或摘要不符。原因不含明文。
var errBlobCorrupt = errors.New("stored content is unreadable")

// sha256Hex 内容的 SHA-256（十六进制）。
func sha256Hex(raw []byte) string {
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

// sealBlob 把一份内容整理成落库的形态：gzip 压缩后经主密钥加密，连同明文的摘要与字节数返回。
// 状态版本、未采纳状态、计划文件都只走这一个函数。
func sealBlob(c Cipher, raw []byte) (*Blob, error) {
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	if _, err := zw.Write(raw); err != nil {
		return nil, fmt.Errorf("compress: %w", err)
	}
	if err := zw.Close(); err != nil {
		return nil, fmt.Errorf("compress: %w", err)
	}
	// 密文接口以 string 收发字节串（与 kit/secretbox 一致）；这里的内容是二进制，只作字节容器用。
	sealed, err := c.Seal(buf.String())
	if err != nil {
		return nil, fmt.Errorf("seal: %w", err)
	}
	return &Blob{SHA256: sha256Hex(raw), Size: int64(len(raw)), Content: sealed}, nil
}

// openBlob sealBlob 的逆过程：解密、解压（至多 limit 字节）并核对摘要。任何一步不对都返回包装了
// errBlobCorrupt 的错误——调用方据此让操作失败，绝不把读不出来的内容当作「没有」。
func openBlob(c Cipher, content []byte, wantSHA256 string, limit int64) ([]byte, error) {
	plain, err := c.Open(content)
	if err != nil {
		return nil, fmt.Errorf("%w: decrypt failed", errBlobCorrupt)
	}
	zr, err := gzip.NewReader(strings.NewReader(plain))
	if err != nil {
		return nil, fmt.Errorf("%w: not gzip", errBlobCorrupt)
	}
	raw, err := io.ReadAll(io.LimitReader(zr, limit+1))
	if err != nil {
		return nil, fmt.Errorf("%w: decompress failed", errBlobCorrupt)
	}
	if int64(len(raw)) > limit {
		return nil, fmt.Errorf("%w: larger than %d bytes", errBlobCorrupt, limit)
	}
	if sha256Hex(raw) != strings.TrimSpace(wantSHA256) {
		return nil, fmt.Errorf("%w: digest mismatch", errBlobCorrupt)
	}
	return raw, nil
}

// cleanText 清洗要落库的文本：PostgreSQL 的 text 不接受 NUL 与非法 UTF-8。
//
// dup: 与 job/internal/pkg/textx 的 Clean / TruncateRunes 相同（各十行）。两个模块各自需要、kit 里还没有；
// 等执行节点（internal/runner）落地、三个引擎的文本清洗一起对照时提到 kit，此处先留本域的一份。
func cleanText(s string) string {
	s = strings.ToValidUTF8(s, "�")
	if strings.IndexByte(s, 0) >= 0 {
		s = strings.ReplaceAll(s, "\x00", "")
	}
	return s
}

// truncateRunes 把 s 截到至多 n 个字符（列宽按字符计），不切坏 UTF-8。
func truncateRunes(s string, n int) string {
	if len(s) <= n {
		return s
	}
	count := 0
	for i := range s {
		if count == n {
			return s[:i]
		}
		count++
	}
	return s
}

// column 清洗并截断到列宽。
func column(s string, n int) string { return truncateRunes(cleanText(s), n) }
