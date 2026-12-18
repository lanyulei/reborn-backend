package biz

import (
	"github.com/lanyulei/reborn/backend/kit/provisioncontract"
	"github.com/lanyulei/reborn/backend/provision/internal/pkg/tfstate"
)

// 以下仅供本包的外部测试（package biz_test）搭夹具用。

// SealForTest 压缩加密一份内容。
func SealForTest(c Cipher, raw []byte) *Blob {
	b, err := sealBlob(c, raw)
	if err != nil {
		panic(err)
	}
	return b
}

// OpenForTest 解开一份内容。
func OpenForTest(c Cipher, b *Blob, limit int64) ([]byte, error) {
	return openBlob(c, b.Content, b.SHA256, limit)
}

// NewVersionForTest 由状态原文组出要落库的版本。
func NewVersionForTest(c Cipher, raw []byte) *NewVersion {
	st, err := tfstate.Parse(raw)
	if err != nil {
		panic(err)
	}
	v, err := newVersion(c, st, raw, sha256Hex(raw))
	if err != nil {
		panic(err)
	}
	return v
}

// HasNULEscapeForTest 见 hasNULEscape。
func HasNULEscapeForTest(raw []byte) bool { return hasNULEscape(raw) }

// WithStateSerialForTest 改写状态文件顶层的序号。
func WithStateSerialForTest(raw []byte, serial int64) ([]byte, error) {
	return withStateSerial(raw, serial)
}

// CleanResultForTest 见 cleanResult。
func CleanResultForTest(in provisioncontract.RunResult) provisioncontract.RunResult {
	return cleanResult(in)
}
