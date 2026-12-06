// Package secretbox 凭据加密：AES-256-GCM，密钥 = SHA-256(主密钥字节串)（主密钥
// 来自环境变量注入的随机值而非低熵口令，无需 PBKDF 拉伸），无附加数据。
//
// 密文格式（v2，Seal 一律写这种）：
//
//	magic(2B: 'S','B') ‖ ver(1B = 2) ‖ kid(4B) ‖ nonce(12B) ‖ ct
//
// kid = SHA-256(主密钥) 的前 4 字节，用来在多把密钥里挑出封存时用的那把。Open 先按 v2
// 解析（魔数 + 版本匹配且长度足够）按 kid 选密钥解密；不匹配或解密失败再按旧格式
// （nonce ‖ ct，无头，没有 kid 可选）依次用每把密钥尝试（当前优先）；都失败才报错——
// 存量旧密文无需重封，轮换后也仍能打开。
//
// 密钥轮换：New 的入参支持逗号分隔多把主密钥（"新,旧"；去空白、忽略空段），第一把
// 是当前密钥（Seal 用它），其余只用于 Open。轮换 = core 与各数据面同时把主密钥配成
// "新,旧"，等存量密文都按新密钥重封（或自然过期）后再去掉旧的。kit/keycheck 只对第一把
// 算指纹，轮换中间态各服务仍能核对一致。
//
// core 写路径只调用 Seal、管道读路径只调用 Open——"只写不读"由调用面约束，仓储字段
// 用 Sealer / Opener 接口类型表达。主密钥为空时构造成功但 Seal/Open 返回 ErrUnavailable
// （可选能力，不阻断启动）。
package secretbox

import (
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"fmt"
	"strings"
)

// ErrUnavailable 主密钥未配置。
var ErrUnavailable = errors.New("secretbox: master key unavailable")

// 密文头：魔数 + 版本 + 密钥标识。
const (
	version = 2
	kidSize = 4
	// kidLabel kid 派生的域分隔标签。
	kidLabel   = "secretbox-kid\x00"
	headerSize = 2 + 1 + kidSize
	nonceSize  = 12
	tagSize    = 16
)

var magic = [2]byte{'S', 'B'}

// Sealer 只写面：加密。
type Sealer interface {
	Seal(plaintext string) ([]byte, error)
	Enabled() bool
}

// Opener 只读面：解密。
type Opener interface {
	Open(sealed []byte) (string, error)
	Enabled() bool
}

// Box 加密器：当前密钥 + 仅供解密的旧密钥。
type Box struct {
	keys []boxKey // keys[0] 为当前密钥（Seal 用）；空 → 未启用
}

type boxKey struct {
	kid  [kidSize]byte
	aead cipher.AEAD
}

var (
	_ Sealer = (*Box)(nil)
	_ Opener = (*Box)(nil)
)

// SplitKeys 把逗号分隔的主密钥串拆成多把（去空白、忽略空段）；第一把是当前密钥。
func SplitKeys(masterKey string) []string {
	var out []string
	for _, k := range strings.Split(masterKey, ",") {
		if k = strings.TrimSpace(k); k != "" {
			out = append(out, k)
		}
	}
	return out
}

// CurrentKey 逗号分隔主密钥串里的当前密钥（第一把）；没有则为空串。
func CurrentKey(masterKey string) string {
	if keys := SplitKeys(masterKey); len(keys) > 0 {
		return keys[0]
	}
	return ""
}

// New 由主密钥构造；可为逗号分隔的多把（见包注释）。空串 → 未启用的 Box。
func New(masterKey string) (*Box, error) {
	b := &Box{}
	for _, k := range SplitKeys(masterKey) {
		bk, err := newKey(k)
		if err != nil {
			return nil, err
		}
		b.keys = append(b.keys, bk)
	}
	return b, nil
}

func newKey(masterKey string) (boxKey, error) {
	key := sha256.Sum256([]byte(masterKey))
	block, err := aes.NewCipher(key[:])
	if err != nil {
		return boxKey{}, fmt.Errorf("secretbox init cipher: %w", err)
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return boxKey{}, fmt.Errorf("secretbox init gcm: %w", err)
	}
	var k boxKey
	// kid 不能直接取 AES 密钥的前缀（等于把 32 bit 密钥写进每条密文头）：用带标签的另一次 sha256 派生。
	kid := sha256.Sum256(append([]byte(kidLabel), []byte(masterKey)...))
	copy(k.kid[:], kid[:kidSize])
	k.aead = aead
	return k, nil
}

// Enabled 报告是否已配置主密钥。
func (b *Box) Enabled() bool { return b != nil && len(b.keys) > 0 }

// Keys 已配置的密钥数（当前 + 旧）。
func (b *Box) Keys() int {
	if b == nil {
		return 0
	}
	return len(b.keys)
}

// Seal 用当前密钥与随机 nonce 加密，输出 v2 格式。
func (b *Box) Seal(plaintext string) ([]byte, error) {
	if !b.Enabled() {
		return nil, ErrUnavailable
	}
	nonce := make([]byte, nonceSize)
	if _, err := rand.Read(nonce); err != nil {
		return nil, fmt.Errorf("secretbox nonce: %w", err)
	}
	return b.SealWithNonce(plaintext, nonce)
}

// SealWithNonce 用当前密钥与给定 nonce 加密（确定性，测试与契约向量用），输出 v2 格式。
func (b *Box) SealWithNonce(plaintext string, nonce []byte) ([]byte, error) {
	if !b.Enabled() {
		return nil, ErrUnavailable
	}
	if len(nonce) != nonceSize {
		return nil, errors.New("secretbox: bad nonce size")
	}
	cur := b.keys[0]
	out := make([]byte, 0, headerSize+nonceSize+len(plaintext)+tagSize)
	out = append(out, magic[0], magic[1], version)
	out = append(out, cur.kid[:]...)
	out = append(out, nonce...)
	return cur.aead.Seal(out, nonce, []byte(plaintext), nil), nil
}

// Open 解密：先按 v2（头部匹配时按 kid 选密钥），再按旧格式 nonce‖ct 用当前密钥。
func (b *Box) Open(sealed []byte) (string, error) {
	if !b.Enabled() {
		return "", ErrUnavailable
	}
	if len(sealed) >= headerSize+nonceSize+tagSize && sealed[0] == magic[0] && sealed[1] == magic[1] && sealed[2] == version {
		kid := sealed[3:headerSize]
		body := sealed[headerSize:]
		matched := false
		for _, k := range b.keys {
			if !bytes.Equal(k.kid[:], kid) {
				continue
			}
			matched = true
			if plain, err := k.aead.Open(nil, body[:nonceSize], body[nonceSize:], nil); err == nil {
				return string(plain), nil
			}
		}
		if !matched {
			// kid 一把都不认识：可能是 kid 派生规则改过（早期 v2 直接取密钥前缀）。头部已经说明这是 v2 布局，
			// 按 v2 的 body 逐把密钥试，而不是落到「无头旧格式」把头当 nonce。
			for _, k := range b.keys {
				if plain, err := k.aead.Open(nil, body[:nonceSize], body[nonceSize:], nil); err == nil {
					return string(plain), nil
				}
			}
		}
	}
	// 旧格式（无头，没有 kid 可选）：依次试每把密钥（当前优先）——升级前封的存量密文在
	// 轮换成 "新,旧" 之后仍要能开。
	if len(sealed) < nonceSize+tagSize {
		return "", errors.New("secretbox: sealed secret too short")
	}
	var err error
	for _, k := range b.keys {
		var plain []byte
		if plain, err = k.aead.Open(nil, sealed[:nonceSize], sealed[nonceSize:], nil); err == nil {
			return string(plain), nil
		}
	}
	return "", fmt.Errorf("secretbox open: %w", err)
}
