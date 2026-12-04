package secretbox

import (
	"crypto/sha256"
	"crypto/subtle"
	"strings"
)

// 接入令牌（"<id>.<secret>"）的公共工具：落库只存 SHA-256(secret) 的 32 字节原始摘要
// （k8s_agent_token / k8s_exec_ticket / job_runner / cmdb_sync_source.webhook_token_hash 等
// bytea 列），比对用常数时间。kit/k8scontract、kit/jobcontract 的同名函数是这里的薄包装。

// TokenSecretMinLen / TokenSecretMaxLen 令牌密钥段的长度范围（base64url(32B) = 43）。
const (
	TokenSecretMinLen = 32
	TokenSecretMaxLen = 128
)

// HashToken 令牌密钥的摘要：SHA-256 的 32 字节原始值（与各表的 token_hash 列一致）。
func HashToken(secret string) []byte {
	sum := sha256.Sum256([]byte(secret))
	return sum[:]
}

// TokenMatches 常数时间比较落库摘要与令牌密钥。
func TokenMatches(hash []byte, secret string) bool {
	return subtle.ConstantTimeCompare(HashToken(secret), hash) == 1
}

// ParseToken 拆出 "<prefix><id>.<secret>" 里的 id 与密钥：prefix 为空表示没有前缀；id 必须是
// 规范形式的 UUID（8-4-4-4-12，小写十六进制）——它会被用作数据库 uuid 参数与进程内限速 /
// 缓存的键：不是 UUID 会让查询报错，大小写变体在数据库里等价、在缓存键上不等价（可借此绕开
// 按令牌的限速）；密钥段长度须在 [TokenSecretMinLen, TokenSecretMaxLen]。格式不对返回 ok = false。
func ParseToken(raw, prefix string) (id, secret string, ok bool) {
	body, found := strings.CutPrefix(raw, prefix)
	if !found {
		return "", "", false
	}
	id, secret, ok = strings.Cut(body, ".")
	if !ok || !CanonicalUUID(id) || len(secret) < TokenSecretMinLen || len(secret) > TokenSecretMaxLen {
		return "", "", false
	}
	return id, secret, true
}

// CanonicalUUID 报告 s 是否为规范形式的 UUID（8-4-4-4-12，小写十六进制）。
func CanonicalUUID(s string) bool {
	if len(s) != 36 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch i {
		case 8, 13, 18, 23:
			if c != '-' {
				return false
			}
		default:
			if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
				return false
			}
		}
	}
	return true
}
