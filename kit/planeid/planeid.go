// Package planeid 是 core 与各数据面服务（容器平台 backend/k8s、AI backend/ai …）之间的请求身份头：
// core 把鉴权后的用户身份（或服务自身的身份）签进请求头，数据面只信任签名、不碰 JWT。
//
//   - 两个头：X-Reborn-Identity（身份 JSON 的 base64url）与 X-Reborn-Signature（HMAC-SHA256，密钥为双方共享的
//     内部密钥，至少 32 字节）；
//   - 60 秒有效，每个请求现签（issuedAt 为签发时刻的 Unix 秒）；
//   - 各数据面可以有自己的身份结构（容器平台另带 emergency / changeId），只要实现 Payload 即可复用签名与校验。
package planeid

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"time"
)

const (
	// IdentityHeader / SignatureHeader 身份与签名头。
	IdentityHeader  = "X-Reborn-Identity"
	SignatureHeader = "X-Reborn-Signature"
	// TTL 身份头有效期；MaxClockSkew 允许的对端时钟超前量。
	TTL          = 60 * time.Second
	MaxClockSkew = 5 * time.Second
	// MinInternalKeyBytes 内部密钥的最短长度。
	MinInternalKeyBytes = 32
)

// 校验错误。
var (
	ErrMissing     = errors.New("planeid: identity header missing")
	ErrInvalid     = errors.New("planeid: identity signature invalid")
	ErrExpired     = errors.New("planeid: identity expired")
	ErrInternalKey = errors.New("planeid: internal key must be at least 32 bytes")
)

// Payload 可签名的身份：Issued 返回签发时刻（Unix 秒），Validate 校验必填字段。
type Payload interface {
	Issued() int64
	Validate() error
}

// Identity 通用身份：用户请求带 UserID 等用户字段；服务自身发起的请求（如 core 调 AI 的一次性补全）带 Service。
type Identity struct {
	// UserID / Username / RoleIDs / IsAdmin 鉴权后的用户身份；服务身份时为空。
	UserID   string   `json:"userId,omitempty"`
	Username string   `json:"username,omitempty"`
	RoleIDs  []string `json:"roleIds,omitempty"`
	IsAdmin  bool     `json:"isAdmin,omitempty"`
	// Service 发起方服务名（core / ai …）：用户请求由 core 转发时也填 core，便于数据面按调用方限额与审计。
	Service string `json:"service,omitempty"`
	// ClientIP 用户来源 IP（按来源限速与审计）；RequestID 请求 ID（日志关联、防重放的一次性标识）。
	ClientIP  string `json:"clientIp,omitempty"`
	RequestID string `json:"requestId,omitempty"`
	// IssuedAt 签发时刻（Unix 秒），由 Sign 的调用方填写。
	IssuedAt int64 `json:"issuedAt"`
}

// Issued implements Payload.
func (id Identity) Issued() int64 { return id.IssuedAt }

// Validate implements Payload：用户身份与服务身份至少有一个。
func (id Identity) Validate() error {
	if id.UserID == "" && id.Service == "" {
		return errors.New("planeid: identity needs a user id or a service name")
	}
	return nil
}

// IsService 是否服务自身的身份（没有用户）。
func (id Identity) IsService() bool { return id.UserID == "" && id.Service != "" }

// Sign 把身份签进请求头。
func Sign(h http.Header, key []byte, id Payload) error {
	if len(key) < MinInternalKeyBytes {
		return ErrInternalKey
	}
	if err := id.Validate(); err != nil {
		return err
	}
	raw, err := json.Marshal(id)
	if err != nil {
		return err
	}
	enc := base64.RawURLEncoding.EncodeToString(raw)
	h.Set(IdentityHeader, enc)
	h.Set(SignatureHeader, base64.RawURLEncoding.EncodeToString(mac(key, enc)))
	return nil
}

// Verify 校验请求头并把身份解到 dst（指针）。签名、结构、必填字段、有效期任一不过都返回错误；调用方应对所有
// 失败以同一个 401 应答，细节只进日志。
func Verify(h http.Header, key []byte, now time.Time, dst Payload) error {
	if len(key) < MinInternalKeyBytes {
		return ErrInternalKey
	}
	enc, sig := h.Get(IdentityHeader), h.Get(SignatureHeader)
	if enc == "" || sig == "" {
		return ErrMissing
	}
	got, err := base64.RawURLEncoding.DecodeString(sig)
	if err != nil || !hmac.Equal(got, mac(key, enc)) {
		return ErrInvalid
	}
	raw, err := base64.RawURLEncoding.DecodeString(enc)
	if err != nil {
		return ErrInvalid
	}
	if err := json.Unmarshal(raw, dst); err != nil || dst.Validate() != nil {
		return ErrInvalid
	}
	issued := time.Unix(dst.Issued(), 0)
	if now.Sub(issued) > TTL || issued.Sub(now) > MaxClockSkew {
		return ErrExpired
	}
	return nil
}

func mac(key []byte, payload string) []byte {
	m := hmac.New(sha256.New, key)
	m.Write([]byte(payload))
	return m.Sum(nil)
}
