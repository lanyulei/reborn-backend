package k8scontract

import (
	"errors"
	"net/http"
	"time"

	"github.com/lanyulei/reborn/backend/kit/planeid"
)

// 身份头：core 向数据面的每个请求都带。数据面只信任签名正确且在时效内的身份，不校验用户令牌。
const (
	IdentityHeader  = "X-Reborn-Identity"
	SignatureHeader = "X-Reborn-Signature"
	// ClusterHeader 目标集群 ID（与集群无关的操作不带）。
	ClusterHeader = "X-Reborn-Cluster"
	// IdentityTTL 身份头的有效期；流式连接只在建立时校验。
	IdentityTTL = 60 * time.Second
	// MinInternalKeyBytes 内部密钥的最小长度。
	MinInternalKeyBytes = 32
)

// Identity 发起操作的平台用户。
type Identity struct {
	UserID   string   `json:"userId"`
	Username string   `json:"username"`
	RoleIDs  []string `json:"roleIds"`
	IsAdmin  bool     `json:"isAdmin"`
	ClientIP string   `json:"clientIp,omitempty"`
	// RequestID 请求 ID，写入审计。
	RequestID string `json:"requestId,omitempty"`
	// IssuedAt 签发时间（Unix 秒）。
	IssuedAt int64 `json:"issuedAt"`
	// Emergency 紧急变更（持有免审批权限的用户在需审批的集群上直接执行），写入审计。
	Emergency bool `json:"emergency,omitempty"`
	// ChangeID 关联的变更单（数据面执行已批准的变更时由其自行构造，不经 core 转发）。
	ChangeID string `json:"changeId,omitempty"`
}

// 身份校验错误。
var (
	ErrIdentityMissing = errors.New("identity header missing")
	ErrIdentityInvalid = errors.New("identity signature invalid")
	ErrIdentityExpired = errors.New("identity expired")
	ErrInternalKey     = errors.New("internal key must be at least 32 bytes")
)

// Issued implements planeid.Payload.
func (id Identity) Issued() int64 { return id.IssuedAt }

// Validate implements planeid.Payload：用户 ID 必填。
func (id Identity) Validate() error {
	if id.UserID == "" {
		return errors.New("k8scontract: identity user id is required")
	}
	return nil
}

// SignIdentity 把身份写入请求头并签名（签名与校验的实现在 kit/planeid，各数据面共用）。
func SignIdentity(h http.Header, key []byte, id Identity) error {
	if err := planeid.Sign(h, key, id); err != nil {
		return translate(err)
	}
	return nil
}

// VerifyIdentity 校验请求头里的身份：签名正确、结构合法、在时效内。任何失败都应以同一个 401 应答，细节只进日志。
func VerifyIdentity(h http.Header, key []byte, now time.Time) (Identity, error) {
	var id Identity
	if err := planeid.Verify(h, key, now, &id); err != nil {
		return Identity{}, translate(err)
	}
	return id, nil
}

// translate 把 planeid 的哨兵错误映射为本包的哨兵（调用方按本包哨兵判别）。
func translate(err error) error {
	switch {
	case errors.Is(err, planeid.ErrMissing):
		return ErrIdentityMissing
	case errors.Is(err, planeid.ErrInvalid):
		return ErrIdentityInvalid
	case errors.Is(err, planeid.ErrExpired):
		return ErrIdentityExpired
	case errors.Is(err, planeid.ErrInternalKey):
		return ErrInternalKey
	}
	return err
}
