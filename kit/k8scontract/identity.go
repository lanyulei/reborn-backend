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
	// Cluster 本次请求的目标集群 ID：由签名方（core）在签名前填入，与 ClusterHeader 同值，使签名绑定目标集群——
	// 头在签名之外，单改头会被 VerifyIdentity 拒绝。旧版本 core 签出的身份没有这个字段，校验方照旧接受
	// （滚动发布期间新旧版本并存）；校验通过后该字段被清空，不参与后续业务。
	Cluster string `json:"cluster,omitempty"`
}

// 身份校验错误。
var (
	ErrIdentityMissing      = errors.New("identity header missing")
	ErrIdentityInvalid      = errors.New("identity signature invalid")
	ErrIdentityExpired      = errors.New("identity expired")
	ErrIdentityReplayed     = errors.New("identity signature replayed")
	ErrIdentityBodyTooLarge = errors.New("request body too large to verify identity")
	ErrInternalKey          = errors.New("internal key must be at least 32 bytes")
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

// SignIdentity 把身份写入请求头并签名（签名与校验的实现在 kit/planeid，各数据面共用）：签名绑定请求方法、
// 请求 URI（路径 + 查询串）与请求体摘要（planeid.NoBody = 不绑定请求体，只用于不缓冲的反向代理与 WebSocket）。
func SignIdentity(h http.Header, signer *planeid.Signer, id Identity, method, requestURI string, body planeid.BodyHash) error {
	if err := signer.Sign(h, id, method, requestURI, body); err != nil {
		return translate(err)
	}
	return nil
}

// SignRequest 给已构造好的请求签名：body 是将要发送的请求体（nil = 不绑定请求体）。
func SignRequest(req *http.Request, signer *planeid.Signer, id Identity, body []byte) error {
	if err := signer.SignRequest(req, id, body); err != nil {
		return translate(err)
	}
	return nil
}

// VerifyIdentity 校验请求里的身份：签名正确（含方法、URI、请求体）、结构合法、在时效内、未重放、目标集群与
// 集群头一致（身份里带了集群时）。任何失败都应以
// 同一个 401 应答，细节只进日志。绑定了请求体时请求体会被读入内存核对后放回 r.Body。
func VerifyIdentity(r *http.Request, v *planeid.Verifier) (Identity, error) {
	var id Identity
	if err := v.Verify(r, &id); err != nil {
		return Identity{}, translate(err)
	}
	// 目标集群绑定：身份里带了集群（新版本 core）就必须与集群头一致；没带的是旧版本签名，按旧口径接受。
	if id.Cluster != "" && id.Cluster != r.Header.Get(ClusterHeader) {
		return Identity{}, ErrIdentityInvalid
	}
	id.Cluster = ""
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
	case errors.Is(err, planeid.ErrReplay):
		return ErrIdentityReplayed
	case errors.Is(err, planeid.ErrBodyTooLarge):
		return ErrIdentityBodyTooLarge
	case errors.Is(err, planeid.ErrInternalKey):
		return ErrInternalKey
	}
	return err
}
