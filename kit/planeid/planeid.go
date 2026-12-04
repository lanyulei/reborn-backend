// Package planeid 是 core 与各数据面服务（容器平台 backend/k8s、AI backend/ai …）之间的请求身份头：
// core 把鉴权后的用户身份（或服务自身的身份）签进请求头，数据面只信任签名、不碰 JWT。
//
//   - 两个头：X-Reborn-Identity（身份 JSON 的 base64url）与 X-Reborn-Signature
//     （`v2:<kid>:<nonce>:<b|->:<HMAC-SHA256>`）；
//   - 签名覆盖 **身份 + 请求方法 + 请求 URI（路径与查询串）+ 请求体摘要（可选）+ 一次性 nonce**：
//     截获的头换到别的接口、别的参数或别的请求体上都不再有效；
//   - 60 秒有效，每个请求现签（issuedAt 为签发时刻的 Unix 秒）；校验方记住窗口内见过的 nonce，同一签名
//     第二次出现即拒绝（进程内记忆：多副本部署时每个副本各自拒绝它见过的重放）；
//   - 密钥环：配置值用逗号分隔多把密钥，第一把用于签名，全部用于校验（按 kid 选）。轮换时两边同时改成
//     `新,旧`，重启后再去掉旧的；
//   - 各数据面可以有自己的身份结构（容器平台另带 emergency / changeId），只要实现 Payload 即可复用签名与校验。
//
// 不绑定请求体的场合只有两种：不缓冲的反向代理（请求体直接流过）与 WebSocket 升级请求；它们仍绑定方法、
// URI 与 nonce。
package planeid

import (
	"bytes"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
)

const (
	// IdentityHeader / SignatureHeader 身份与签名头。
	IdentityHeader  = "X-Reborn-Identity"
	SignatureHeader = "X-Reborn-Signature"
	// Version 签名格式版本（签名头的首段）。
	Version = "v2"
	// TTL 身份头有效期；MaxClockSkew 允许的对端时钟超前量。
	TTL          = 60 * time.Second
	MaxClockSkew = 5 * time.Second
	// MinInternalKeyBytes 内部密钥的最短长度。
	MinInternalKeyBytes = 32
	// DefaultMaxBody 校验方为核对请求体摘要最多读入的字节数（与 httpx 的通用请求体上限一致）。
	DefaultMaxBody = 8 << 20
)

// 校验错误。
var (
	ErrMissing      = errors.New("planeid: identity header missing")
	ErrInvalid      = errors.New("planeid: identity signature invalid")
	ErrExpired      = errors.New("planeid: identity expired")
	ErrReplay       = errors.New("planeid: identity signature replayed")
	ErrBodyTooLarge = errors.New("planeid: request body too large to verify")
	ErrInternalKey  = errors.New("planeid: internal key must be at least 32 bytes")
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
	// ClientIP 用户来源 IP（按来源限速与审计）；RequestID 请求 ID（日志关联）。防重放不依赖它：签名自带 nonce。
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

// ---------------------------------------------------------------------------
// 密钥环
// ---------------------------------------------------------------------------

// Key 一把内部密钥：ID 是 sha256(密钥) 的前 8 个 hex 字符，随签名头传给对端选密钥。
type Key struct {
	ID     string
	secret []byte
}

// Keyring 密钥环：第一把用于签名，全部用于校验。零值为空环（签名与校验都失败）。
type Keyring struct {
	keys []Key
}

// ParseKeyring 解析配置值：逗号分隔多把密钥（去空白、忽略空段），每把至少 32 字节。空串返回空环、无错误
// （"未配置"由调用方按自己的口径处理：core 对未部署的数据面返回 503，数据面拒绝全部请求）。
func ParseKeyring(spec string) (Keyring, error) {
	var kr Keyring
	for _, part := range strings.Split(spec, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		if len(part) < MinInternalKeyBytes {
			return Keyring{}, ErrInternalKey
		}
		kr.keys = append(kr.keys, NewKey([]byte(part)))
	}
	return kr, nil
}

// NewKey 由密钥字节构造一把密钥（不校验长度；测试与 ParseKeyring 用）。
func NewKey(secret []byte) Key {
	sum := sha256.Sum256(secret)
	return Key{ID: hex.EncodeToString(sum[:4]), secret: append([]byte(nil), secret...)}
}

// KeyringOf 由密钥字节直接构造单把密钥的密钥环（测试与工具用）。
func KeyringOf(secret []byte) Keyring { return Keyring{keys: []Key{NewKey(secret)}} }

// Empty 密钥环是否为空。
func (k Keyring) Empty() bool { return len(k.keys) == 0 }

// Len 密钥数。
func (k Keyring) Len() int { return len(k.keys) }

func (k Keyring) current() (Key, bool) {
	if len(k.keys) == 0 {
		return Key{}, false
	}
	return k.keys[0], true
}

func (k Keyring) lookup(id string) (Key, bool) {
	for _, key := range k.keys {
		if key.ID == id {
			return key, true
		}
	}
	return Key{}, false
}

// ---------------------------------------------------------------------------
// 请求体摘要
// ---------------------------------------------------------------------------

// BodyHash 请求体摘要（"sha256:<hex>"）；NoBody 表示签名不绑定请求体（流式 / 反向代理）。
type BodyHash string

// NoBody 不绑定请求体。
const NoBody BodyHash = ""

// HashBody 计算请求体摘要；空请求体也有摘要（GET / 空 POST 应传 HashBody(nil) 而不是 NoBody，这样对端会核对
// 请求体确实为空）。
func HashBody(body []byte) BodyHash {
	sum := sha256.Sum256(body)
	return BodyHash("sha256:" + hex.EncodeToString(sum[:]))
}

// ---------------------------------------------------------------------------
// 签名
// ---------------------------------------------------------------------------

// Signer 签名器：密钥环的第一把密钥 + 随机 nonce。
type Signer struct {
	keys  Keyring
	nonce func() (string, error)
}

// NewSigner 构造签名器。
func NewSigner(keys Keyring) *Signer { return &Signer{keys: keys, nonce: randomNonce} }

// Sign 把身份签进请求头：绑定 method、requestURI（路径 + 查询串，与请求行一致）与请求体摘要。
func (s *Signer) Sign(h http.Header, id Payload, method, requestURI string, body BodyHash) error {
	key, ok := s.keys.current()
	if !ok {
		return ErrInternalKey
	}
	if err := id.Validate(); err != nil {
		return err
	}
	raw, err := json.Marshal(id)
	if err != nil {
		return err
	}
	nonce, err := s.nonce()
	if err != nil {
		return err
	}
	enc := base64.RawURLEncoding.EncodeToString(raw)
	flag := "-"
	if body != NoBody {
		flag = "b"
	}
	sig := mac(key.secret, key.ID, nonce, method, requestURI, body, enc)
	h.Set(IdentityHeader, enc)
	h.Set(SignatureHeader, strings.Join([]string{Version, key.ID, nonce, flag, base64.RawURLEncoding.EncodeToString(sig)}, ":"))
	return nil
}

// SignRequest 给已构造好的请求签名：body 是将要发送的请求体（nil = 不绑定请求体，用于流式 / 代理；
// 没有请求体的 GET 传 []byte{}）。
func (s *Signer) SignRequest(req *http.Request, id Payload, body []byte) error {
	bh := NoBody
	if body != nil {
		bh = HashBody(body)
	}
	return s.Sign(req.Header, id, req.Method, req.URL.RequestURI(), bh)
}

func randomNonce() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(b[:]), nil
}

// ---------------------------------------------------------------------------
// 校验
// ---------------------------------------------------------------------------

// Verifier 校验器：密钥环 + nonce 记忆。一个进程一个（nonce 记忆在实例里）。
type Verifier struct {
	keys Keyring
	// Now 时钟（测试注入），nil = time.Now。
	Now func() time.Time
	// MaxBody 核对请求体摘要时最多读入的字节数，0 = DefaultMaxBody。
	MaxBody int64

	nonces nonceCache
}

// NewVerifier 构造校验器。
func NewVerifier(keys Keyring) *Verifier { return &Verifier{keys: keys} }

// Verify 校验请求的身份头并把身份解到 dst（指针）。签名绑定了请求体时会把请求体读入内存核对摘要，再放回
// r.Body 供处理器读取。签名、结构、必填字段、有效期、重放任一不过都返回错误；调用方应对所有失败以同一个
// 401 应答，细节只进日志。
func (v *Verifier) Verify(r *http.Request, dst Payload) error {
	return v.verify(r.Header, r.Method, requestURI(r), dst, func() (BodyHash, error) {
		limit := v.MaxBody
		if limit <= 0 {
			limit = DefaultMaxBody
		}
		if r.Body == nil {
			return HashBody(nil), nil
		}
		buf, err := io.ReadAll(io.LimitReader(r.Body, limit+1))
		if err != nil {
			var tooLarge *http.MaxBytesError
			if errors.As(err, &tooLarge) {
				return "", ErrBodyTooLarge
			}
			return "", err
		}
		if int64(len(buf)) > limit {
			return "", ErrBodyTooLarge
		}
		_ = r.Body.Close()
		r.Body = io.NopCloser(bytes.NewReader(buf))
		return HashBody(buf), nil
	})
}

// VerifyHeader 校验给定方法、URI 与请求体摘要下的头（请求体由调用方自行读取并计算摘要时用）。
func (v *Verifier) VerifyHeader(h http.Header, method, uri string, body BodyHash, dst Payload) error {
	return v.verify(h, method, uri, dst, func() (BodyHash, error) { return body, nil })
}

func (v *Verifier) verify(h http.Header, method, uri string, dst Payload, body func() (BodyHash, error)) error {
	enc, sig := h.Get(IdentityHeader), h.Get(SignatureHeader)
	if enc == "" || sig == "" {
		return ErrMissing
	}
	parts := strings.Split(sig, ":")
	if len(parts) != 5 || parts[0] != Version || (parts[3] != "b" && parts[3] != "-") {
		return ErrInvalid
	}
	kid, nonce, bound := parts[1], parts[2], parts[3] == "b"
	key, ok := v.keys.lookup(kid)
	if !ok || nonce == "" {
		return ErrInvalid
	}
	got, err := base64.RawURLEncoding.DecodeString(parts[4])
	if err != nil {
		return ErrInvalid
	}
	raw, err := base64.RawURLEncoding.DecodeString(enc)
	if err != nil {
		return ErrInvalid
	}
	if err := json.Unmarshal(raw, dst); err != nil || dst.Validate() != nil {
		return ErrInvalid
	}
	now := v.now()
	issued := time.Unix(dst.Issued(), 0)
	if now.Sub(issued) > TTL || issued.Sub(now) > MaxClockSkew {
		return ErrExpired
	}
	bh := NoBody
	if bound {
		if bh, err = body(); err != nil {
			if errors.Is(err, ErrBodyTooLarge) {
				return err
			}
			return ErrInvalid
		}
		if bh == NoBody {
			return ErrInvalid
		}
	}
	if !hmac.Equal(got, mac(key.secret, kid, nonce, method, uri, bh, enc)) {
		return ErrInvalid
	}
	if !v.nonces.remember(kid+":"+nonce, now) {
		return ErrReplay
	}
	return nil
}

func (v *Verifier) now() time.Time {
	if v.Now != nil {
		return v.Now()
	}
	return time.Now()
}

// requestURI 请求行里的 URI（路径 + 查询串）：与客户端 req.URL.RequestURI() 写到线上的一致。绝对形式
// （经正向代理）归一为路径形式；httptest 等没有 RequestURI 的场合退回 URL。
func requestURI(r *http.Request) string {
	if r.RequestURI != "" {
		if u, err := url.ParseRequestURI(r.RequestURI); err == nil {
			return u.RequestURI()
		}
		return r.RequestURI
	}
	if r.URL != nil {
		return r.URL.RequestURI()
	}
	return ""
}

func mac(secret []byte, kid, nonce, method, uri string, body BodyHash, payload string) []byte {
	m := hmac.New(sha256.New, secret)
	for _, part := range []string{Version, kid, nonce, method, uri, string(body), payload} {
		m.Write([]byte(part))
		m.Write([]byte{'\n'})
	}
	return m.Sum(nil)
}

// nonceCache 两代窗口的 nonce 记忆：每过一个窗口（TTL + 时钟偏差）当前代退为上一代、上一代丢弃，
// 内存随窗口内的请求量有界。
type nonceCache struct {
	mu      sync.Mutex
	window  time.Duration
	started time.Time
	cur     map[string]struct{}
	prev    map[string]struct{}
}

// remember 记下 nonce；之前见过返回 false。
func (c *nonceCache) remember(nonce string, now time.Time) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.window == 0 {
		c.window = TTL + MaxClockSkew
		c.started = now
		c.cur = make(map[string]struct{})
	}
	for now.Sub(c.started) >= c.window {
		c.prev, c.cur = c.cur, make(map[string]struct{})
		c.started = c.started.Add(c.window)
		if now.Sub(c.started) >= c.window { // 长时间没有请求：两代都清空
			c.prev = nil
			c.started = now
		}
	}
	if _, ok := c.cur[nonce]; ok {
		return false
	}
	if _, ok := c.prev[nonce]; ok {
		return false
	}
	c.cur[nonce] = struct{}{}
	return true
}
