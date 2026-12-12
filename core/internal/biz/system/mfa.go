package biz

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base32"
	stderrors "errors"
	"fmt"
	"net/url"
	"strings"
	"time"
	"unicode/utf8"

	v1 "github.com/lanyulei/reborn/backend/core/api/system/v1"
	"github.com/lanyulei/reborn/backend/core/internal/conf"

	"github.com/go-kratos/kratos/v3/errors"
)

// 登录二次验证的哨兵错误，reason 与 api/system/v1 的 ErrorReason 枚举对齐。
var (
	// ErrMfaChallengeInvalid 登录第二步的票据无效 / 过期 / 已用过 / 试错次数用尽，或第一步之后口令被改过：须重新登录。
	ErrMfaChallengeInvalid = errors.Unauthorized(v1.ErrorReason_MFA_CHALLENGE_INVALID.String(), "sign-in verification expired, please sign in again")
	// ErrMfaCodeInvalid 二次验证没有通过（动态口令 / 恢复码不对或刚用过，通行密钥断言校验失败）。对外不区分具体原因。
	ErrMfaCodeInvalid = errors.BadRequest(v1.ErrorReason_MFA_CODE_INVALID.String(), "verification failed")
	// ErrMfaEnrollmentRequired 部署要求开启二次验证而该账号还没有开启。
	ErrMfaEnrollmentRequired = errors.Forbidden(v1.ErrorReason_MFA_ENROLLMENT_REQUIRED.String(),
		"two-factor authentication must be enabled before using the system")
	// ErrMfaVerificationRequired 管理二次验证须先用现有验证方式验证（ticket 缺失 / 无效 / 过期）。
	ErrMfaVerificationRequired = errors.Forbidden(v1.ErrorReason_MFA_VERIFICATION_REQUIRED.String(),
		"verify with an existing factor before changing two-factor settings")
	// ErrMfaUnavailable 这种验证方式在本部署不可用，或该账号没有这种验证方式。
	ErrMfaUnavailable = errors.BadRequest(v1.ErrorReason_MFA_UNAVAILABLE.String(), "this verification method is not available")
	// ErrMfaStateInvalid 当前状态下不能做这个操作（已开启 / 没有待确认的绑定 / 数量达上限 / 已登记过 / challenge 过期）。
	ErrMfaStateInvalid = errors.Conflict(v1.ErrorReason_MFA_STATE_INVALID.String(), "operation is not allowed in the current two-factor state")
	// ErrMfaChallengeNotFound 票据不存在 / 已过期 / 已用过 / 试错次数用尽（仓储内部哨兵，不对外）。
	ErrMfaChallengeNotFound = stderrors.New("mfa challenge not found")
	// ErrMfaTotpNotFound 该用户没有动态口令记录（仓储内部哨兵，不对外）。
	ErrMfaTotpNotFound = stderrors.New("mfa totp not found")
)

// 二次验证的验证方式名（登录应答 mfa_methods 的取值）。
const (
	MfaMethodTotp     = "totp"
	MfaMethodPasskey  = "passkey"
	MfaMethodRecovery = "recovery_code"
)

// 票据用途（system_mfa_challenge.purpose）。
const (
	// MfaPurposeLogin 登录第二步：第一步（口令 / LDAP / 三方）通过后签发，凭它加一种验证方式换取令牌。
	MfaPurposeLogin int16 = 1
	// MfaPurposeRegister 登记通行密钥的仪式状态（一次性）。
	MfaPurposeRegister int16 = 2
	// MfaPurposeVerify 管理前用通行密钥验证的仪式状态（一次性）。
	MfaPurposeVerify int16 = 3
	// MfaPurposeTicket 管理票据：有效期内可用于多次管理操作。
	MfaPurposeTicket int16 = 4
)

const (
	// mfaLoginTTL 登录第二步票据的有效期：覆盖「掏出手机、打开验证器、输入」的过程。
	mfaLoginTTL = 5 * time.Minute
	// mfaCeremonyTTL 通行密钥仪式（登记 / 管理前验证）的有效期。
	mfaCeremonyTTL = 5 * time.Minute
	// mfaTicketTTL 管理票据的有效期。
	mfaTicketTTL = 10 * time.Minute
	// mfaMaxAttempts 一张票据至多试几次（先计数后校验，并发的尝试合计也不超过它）。
	mfaMaxAttempts = 5
	// mfaMaxPasskeys 一个账号至多登记几个通行密钥。
	mfaMaxPasskeys = 10
	// mfaRecoveryCodes 一组恢复码的个数。
	mfaRecoveryCodes = 10
	// mfaRecoveryBytes 一个恢复码的熵：10 字节 = 80 位，Base32 后恰好 16 个字符。
	mfaRecoveryBytes = 10
	// mfaMaxNameLen 通行密钥名字的字符上限（与库表一致）。
	mfaMaxNameLen = 64
	// mfaDefaultIssuer 动态口令在验证器 App 里显示的缺省签发方。
	mfaDefaultIssuer = "Reborn"
	// mfaMaxIssuerLen 签发方名称的字符上限。
	mfaMaxIssuerLen = 32
)

// 二次验证的失败锁定（按用户，计数在共享存储里，各实例共用）：6 位动态口令每次猜中的概率约百万分之三，登录侧
// 「五次失败锁一分钟」的口径对它太松，这里收紧到十五分钟内五次失败锁十五分钟（每天至多四百多次尝试）。登录第二步
// 与登录后的管理前验证共用同一个计数——拿到会话的人不能换个入口继续猜。
const (
	mfaMaxFailures   = 5
	mfaFailureWindow = 15 * time.Minute
	mfaLockout       = 15 * time.Minute
)

// mfaThrottleKey 二次验证失败计数的键（与登录失败计数的 p: / u: / i: 键同表不同前缀）。
func mfaThrottleKey(userID string) string { return "m:" + userID }

// MfaTotp 一个用户的动态口令记录。Secret 是密钥密文；ConfirmTime 为 nil 表示还没有确认（未生效）。
type MfaTotp struct {
	UserID      string
	Secret      []byte
	ConfirmTime *time.Time
	CreateTime  time.Time
}

// Passkey 一个已登记的通行密钥 / 安全密钥。Data 是凭据记录（公钥、签名计数、标志位等）的 JSON，由 PasskeyEngine
// 产生与解释，biz 不解析。
type Passkey struct {
	ID           string
	UserID       string
	Name         string
	CredentialID []byte
	Data         []byte
	CreateTime   time.Time
	LastUsedTime *time.Time
}

// MfaSummary 一个用户的二次验证概况。
type MfaSummary struct {
	// TotpTime 动态口令的生效时间；nil = 没有开启（含还没确认的）。
	TotpTime *time.Time
	// Passkeys 已登记的通行密钥数。
	Passkeys int
	// RecoveryLeft 还没用过的恢复码数。
	RecoveryLeft int
}

// Enabled 是否已开启二次验证（至少一种已生效的验证方式）。
func (s *MfaSummary) Enabled() bool { return s != nil && (s.TotpTime != nil || s.Passkeys > 0) }

// MfaChallenge 一张票据。Hash 是原文的 SHA-256；Session 是通行密钥仪式的服务端状态（没有发起时为空）。
type MfaChallenge struct {
	Hash    []byte
	UserID  string
	Purpose int16
	// PasswordStamp 登录第一步通过时的口令指纹（仅登录票据）。
	PasswordStamp string
	Session       []byte
}

// MfaFactorRepo 验证方式仓储，由 data 层实现。改动一个用户的验证方式的方法各自在一个事务里完成，并按用户串行
// （两个并发的「启用第一种验证方式」只有一个会生成恢复码）。
type MfaFactorRepo interface {
	// MfaSummary 用户的二次验证概况；用户没有任何记录时各项为零值。
	MfaSummary(ctx context.Context, userID string) (*MfaSummary, error)
	// HasMfa 用户是否已开启二次验证（授权链路每请求调用：只做存在性判断）。
	HasMfa(ctx context.Context, userID string) (bool, error)
	// MfaEnabledUsers 这批用户里哪些已开启二次验证（用户列表用，一条查询）。
	MfaEnabledUsers(ctx context.Context, userIDs []string) (map[string]bool, error)
	// GetTotp 取动态口令记录（含未确认的）；没有返回 ErrMfaTotpNotFound。
	GetTotp(ctx context.Context, userID string) (*MfaTotp, error)
	// SavePendingTotp 写入待确认的密钥密文（覆盖此前未确认的）；已有生效的动态口令返回 ErrMfaStateInvalid。
	//
	// ticketed 报告调用方是否已核过管理票据（下同）。为 false 时，实现必须在与「启用第一种验证方式」互斥的临界区里
	// 确认账号此刻没有任何生效的验证方式，否则返回 ErrMfaVerificationRequired：「还没开启所以不需要票据」不能凭
	// 事务外的快照判定——快照之后正主的第一种验证方式可能刚好生效，这次写入就成了绕过票据的增删。
	SavePendingTotp(ctx context.Context, userID string, secret []byte, ticketed bool) error
	// ActivateTotp 把待确认的动态口令置为生效，并记下通过校验的时间步；没有待确认的记录返回 ErrMfaStateInvalid。
	// 这是该用户的第一种验证方式时写入 recoveryHashes 并返回 issued=true（同时清掉其它未完成的登记）。
	ActivateTotp(ctx context.Context, userID string, step int64, recoveryHashes [][]byte) (issued bool, err error)
	// UseTotpStep 记下一次通过校验的时间步：只有比上次大才成功（同一验证码不能用两次）；动态口令未生效返回 false。
	UseTotpStep(ctx context.Context, userID string, step int64) (bool, error)
	// RemoveTotp 删除动态口令（含未确认的）；删掉的是最后一种验证方式时恢复码与票据一并清除。幂等。
	// ticketed 为 false 且账号已有生效的验证方式时返回 ErrMfaVerificationRequired（见 SavePendingTotp）。
	RemoveTotp(ctx context.Context, userID string, ticketed bool) error
	// ListPasskeys 用户的通行密钥，按登记时间升序。
	ListPasskeys(ctx context.Context, userID string) ([]*Passkey, error)
	// AddPasskey 登记一个通行密钥：已达 limit 个或该凭据已登记过（给任何用户）返回 ErrMfaStateInvalid。
	// 这是该用户的第一种验证方式时写入 recoveryHashes 并返回 issued=true（同时清掉其它未完成的登记）。
	AddPasskey(ctx context.Context, p *Passkey, limit int, recoveryHashes [][]byte) (issued bool, err error)
	// TouchPasskey 通过验证后写回凭据记录（签名计数前进）并记最近使用时间。
	TouchPasskey(ctx context.Context, id string, data []byte) error
	// RemovePasskey 删除用户的一个通行密钥；删掉的是最后一种验证方式时恢复码与票据一并清除。幂等。
	// ticketed 为 false 且账号已有生效的验证方式时返回 ErrMfaVerificationRequired（见 SavePendingTotp）。
	RemovePasskey(ctx context.Context, userID, id string, ticketed bool) error
	// UseRecoveryCode 用掉一个恢复码：存在且没用过才成功（原子），left 是之后剩余可用的个数。
	UseRecoveryCode(ctx context.Context, userID string, hash []byte) (ok bool, left int, err error)
	// ReplaceRecoveryCodes 整组替换恢复码；用户没有开启二次验证返回 ErrMfaStateInvalid。
	ReplaceRecoveryCodes(ctx context.Context, userID string, hashes [][]byte) error
	// ResetMfa 清除用户的全部验证方式、恢复码与票据（管理员重置 / 删号）。幂等。
	ResetMfa(ctx context.Context, userID string) error
}

// MfaChallengeRepo 票据仓储，由 data 层实现。过期判定一律用数据库时钟。
type MfaChallengeRepo interface {
	// SaveChallenge 插入一张 ttl 后过期的票据，并顺手清理已过期的行。
	SaveChallenge(ctx context.Context, c *MfaChallenge, ttl time.Duration) error
	// SaveRegistration 插入一张登记通行密钥的票据（c.Purpose 须为 MfaPurposeRegister）。ticketed 为 false 且账号已有
	// 生效的验证方式时返回 ErrMfaVerificationRequired（判定与「启用第一种验证方式」互斥，见 MfaFactorRepo.SavePendingTotp）。
	SaveRegistration(ctx context.Context, c *MfaChallenge, ttl time.Duration, ticketed bool) error
	// GetChallenge 取未过期的票据（不计试错次数）；不存在 / 已过期 / 用途不符返回 ErrMfaChallengeNotFound。
	GetChallenge(ctx context.Context, hash []byte, purpose int16) (*MfaChallenge, error)
	// ClaimChallenge 记一次尝试并取回票据：未过期且此前的尝试不足 maxAttempts 次才成功（原子，并发的尝试合计也
	// 不超过上限），否则返回 ErrMfaChallengeNotFound。
	ClaimChallenge(ctx context.Context, hash []byte, purpose int16, maxAttempts int) (*MfaChallenge, error)
	// SetChallengeSession 给未过期的票据写入通行密钥仪式状态；票据不存在返回 ErrMfaChallengeNotFound。
	SetChallengeSession(ctx context.Context, hash []byte, purpose int16, session []byte) error
	// ConsumeChallenge 原子地删除并取回未过期的票据（一张票据只能被取走一次）；否则返回 ErrMfaChallengeNotFound。
	ConsumeChallenge(ctx context.Context, hash []byte, purpose int16) (*MfaChallenge, error)
}

// PasskeyUser 通行密钥仪式里的用户。
type PasskeyUser struct {
	// ID 用户 ID（UUID 文本）：其 16 个原始字节作 WebAuthn 的 user handle。
	ID string
	// Name 登录名（验证器上显示的账号名）。
	Name string
	// DisplayName 显示名。
	DisplayName string
}

// PasskeyEngine WebAuthn 的协议实现（data 层用现成的库实现；biz 不解析协议报文）。options / response 都是 JSON
// 文本的字节；session 是两步之间要原样带回的服务端状态。校验不通过一律返回 error（调用方对外统一口径）。
type PasskeyEngine interface {
	// Available 部署是否配置了 WebAuthn 站点（security.mfa.rp_id / rp_origins）。
	Available() bool
	// BeginRegistration 生成创建选项；existing 是用户已有的通行密钥（让验证器拒绝重复登记）。
	BeginRegistration(user PasskeyUser, existing []*Passkey) (options, session []byte, err error)
	// FinishRegistration 校验浏览器返回的凭据，返回凭据 ID 与凭据记录。
	FinishRegistration(user PasskeyUser, existing []*Passkey, session, response []byte) (credentialID, data []byte, err error)
	// BeginAssertion 生成断言选项；passkeys 是允许使用的通行密钥（非空）。
	BeginAssertion(user PasskeyUser, passkeys []*Passkey) (options, session []byte, err error)
	// FinishAssertion 校验断言：返回用的是哪一个通行密钥（passkeys 里的 ID）与写回用的新凭据记录。签名计数倒退
	// （凭据可能被克隆）同样返回 error。
	FinishAssertion(user PasskeyUser, passkeys []*Passkey, session, response []byte) (passkeyID string, data []byte, err error)
}

// MfaRequired 登录的第一步已经通过，但账号开启了二次验证：没有签发令牌，须凭 Token 完成第二步。
//
// 它以 error 的形态从 AuthUsecase.Login / ExternalAuthUsecase 的登录方法返回（errors.As 取出）：这样任何没有处理
// 它的调用方都会把它当失败处理（fail closed），而不会把「没有令牌的成功」误当成登录成功。
type MfaRequired struct {
	// Token 第二步用的一次性票据原文。
	Token string
	// Methods 该账号可用的验证方式（MfaMethod*）。
	Methods []string
}

// Error implements error.
func (*MfaRequired) Error() string { return "two-factor verification required" }

// AsMfaRequired 从登录方法返回的 error 里取出「需要二次验证」。
func AsMfaRequired(err error) (*MfaRequired, bool) {
	var pending *MfaRequired
	if stderrors.As(err, &pending) {
		return pending, true
	}
	return nil, false
}

// 二次验证的强制范围（security.mfa.require）。
const (
	mfaRequireOff   = "off"
	mfaRequireAdmin = "admin"
	mfaRequireAll   = "all"
)

// MfaSettings 登录二次验证的部署参数（security.mfa），装配时解析并校验一次。
type MfaSettings struct {
	require string
	issuer  string
	rpID    string
	origins []string
}

// NewMfaSettings 解析 security.mfa；取值不合法装配失败——安全开关不能因为写错而悄悄变成关闭。
func NewMfaSettings(c *conf.Security) (*MfaSettings, error) {
	m := c.GetMfa()
	s := &MfaSettings{require: strings.ToLower(strings.TrimSpace(m.GetRequire())), issuer: strings.TrimSpace(m.GetIssuer())}
	switch s.require {
	case "":
		s.require = mfaRequireOff
	case mfaRequireOff, mfaRequireAdmin, mfaRequireAll:
	default:
		return nil, fmt.Errorf("security.mfa.require %q is not off, admin or all", m.GetRequire())
	}
	if s.issuer == "" {
		s.issuer = mfaDefaultIssuer
	}
	if utf8.RuneCountInString(s.issuer) > mfaMaxIssuerLen || strings.Contains(s.issuer, ":") {
		return nil, fmt.Errorf("security.mfa.issuer must be 1-%d characters without a colon", mfaMaxIssuerLen)
	}
	rpID, origins, err := parsePasskeySite(m.GetRpId(), m.GetRpOrigins())
	if err != nil {
		return nil, err
	}
	s.rpID, s.origins = rpID, origins
	return s, nil
}

// Issuer 动态口令的签发方名称（也用作 WebAuthn 依赖方的显示名）。
func (s *MfaSettings) Issuer() string { return s.issuer }

// PasskeySite WebAuthn 的依赖方标识与允许的页面来源；没有配置时 rpID 为空。返回的切片是副本。
func (s *MfaSettings) PasskeySite() (rpID string, origins []string) {
	return s.rpID, append([]string(nil), s.origins...)
}

// PasskeyConfigured 部署是否配置了 WebAuthn 站点。
func (s *MfaSettings) PasskeyConfigured() bool { return s != nil && s.rpID != "" }

// appliesTo 强制范围是否涵盖这个账号。
func (s *MfaSettings) appliesTo(isAdmin bool) bool {
	return s != nil && (s.require == mfaRequireAll || (s.require == mfaRequireAdmin && isAdmin))
}

// parsePasskeySite 校验 WebAuthn 站点配置。rp_id 留空 = 不启用（这时 rp_origins 也必须留空，防止只配了一半而不自知）。
// 来源必须是完整的 https 来源（localhost 例外，便于本机开发），主机等于 rp_id 或是它的子域——浏览器按同样的规则
// 判定，配错了登记时才报错，不如启动时就拦住。
func parsePasskeySite(rawID, rawOrigins string) (string, []string, error) {
	rpID := strings.ToLower(strings.TrimSpace(rawID))
	var origins []string
	for part := range strings.SplitSeq(rawOrigins, ",") {
		if part = strings.TrimSpace(part); part != "" {
			origins = append(origins, part)
		}
	}
	if rpID == "" {
		if len(origins) > 0 {
			return "", nil, fmt.Errorf("security.mfa.rp_origins is set but security.mfa.rp_id is empty")
		}
		return "", nil, nil
	}
	if strings.ContainsAny(rpID, "/:@ ") {
		return "", nil, fmt.Errorf("security.mfa.rp_id %q must be a bare domain without scheme, port or path", rawID)
	}
	if len(origins) == 0 {
		return "", nil, fmt.Errorf("security.mfa.rp_origins is required when security.mfa.rp_id is set")
	}
	for i, origin := range origins {
		u, err := url.Parse(origin)
		if err != nil || u.Host == "" || u.User != nil || (u.Path != "" && u.Path != "/") || u.RawQuery != "" || u.Fragment != "" {
			return "", nil, fmt.Errorf("security.mfa.rp_origins: %q is not an origin like https://ops.example.com", origin)
		}
		host := strings.ToLower(u.Hostname())
		if u.Scheme != "https" && (u.Scheme != "http" || host != "localhost") {
			return "", nil, fmt.Errorf("security.mfa.rp_origins: %q must use https (http is only accepted for localhost)", origin)
		}
		if host != rpID && !strings.HasSuffix(host, "."+rpID) {
			return "", nil, fmt.Errorf("security.mfa.rp_origins: host of %q is neither %q nor a subdomain of it", origin, rpID)
		}
		origins[i] = u.Scheme + "://" + strings.ToLower(u.Host)
	}
	return rpID, origins, nil
}

// recoveryEncoding 恢复码的文本形态：不带填充的 Base32，展示时转小写并每 4 个字符加一道中划线。
var recoveryEncoding = base32.StdEncoding.WithPadding(base32.NoPadding)

// newRecoveryCodes 生成一组恢复码：返回展示用的原文与落库用的哈希（顺序一一对应）。
func newRecoveryCodes() (codes []string, hashes [][]byte, err error) {
	codes, hashes = make([]string, 0, mfaRecoveryCodes), make([][]byte, 0, mfaRecoveryCodes)
	buf := make([]byte, mfaRecoveryBytes)
	for range mfaRecoveryCodes {
		if _, err := rand.Read(buf); err != nil {
			return nil, nil, fmt.Errorf("generate recovery code: %w", err)
		}
		raw := strings.ToLower(recoveryEncoding.EncodeToString(buf))
		codes = append(codes, raw[0:4]+"-"+raw[4:8]+"-"+raw[8:12]+"-"+raw[12:16])
		hashes = append(hashes, hashRecoveryCode(raw))
	}
	return codes, hashes, nil
}

// normalizeRecoveryCode 把用户输入的恢复码归一成落库口径（去掉空白与中划线、转小写）；形态不对返回 ok=false。
func normalizeRecoveryCode(input string) (string, bool) {
	var b strings.Builder
	for _, r := range strings.ToLower(input) {
		switch {
		case r == '-' || r == ' ' || r == '\t':
		case (r >= 'a' && r <= 'z') || (r >= '2' && r <= '7'):
			b.WriteRune(r)
		default:
			return "", false
		}
	}
	if b.Len() != mfaRecoveryBytes*8/5 {
		return "", false
	}
	return b.String(), true
}

// hashRecoveryCode 归一后的恢复码的 SHA-256（库里只存它；恢复码本身有 80 位熵，不需要慢哈希）。
func hashRecoveryCode(normalized string) []byte {
	sum := sha256.Sum256([]byte("mfa-recovery:" + normalized))
	return sum[:]
}

// hashMfaToken 票据原文的 SHA-256（库里只存它）。
func hashMfaToken(token string) []byte {
	sum := sha256.Sum256([]byte("mfa-token:" + token))
	return sum[:]
}
