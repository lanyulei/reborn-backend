package biz

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/lanyulei/reborn/backend/kit/idgen"

	v1 "github.com/lanyulei/reborn/backend/core/api/system/v1"

	"github.com/go-kratos/kratos/v3/errors"
)

// dummyPasswordSeed 是防枚举时序对齐用的占位明文：仅用于构造一个与真实用户
// 哈希同参数的 Argon2id PHC 串，使「用户不存在」路径与真实校验路径等代价。
//
// 时序校准种子，泄漏无安全影响（哈希结果同样不构成凭据）。
//
//nolint:gosec // G101 误报：不是任何环境的凭据或密钥，仅是喂给 Argon2id 的
const dummyPasswordSeed = "timing-align-dummy-seed#2026"

// PresetAdminPasswordHash 是迁移 core/migrations/0001_system_init.up.sql 为内置超级管理员（admin）预置的
// 初始口令的 Argon2id PHC 串，与迁移里的字面量逐字节一致（改迁移里的预置口令时必须同步改这里）。
//
// 用途只有一个：判断「这个账号的口令是否还是人人可从仓库里查到的预置初始口令」——库内 password 列与本常量
// 逐字节相等即为真。预置行的哈希是固定串（盐固定）；经应用改过密码后盐随机重取，哈希必然不同，哪怕新口令
// 与初始口令相同（那种情况判不出来，可接受：提示而非强制）。
//
//nolint:gosec // G101：这是公开迁移里已有的口令哈希，不是新引入的凭据；只用于相等比较，不参与任何校验放行。
const PresetAdminPasswordHash = "$argon2id$v=19$m=65536,t=3,p=4$iHvYng7lmFB3Nqp8RCmLbA$T2E3QDXxXpbGjszgeqQ1VQnuSt9hM6OjrurLxssf4NU"

// isPresetPassword 报告库内口令哈希是否仍是迁移预置的初始口令。
func isPresetPassword(hash string) bool { return hash == PresetAdminPasswordHash }

// 认证域哨兵错误：跨层业务错误统一携带 Kratos code/reason，
// reason 与 api/system/v1 的 ErrorReason 枚举对齐（单一事实来源）。
var (
	// ErrInvalidCredentials 用户名或密码错误；不区分用户不存在与密码错误（防枚举）。
	ErrInvalidCredentials = errors.Unauthorized(v1.ErrorReason_INVALID_CREDENTIALS.String(), "invalid username or password")
	// ErrAccountDisabled 账号非可用状态（停用/暂停/离职）；仅在凭据或令牌校验通过后返回。
	ErrAccountDisabled = errors.Forbidden(v1.ErrorReason_ACCOUNT_DISABLED.String(), "account is not enabled")
	// ErrTokenInvalid 令牌缺失、无效或已被吊销。
	ErrTokenInvalid = errors.Unauthorized(v1.ErrorReason_TOKEN_INVALID.String(), "token is invalid")
	// ErrTokenExpired 令牌已过期；客户端可凭有效刷新令牌静默换发。
	ErrTokenExpired = errors.Unauthorized(v1.ErrorReason_TOKEN_EXPIRED.String(), "token has expired")
)

// refreshReuseGrace 是墓碑令牌的并发宽限期：旧令牌被轮换后这段时间内再次
// 出示，视为同一客户端的并发刷新（多标签页/重试竞态），仅拒绝不吊销；超出
// 则视为被盗令牌重放，整族吊销。
const refreshReuseGrace = 10 * time.Second

// RefreshToken 是刷新令牌领域模型（DO）；TokenHash 为原文的 SHA-256 hex，
// 原文仅在签发响应中出现一次，任何路径不得持久化原文。
// FamilyID 标识同一次登录派生的令牌族（登录签发时等于自身 ID，轮换继承）；
// RotatedAt 非空表示该令牌已被轮换，仅作为墓碑留存用于重放检测。
type RefreshToken struct {
	ID         string
	UserID     string
	FamilyID   string
	TokenHash  string
	ExpireTime time.Time
	CreateTime time.Time
	RotatedAt  *time.Time
	// IssuedForHash 登录签发时核验用的口令哈希（仅登录签发设置）：非空时仓储只在用户仍启用、
	// 未删除且口令未被改写时插入令牌行，落不下时返回 ErrTokenInvalid。
	IssuedForHash string
}

// RefreshTokenReader 是刷新令牌只读仓储接口，由 data 层实现（依赖倒置）。
type RefreshTokenReader interface {
	// FindByHash 按哈希查询令牌（含已轮换的墓碑，RotatedAt 非空）；不存在返回 ErrTokenInvalid。
	FindByHash(ctx context.Context, tokenHash string) (*RefreshToken, error)
}

// RefreshTokenWriter 是刷新令牌写仓储接口，由 data 层实现（依赖倒置）。
// 轮换把旧行置为墓碑（保留至原过期时间，用于重放检测）；登出/删号/整族吊销
// 物理删除。未被轮换的行存在即代表凭证有效，非业务实体不做软删。
type RefreshTokenWriter interface {
	// Save 插入新令牌，并同事务惰性清理该用户已过期的历史行（含过期墓碑）。
	Save(ctx context.Context, token *RefreshToken) error
	// Rotate 原子轮换：把旧哈希行置为墓碑（RotatedAt = next.CreateTime；不存在或
	// 已被轮换返回 ErrTokenInvalid）并插入新行，同事务惰性清理该用户已过期行。
	Rotate(ctx context.Context, oldHash string, next *RefreshToken) error
	// DeleteByUser 删除该用户全部刷新令牌含墓碑（登出/账号不可用）；幂等，删除 0 行不是错误。
	DeleteByUser(ctx context.Context, userID string) error
	// DeleteByFamily 删除整族刷新令牌含墓碑（重放检测吊销）；幂等。
	DeleteByFamily(ctx context.Context, familyID string) error
}

// TokenPair 是一次签发产出的双令牌：AccessToken 置于 Authorization: Bearer
// 使用；RefreshToken 原文仅本次返回，客户端须妥善保存。
type TokenPair struct {
	AccessToken  string
	ExpiresIn    int64
	RefreshToken string
}

// AuthUsecase 是认证用例：登录校验、双令牌签发/轮换/吊销与当前登录者查询。
type AuthUsecase struct {
	userReader     UserReader
	roles          UserRoleRepo
	refreshReader  RefreshTokenReader
	refreshWriter  RefreshTokenWriter
	hasher         *PasswordHasher
	signer         *TokenSigner
	loginLogWriter LoginLogWriter
	log            *slog.Logger
	dummyHash      string // 防枚举时序对齐用的占位 PHC 串，构造时一次性生成
	limiter        *loginLimiter
	mfa            *MfaGate
}

// AuthDeps 登录认证用例的依赖。
type AuthDeps struct {
	UserReader     UserReader
	Roles          UserRoleRepo
	RefreshReader  RefreshTokenReader
	RefreshWriter  RefreshTokenWriter
	Hasher         *PasswordHasher
	Signer         *TokenSigner
	LoginLogWriter LoginLogWriter
	// LoginThrottle 登录失败计数的共享存储；nil = 只用进程内计数（单元测试）。
	LoginThrottle LoginThrottleStore
	// Mfa 登录二次验证的判定；nil = 没有二次验证（单元测试）：第一步通过即签发令牌。
	Mfa    *MfaGate
	Logger *slog.Logger
}

// NewAuthUsecase new an AuthUsecase. 构造时预生成占位哈希（一次 Argon2id 开销），
// 避免「用户不存在」路径与真实校验路径的时序差异泄漏账号存在性。
func NewAuthUsecase(d AuthDeps) (*AuthUsecase, error) {
	dummyHash, err := d.Hasher.Hash(dummyPasswordSeed)
	if err != nil {
		return nil, fmt.Errorf("build dummy password hash: %w", err)
	}
	return &AuthUsecase{
		userReader:     d.UserReader,
		roles:          d.Roles,
		refreshReader:  d.RefreshReader,
		refreshWriter:  d.RefreshWriter,
		hasher:         d.Hasher,
		signer:         d.Signer,
		loginLogWriter: d.LoginLogWriter,
		log:            d.Logger,
		dummyHash:      dummyHash,
		limiter:        newLoginLimiter().shared(d.LoginThrottle, d.Logger),
		mfa:            d.Mfa,
	}, nil
}

// Login 校验用户名密码并签发双令牌，返回登录用户（不含密码）与令牌对。
// 密码接受 b64$ 编码值或明文（解码后断言 8-64 位）。错误口径：用户不存在与
// 密码错误统一 ErrInvalidCredentials（用户不存在时仍执行一次等代价的 Argon2id
// 校验对齐时序）；凭据正确但账号非可用状态返回 ErrAccountDisabled。
// 出参任何路径不落密码与令牌。
// 账号开启了二次验证时不签发令牌：返回的 error 是 *MfaRequired（AsMfaRequired 取出，带第二步用的票据），登录日志
// 留到第二步完成时再落（见 MfaUsecase.CompleteLogin）。部署要求开启二次验证而账号还没有开启时照常签发，并回填
// User.MfaEnrollmentRequired（拦截在授权链路上，见 MfaGate.Required）。
// 口令仍是迁移预置的初始口令时回填 User.PasswordChangeRequired（仅提示前端引导改密，不影响登录成败）。
// ip/userAgent 由 service 层从传输上下文提取后传入（本层不触 transport）。
// 登录审计：成功与各认证失败路径均落登录日志（细分结果仅存审计表，对外口径
// 不变防枚举）；密码格式拒绝与用户查询的基础设施错误不记录（无凭据尝试语义
// /认证结果未知）。审计写入尽力而为，失败仅告警不阻塞登录。
// 防爆破：用户名/来源 IP 的凭据失败累计到阈值后短时锁定（见 loginLimiter），
// 锁定期内在密码校验前直接返回 ErrLoginThrottled；每轮锁定只落一条「登录被锁定」的审计
// （LoginResultThrottled，见 loginLimiter.blockedOnce），其余被拒的尝试不落，防刷表。对外响应不变。
func (uc *AuthUsecase) Login(ctx context.Context, username, password, ip, userAgent string) (*User, *TokenPair, error) {
	password, err := decodePassword(password)
	if err != nil {
		return nil, nil, err
	}
	if blocked, record := uc.limiter.check(ctx, username, ip); blocked {
		uc.log.WarnContext(ctx, "login throttled after repeated failures", "username", username, "ip", ip)
		if record {
			uc.recordLogin(ctx, &LoginLog{Username: username, Result: LoginResultThrottled, IP: ip, UserAgent: userAgent})
		}
		return nil, nil, ErrLoginThrottled
	}
	// 同一来源同时在校验口令的登录数有上限（见 loginLimiter.enter）：超出的先等，等的也满了才拒绝。
	leave, err := uc.limiter.enter(ctx, ip)
	if err != nil {
		if errors.Is(err, ErrLoginThrottled) {
			uc.log.WarnContext(ctx, "login throttled: too many concurrent attempts from one source", "username", username, "ip", ip)
		}
		return nil, nil, err
	}
	defer leave()
	u, err := uc.userReader.GetUserByUsername(ctx, username)
	if err != nil {
		if !errors.Is(err, ErrUserNotFound) {
			return nil, nil, fmt.Errorf("get user by username: %w", err)
		}
		if _, err := uc.hasher.VerifyContext(ctx, password, uc.dummyHash); err != nil {
			return nil, nil, err // 请求已被放弃：没有做校验，不计失败
		}
		uc.limiter.failed(ctx, username, ip)
		uc.recordLogin(ctx, &LoginLog{Username: username, Result: LoginResultUserNotFound, IP: ip, UserAgent: userAgent})
		return nil, nil, ErrInvalidCredentials
	}
	matched, err := uc.hasher.VerifyContext(ctx, password, u.Password)
	if err != nil {
		return nil, nil, err // 请求已被放弃：没有做校验，不计失败
	}
	if !matched {
		uc.limiter.failed(ctx, username, ip)
		uc.recordLogin(ctx, &LoginLog{UserID: u.ID, Username: username, Result: LoginResultWrongPassword, IP: ip, UserAgent: userAgent})
		return nil, nil, ErrInvalidCredentials
	}
	uc.limiter.passed(ctx, username, ip)
	if u.Status != StatusEnabled {
		uc.recordLogin(ctx, &LoginLog{UserID: u.ID, Username: username, Result: LoginResultAccountDisabled, IP: ip, UserAgent: userAgent})
		return nil, nil, ErrAccountDisabled
	}
	if pending, err := uc.mfa.begin(ctx, u); err != nil {
		return nil, nil, err
	} else if pending != nil {
		return nil, nil, pending
	}
	pair, err := uc.issueTokens(ctx, u, time.Now())
	if err != nil {
		uc.recordLogin(ctx, &LoginLog{UserID: u.ID, Username: username, Result: LoginResultTokenIssueFailed, IP: ip, UserAgent: userAgent})
		return nil, nil, err
	}
	uc.recordLogin(ctx, &LoginLog{UserID: u.ID, Username: username, Result: LoginResultSuccess, IP: ip, UserAgent: userAgent})
	u.PasswordChangeRequired = isPresetPassword(u.Password)
	// 走到这里的账号没有开启二次验证（开启了的已在上面转入第二步）：只看强制范围是否涵盖它（机器账号不适用）。
	u.MfaEnrollmentRequired = uc.mfa.Enforced() && !u.Machine && uc.mfa.settings.appliesTo(u.IsAdmin)
	u.Password = ""
	return u, pair, nil
}

// recordLogin 落一条登录审计日志：生成 ID 与时间后写库，写失败仅告警不阻塞
// 登录（审计尽力而为，不构成登录前置条件）。同步写、请求 ctx 内完成；客户端
// 提前断开导致写失败同样走告警降级。
func (uc *AuthUsecase) recordLogin(ctx context.Context, entry *LoginLog) {
	id, err := idgen.NewID()
	if err != nil {
		uc.log.WarnContext(ctx, "generate login log id failed", "error", err, "username", entry.Username)
		return
	}
	entry.ID = id
	entry.CreateTime = time.Now().UTC()
	if err := uc.loginLogWriter.Create(ctx, entry); err != nil {
		uc.log.WarnContext(ctx, "record login log failed",
			"error", err, "username", entry.Username, "result", entry.Result)
	}
}

// Refresh 用刷新令牌原文换发新双令牌；旧令牌原子轮换即刻失效（留墓碑）。
// 未知/已轮换/已登出的令牌返回 ErrTokenInvalid；其中已轮换的墓碑若在
// refreshReuseGrace 之外被出示，判定为被盗令牌重放并吊销整族（后继令牌
// 一并失效，合法用户需重新登录）。已过期返回 ErrTokenExpired
// （过期行不即时删除，由该用户下次签发时惰性清理）；账号已删除或不可用时
// 吊销其全部令牌后分别返回 ErrTokenInvalid / ErrAccountDisabled。
func (uc *AuthUsecase) Refresh(ctx context.Context, raw string) (*TokenPair, error) {
	old, err := uc.refreshReader.FindByHash(ctx, hashRefreshToken(raw))
	if err != nil {
		if errors.Is(err, ErrTokenInvalid) {
			return nil, ErrTokenInvalid
		}
		return nil, fmt.Errorf("find refresh token: %w", err)
	}
	if old.RotatedAt != nil {
		// 墓碑：宽限期内是同一客户端的并发刷新（合法方已持有后继令牌），
		// 仅拒绝；宽限期外是重放——无法分辨出示者与后继令牌持有者谁是
		// 攻击者，整族吊销。
		if time.Since(*old.RotatedAt) <= refreshReuseGrace {
			return nil, ErrTokenInvalid
		}
		uc.log.WarnContext(ctx, "refresh token reuse detected, revoking token family",
			"user_id", old.UserID, "family_id", old.FamilyID)
		if derr := uc.refreshWriter.DeleteByFamily(ctx, old.FamilyID); derr != nil {
			return nil, fmt.Errorf("revoke refresh token family: %w", derr)
		}
		return nil, ErrTokenInvalid
	}
	if old.ExpireTime.Before(time.Now()) {
		return nil, ErrTokenExpired
	}
	u, err := uc.userReader.GetUser(ctx, old.UserID)
	if err != nil {
		if !errors.Is(err, ErrUserNotFound) {
			return nil, fmt.Errorf("get user: %w", err)
		}
		if derr := uc.refreshWriter.DeleteByUser(ctx, old.UserID); derr != nil {
			return nil, fmt.Errorf("revoke refresh tokens of deleted user: %w", derr)
		}
		return nil, ErrTokenInvalid
	}
	if u.Status != StatusEnabled {
		if derr := uc.refreshWriter.DeleteByUser(ctx, u.ID); derr != nil {
			return nil, fmt.Errorf("revoke refresh tokens of disabled user: %w", derr)
		}
		return nil, ErrAccountDisabled
	}

	// 先签发（无状态、失败无害）后轮换：轮换成功前旧令牌始终有效，失败可重试；
	// 并发轮换的败者由 Rotate 返回 ErrTokenInvalid（仅败者本次请求失败）。
	now := time.Now()
	access, expiresIn, err := uc.signer.SignUserAccess(u.ID, u.Username, u.PasswordStamp, now)
	if err != nil {
		return nil, err
	}
	nextRaw, err := uc.signer.NewRefreshToken()
	if err != nil {
		return nil, err
	}
	nextID, err := idgen.NewID()
	if err != nil {
		return nil, err
	}
	next := &RefreshToken{
		ID:         nextID,
		UserID:     u.ID,
		FamilyID:   old.FamilyID,
		TokenHash:  hashRefreshToken(nextRaw),
		ExpireTime: now.Add(uc.signer.RefreshTTL()),
		CreateTime: now,
	}
	if err := uc.refreshWriter.Rotate(ctx, old.TokenHash, next); err != nil {
		if errors.Is(err, ErrTokenInvalid) {
			// FindByHash 刚命中、Rotate 却找不到旧行 = 同一刷新令牌被并发
			// 使用。常见成因是同一客户端的并发刷新（多标签页/重试）：败者
			// 仅本次失败，不吊销该用户其它令牌——否则会连带删掉胜者刚换发
			// 的新令牌。旧令牌已成墓碑，宽限期后的重放会触发整族吊销。
			uc.log.WarnContext(ctx, "concurrent refresh token rotation lost", "user_id", old.UserID)
			return nil, ErrTokenInvalid
		}
		return nil, fmt.Errorf("rotate refresh token: %w", err)
	}
	return &TokenPair{AccessToken: access, ExpiresIn: expiresIn, RefreshToken: nextRaw}, nil
}

// Logout 吊销当前用户全部刷新令牌。access token 无状态不做吊销，其剩余有效期
// （典型 ≤15m）为登出后的固有残留窗口，由短 access_ttl 缓解。（口令重置 / 修改不在此列：
// 访问令牌绑定口令指纹，改写后立即失效，见 AuthzUsecase.PasswordChanged。）
func (uc *AuthUsecase) Logout(ctx context.Context, userID string) error {
	if err := uc.refreshWriter.DeleteByUser(ctx, userID); err != nil {
		return fmt.Errorf("revoke refresh tokens: %w", err)
	}
	return nil
}

// Profile 查询当前登录用户信息及绑定角色；用户不存在返回 ErrUserNotFound。
// 有效授权并集由 AuthzUsecase（接口操作）与 PermissionUsecase（菜单/元素
// 直接授权）口径提供，认证域不再自行计算。
// 口令仍是迁移预置的初始口令时回填 User.PasswordChangeRequired（与 Login 同口径）；同时回填二次验证的两个提示位。
func (uc *AuthUsecase) Profile(ctx context.Context, userID string) (*User, []*Role, error) {
	u, err := uc.userReader.GetUser(ctx, userID)
	if err != nil {
		return nil, nil, err
	}
	u.PasswordChangeRequired = uc.presetPassword(ctx, u)
	// 提示位：读不到时按「否」并记日志（真正的拦截在授权链路上，见 MfaGate.Required），不拖垮本接口。
	if enabled, required, merr := uc.mfa.state(ctx, u); merr != nil {
		uc.log.WarnContext(ctx, "read mfa state failed", "error", merr, "user_id", u.ID)
	} else {
		u.MfaEnabled, u.MfaEnrollmentRequired = enabled, required
	}
	roles, err := uc.roles.ListUserRoles(ctx, userID)
	if err != nil {
		return nil, nil, fmt.Errorf("list user roles: %w", err)
	}
	return u, roles, nil
}

// presetPassword 报告用户当前口令是否仍是迁移预置的初始口令。口令哈希只在按用户名的认证读路径上带出
// （见 UserReader.GetUserByUsername），这里只做相等比较、不外传。纯提示：查询失败或账号刚被删除时按「否」
// 处理并记日志，不让一个提示位拖垮「当前登录者」接口。
func (uc *AuthUsecase) presetPassword(ctx context.Context, u *User) bool {
	cred, err := uc.userReader.GetUserByUsername(ctx, u.Username)
	if err != nil {
		if !errors.Is(err, ErrUserNotFound) {
			uc.log.WarnContext(ctx, "check preset password failed", "error", err, "user_id", u.ID)
		}
		return false
	}
	// 用户名在删除后可被新账号复用：两次读之间换了人就不下结论。
	return cred.ID == u.ID && isPresetPassword(cred.Password)
}

// issueTokens 签发 access + refresh 双令牌并落库刷新令牌哈希。
func (uc *AuthUsecase) issueTokens(ctx context.Context, u *User, now time.Time) (*TokenPair, error) {
	// u 来自按用户名的认证读路径（带口令哈希）：访问令牌绑定这一刻的口令指纹。
	access, expiresIn, err := uc.signer.SignUserAccess(u.ID, u.Username, PasswordStamp(u.Password), now)
	if err != nil {
		return nil, err
	}
	raw, err := uc.signer.NewRefreshToken()
	if err != nil {
		return nil, err
	}
	id, err := idgen.NewID()
	if err != nil {
		return nil, err
	}
	// 落令牌时复核口令与账号状态：登录的「校验口令」与「落刷新令牌」之间（Argon2id 约百毫秒），
	// 管理员可能已重置口令（先改哈希、再吊销全部会话）——无条件插入的新会话会落在吊销之后而存活。
	rt := &RefreshToken{
		ID:         id,
		UserID:     u.ID,
		FamilyID:   id,
		TokenHash:  hashRefreshToken(raw),
		ExpireTime: now.Add(uc.signer.RefreshTTL()),
		CreateTime: now,
		// Rotate（刷新）路径复用本函数的调用方只有 Login；刷新时口令已另行校验，不设置此项。
		IssuedForHash: u.Password,
	}
	if err := uc.refreshWriter.Save(ctx, rt); err != nil {
		if errors.Is(err, ErrTokenInvalid) {
			// 口令已被改写或账号已不可用：按凭据失败处理（客户端提示重新登录）。
			return nil, ErrInvalidCredentials
		}
		return nil, fmt.Errorf("save refresh token: %w", err)
	}
	return &TokenPair{AccessToken: access, ExpiresIn: expiresIn, RefreshToken: raw}, nil
}
