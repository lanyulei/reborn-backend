package biz

import (
	"context"
	stderrors "errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/lanyulei/reborn/backend/kit/idgen"
	"github.com/lanyulei/reborn/backend/kit/secretbox"

	"github.com/go-kratos/kratos/v3/errors"
)

// MfaStatus 本人的二次验证状态（账号设置页）。
type MfaStatus struct {
	Summary  *MfaSummary
	Passkeys []*Passkey
	// Required 部署是否要求本账号开启二次验证。
	Required bool
	// TotpAvailable 服务端是否可以绑定动态口令（配置了凭据加密主密钥）。
	TotpAvailable bool
	// PasskeyAvailable 服务端是否配置了 WebAuthn 站点。
	PasskeyAvailable bool
}

// Status 当前用户的二次验证状态。
func (uc *MfaUsecase) Status(ctx context.Context, userID string) (*MfaStatus, error) {
	u, err := uc.d.Users.GetUser(ctx, userID)
	if err != nil {
		return nil, err
	}
	summary, err := uc.d.Factors.MfaSummary(ctx, userID)
	if err != nil {
		return nil, fmt.Errorf("mfa summary: %w", err)
	}
	passkeys, err := uc.d.Factors.ListPasskeys(ctx, userID)
	if err != nil {
		return nil, fmt.Errorf("list passkeys: %w", err)
	}
	return &MfaStatus{
		Summary: summary, Passkeys: passkeys, Required: uc.d.Settings.appliesTo(u.IsAdmin),
		TotpAvailable: uc.d.Box.Enabled(), PasskeyAvailable: uc.d.Passkeys.Available(),
	}, nil
}

// EnabledUsers 这批用户里哪些已开启二次验证（用户列表 / 详情用）。
func (uc *MfaUsecase) EnabledUsers(ctx context.Context, userIDs []string) (map[string]bool, error) {
	if len(userIDs) == 0 {
		return map[string]bool{}, nil
	}
	return uc.d.Factors.MfaEnabledUsers(ctx, userIDs)
}

// authorize 管理操作的前置判定：账号还没有任何验证方式时放行（开启第一种不需要票据）；已经开启之后必须带着
// 本人未过期的管理票据，否则返回 ErrMfaVerificationRequired——拿到会话的人改不了已有的二次验证。
//
// ticketed 报告这次放行是不是凭票据。为 false 时「账号没有验证方式」只是此刻的快照：随后的写入必须把 ticketed
// 原样交给仓储，由仓储在临界区里复核（见 MfaFactorRepo.SavePendingTotp），否则两个并发请求可以绕过票据。
func (uc *MfaUsecase) authorize(ctx context.Context, userID, ticket string) (summary *MfaSummary, ticketed bool, err error) {
	summary, err = uc.d.Factors.MfaSummary(ctx, userID)
	if err != nil {
		return nil, false, fmt.Errorf("mfa summary: %w", err)
	}
	if !summary.Enabled() {
		return summary, false, nil
	}
	if ticket == "" {
		return nil, false, ErrMfaVerificationRequired
	}
	ch, err := uc.d.Challenges.GetChallenge(ctx, hashMfaToken(ticket), MfaPurposeTicket)
	if err != nil {
		if stderrors.Is(err, ErrMfaChallengeNotFound) {
			return nil, false, ErrMfaVerificationRequired
		}
		return nil, false, fmt.Errorf("get mfa ticket: %w", err)
	}
	if ch.UserID != userID {
		return nil, false, ErrMfaVerificationRequired
	}
	return summary, true, nil
}

// issue 签发一张票据并落库，返回原文。
func (uc *MfaUsecase) issue(ctx context.Context, userID string, purpose int16, session []byte, ttl time.Duration) (string, error) {
	token, err := randomToken()
	if err != nil {
		return "", err
	}
	if err := uc.d.Challenges.SaveChallenge(ctx, &MfaChallenge{
		Hash: hashMfaToken(token), UserID: userID, Purpose: purpose, Session: session,
	}, ttl); err != nil {
		return "", fmt.Errorf("save mfa challenge: %w", err)
	}
	return token, nil
}

// StartVerification 用通行密钥做管理前的验证：返回一次性 challenge 与断言选项（JSON）。
func (uc *MfaUsecase) StartVerification(ctx context.Context, userID string) (challenge string, options []byte, err error) {
	if !uc.d.Passkeys.Available() {
		return "", nil, ErrMfaUnavailable
	}
	u, err := uc.d.Users.GetUser(ctx, userID)
	if err != nil {
		return "", nil, err
	}
	options, session, err := uc.beginAssertion(ctx, u)
	if err != nil {
		return "", nil, err
	}
	challenge, err = uc.issue(ctx, userID, MfaPurposeVerify, session, mfaCeremonyTTL)
	if err != nil {
		return "", nil, err
	}
	return challenge, options, nil
}

// Verify 管理前的验证：用现有的一种验证方式（动态口令 / 恢复码，或 challenge + 通行密钥断言）换取管理票据。
// 失败计数与登录第二步共用（见 mfaLockout）；账号没有开启二次验证返回 ErrMfaStateInvalid（那时不需要票据）。
func (uc *MfaUsecase) Verify(ctx context.Context, userID, code, challenge, credential string) (ticket string, ttl time.Duration, err error) {
	u, err := uc.d.Users.GetUser(ctx, userID)
	if err != nil {
		return "", 0, err
	}
	summary, err := uc.d.Factors.MfaSummary(ctx, userID)
	if err != nil {
		return "", 0, fmt.Errorf("mfa summary: %w", err)
	}
	if !summary.Enabled() {
		return "", 0, ErrMfaStateInvalid
	}
	if blocked, _, err := uc.locked(ctx, userID); err != nil {
		return "", 0, err
	} else if blocked {
		uc.d.Logger.WarnContext(ctx, "mfa verification throttled after repeated failures", "user_id", userID)
		return "", 0, ErrLoginThrottled
	}
	var (
		session []byte
		hash    []byte
	)
	if credential != "" {
		hash = hashMfaToken(challenge)
		ch, err := uc.d.Challenges.ClaimChallenge(ctx, hash, MfaPurposeVerify, mfaMaxAttempts)
		if err != nil && !stderrors.Is(err, ErrMfaChallengeNotFound) {
			return "", 0, fmt.Errorf("claim mfa challenge: %w", err)
		}
		if err != nil || ch.UserID != userID {
			// 已登录的自助接口：不用 401 的 ErrMfaChallengeInvalid（客户端会当作令牌失效），重新发起验证即可。
			return "", 0, ErrMfaCodeInvalid
		}
		session = ch.Session
	}
	if _, err := uc.verifyFactor(ctx, passkeyUser(u), code, credential, session); err != nil {
		if errors.Is(err, ErrMfaCodeInvalid) {
			uc.failed(ctx, userID)
		}
		return "", 0, err
	}
	if hash != nil {
		if _, err := uc.d.Challenges.ConsumeChallenge(ctx, hash, MfaPurposeVerify); err != nil {
			if stderrors.Is(err, ErrMfaChallengeNotFound) {
				return "", 0, ErrMfaCodeInvalid
			}
			return "", 0, fmt.Errorf("consume mfa challenge: %w", err)
		}
	}
	uc.passed(ctx, userID)
	ticket, err = uc.issue(ctx, userID, MfaPurposeTicket, nil, mfaTicketTTL)
	if err != nil {
		return "", 0, err
	}
	return ticket, mfaTicketTTL, nil
}

// StartTotp 开始绑定动态口令：生成密钥（密文落库，待确认），返回 Base32 文本与 otpauth 地址。重复调用换一个新密钥；
// 已有生效的动态口令返回 ErrMfaStateInvalid；没有配置主密钥返回 ErrMfaUnavailable。
func (uc *MfaUsecase) StartTotp(ctx context.Context, userID, ticket string) (secret, uri string, err error) {
	if !uc.d.Box.Enabled() {
		return "", "", ErrMfaUnavailable
	}
	u, err := uc.d.Users.GetUser(ctx, userID)
	if err != nil {
		return "", "", err
	}
	_, ticketed, err := uc.authorize(ctx, userID, ticket)
	if err != nil {
		return "", "", err
	}
	secret, err = newTotpSecret()
	if err != nil {
		return "", "", err
	}
	sealed, err := uc.d.Box.Seal(secret)
	if err != nil {
		if stderrors.Is(err, secretbox.ErrUnavailable) {
			return "", "", ErrMfaUnavailable
		}
		return "", "", fmt.Errorf("seal totp secret: %w", err)
	}
	if err := uc.d.Factors.SavePendingTotp(ctx, userID, sealed, ticketed); err != nil {
		return "", "", err
	}
	return secret, totpURI(uc.d.Settings.Issuer(), u.Username, secret), nil
}

// ConfirmTotp 确认绑定动态口令：验证码对上待确认的密钥即生效。这是账号的第一种验证方式时返回新生成的恢复码
// （只这一次），否则返回 nil。没有待确认的绑定返回 ErrMfaStateInvalid；验证码不对返回 ErrMfaCodeInvalid（计失败）。
func (uc *MfaUsecase) ConfirmTotp(ctx context.Context, userID, code string) ([]string, error) {
	if blocked, _, err := uc.locked(ctx, userID); err != nil {
		return nil, err
	} else if blocked {
		return nil, ErrLoginThrottled
	}
	t, err := uc.d.Factors.GetTotp(ctx, userID)
	if err != nil {
		if stderrors.Is(err, ErrMfaTotpNotFound) {
			return nil, ErrMfaStateInvalid
		}
		return nil, fmt.Errorf("get totp: %w", err)
	}
	if t.ConfirmTime != nil {
		return nil, ErrMfaStateInvalid
	}
	secret, err := uc.openTotp(ctx, t)
	if err != nil {
		return nil, err
	}
	step, ok, err := matchTotp(secret, strings.TrimSpace(code), uc.now())
	if err != nil {
		return nil, fmt.Errorf("verify totp of user %s: %w", userID, err)
	}
	if !ok {
		uc.failed(ctx, userID)
		return nil, ErrMfaCodeInvalid
	}
	codes, hashes, err := newRecoveryCodes()
	if err != nil {
		return nil, err
	}
	issued, err := uc.d.Factors.ActivateTotp(ctx, userID, step, hashes)
	if err != nil {
		return nil, err
	}
	uc.d.Logger.InfoContext(ctx, "mfa totp enabled", "user_id", userID, "first_factor", issued)
	if !issued {
		return nil, nil
	}
	return codes, nil
}

// RemoveTotp 移除动态口令（须带管理票据；只有未确认的绑定、账号还没开启二次验证时不需要）。
func (uc *MfaUsecase) RemoveTotp(ctx context.Context, userID, ticket string) error {
	_, ticketed, err := uc.authorize(ctx, userID, ticket)
	if err != nil {
		return err
	}
	if err := uc.d.Factors.RemoveTotp(ctx, userID, ticketed); err != nil {
		if errors.Is(err, ErrMfaVerificationRequired) {
			return err
		}
		return fmt.Errorf("remove totp: %w", err)
	}
	uc.d.Logger.InfoContext(ctx, "mfa totp removed", "user_id", userID)
	return nil
}

// StartPasskey 开始登记通行密钥：返回一次性 challenge 与创建选项（JSON）。
func (uc *MfaUsecase) StartPasskey(ctx context.Context, userID, ticket string) (challenge string, options []byte, err error) {
	if !uc.d.Passkeys.Available() {
		return "", nil, ErrMfaUnavailable
	}
	u, err := uc.d.Users.GetUser(ctx, userID)
	if err != nil {
		return "", nil, err
	}
	_, ticketed, err := uc.authorize(ctx, userID, ticket)
	if err != nil {
		return "", nil, err
	}
	existing, err := uc.d.Factors.ListPasskeys(ctx, userID)
	if err != nil {
		return "", nil, fmt.Errorf("list passkeys: %w", err)
	}
	if len(existing) >= mfaMaxPasskeys {
		return "", nil, ErrMfaStateInvalid
	}
	options, session, err := uc.d.Passkeys.BeginRegistration(passkeyUser(u), existing)
	if err != nil {
		return "", nil, fmt.Errorf("begin passkey registration: %w", err)
	}
	challenge, err = randomToken()
	if err != nil {
		return "", nil, err
	}
	if err := uc.d.Challenges.SaveRegistration(ctx, &MfaChallenge{
		Hash: hashMfaToken(challenge), UserID: userID, Purpose: MfaPurposeRegister, Session: session,
	}, mfaCeremonyTTL, ticketed); err != nil {
		if errors.Is(err, ErrMfaVerificationRequired) {
			return "", nil, err
		}
		return "", nil, fmt.Errorf("save passkey registration: %w", err)
	}
	return challenge, options, nil
}

// ConfirmPasskey 完成登记通行密钥。challenge 一次性核销：无效 / 过期 / 不是本人的返回 ErrMfaStateInvalid；浏览器
// 返回的凭据校验不通过返回 ErrMfaCodeInvalid。这是账号的第一种验证方式时同时返回新生成的恢复码（只这一次）。
//
// 发起登记时的授权已经在 StartPasskey 核过：凭票据，或由仓储在临界区里确认当时账号没有验证方式（SaveRegistration）；
// 后一种情况下账号随后开启了别的验证方式的，challenge 会被「启用第一种验证方式」一并清掉（见
// MfaFactorRepo.ActivateTotp / AddPasskey）。两条合起来，没有票据的登记不可能落到一个已经开启二次验证的账号上。
func (uc *MfaUsecase) ConfirmPasskey(ctx context.Context, userID, challenge, credential, name string) (*Passkey, []string, error) {
	name = strings.TrimSpace(name)
	if name == "" || utf8.RuneCountInString(name) > mfaMaxNameLen {
		return nil, nil, ErrMfaStateInvalid
	}
	if !uc.d.Passkeys.Available() {
		return nil, nil, ErrMfaUnavailable
	}
	ch, err := uc.d.Challenges.ConsumeChallenge(ctx, hashMfaToken(challenge), MfaPurposeRegister)
	if err != nil && !stderrors.Is(err, ErrMfaChallengeNotFound) {
		return nil, nil, fmt.Errorf("consume mfa challenge: %w", err)
	}
	if err != nil || ch.UserID != userID {
		return nil, nil, ErrMfaStateInvalid
	}
	u, err := uc.d.Users.GetUser(ctx, userID)
	if err != nil {
		return nil, nil, err
	}
	existing, err := uc.d.Factors.ListPasskeys(ctx, userID)
	if err != nil {
		return nil, nil, fmt.Errorf("list passkeys: %w", err)
	}
	credentialID, data, err := uc.d.Passkeys.FinishRegistration(passkeyUser(u), existing, ch.Session, []byte(credential))
	if err != nil {
		uc.d.Logger.WarnContext(ctx, "passkey registration rejected", "error", err, "user_id", userID)
		return nil, nil, ErrMfaCodeInvalid
	}
	id, err := idgen.NewID()
	if err != nil {
		return nil, nil, err
	}
	codes, hashes, err := newRecoveryCodes()
	if err != nil {
		return nil, nil, err
	}
	p := &Passkey{ID: id, UserID: userID, Name: name, CredentialID: credentialID, Data: data, CreateTime: uc.now().UTC()}
	issued, err := uc.d.Factors.AddPasskey(ctx, p, mfaMaxPasskeys, hashes)
	if err != nil {
		return nil, nil, err
	}
	uc.d.Logger.InfoContext(ctx, "mfa passkey registered", "user_id", userID, "passkey_id", id, "first_factor", issued)
	if !issued {
		return p, nil, nil
	}
	return p, codes, nil
}

// RemovePasskey 移除一个通行密钥（须带管理票据）；不存在同样成功。
func (uc *MfaUsecase) RemovePasskey(ctx context.Context, userID, id, ticket string) error {
	_, ticketed, err := uc.authorize(ctx, userID, ticket)
	if err != nil {
		return err
	}
	if err := uc.d.Factors.RemovePasskey(ctx, userID, id, ticketed); err != nil {
		if errors.Is(err, ErrMfaVerificationRequired) {
			return err
		}
		return fmt.Errorf("remove passkey: %w", err)
	}
	uc.d.Logger.InfoContext(ctx, "mfa passkey removed", "user_id", userID, "passkey_id", id)
	return nil
}

// RegenerateRecoveryCodes 重新生成恢复码（须带管理票据）：旧的全部作废。账号没有开启二次验证返回 ErrMfaStateInvalid。
func (uc *MfaUsecase) RegenerateRecoveryCodes(ctx context.Context, userID, ticket string) ([]string, error) {
	summary, _, err := uc.authorize(ctx, userID, ticket)
	if err != nil {
		return nil, err
	}
	// 没开启时 authorize 不要票据，但这里随即按同一份快照拒绝；开启之后必然核过票据。
	if !summary.Enabled() {
		return nil, ErrMfaStateInvalid
	}
	codes, hashes, err := newRecoveryCodes()
	if err != nil {
		return nil, err
	}
	if err := uc.d.Factors.ReplaceRecoveryCodes(ctx, userID, hashes); err != nil {
		return nil, err
	}
	uc.d.Logger.InfoContext(ctx, "mfa recovery codes regenerated", "user_id", userID)
	return codes, nil
}

// Reset 管理员重置用户的二次验证：清除全部验证方式、恢复码与票据，清零失败锁定，并吊销其全部刷新令牌（验证方式
// 可能已经失陷：在线会话不该留着；访问令牌至多再活一个 access_ttl）。用户不存在返回 ErrUserNotFound。
// 谁能重置谁由 service 层判定（与重置密码同口径）。
func (uc *MfaUsecase) Reset(ctx context.Context, userID string) error {
	if _, err := uc.d.Users.GetUser(ctx, userID); err != nil {
		return err
	}
	if err := uc.d.Factors.ResetMfa(ctx, userID); err != nil {
		return fmt.Errorf("reset mfa: %w", err)
	}
	if err := uc.d.Sessions.DeleteByUser(ctx, userID); err != nil {
		return fmt.Errorf("revoke refresh tokens: %w", err)
	}
	uc.passed(ctx, userID)
	uc.d.Logger.InfoContext(ctx, "mfa reset by administrator", "user_id", userID)
	return nil
}
