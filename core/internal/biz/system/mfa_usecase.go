package biz

import (
	"context"
	stderrors "errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/lanyulei/reborn/backend/kit/deps"
	"github.com/lanyulei/reborn/backend/kit/secretbox"

	"github.com/go-kratos/kratos/v3/errors"
)

// MfaDeps MfaUsecase 的依赖（wire.Struct 装配）。全部必填：Box 没有配置主密钥时动态口令不可用（其余照常），
// Passkeys 没有配置站点时通行密钥不可用。
type MfaDeps struct {
	Settings   *MfaSettings
	Factors    MfaFactorRepo
	Challenges MfaChallengeRepo
	Passkeys   PasskeyEngine
	Box        *secretbox.Box
	// Throttle 失败计数的共享存储（与登录失败计数同一张表，键前缀不同）。
	Throttle LoginThrottleStore
	Auth     *AuthUsecase
	Users    UserReader
	Sessions RefreshTokenWriter
	Logger   *slog.Logger
}

// MfaUsecase 登录二次验证用例：登录第二步、本人的验证方式管理、管理员重置。
// 令牌签发与登录审计复用 AuthUsecase（同一套口径）。
type MfaUsecase struct {
	d   *MfaDeps
	now func() time.Time
}

// NewMfaUsecase new a MfaUsecase.
func NewMfaUsecase(d *MfaDeps) (*MfaUsecase, error) {
	if err := deps.Require("mfa usecase", map[string]any{
		"Settings": d.Settings, "Factors": d.Factors, "Challenges": d.Challenges, "Passkeys": d.Passkeys, "Box": d.Box,
		"Throttle": d.Throttle, "Auth": d.Auth, "Users": d.Users, "Sessions": d.Sessions, "Logger": d.Logger,
	}); err != nil {
		return nil, err
	}
	return &MfaUsecase{d: d, now: time.Now}, nil
}

// locked 该用户的二次验证是否处于失败锁定期；record 报告这次被拒要不要落审计（每轮锁定一次）。
// 读不到计数时 fail closed：返回 error，而不是当作没有锁定。
func (uc *MfaUsecase) locked(ctx context.Context, userID string) (blocked, record bool, err error) {
	blocked, record, err = uc.d.Throttle.Locked(ctx, []string{mfaThrottleKey(userID)})
	if err != nil {
		return false, false, fmt.Errorf("check mfa throttle: %w", err)
	}
	return blocked, record, nil
}

// failed 记一次验证失败。请求被放弃也要记下来（否则掐断连接就能绕过计数）；记不下来只告警——这次尝试已经被拒绝，
// 且登录票据自身的试错上限仍然生效。
func (uc *MfaUsecase) failed(ctx context.Context, userID string) {
	sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), loginThrottleWriteTimeout)
	defer cancel()
	if err := uc.d.Throttle.Fail(sctx, []string{mfaThrottleKey(userID)}, []int{mfaMaxFailures}, mfaFailureWindow, mfaLockout); err != nil {
		uc.d.Logger.WarnContext(ctx, "record mfa failure failed", "error", err, "user_id", userID)
	}
}

// passed 验证通过后清零失败计数。清不掉只是计数等窗口自然过期。
func (uc *MfaUsecase) passed(ctx context.Context, userID string) {
	sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), loginThrottleWriteTimeout)
	defer cancel()
	if err := uc.d.Throttle.Clear(sctx, mfaThrottleKey(userID)); err != nil {
		uc.d.Logger.WarnContext(ctx, "clear mfa throttle failed", "error", err, "user_id", userID)
	}
}

// openTotp 解密动态口令密钥；主密钥没有配置（或解不开）按这种验证方式不可用处理。
func (uc *MfaUsecase) openTotp(ctx context.Context, t *MfaTotp) (string, error) {
	secret, err := uc.d.Box.Open(t.Secret)
	if err != nil {
		if !stderrors.Is(err, secretbox.ErrUnavailable) {
			uc.d.Logger.ErrorContext(ctx, "open totp secret failed", "error", err, "user_id", t.UserID)
		}
		return "", ErrMfaUnavailable
	}
	return secret, nil
}

// verifyFactor 校验一种验证方式：credential 非空走通行密钥断言（session 是发起断言时存下的仪式状态），否则 code
// 是 6 位动态口令或一个恢复码。不通过返回 ErrMfaCodeInvalid（不区分原因）；通过时 recoveryLeft 是用掉恢复码之后
// 剩余的个数，其它方式为 -1。动态口令的时间步、恢复码、签名计数都在这里消耗 / 写回（各自一条原子语句）。
func (uc *MfaUsecase) verifyFactor(ctx context.Context, user PasskeyUser, code, credential string, session []byte) (recoveryLeft int, err error) {
	if credential != "" {
		return -1, uc.verifyPasskey(ctx, user, credential, session)
	}
	code = strings.TrimSpace(code)
	if isTotpCode(code) {
		return -1, uc.verifyTotp(ctx, user.ID, code)
	}
	normalized, ok := normalizeRecoveryCode(code)
	if !ok {
		return -1, ErrMfaCodeInvalid
	}
	used, left, err := uc.d.Factors.UseRecoveryCode(ctx, user.ID, hashRecoveryCode(normalized))
	if err != nil {
		return -1, fmt.Errorf("use recovery code: %w", err)
	}
	if !used {
		return -1, ErrMfaCodeInvalid
	}
	uc.d.Logger.InfoContext(ctx, "mfa recovery code used", "user_id", user.ID, "left", left)
	return left, nil
}

// verifyTotp 校验动态口令：对上某个时间步，且这个时间步比上次用过的大（同一验证码不能用两次）。
func (uc *MfaUsecase) verifyTotp(ctx context.Context, userID, code string) error {
	t, err := uc.d.Factors.GetTotp(ctx, userID)
	if err != nil {
		if stderrors.Is(err, ErrMfaTotpNotFound) {
			return ErrMfaCodeInvalid
		}
		return fmt.Errorf("get totp: %w", err)
	}
	if t.ConfirmTime == nil {
		return ErrMfaCodeInvalid
	}
	secret, err := uc.openTotp(ctx, t)
	if err != nil {
		return err
	}
	step, ok, err := matchTotp(secret, code, uc.now())
	if err != nil {
		return fmt.Errorf("verify totp of user %s: %w", userID, err)
	}
	if !ok {
		return ErrMfaCodeInvalid
	}
	fresh, err := uc.d.Factors.UseTotpStep(ctx, userID, step)
	if err != nil {
		return fmt.Errorf("use totp step: %w", err)
	}
	if !fresh {
		return ErrMfaCodeInvalid
	}
	return nil
}

// verifyPasskey 校验通行密钥断言，并把前进后的签名计数写回（写不回去按失败处理：计数是克隆检测的依据）。
func (uc *MfaUsecase) verifyPasskey(ctx context.Context, user PasskeyUser, credential string, session []byte) error {
	if !uc.d.Passkeys.Available() {
		return ErrMfaUnavailable
	}
	if len(session) == 0 {
		return ErrMfaCodeInvalid
	}
	passkeys, err := uc.d.Factors.ListPasskeys(ctx, user.ID)
	if err != nil {
		return fmt.Errorf("list passkeys: %w", err)
	}
	if len(passkeys) == 0 {
		return ErrMfaCodeInvalid
	}
	id, data, err := uc.d.Passkeys.FinishAssertion(user, passkeys, session, []byte(credential))
	if err != nil {
		uc.d.Logger.WarnContext(ctx, "passkey assertion rejected", "error", err, "user_id", user.ID)
		return ErrMfaCodeInvalid
	}
	if err := uc.d.Factors.TouchPasskey(ctx, id, data); err != nil {
		return fmt.Errorf("touch passkey: %w", err)
	}
	return nil
}

// passkeyUser 通行密钥仪式里的用户。
func passkeyUser(u *User) PasskeyUser {
	return PasskeyUser{ID: u.ID, Name: u.Username, DisplayName: orDefault(strings.TrimSpace(u.Nickname), u.Username)}
}

// loginSubject 登录票据对应的账号（带口令哈希，供签发令牌）。账号已删除、登录名已换人、或第一步之后口令被改过，
// 票据作废（ErrMfaChallengeInvalid）；账号非可用状态返回 ErrAccountDisabled。
func (uc *MfaUsecase) loginSubject(ctx context.Context, ch *MfaChallenge) (*User, error) {
	u, err := uc.d.Users.GetUser(ctx, ch.UserID)
	if err != nil {
		if errors.Is(err, ErrUserNotFound) {
			return nil, ErrMfaChallengeInvalid
		}
		return nil, fmt.Errorf("get user: %w", err)
	}
	// 口令哈希只在按用户名的认证读路径上带出；用户名在删除后可被新账号复用，两次读之间换了人就不签发。
	cred, err := uc.d.Users.GetUserByUsername(ctx, u.Username)
	if err != nil {
		if errors.Is(err, ErrUserNotFound) {
			return nil, ErrMfaChallengeInvalid
		}
		return nil, fmt.Errorf("get user by username: %w", err)
	}
	if cred.ID != u.ID || PasswordStamp(cred.Password) != ch.PasswordStamp {
		return nil, ErrMfaChallengeInvalid
	}
	if cred.Status != StatusEnabled {
		return nil, ErrAccountDisabled
	}
	return cred, nil
}

// dropChallenge 作废一张票据（尽力而为：删不掉它也会自己过期）。
func (uc *MfaUsecase) dropChallenge(ctx context.Context, hash []byte, purpose int16) {
	if _, err := uc.d.Challenges.ConsumeChallenge(ctx, hash, purpose); err != nil && !stderrors.Is(err, ErrMfaChallengeNotFound) {
		uc.d.Logger.WarnContext(ctx, "drop mfa challenge failed", "error", err)
	}
}

// StartLoginPasskey 登录第二步用通行密钥：凭票据取断言选项（JSON）。重复调用会换一个新的挑战值。
// 票据无效返回 ErrMfaChallengeInvalid；部署没有配置 WebAuthn 或账号没有通行密钥返回 ErrMfaUnavailable。
func (uc *MfaUsecase) StartLoginPasskey(ctx context.Context, token string) ([]byte, error) {
	hash := hashMfaToken(token)
	ch, err := uc.d.Challenges.GetChallenge(ctx, hash, MfaPurposeLogin)
	if err != nil {
		if stderrors.Is(err, ErrMfaChallengeNotFound) {
			return nil, ErrMfaChallengeInvalid
		}
		return nil, fmt.Errorf("get mfa challenge: %w", err)
	}
	if !uc.d.Passkeys.Available() {
		return nil, ErrMfaUnavailable
	}
	u, err := uc.d.Users.GetUser(ctx, ch.UserID)
	if err != nil {
		if errors.Is(err, ErrUserNotFound) {
			return nil, ErrMfaChallengeInvalid
		}
		return nil, fmt.Errorf("get user: %w", err)
	}
	options, session, err := uc.beginAssertion(ctx, u)
	if err != nil {
		return nil, err
	}
	if err := uc.d.Challenges.SetChallengeSession(ctx, hash, MfaPurposeLogin, session); err != nil {
		if stderrors.Is(err, ErrMfaChallengeNotFound) {
			return nil, ErrMfaChallengeInvalid
		}
		return nil, fmt.Errorf("save passkey session: %w", err)
	}
	return options, nil
}

// beginAssertion 为用户的全部通行密钥生成断言选项；一个都没有返回 ErrMfaUnavailable。
func (uc *MfaUsecase) beginAssertion(ctx context.Context, u *User) (options, session []byte, err error) {
	passkeys, err := uc.d.Factors.ListPasskeys(ctx, u.ID)
	if err != nil {
		return nil, nil, fmt.Errorf("list passkeys: %w", err)
	}
	if len(passkeys) == 0 {
		return nil, nil, ErrMfaUnavailable
	}
	options, session, err = uc.d.Passkeys.BeginAssertion(passkeyUser(u), passkeys)
	if err != nil {
		return nil, nil, fmt.Errorf("begin passkey assertion: %w", err)
	}
	return options, session, nil
}

// CompleteLogin 登录第二步：凭票据与一种验证方式换取双令牌。recoveryLeft 是用恢复码登录后剩余的恢复码数，
// 其它方式为 -1。
//
// 每次调用先给票据记一次尝试（到上限票据作废），再校验：并发的多次猜测合计也不超过上限。验证不通过记一次该用户的
// 失败（达到阈值锁定，见 mfaLockout）并落一条 LoginResultMfaFailed 的登录日志；锁定期内直接返回 ErrLoginThrottled。
// 通过后票据原子核销（同一张票据换不出两组令牌），令牌落库时再按当前口令哈希复核一次（与口令登录同口径）。
func (uc *MfaUsecase) CompleteLogin(ctx context.Context, token, code, credential, ip, userAgent string) (*User, *TokenPair, int, error) {
	hash := hashMfaToken(token)
	ch, err := uc.d.Challenges.ClaimChallenge(ctx, hash, MfaPurposeLogin, mfaMaxAttempts)
	if err != nil {
		if stderrors.Is(err, ErrMfaChallengeNotFound) {
			return nil, nil, 0, ErrMfaChallengeInvalid
		}
		return nil, nil, 0, fmt.Errorf("claim mfa challenge: %w", err)
	}
	auth := uc.d.Auth
	cred, err := uc.loginSubject(ctx, ch)
	if err != nil {
		if errors.Is(err, ErrMfaChallengeInvalid) || errors.Is(err, ErrAccountDisabled) {
			uc.dropChallenge(ctx, hash, MfaPurposeLogin)
		}
		if errors.Is(err, ErrAccountDisabled) {
			auth.recordLogin(ctx, &LoginLog{UserID: ch.UserID, Result: LoginResultAccountDisabled, IP: ip, UserAgent: userAgent})
		}
		return nil, nil, 0, err
	}
	blocked, record, err := uc.locked(ctx, cred.ID)
	if err != nil {
		return nil, nil, 0, err
	}
	if blocked {
		uc.d.Logger.WarnContext(ctx, "mfa throttled after repeated failures", "user_id", cred.ID, "ip", ip)
		if record {
			auth.recordLogin(ctx, &LoginLog{UserID: cred.ID, Username: cred.Username, Result: LoginResultThrottled, IP: ip, UserAgent: userAgent})
		}
		return nil, nil, 0, ErrLoginThrottled
	}
	left, err := uc.verifyFactor(ctx, passkeyUser(cred), code, credential, ch.Session)
	if err != nil {
		if errors.Is(err, ErrMfaCodeInvalid) {
			uc.failed(ctx, cred.ID)
			auth.recordLogin(ctx, &LoginLog{UserID: cred.ID, Username: cred.Username, Result: LoginResultMfaFailed, IP: ip, UserAgent: userAgent})
		}
		return nil, nil, 0, err
	}
	if _, err := uc.d.Challenges.ConsumeChallenge(ctx, hash, MfaPurposeLogin); err != nil {
		if stderrors.Is(err, ErrMfaChallengeNotFound) {
			// 同一张票据的另一个并发请求先完成了登录（或票据刚好过期）。
			return nil, nil, 0, ErrMfaChallengeInvalid
		}
		return nil, nil, 0, fmt.Errorf("consume mfa challenge: %w", err)
	}
	uc.passed(ctx, cred.ID)
	pair, err := auth.issueTokens(ctx, cred, uc.now())
	if err != nil {
		auth.recordLogin(ctx, &LoginLog{UserID: cred.ID, Username: cred.Username, Result: LoginResultTokenIssueFailed, IP: ip, UserAgent: userAgent})
		if errors.Is(err, ErrInvalidCredentials) {
			// 签发的瞬间口令被改写或账号被停用：票据已核销，须从第一步重新登录。
			return nil, nil, 0, ErrMfaChallengeInvalid
		}
		return nil, nil, 0, err
	}
	auth.recordLogin(ctx, &LoginLog{UserID: cred.ID, Username: cred.Username, Result: LoginResultSuccess, IP: ip, UserAgent: userAgent})
	cred.PasswordChangeRequired = isPresetPassword(cred.Password)
	cred.MfaEnabled = true
	cred.Password = ""
	return cred, pair, left, nil
}
