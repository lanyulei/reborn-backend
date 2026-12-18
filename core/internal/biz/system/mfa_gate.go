package biz

import (
	"context"
	"fmt"
)

// MfaUserSource 强制开启判定的账号属性源（用户仓储实现）：机器账号标记。
type MfaUserSource interface {
	// UserMachine 该账号是否机器账号；用户不存在返回 false（按「不是机器账号」处置）。
	UserMachine(ctx context.Context, userID string) (bool, error)
}

// MfaGate 登录二次验证在认证 / 授权链路上的两处判定：登录第一步通过后要不要进第二步（Begin），以及部署要求
// 开启而账号还没有开启时的拦截（Required，配置 security.mfa.require，缺省 off）。
//
// 强制开启的适用对象是「人」：机器账号（User.Machine，种子迁移写入）没有可失窃的第二因子，
// Required 与 state 对它一律不适用。
//
// 没有进程内状态：是否已开启每次现查库，开启 / 重置一提交，下一个请求（任何实例上）立即按新状态判定。
type MfaGate struct {
	settings   *MfaSettings
	factors    MfaFactorRepo
	challenges MfaChallengeRepo
	passkeys   PasskeyEngine
	authz      *AuthzUsecase
	users      MfaUserSource
}

// NewMfaGate new a MfaGate. users 为 nil（测试装配未提供）时按「没有机器账号」处理。
func NewMfaGate(settings *MfaSettings, factors MfaFactorRepo, challenges MfaChallengeRepo, passkeys PasskeyEngine, authz *AuthzUsecase, users MfaUserSource) *MfaGate {
	return &MfaGate{settings: settings, factors: factors, challenges: challenges, passkeys: passkeys, authz: authz, users: users}
}

// Enforced 部署是否要求（某些）账号开启二次验证。nil 接收者（测试装配未提供）按未要求。
func (g *MfaGate) Enforced() bool { return g != nil && g.settings.require != mfaRequireOff }

// Required 该账号此刻是否必须先开启二次验证（强制范围涵盖它，而它还没有开启）。未要求时恒为 false 且不读库。
// 机器账号不适用（没有第二因子可开）。error 只表示读库失败，调用方 fail closed（拒绝请求，而不是放行）。
func (g *MfaGate) Required(ctx context.Context, userID string) (bool, error) {
	if !g.Enforced() || userID == "" {
		return false, nil
	}
	machine, err := g.userMachine(ctx, userID)
	if err != nil {
		return false, fmt.Errorf("mfa gate: %w", err)
	}
	if machine {
		return false, nil
	}
	if g.settings.require == mfaRequireAdmin {
		isAdmin, err := g.authz.IsAdmin(ctx, userID)
		if err != nil {
			return false, fmt.Errorf("mfa gate: %w", err)
		}
		if !isAdmin {
			return false, nil
		}
	}
	enabled, err := g.factors.HasMfa(ctx, userID)
	if err != nil {
		return false, fmt.Errorf("mfa gate: %w", err)
	}
	return !enabled, nil
}

// userMachine 账号是否机器账号；装配未提供判定源时按「不是」处理（保守：宁可多要求开启，不少拦）。
func (g *MfaGate) userMachine(ctx context.Context, userID string) (bool, error) {
	if g.users == nil {
		return false, nil
	}
	return g.users.UserMachine(ctx, userID)
}

// state 认证链路回填提示位用：账号是否已开启、是否被要求开启而还没有开启。nil 接收者两项都是 false。
func (g *MfaGate) state(ctx context.Context, u *User) (enabled, enrollmentRequired bool, err error) {
	if g == nil {
		return false, false, nil
	}
	enabled, err = g.factors.HasMfa(ctx, u.ID)
	if err != nil {
		return false, false, fmt.Errorf("mfa state: %w", err)
	}
	return enabled, !enabled && !u.Machine && g.settings.appliesTo(u.IsAdmin), nil
}

// begin 登录第一步已通过（u 来自认证读路径，带口令哈希）：账号开启了二次验证时签发第二步的票据并返回
// *MfaRequired（调用方把它作为 error 返回，不签发令牌）；没有开启返回 nil。nil 接收者恒返回 nil。
//
// 票据记下这一刻的口令指纹：第二步时口令已被改过（管理员重置 / 本人在别处修改）票据即作废。
func (g *MfaGate) begin(ctx context.Context, u *User) (*MfaRequired, error) {
	if g == nil {
		return nil, nil
	}
	summary, err := g.factors.MfaSummary(ctx, u.ID)
	if err != nil {
		return nil, fmt.Errorf("mfa summary: %w", err)
	}
	if !summary.Enabled() {
		return nil, nil
	}
	token, err := randomToken()
	if err != nil {
		return nil, err
	}
	if err := g.challenges.SaveChallenge(ctx, &MfaChallenge{
		Hash: hashMfaToken(token), UserID: u.ID, Purpose: MfaPurposeLogin, PasswordStamp: PasswordStamp(u.Password),
	}, mfaLoginTTL); err != nil {
		return nil, fmt.Errorf("save mfa login challenge: %w", err)
	}
	return &MfaRequired{Token: token, Methods: g.methods(summary)}, nil
}

// methods 这个账号在第二步可以用的验证方式。通行密钥只有部署仍配置着 WebAuthn 站点时才列出。
func (g *MfaGate) methods(s *MfaSummary) []string {
	methods := make([]string, 0, 3)
	if s.TotpTime != nil {
		methods = append(methods, MfaMethodTotp)
	}
	if s.Passkeys > 0 && g.passkeys != nil && g.passkeys.Available() {
		methods = append(methods, MfaMethodPasskey)
	}
	if s.RecoveryLeft > 0 {
		methods = append(methods, MfaMethodRecovery)
	}
	return methods
}
