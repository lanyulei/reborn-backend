package service

import (
	"context"
	"errors"
	"net"
	"strings"
	"unicode/utf8"

	"github.com/lanyulei/reborn/backend/kit/throttle"

	"google.golang.org/genproto/googleapis/api/httpbody"

	v1 "github.com/lanyulei/reborn/backend/core/api/system/v1"
	biz "github.com/lanyulei/reborn/backend/core/internal/biz/system"
	"github.com/lanyulei/reborn/backend/core/internal/pkg/clientip"

	jwtx "github.com/go-kratos/kratos/contrib/middleware/jwt/v3"
	"github.com/go-kratos/kratos/v3/transport"
	khttp "github.com/go-kratos/kratos/v3/transport/http"
)

// AuthService 实现 api/system/v1 生成的 AuthServiceServer。
type AuthService struct {
	uc     *biz.AuthUsecase
	authz  *biz.AuthzUsecase
	avatar *biz.AvatarUsecase
	users  *biz.UserUsecase
	// refreshLimit 刷新令牌接口按来源 IP 的失败窗口：一分钟内无效 / 过期令牌达到上限即拒绝该来源（令牌熵够大，
	// 这里只挡探测与重放脚本；不限请求数）。登录有自己的失败锁定与并发闸（biz 层）。
	refreshLimit *throttle.Window
}

// NewAuthService new an AuthService.
func NewAuthService(uc *biz.AuthUsecase, authz *biz.AuthzUsecase, avatar *biz.AvatarUsecase, users *biz.UserUsecase) *AuthService {
	return &AuthService{uc: uc, authz: authz, avatar: avatar, users: users, refreshLimit: throttle.NewWindow(throttle.WindowOptions{MaxFailures: refreshMaxFailuresPerMinute})}
}

// refreshMaxFailuresPerMinute 一个来源一分钟内允许的刷新失败次数。
const refreshMaxFailuresPerMinute = 20

// Login implements proto AuthService/Login：委托认证用例校验凭据并签发双令牌。
// 客户端 IP/User-Agent 在本层从传输上下文提取（biz 层不触 transport），
// 供登录审计日志落库。
func (s *AuthService) Login(ctx context.Context, req *v1.LoginRequest) (*v1.LoginResponse, error) {
	user, pair, err := s.uc.Login(ctx, req.GetUsername(), req.GetPassword(), clientIP(ctx), userAgent(ctx))
	if err != nil {
		if pending, ok := biz.AsMfaRequired(err); ok {
			// 第一步已通过、账号开启了二次验证：没有令牌，只把第二步用的票据交给浏览器。
			return &v1.LoginResponse{MfaRequired: true, MfaToken: pending.Token, MfaMethods: pending.Methods}, nil
		}
		return nil, err
	}
	return &v1.LoginResponse{
		AccessToken:  pair.AccessToken,
		ExpiresIn:    pair.ExpiresIn,
		RefreshToken: pair.RefreshToken,
		User:         toProtoUser(user),
		// 仅提示前端引导改密（口令仍是预置初始口令）；登录本身照常成功。
		PasswordChangeRequired: user.PasswordChangeRequired,
		MfaEnrollmentRequired:  user.MfaEnrollmentRequired,
	}, nil
}

// RefreshToken implements proto AuthService/RefreshToken：旧刷新令牌原子轮换。
func (s *AuthService) RefreshToken(ctx context.Context, req *v1.RefreshTokenRequest) (*v1.RefreshTokenResponse, error) {
	pair, err := s.refresh(clientIP(ctx), func() (*biz.TokenPair, error) { return s.uc.Refresh(ctx, req.GetRefreshToken()) })
	if err != nil {
		return nil, err
	}
	return &v1.RefreshTokenResponse{
		AccessToken:  pair.AccessToken,
		ExpiresIn:    pair.ExpiresIn,
		RefreshToken: pair.RefreshToken,
	}, nil
}

// refresh 刷新令牌的入口限量：先过来源窗口，再把「令牌无效 / 过期」记为该来源的一次失败。
func (s *AuthService) refresh(ip string, call func() (*biz.TokenPair, error)) (*biz.TokenPair, error) {
	if !s.refreshLimit.Allow(ip) {
		return nil, biz.ErrLoginThrottled
	}
	pair, err := call()
	if err != nil && (errors.Is(err, biz.ErrTokenInvalid) || errors.Is(err, biz.ErrTokenExpired)) {
		s.refreshLimit.Fail(ip)
	}
	return pair, err
}

// Logout implements proto AuthService/Logout：用户身份取自鉴权中间件注入的 claims。
func (s *AuthService) Logout(ctx context.Context, _ *v1.LogoutRequest) (*v1.LogoutResponse, error) {
	userID, err := UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	if err := s.uc.Logout(ctx, userID); err != nil {
		return nil, err
	}
	return &v1.LogoutResponse{}, nil
}

// GetLoginProfile implements proto AuthService/GetLoginProfile：用户身份取自鉴权中间件注入的 claims。
func (s *AuthService) GetLoginProfile(ctx context.Context, _ *v1.GetLoginProfileRequest) (*v1.GetLoginProfileResponse, error) {
	userID, err := UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	user, roles, err := s.uc.Profile(ctx, userID)
	if err != nil {
		return nil, err
	}
	// 有效授权并集与 authz 中间件同口径，供前端菜单/路由可见性（/me 为
	// 免授权自助接口，普通用户无其它途径获知自身权限）。
	permissions, err := s.authz.EffectiveOperations(ctx, userID)
	if err != nil {
		return nil, err
	}
	menus, elements, err := s.authz.EffectiveGrants(ctx, userID)
	if err != nil {
		return nil, err
	}
	unrestricted, bizScope, err := s.authz.BizScope(ctx, userID)
	if err != nil {
		return nil, err
	}
	resp := &v1.GetLoginProfileResponse{
		User:            toProtoUser(user),
		Roles:           make([]*v1.Role, 0, len(roles)),
		Permissions:     permissions,
		Menus:           menus,
		Elements:        elements,
		BizScope:        bizScope,
		BizUnrestricted: unrestricted,
		// 与登录应答同口径：刷新页面后前端仍能据此提示改密。
		PasswordChangeRequired: user.PasswordChangeRequired,
		MfaEnabled:             user.MfaEnabled,
		MfaEnrollmentRequired:  user.MfaEnrollmentRequired,
	}
	for _, r := range roles {
		resp.Roles = append(resp.Roles, toProtoRole(r))
	}
	return resp, nil
}

// UserIDFromContext 从鉴权中间件注入的 JWT claims 提取用户 ID；
// claims 缺失或类型不符按无效令牌拒绝。鉴权身份一律以 Subject（用户 ID）为准。
// 除本包外亦供 server 层授权中间件复用（单一实现，勿另写副本）。
func UserIDFromContext(ctx context.Context) (string, error) {
	claims, ok := jwtx.FromContext(ctx)
	if !ok {
		return "", biz.ErrTokenInvalid
	}
	ac, ok := claims.(*biz.AccessClaims)
	if !ok || ac.Subject == "" {
		return "", biz.ErrTokenInvalid
	}
	return ac.Subject, nil
}

// UsernameFromContext 当前请求的登录名（claims 里的展示字段；没有 claims 返回空）。
func UsernameFromContext(ctx context.Context) string {
	if claims, ok := jwtx.FromContext(ctx); ok {
		if ac, ok := claims.(*biz.AccessClaims); ok {
			return ac.Username
		}
	}
	return ""
}

// PasswordStampFromContext 当前请求访问令牌里的口令指纹（没有 claims 或令牌不带这一项返回空）。
func PasswordStampFromContext(ctx context.Context) string {
	if claims, ok := jwtx.FromContext(ctx); ok {
		if ac, ok := claims.(*biz.AccessClaims); ok {
			return ac.PasswordStamp
		}
	}
	return ""
}

// DelegationFromContext 当前请求是否以委托令牌（AI 数据面回环）发起，以及所属会话 ID。
func DelegationFromContext(ctx context.Context) (conversationID string, delegated bool) {
	if claims, ok := jwtx.FromContext(ctx); ok {
		if ac, ok := claims.(*biz.AccessClaims); ok && ac.Delegated() {
			return ac.ConversationID, true
		}
	}
	return "", false
}

// ClientIP 导出 clientIP 供其它域的匿名接口按来源限速（判定口径见 clientIP）。
func ClientIP(ctx context.Context) string { return clientIP(ctx) }

// maxUserAgentBytes 是落库 User-Agent 的截断上限（varchar(255)，实际均为 ASCII）。
const maxUserAgentBytes = 255

// clientIP 当前请求的客户端 IP（登录审计与登录失败限速的来源键）：传输层的过滤器已按可信代理清单
// （配置 server.trusted_proxies，判定口径见 clientip 包）判定过一次并放进 ctx，这里直接读。没经过过滤器的 ctx
// （非 HTTP 传输、单元测试）退回未配置可信代理时的口径；取不到返回空串（DO 约定：空串 = 未取到，落库为 NULL）。
// 取值都经解析并规范化：任意串直达 ip varchar(45) 会让尽力而为的登录审计行静默丢失。
func clientIP(ctx context.Context) string {
	if ip, ok := clientip.FromContext(ctx); ok {
		return ip
	}
	r, ok := khttp.RequestFromServerContext(ctx)
	if !ok || r == nil {
		return ""
	}
	return clientip.Legacy(r.RemoteAddr, r.Header.Values("X-Forwarded-For"))
}

// resolveClientIP 未配置可信代理时的判定（remoteAddr 为 host:port 或裸 host）。
func resolveClientIP(remoteAddr string, forwardedFor []string) string {
	return clientip.Legacy(remoteAddr, forwardedFor)
}

// parseIP 解析并规范化 IP 字面量（去空白；兼容 "[v6]" 方括号形态）；非法
// 返回空串。
func parseIP(s string) string {
	s = strings.TrimSpace(s)
	s = strings.TrimSuffix(strings.TrimPrefix(s, "["), "]")
	ip := net.ParseIP(s)
	if ip == nil {
		return ""
	}
	return ip.String()
}

// userAgent 从传输上下文提取客户端 User-Agent（经 transport 层统一 Header
// 接口），剔除非法 UTF-8 字节后超长截断至落库上限；取不到返回空串。
func userAgent(ctx context.Context) string {
	tr, ok := transport.FromServerContext(ctx)
	if !ok || tr == nil {
		return ""
	}
	// PostgreSQL 的 varchar 拒绝非法 UTF-8（22021）：不剔除的话审计行写入失败被吞掉，登录审计可被规避。
	return truncate(strings.ToValidUTF8(tr.RequestHeader().Get("User-Agent"), ""))
}

// truncate 按 UTF-8 边界截断字符串至 maxUserAgentBytes 字节。
func truncate(s string) string {
	if len(s) <= maxUserAgentBytes {
		return s
	}
	s = s[:maxUserAgentBytes]
	// 末字节非 rune 首字节说明切在多字节序列中间，回退至完整 rune 边界。
	for len(s) > 0 && !utf8.RuneStart(s[len(s)-1]) {
		s = s[:len(s)-1]
	}
	return s
}

// ChangeMyPassword implements proto AuthService/ChangeMyPassword：当前登录用户凭现密码修改密码；
// 身份取自 claims，请求体里没有用户标识，改不了别人的。
func (s *AuthService) ChangeMyPassword(ctx context.Context, req *v1.ChangeMyPasswordRequest) (*v1.ChangeMyPasswordResponse, error) {
	userID, err := UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	if err := s.users.ChangeMyPassword(ctx, userID, req.GetOldPassword(), req.GetNewPassword()); err != nil {
		return nil, err
	}
	return &v1.ChangeMyPasswordResponse{}, nil
}

// UploadMyAvatar implements proto AuthService/UploadMyAvatar：当前登录用户自助上传头像。
func (s *AuthService) UploadMyAvatar(ctx context.Context, req *v1.UploadMyAvatarRequest) (*v1.UploadMyAvatarResponse, error) {
	userID, err := UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	url, err := s.avatar.Upload(ctx, userID, req.GetData())
	if err != nil {
		return nil, err
	}
	return &v1.UploadMyAvatarResponse{Url: url}, nil
}

// GetUserAvatar implements proto AuthService/GetUserAvatar：以 HttpBody 返回头像
// （<img> 直载，匿名可读）。nosniff + CSP sandbox 与 logo 同口径防御。
func (s *AuthService) GetUserAvatar(ctx context.Context, req *v1.GetUserAvatarRequest) (*httpbody.HttpBody, error) {
	version := ""
	if r, ok := khttp.RequestFromServerContext(ctx); ok {
		version = r.URL.Query().Get("v")
	}
	data, mime, err := s.avatar.Get(ctx, req.GetId(), version)
	if err != nil {
		if errors.Is(err, biz.ErrAvatarNotFound) {
			return nil, v1.ErrorAvatarNotFound("用户未设置头像")
		}
		return nil, err
	}
	if tr, ok := transport.FromServerContext(ctx); ok {
		tr.ReplyHeader().Set("X-Content-Type-Options", "nosniff")
		tr.ReplyHeader().Set("Content-Security-Policy", "sandbox")
		// 只有内容确实是地址里那个版本时才让浏览器长期缓存：对不上（旧地址、没带版本）就每次回源，
		// 否则一张旧图会在新地址下被缓存一年。
		cache := "no-cache"
		if version != "" && biz.LogoVersion(data) == version {
			cache = "public, max-age=31536000, immutable"
		}
		tr.ReplyHeader().Set("Cache-Control", cache)
	}
	return &httpbody.HttpBody{ContentType: mime, Data: data}, nil
}
