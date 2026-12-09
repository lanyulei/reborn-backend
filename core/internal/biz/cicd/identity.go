package biz

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	stderrors "errors"
	"fmt"
	"strings"
	"time"

	"github.com/lanyulei/reborn/backend/kit/idgen"
	"github.com/lanyulei/reborn/backend/kit/paging"
)

// ---------------------------------------------------------------------------
// 代码平台账号绑定：平台用户在各代码源的登录名（合并请求评论命令据此认人，见 mrcommand.go）。
//
// 两种绑定：
//   - 授权验证（代码源登记了 OAuth 应用时的唯一方式）：到代码平台登录授权，平台用授权码取到当前用户不可变的用户 ID
//     与登录名后写入（verified）。访问令牌只用这一次，不保存、不进日志；
//   - 手填登录名（代码源没有登记 OAuth 应用时）：只是声明，标为未验证。
//
// 归属规则：一个登录名在一个代码源只属于一个平台用户；手填不能抢占别人已有的绑定；已验证的归属人可以顶替别人
// 未验证的声明（记入 cicd_identity_log）；已验证的绑定只能被同一个代码平台用户 ID 的再次验证取代。管理员只能解除
// 绑定，不能代为绑定。
//
// 授权流程的防护：state 是 32 字节随机数，原文只经浏览器、库里只存 SHA-256，一次性、十分钟过期，绑定发起人与
// 代码源；回调由已登录的页面带着 state 与授权码调用，发起人与调用人不是同一个人就拒绝。回调地址是站点地址下
// 固定的路径（不接受调用方传入），授权端点由代码源的类型与实例地址推出。
// ---------------------------------------------------------------------------

// identityStateTTL 授权中间状态的有效期：覆盖「跳到代码平台、登录确认、跳回」的全过程。
const identityStateTTL = 10 * time.Minute

// MyIdentities 我在各代码源的账号映射：每个代码源一条（个人设置的绑定页据此列出可绑定的代码源）。有手动 / 授权绑定的
// 取它，否则取自动匹配出来的，都没有则登录名为空；停用的代码源只在已有映射时列出。只带代码源的 ID 与名称。
func (uc *StatsUsecase) MyIdentities(ctx context.Context, userID string) ([]*Identity, error) {
	items, err := uc.identities.ByUser(ctx, userID)
	if err != nil {
		return nil, err
	}
	sources, err := uc.integration.ListSCM(ctx, "")
	if err != nil {
		return nil, err
	}
	mine := map[string]*Identity{}
	for _, it := range items {
		if cur, ok := mine[it.SourceID]; !ok || (it.Manual && !cur.Manual) {
			mine[it.SourceID] = it
		}
	}
	// 站点地址没有配置时授权流程走不通：这时按未配置 OAuth 处理，不把用户引到一个必然失败的入口。
	canAuthorize := uc.integration.IdentityCallbackURL() != ""
	out := make([]*Identity, 0, len(sources))
	for _, src := range sources {
		it, ok := mine[src.ID]
		switch {
		case ok:
		case src.Enabled:
			it = &Identity{SourceID: src.ID, UserID: userID}
		default:
			continue
		}
		it.SourceName, it.OAuth = src.Name, src.OAuthEnabled() && canAuthorize
		out = append(out, it)
	}
	return out, nil
}

// BindIdentity 手填绑定 / 解除我在某代码源的账号（login 为空 = 解除）。手填只是声明，不向代码平台核实归属，所以：
// 代码源登记了 OAuth 应用时不接受手填（ErrIdentityVerifyRequired，须走授权验证）；不允许抢占别人已有的绑定
// （ErrIdentityTaken）；改绑时旧登录名随之解除。
func (uc *StatsUsecase) BindIdentity(ctx context.Context, userID, sourceID, login string) ([]*Identity, error) {
	if !idgen.IsUUID(sourceID) {
		return nil, detail(ErrSCMInvalid, "invalid scm source")
	}
	src, err := uc.integration.GetSCM(ctx, sourceID)
	if err != nil {
		return nil, err
	}
	login = strings.TrimSpace(login)
	if login == "" {
		if err := uc.identities.Delete(ctx, sourceID, userID); err != nil {
			return nil, err
		}
		return uc.MyIdentities(ctx, userID)
	}
	if src.OAuthEnabled() {
		return nil, ErrIdentityVerifyRequired
	}
	if !validLogin(login) {
		return nil, detail(ErrSCMInvalid, "invalid login")
	}
	if err := uc.identities.Bind(ctx, sourceID, login, userID); err != nil {
		return nil, err
	}
	return uc.MyIdentities(ctx, userID)
}

func validLogin(login string) bool {
	return login != "" && len(login) <= 255 && !strings.ContainsAny(login, " \t\r\n")
}

// StartIdentityBind 发起授权绑定：生成一次性 state 与 PKCE 校验串（校验串只存服务端），返回代码平台的授权地址。
func (uc *StatsUsecase) StartIdentityBind(ctx context.Context, userID, sourceID string) (string, error) {
	if !idgen.IsUUID(sourceID) {
		return "", detail(ErrSCMInvalid, "invalid scm source")
	}
	state, err := randomToken()
	if err != nil {
		return "", err
	}
	verifier, err := randomToken()
	if err != nil {
		return "", err
	}
	authURL, err := uc.integration.OAuthAuthorizeURL(ctx, sourceID, state, pkceChallenge(verifier))
	if err != nil {
		return "", err
	}
	if err := uc.identities.SaveState(ctx, &IdentityState{
		Hash: hashState(state), SourceID: sourceID, UserID: userID, CodeVerifier: verifier, ExpireTime: uc.clock().Add(identityStateTTL),
	}); err != nil {
		return "", err
	}
	return authURL, nil
}

// CompleteIdentityBind 授权回调：核销 state（必须是 userID 本人发起的）→ 用授权码向代码平台取当前用户 → 写入已验证的
// 绑定。没有完成一律 ErrIdentityAuthFailed（原因只进日志，日志里不落 state、授权码与代码平台的应答）。
func (uc *StatsUsecase) CompleteIdentityBind(ctx context.Context, userID, state, code string) ([]*Identity, error) {
	st, err := uc.identities.ConsumeState(ctx, hashState(state))
	if err != nil {
		if stderrors.Is(err, ErrIdentityStateNotFound) {
			return nil, ErrIdentityAuthFailed
		}
		return nil, err
	}
	if st.UserID != userID || !st.ExpireTime.After(uc.clock()) {
		uc.log.WarnContext(ctx, "cicd: identity bind state rejected", "source", st.SourceID, "user", userID, "started_by", st.UserID)
		return nil, ErrIdentityAuthFailed
	}
	account, err := uc.integration.OAuthAccount(ctx, st.SourceID, code, st.CodeVerifier)
	if err != nil {
		uc.log.WarnContext(ctx, "cicd: identity bind exchange failed", "source", st.SourceID, "user", userID, "error", err)
		return nil, ErrIdentityAuthFailed
	}
	if account == nil || account.ID == "" || len(account.ID) > 64 || !validLogin(account.Login) {
		uc.log.WarnContext(ctx, "cicd: identity bind got an unusable account", "source", st.SourceID, "user", userID)
		return nil, ErrIdentityAuthFailed
	}
	displaced, err := uc.identities.BindVerified(ctx, st.SourceID, *account, userID)
	if err != nil {
		return nil, err
	}
	if displaced != "" {
		uc.log.WarnContext(ctx, "cicd: verified identity took over an unverified binding",
			"source", st.SourceID, "login", account.Login, "user", userID, "displaced", displaced)
	}
	return uc.MyIdentities(ctx, userID)
}

// ListIdentities 绑定列表（管理端）：手动 / 授权绑定，带代码源名与用户显示名。
func (uc *StatsUsecase) ListIdentities(ctx context.Context, filter IdentityFilter, page, pageSize int64) ([]*Identity, int64, error) {
	filter.Login = strings.TrimSpace(filter.Login)
	if (filter.SourceID != "" && !idgen.IsUUID(filter.SourceID)) || (filter.UserID != "" && !idgen.IsUUID(filter.UserID)) {
		return nil, 0, detail(ErrSCMInvalid, "invalid filter")
	}
	page, pageSize = paging.Normalize(page, pageSize)
	items, total, err := uc.identities.List(ctx, filter, page, pageSize)
	if err != nil {
		return nil, 0, err
	}
	sources, err := uc.integration.ListSCM(ctx, "")
	if err != nil {
		return nil, 0, err
	}
	byID := make(map[string]*ScmSource, len(sources))
	for _, s := range sources {
		byID[s.ID] = s
	}
	users := make([]string, 0, len(items))
	for _, it := range items {
		users = append(users, it.UserID)
	}
	names, _ := uc.dir.UserNames(ctx, users)
	for _, it := range items {
		it.UserName = names[it.UserID]
		if src := byID[it.SourceID]; src != nil {
			it.SourceName, it.OAuth = src.Name, src.OAuthEnabled()
		}
	}
	return items, total, nil
}

// ReleaseIdentity 管理员解除一条绑定。只解除：被解除的人（或真正的归属人）之后自己重新绑定。
func (uc *StatsUsecase) ReleaseIdentity(ctx context.Context, actor, sourceID, login string) error {
	if !idgen.IsUUID(sourceID) || !validLogin(login) {
		return detail(ErrSCMInvalid, "invalid binding")
	}
	return uc.identities.Release(ctx, sourceID, login, actor)
}

// randomToken 32 字节随机数的 URL 安全编码（43 个字符；state 与 PKCE 校验串都用它）。
func randomToken() (string, error) {
	buf := make([]byte, 32)
	if _, err := rand.Read(buf); err != nil {
		return "", fmt.Errorf("generate random token: %w", err)
	}
	return base64.RawURLEncoding.EncodeToString(buf), nil
}

// hashState state 原文的 SHA-256（库里只存它）。
func hashState(state string) []byte {
	sum := sha256.Sum256([]byte(state))
	return sum[:]
}

// pkceChallenge PKCE 的 S256 挑战值。
func pkceChallenge(verifier string) string {
	sum := sha256.Sum256([]byte(verifier))
	return base64.RawURLEncoding.EncodeToString(sum[:])
}
