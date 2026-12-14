package server

import (
	"context"

	v1 "github.com/lanyulei/reborn/backend/core/api/system/v1"
	biz "github.com/lanyulei/reborn/backend/core/internal/biz/system"
	"github.com/lanyulei/reborn/backend/core/internal/pkg/opcode"
	systemservice "github.com/lanyulei/reborn/backend/core/internal/service/system"
	"github.com/lanyulei/reborn/backend/kit/operator"

	jwtx "github.com/go-kratos/kratos/contrib/middleware/jwt/v3"
	"github.com/go-kratos/kratos/v3/errors"
	"github.com/go-kratos/kratos/v3/middleware"
	"github.com/go-kratos/kratos/v3/middleware/selector"
)

// 免鉴权（不要求 Authorization）的方法由 rpc 上的方法选项 `system.v1.anonymous` 声明，注册表在
// internal/pkg/opcode：登录 / 刷新、登录页静态资源、凭令牌自带凭据的开放接口与公开页，以及两个不是 proto rpc
// 的入口（容器平台 Web 终端 WebSocket、作业开放触发）。HTTP 生成代码在进入中间件链前 SetOperation(proto full
// method)，白名单按此匹配。
func authExempt(operation string) bool { return opcode.IsAnonymous(operation) }

// authMiddleware 组装鉴权中间件：白名单外的全部方法要求 Authorization: Bearer
// 访问令牌（JWT/HS256，校验集与签发侧完全一致）。
func authMiddleware(signer *biz.TokenSigner) middleware.Middleware {
	jwtMW := jwtx.Server(
		signer.KeyFunc(),
		jwtx.WithClaims(signer.ClaimsFactory()),
		jwtx.WithParserOptions(signer.ParserOptions()...),
	)
	return translateAuthError(selector.Server(jwtMW).
		Match(func(_ context.Context, operation string) bool {
			exempt := authExempt(operation)
			return !exempt
		}).
		Build())
}

// operatorMiddleware 把鉴权后的操作者注入中性上下文（kit/operator）：操作者 ID 供 data 层写配置表审计列
// （create_user/update_user/delete_user），登录名与来源 IP 供各模块写变更记录（kit/auditevent）。data 不触碰 JWT
// claims，身份提取仍只有 UserIDFromContext 一处实现。匿名接口无 claims → 只注入来源 IP。
func operatorMiddleware() middleware.Middleware {
	return func(handler middleware.Handler) middleware.Handler {
		return func(ctx context.Context, req any) (any, error) {
			actor := operator.Actor{IP: systemservice.ClientIP(ctx)}
			if id, err := systemservice.UserIDFromContext(ctx); err == nil {
				ctx = operator.WithID(ctx, id)
				actor.Name = systemservice.UsernameFromContext(ctx)
			}
			return handler(operator.WithActor(ctx, actor), req)
		}
	}
}

// translateAuthError 将 jwt 中间件的内部哨兵错误翻译为 proto ErrorReason，
// 保证对外 401 错误契约仍以 proto 枚举为单一事实来源：过期 → TOKEN_EXPIRED
// （客户端可凭刷新令牌静默换发）；其余令牌问题 → TOKEN_INVALID（强制重新登录）；
// 非认证错误原样透传。
// 判别必须用指针同一性而非 errors.Is：jwt 哨兵错误的 (code, reason) 全部相同
// （401, "UNAUTHORIZED"），kratos errors.Is 按 (code, reason) 判等，任何两个
// 哨兵之间都会判为相等、无法区分形态；中间件返回哨兵本身且到本层之间无包装。
func translateAuthError(mw middleware.Middleware) middleware.Middleware {
	return func(handler middleware.Handler) middleware.Handler {
		inner := mw(handler)
		return func(ctx context.Context, req any) (any, error) {
			resp, err := inner(ctx, req)
			if err == nil {
				return resp, nil
			}
			switch err {
			case jwtx.ErrTokenExpired:
				return nil, errors.Unauthorized(v1.ErrorReason_TOKEN_EXPIRED.String(), "token has expired")
			case jwtx.ErrMissingJwtToken,
				jwtx.ErrTokenInvalid,
				jwtx.ErrTokenParseFail,
				jwtx.ErrUnSupportSigningMethod,
				jwtx.ErrWrongContext,
				jwtx.ErrMissingKeyFunc:
				return nil, errors.Unauthorized(v1.ErrorReason_TOKEN_INVALID.String(), "token is invalid")
			}
			return resp, err
		}
	}
}
