package server

import (
	"context"
	"log/slog"

	v1 "github.com/lanyulei/reborn/backend/core/api/system/v1"
	telemetryv1 "github.com/lanyulei/reborn/backend/core/api/telemetry/v1"
	biz "github.com/lanyulei/reborn/backend/core/internal/biz/system"
	service "github.com/lanyulei/reborn/backend/core/internal/service/system"

	"github.com/go-kratos/kratos/v3/middleware"
	"github.com/go-kratos/kratos/v3/transport"
)

// passwordChangeAllowed 强制改密期间仍可调用的已登录接口：看自己是谁（前端据 password_change_required 引导）、
// 改自己的密码、登出。免登录的接口（登录、刷新令牌、登录页静态资源）没有主体，本来就不经这道判定。
var passwordChangeAllowed = map[string]struct{}{
	v1.OperationAuthServiceGetLoginProfile:  {},
	v1.OperationAuthServiceChangeMyPassword: {},
	v1.OperationAuthServiceLogout:           {},
	// 日志链路模块是否可用：前端启动时与登录态并行取它决定菜单显隐，只返回几个开关，不涉及业务数据。
	telemetryv1.OperationTelemetrySettingServiceGetTelemetryStatus: {},
}

// passwordChangeMiddleware 强制修改预置初始口令（挂 authzMiddleware 之后；security.force_password_change，缺省关闭）。
// 开启后，口令仍是迁移预置初始口令的账号可以登录，但 passwordChangeAllowed 之外的接口一律 403
// PASSWORD_CHANGE_REQUIRED；判定每请求现查库里的当前口令，改密提交后即不再受限（多实例一致，无进程内状态；改密前
// 签发的访问令牌随口令改变而失效，用新口令重新登录）。
// 判定失败（读库出错）fail closed：500，不放行。
//
// 未开启（或测试装配没给判定器）时原样返回下游 handler：不多一次判断、不读库，行为与没有这个中间件时完全一致。
// 原生路由（SSE / WebSocket 入口）同样经中间件链预检，一并受约束；委托令牌（AI 数据面以用户身份回环）也不例外。
func passwordChangeMiddleware(gate *biz.PasswordChangeGate, logger *slog.Logger) middleware.Middleware {
	return func(handler middleware.Handler) middleware.Handler {
		if !gate.Enforced() {
			return handler
		}
		return func(ctx context.Context, req any) (any, error) {
			userID, err := service.UserIDFromContext(ctx)
			if err != nil {
				// 匿名接口：没有主体，不适用。（需要登录的接口到不了这里——鉴权与授权中间件在前。）
				return handler(ctx, req)
			}
			if tr, ok := transport.FromServerContext(ctx); ok {
				if _, allowed := passwordChangeAllowed[tr.Operation()]; allowed {
					return handler(ctx, req)
				}
			}
			required, err := gate.Required(ctx, userID)
			if err != nil {
				logger.ErrorContext(ctx, "password change gate failed", "error", err)
				return nil, v1.ErrorAuthUnspecified("authorization check failed")
			}
			if required {
				return nil, biz.ErrPasswordChangeRequired
			}
			return handler(ctx, req)
		}
	}
}
