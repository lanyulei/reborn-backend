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

// mfaEnrollmentAllowed 被要求开启二次验证而还没有开启的账号仍可调用的已登录接口：看自己是谁（前端据
// mfa_enrollment_required 引导）、改自己的密码、登出，以及开启二次验证要用到的自助接口。免登录的接口没有主体，
// 本来就不经这道判定。
var mfaEnrollmentAllowed = map[string]struct{}{
	v1.OperationAuthServiceGetLoginProfile:           {},
	v1.OperationAuthServiceChangeMyPassword:          {},
	v1.OperationAuthServiceLogout:                    {},
	v1.OperationMfaServiceGetMyMfa:                   {},
	v1.OperationMfaServiceStartMfaVerification:       {},
	v1.OperationMfaServiceVerifyMyMfa:                {},
	v1.OperationMfaServiceStartTotpEnrollment:        {},
	v1.OperationMfaServiceConfirmTotpEnrollment:      {},
	v1.OperationMfaServiceRemoveTotp:                 {},
	v1.OperationMfaServiceStartPasskeyRegistration:   {},
	v1.OperationMfaServiceConfirmPasskeyRegistration: {},
	v1.OperationMfaServiceRemovePasskey:              {},
	v1.OperationMfaServiceRegenerateRecoveryCodes:    {},
	// 日志链路模块是否可用：前端启动时与登录态并行取它决定菜单显隐，只返回几个开关，不涉及业务数据
	// （与 passwordChangeAllowed 同口径）。
	telemetryv1.OperationTelemetrySettingServiceGetTelemetryStatus: {},
}

// mfaEnrollmentMiddleware 强制开启登录二次验证（挂 passwordChangeMiddleware 之后；security.mfa.require，缺省 off）。
// 开启后，强制范围内（admin = 超级管理员，all = 所有人）还没有开启二次验证的账号可以登录，但 mfaEnrollmentAllowed
// 之外的接口一律 403 MFA_ENROLLMENT_REQUIRED；判定每请求现查库，开启一提交下一个请求即放行，管理员重置之后下一个
// 请求即重新受限（多实例一致，无进程内状态）。判定失败（读库出错）fail closed：500，不放行。
//
// 未开启（或测试装配没给判定器）时原样返回下游 handler：不多一次判断、不读库，行为与没有这个中间件时完全一致。
// 原生路由（SSE / WebSocket 入口）同样经中间件链预检，一并受约束；委托令牌（AI 数据面以用户身份回环）也不例外。
func mfaEnrollmentMiddleware(gate *biz.MfaGate, logger *slog.Logger) middleware.Middleware {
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
				if _, allowed := mfaEnrollmentAllowed[tr.Operation()]; allowed {
					return handler(ctx, req)
				}
			}
			required, err := gate.Required(ctx, userID)
			if err != nil {
				logger.ErrorContext(ctx, "mfa enrollment gate failed", "error", err)
				return nil, v1.ErrorAuthUnspecified("authorization check failed")
			}
			if required {
				return nil, biz.ErrMfaEnrollmentRequired
			}
			return handler(ctx, req)
		}
	}
}
