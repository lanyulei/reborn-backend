package aiplane

import (
	v1 "github.com/lanyulei/reborn/backend/core/api/assistant/v1"
	"github.com/lanyulei/reborn/backend/kit/aicontract"

	"github.com/go-kratos/kratos/v3/errors"
)

// 哨兵错误。
var (
	// ErrPlaneUnavailable 数据面未部署（ai.addr 为空）或不可达：503，前端据此提示「服务未部署」。
	ErrPlaneUnavailable = errors.ServiceUnavailable(v1.ErrorReason_AI_PLANE_UNAVAILABLE.String(), "AI service is not deployed or unreachable")
	// ErrIdentity 内部接口的身份头不是数据面（Service 不是 ai）。
	ErrIdentity = errors.Unauthorized(aicontract.ReasonIdentity, "internal identity is not the AI data plane")
	// ErrInvalidArgument 内部接口请求不合法。
	ErrInvalidArgument = errors.BadRequest(aicontract.ReasonInvalidArgument, "invalid request")
)

// PlaneUnavailable 带说明的 503。
func PlaneUnavailable(message string) error {
	return errors.ServiceUnavailable(v1.ErrorReason_AI_PLANE_UNAVAILABLE.String(), message)
}

// PlaneError 把数据面返回的错误体还原为同 code、同 reason 的业务错误（reason 是数据面原样透传的 core 错误码；
// code 不在 4xx / 5xx 内按 502 处理）。
func PlaneError(code int, reason, message string, metadata map[string]string) error {
	if reason == "" || code < 400 || code > 599 {
		return errors.New(502, aicontract.ReasonUpstream, message)
	}
	return errors.New(code, reason, message).WithMetadata(metadata)
}
