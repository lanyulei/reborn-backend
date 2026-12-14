package biz

import (
	"fmt"

	v1 "github.com/lanyulei/reborn/backend/core/api/telemetry/v1"

	"github.com/go-kratos/kratos/v3/errors"
)

// 哨兵错误：reason 来自 api/telemetry/v1 错误码枚举（与 kit/telemetrycontract.Reason* 同名），HTTP 状态随枚举映射。
var (
	// ErrNotImplemented 地基阶段的桩：用例尚未实现。实现后不应再有任何地方返回它。
	ErrNotImplemented = errors.New(501, v1.ErrorReason_TELEMETRY_NOT_IMPLEMENTED.String(), "not implemented yet")

	ErrPlaneUnavailable  = errors.ServiceUnavailable(v1.ErrorReason_TELEMETRY_PLANE_UNAVAILABLE.String(), "the telemetry data plane is not deployed or unreachable")
	ErrForbidden         = errors.Forbidden(v1.ErrorReason_TELEMETRY_FORBIDDEN.String(), "you are not allowed to do this")
	ErrVersionConflict   = errors.Conflict(v1.ErrorReason_TELEMETRY_VERSION_CONFLICT.String(), "modified by someone else, please refresh and retry")
	ErrNotFound          = errors.NotFound(v1.ErrorReason_TELEMETRY_NOT_FOUND.String(), "not found")
	ErrInvalidArgument   = errors.BadRequest(v1.ErrorReason_TELEMETRY_INVALID_ARGUMENT.String(), "invalid argument")
	ErrNameExists        = errors.Conflict(v1.ErrorReason_TELEMETRY_NAME_EXISTS.String(), "name already exists")
	ErrSecretUnavailable = errors.ServiceUnavailable(v1.ErrorReason_TELEMETRY_SECRET_UNAVAILABLE.String(), "credential master key is not configured")
	ErrSecretRequired    = errors.BadRequest(v1.ErrorReason_TELEMETRY_SECRET_REQUIRED.String(), "the credential must be entered again")

	ErrDatasourceNotFound       = errors.NotFound(v1.ErrorReason_TELEMETRY_DATASOURCE_NOT_FOUND.String(), "datasource not found")
	ErrDatasourceNameExists     = errors.Conflict(v1.ErrorReason_TELEMETRY_DATASOURCE_NAME_EXISTS.String(), "datasource name already exists")
	ErrDatasourceInUse          = errors.Conflict(v1.ErrorReason_TELEMETRY_DATASOURCE_IN_USE.String(), "datasource is still referenced")
	ErrDatasourceDisabled       = errors.Conflict(v1.ErrorReason_TELEMETRY_DATASOURCE_DISABLED.String(), "datasource is disabled")
	ErrDatasourceUnreachable    = errors.New(502, v1.ErrorReason_TELEMETRY_DATASOURCE_UNREACHABLE.String(), "datasource is unreachable")
	ErrDatasourceAddressBlocked = errors.BadRequest(v1.ErrorReason_TELEMETRY_DATASOURCE_ADDRESS_BLOCKED.String(), "datasource address is blocked by the outbound policy")

	ErrQueryInvalid     = errors.BadRequest(v1.ErrorReason_TELEMETRY_QUERY_INVALID.String(), "invalid query")
	ErrQueryTimeout     = errors.New(504, v1.ErrorReason_TELEMETRY_QUERY_TIMEOUT.String(), "query timed out")
	ErrRangeTooLarge    = errors.BadRequest(v1.ErrorReason_TELEMETRY_RANGE_TOO_LARGE.String(), "time range is too large")
	ErrScopeDenied      = errors.Forbidden(v1.ErrorReason_TELEMETRY_SCOPE_DENIED.String(), "you have no data scope on this datasource")
	ErrScopeTooComplex  = errors.BadRequest(v1.ErrorReason_TELEMETRY_SCOPE_TOO_COMPLEX.String(), "data scope is too complex")
	ErrBusy             = errors.New(429, v1.ErrorReason_TELEMETRY_BUSY.String(), "too many concurrent queries")
	ErrUnsupported      = errors.BadRequest(v1.ErrorReason_TELEMETRY_UNSUPPORTED.String(), "not supported by this datasource")
	ErrAuditUnavailable = errors.ServiceUnavailable(v1.ErrorReason_TELEMETRY_AUDIT_UNAVAILABLE.String(), "the query audit could not be recorded, so the result is not served; retry later")
)

// Detail 复制哨兵并换上具体说明（reason 与状态码不变，errors.Is 仍然成立）。
func Detail(sentinel *errors.Error, format string, args ...any) *errors.Error {
	e := errors.Clone(sentinel)
	e.Message = fmt.Sprintf(format, args...)
	return e
}

// PlaneUnavailable 数据面不可用（503），附具体原因。
func PlaneUnavailable(msg string) *errors.Error { return Detail(ErrPlaneUnavailable, "%s", msg) }

// PlaneError 把数据面返回的错误体还原为同 reason、同状态码的业务错误（前端契约不变）。
func PlaneError(code int, reason, message string) *errors.Error {
	return errors.New(code, reason, message)
}
