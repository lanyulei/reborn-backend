package biz

import (
	stderrors "errors"
	"fmt"

	v1 "github.com/lanyulei/reborn/backend/core/api/cost/v1"

	"github.com/go-kratos/kratos/v3/errors"
)

// 哨兵错误：reason 来自 api/cost/v1 错误码枚举，HTTP 状态随枚举映射。
var (
	ErrNotFound            = errors.NotFound(v1.ErrorReason_COST_NOT_FOUND.String(), "not found")
	ErrInvalidArgument     = errors.BadRequest(v1.ErrorReason_COST_INVALID_ARGUMENT.String(), "invalid argument")
	ErrNameExists          = errors.Conflict(v1.ErrorReason_COST_NAME_EXISTS.String(), "name already exists")
	ErrVersionConflict     = errors.Conflict(v1.ErrorReason_COST_VERSION_CONFLICT.String(), "modified by someone else, please refresh and retry")
	ErrForbidden           = errors.Forbidden(v1.ErrorReason_COST_FORBIDDEN.String(), "this cost data is outside your department scope")
	ErrSecretUnavailable   = errors.ServiceUnavailable(v1.ErrorReason_COST_SECRET_UNAVAILABLE.String(), "credential master key is not configured")
	ErrSecretRequired      = errors.BadRequest(v1.ErrorReason_COST_SECRET_REQUIRED.String(), "the access key secret must be entered")
	ErrProviderRejected    = errors.BadRequest(v1.ErrorReason_COST_PROVIDER_REJECTED.String(), "the cloud provider rejected the request")
	ErrProviderUnavailable = errors.New(502, v1.ErrorReason_COST_PROVIDER_UNAVAILABLE.String(), "the cloud provider is temporarily unavailable")
	ErrAccountInUse        = errors.Conflict(v1.ErrorReason_COST_ACCOUNT_IN_USE.String(), "the billing account is still referenced by a budget")
	ErrAccountNotSyncable  = errors.Conflict(v1.ErrorReason_COST_ACCOUNT_NOT_SYNCABLE.String(), "this billing account cannot be pulled through the provider API")
	ErrImportRejected      = errors.BadRequest(v1.ErrorReason_COST_IMPORT_REJECTED.String(), "the bill file was rejected")
	ErrPeriodLocked        = errors.Conflict(v1.ErrorReason_COST_PERIOD_LOCKED.String(), "the billing period is locked")
	ErrPeriodBusy          = errors.Conflict(v1.ErrorReason_COST_PERIOD_BUSY.String(), "the billing period cannot be locked right now")
)

// ErrStaleRules 入库时发现分摊规则集已经变了（内部信号，不出接口）：取新快照重算归属后重试。
var ErrStaleRules = stderrors.New("cost: allocation rules changed during ingest")

// Detail 复制哨兵错误并换上具体说明（reason 与状态码不变，errors.Is 仍与哨兵相等）。
func Detail(sentinel *errors.Error, format string, args ...any) *errors.Error {
	e := errors.Clone(sentinel)
	e.Message = fmt.Sprintf(format, args...)
	return e
}

// messageOf 取业务错误的说明文本（给人看的那一句）；不是业务错误返回其文本。
func messageOf(err error) string {
	if e := errors.FromError(err); e != nil && e.Message != "" {
		return e.Message
	}
	return err.Error()
}

// isNotFound 报告 err 是否「不存在」。
func isNotFound(err error) bool { return stderrors.Is(err, ErrNotFound) }
