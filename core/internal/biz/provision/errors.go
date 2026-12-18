// Package biz 资源编排域（provision）控制面的业务核心：云账号、模板与版本、栈与修订、跨栈引用、执行节点登记的
// 维护；运行的建单；计划、审批与销毁许可；栈的状态机；已结束运行的落账。定义仓储接口（依赖倒置），零驱动、
// 零传输层 import。
//
// 执行引擎与执行节点（backend/provision）是独立进程：两边共享的只有 provision_* 表与 kit/provisioncontract，
// 互不调用。分工：
//   - core 建单（provision_run 一律以 queued 写入）、落账、推进栈的稳定状态、管计划与审批；
//   - 引擎领取、续租、结束运行，管栈锁与围栏令牌、状态版本、日志与进度事件、计划文件。
//
// 安全边界：
//   - 云凭据与敏感变量只写不读——本包只调用 Sealer.Seal，没有任何解密入口；
//   - 没有任何不经人的路径能产生销毁计划或执行类运行：计划类运行只能由人提交，执行类运行只由 Launcher 从
//     「已由人批准、未过期、纪元未变」的计划引出，后台循环只做落账、过期与派发；
//   - 一个栈的全部状态机写入都在「先对 provision_control 加共享锁、再对栈行加排它锁」的事务里完成：栈行是
//     串行化点，N 个 core 实例并发执行同一段代码与串行执行结果一致（AGENTS.md §8）。
package biz

import (
	stderrors "errors"
	"fmt"

	v1 "github.com/lanyulei/reborn/backend/core/api/provision/v1"

	"github.com/go-kratos/kratos/v3/errors"
)

// 哨兵错误：reason 来自 api/provision/v1 错误码枚举，HTTP 状态随枚举映射。
var (
	ErrNotFound          = errors.NotFound(v1.ErrorReason_PROVISION_NOT_FOUND.String(), "not found")
	ErrInvalid           = errors.BadRequest(v1.ErrorReason_PROVISION_INVALID_ARGUMENT.String(), "invalid argument")
	ErrNameExists        = errors.Conflict(v1.ErrorReason_PROVISION_NAME_EXISTS.String(), "name already exists")
	ErrVersionConflict   = errors.Conflict(v1.ErrorReason_PROVISION_VERSION_CONFLICT.String(), "modified by someone else, please refresh and retry")
	ErrSecretUnavailable = errors.ServiceUnavailable(v1.ErrorReason_PROVISION_SECRET_UNAVAILABLE.String(), "credential master key is not configured")
	ErrInUse             = errors.Conflict(v1.ErrorReason_PROVISION_IN_USE.String(), "still in use")
	ErrTemplateRejected  = errors.BadRequest(v1.ErrorReason_PROVISION_TEMPLATE_REJECTED.String(), "template version rejected by static checks")
	ErrTemplateDisabled  = errors.Conflict(v1.ErrorReason_PROVISION_TEMPLATE_DISABLED.String(), "template is disabled")
	ErrVariablesInvalid  = errors.BadRequest(v1.ErrorReason_PROVISION_VARIABLES_INVALID.String(), "invalid variables")
	ErrReferenceInvalid  = errors.BadRequest(v1.ErrorReason_PROVISION_REFERENCE_INVALID.String(), "invalid stack reference")
	ErrStackBusy         = errors.Conflict(v1.ErrorReason_PROVISION_STACK_BUSY.String(), "the stack has a run in progress or an open plan")
	ErrStackState        = errors.Conflict(v1.ErrorReason_PROVISION_STACK_STATE.String(), "the stack status does not allow this operation")
	ErrFenced            = errors.Conflict(v1.ErrorReason_PROVISION_FENCED.String(), "the stack is still fenced after a lost run")
	ErrRunState          = errors.Conflict(v1.ErrorReason_PROVISION_RUN_STATE.String(), "the run status does not allow this operation")
	ErrPlanState         = errors.Conflict(v1.ErrorReason_PROVISION_PLAN_STATE.String(), "the plan status does not allow this operation")
	ErrApprovalForbidden = errors.Forbidden(v1.ErrorReason_PROVISION_APPROVAL_FORBIDDEN.String(), "you are not allowed to review this")
	ErrAlreadyVoted      = errors.Conflict(v1.ErrorReason_PROVISION_ALREADY_VOTED.String(), "you have already reviewed this")
	ErrPermitState       = errors.Conflict(v1.ErrorReason_PROVISION_PERMIT_STATE.String(), "the destroy permit status does not allow this operation")
	ErrPendingStateState = errors.Conflict(v1.ErrorReason_PROVISION_PENDING_STATE_STATE.String(), "the pending state has already been reviewed")
	ErrStateRestoreState = errors.Conflict(v1.ErrorReason_PROVISION_STATE_RESTORE_STATE.String(), "the state restore request status does not allow this operation")
	ErrDriftState        = errors.Conflict(v1.ErrorReason_PROVISION_DRIFT_STATE.String(), "the drift item or its resolution does not allow this operation")
	ErrConfirmMismatch   = errors.BadRequest(v1.ErrorReason_PROVISION_CONFIRM_MISMATCH.String(), "confirmation text does not match")
	ErrForbidden         = errors.Forbidden(v1.ErrorReason_PROVISION_FORBIDDEN.String(), "you are not allowed to do this")
	// ErrTemplateNotValidated 模板版本没有通过执行器的校验（provision.validate_required 打开时不许用它新建栈 / 保存修订）。
	ErrTemplateNotValidated = errors.Conflict(v1.ErrorReason_PROVISION_TEMPLATE_NOT_VALIDATED.String(), "the template version has not passed the executor's validation")
	// ErrPlaneUnavailable 执行引擎的内部接口没有配置或不可达（实时候选项、状态导出 / 导入）。
	ErrPlaneUnavailable = errors.ServiceUnavailable(v1.ErrorReason_PROVISION_PLANE_UNAVAILABLE.String(), "the provisioning engine is not reachable")
	// ErrRateLimited 按用户的频控（状态导出）。
	ErrRateLimited = errors.TooManyRequests(v1.ErrorReason_PROVISION_RATE_LIMITED.String(), "too many requests")
	// ErrPendingStateOpen 栈上有待审核的未采纳状态：平台记得的状态可能不是执行器最后写出的那份，以它为基线的
	// 计划、状态同步、迁出、状态恢复都先不接受（只读核对照常）。原因码 PROVISION_PENDING_STATE_OPEN（409），与
	// ErrStackState 不同码：把「栈此刻不接受」一类拒绝归在一起的判定处要把它一并列上（isRefusal 等）。
	ErrPendingStateOpen = errors.Conflict(v1.ErrorReason_PROVISION_PENDING_STATE_OPEN.String(),
		"the stack has an unreviewed pending state; adopt or discard it under pending states first")
	// ErrFeatureDisabled 三期的功能（迁出平台、状态操作、拆分 / 合并、状态迁入）尚未开启：滚动升级期间旧版本的
	// 实例不认识这些运行类型与落账分支，全部实例升级完成后才能打开。原因码 PROVISION_FEATURE_DISABLED（403）。
	ErrFeatureDisabled = errors.Forbidden(v1.ErrorReason_PROVISION_FEATURE_DISABLED.String(),
		"this feature is not enabled yet: turn on provision.phase3_enabled after every instance has been upgraded")
)

// IsPendingStateOpen 这个错误是不是「栈上有待审核的未采纳状态」（按原因码判定）。
func IsPendingStateOpen(err error) bool { return kerrIs(err, ErrPendingStateOpen) }

// stackLockedError 栈行此刻被别的事务锁着（LockNoWait 没拿到锁）。对外是一条 PROVISION_STACK_BUSY（409，
// errors.FromError 经 Unwrap 取到）；内部用 IsStackLocked 辨认——后台循环把它当「稍后重试」，不当故障。
type stackLockedError struct{ cause error }

func (e *stackLockedError) Error() string { return e.cause.Error() }

func (e *stackLockedError) Unwrap() error { return e.cause }

// StackLocked 栈行被别的事务锁着、这次不等（data 层的 LockNoWait 返回）。
func StackLocked(stackID string) error {
	return &stackLockedError{cause: detail(ErrStackBusy, "stack %s is being changed by another operation; retry in a moment", stackID)}
}

// IsStackLocked 这个错误是不是 LockNoWait 没拿到锁。
func IsStackLocked(err error) bool {
	var locked *stackLockedError
	return stderrors.As(err, &locked)
}

// isBusinessError 这个错误是不是业务上的拒绝（Kratos 结构化错误，4xx），而不是故障（数据库、网络、未归类的错误）。
// 后台循环里「系统替人提交下一步」遇到业务拒绝时不让整个事务失败：记下原因、照常提交。
// LockNoWait 没拿到锁不算——那时事务已不可用，只能回滚重试。
func isBusinessError(err error) bool {
	if err == nil || IsStackLocked(err) {
		return false
	}
	var e *errors.Error
	return stderrors.As(err, &e) && e.Code >= 400 && e.Code < 500
}

// detail 以哨兵错误的 code / reason 构造带具体说明的错误（errors.Is 按 code + reason 匹配）。说明里不得出现凭据与敏感变量的取值。
func detail(base *errors.Error, format string, args ...any) error {
	return errors.New(int(base.Code), base.Reason, fmt.Sprintf(format, args...))
}

// InUse 对象仍被引用（data 层在删除事务内判定后返回）。
func InUse(format string, args ...any) error { return detail(ErrInUse, format, args...) }

// Busy 栈此刻脱不开身（data 层在写事务内才能判定的情形：已在未结束的迁移里）。
func Busy(format string, args ...any) error { return detail(ErrStackBusy, format, args...) }

// Invalid 参数不合法（data 层在写事务内才能判定的情形，如引用的对象已不存在）。
func Invalid(format string, args ...any) error { return detail(ErrInvalid, format, args...) }

// DriftState 漂移项或处理申请的状态不允许这个操作（data 层在写事务内才能判定的情形）。
func DriftState(format string, args ...any) error { return detail(ErrDriftState, format, args...) }
