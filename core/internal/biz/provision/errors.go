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
)

// detail 以哨兵错误的 code / reason 构造带具体说明的错误（errors.Is 按 code + reason 匹配）。说明里不得出现凭据与敏感变量的取值。
func detail(base *errors.Error, format string, args ...any) error {
	return errors.New(int(base.Code), base.Reason, fmt.Sprintf(format, args...))
}

// InUse 对象仍被引用（data 层在删除事务内判定后返回）。
func InUse(format string, args ...any) error { return detail(ErrInUse, format, args...) }

// Invalid 参数不合法（data 层在写事务内才能判定的情形，如引用的对象已不存在）。
func Invalid(format string, args ...any) error { return detail(ErrInvalid, format, args...) }

// DriftState 漂移项或处理申请的状态不允许这个操作（data 层在写事务内才能判定的情形）。
func DriftState(format string, args ...any) error { return detail(ErrDriftState, format, args...) }
