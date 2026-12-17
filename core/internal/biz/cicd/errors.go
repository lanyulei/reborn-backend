package biz

import (
	stderrors "errors"
	"fmt"

	v1 "github.com/lanyulei/reborn/backend/core/api/cicd/v1"

	"github.com/go-kratos/kratos/v3/errors"
)

// 哨兵错误：reason 来自 api/cicd/v1 错误码枚举，HTTP 状态随枚举映射。
var (
	ErrVersionConflict   = errors.Conflict(v1.ErrorReason_CICD_VERSION_CONFLICT.String(), "modified by someone else, please refresh and retry")
	ErrSecretUnavailable = errors.ServiceUnavailable(v1.ErrorReason_CICD_SECRET_UNAVAILABLE.String(), "credential master key is not configured")
	ErrForbidden         = errors.Forbidden(v1.ErrorReason_CICD_FORBIDDEN.String(), "you do not have the required level in this project")
	ErrMaintenance       = errors.ServiceUnavailable(v1.ErrorReason_CICD_MAINTENANCE.String(), "the delivery platform is in maintenance mode: new runs are not accepted")

	ErrProjectNotFound = errors.NotFound(v1.ErrorReason_CICD_PROJECT_NOT_FOUND.String(), "project not found")
	ErrProjectExists   = errors.Conflict(v1.ErrorReason_CICD_PROJECT_EXISTS.String(), "project name or code already exists")
	ErrProjectInvalid  = errors.BadRequest(v1.ErrorReason_CICD_PROJECT_INVALID.String(), "invalid project")
	ErrProjectInUse    = errors.Conflict(v1.ErrorReason_CICD_PROJECT_IN_USE.String(), "project still has applications, pipelines or stacks")
	ErrScopeInvalid    = errors.BadRequest(v1.ErrorReason_CICD_SCOPE_INVALID.String(), "invalid role scope")

	ErrEnvNotFound = errors.NotFound(v1.ErrorReason_CICD_ENV_NOT_FOUND.String(), "environment not found")
	ErrEnvExists   = errors.Conflict(v1.ErrorReason_CICD_ENV_EXISTS.String(), "environment name already exists")
	ErrEnvInvalid  = errors.BadRequest(v1.ErrorReason_CICD_ENV_INVALID.String(), "invalid environment")
	ErrEnvInUse    = errors.Conflict(v1.ErrorReason_CICD_ENV_IN_USE.String(), "environment still has application bindings")
	ErrEnvLocked   = errors.Conflict(v1.ErrorReason_CICD_ENV_LOCKED.String(), "environment is locked")

	ErrCredentialNotFound = errors.NotFound(v1.ErrorReason_CICD_CREDENTIAL_NOT_FOUND.String(), "credential not found")
	ErrCredentialExists   = errors.Conflict(v1.ErrorReason_CICD_CREDENTIAL_EXISTS.String(), "credential name already exists")
	ErrCredentialInvalid  = errors.BadRequest(v1.ErrorReason_CICD_CREDENTIAL_INVALID.String(), "invalid credential")
	ErrSCMNotFound        = errors.NotFound(v1.ErrorReason_CICD_SCM_NOT_FOUND.String(), "scm source not found")
	ErrSCMExists          = errors.Conflict(v1.ErrorReason_CICD_SCM_EXISTS.String(), "scm source name already exists")
	ErrSCMInvalid         = errors.BadRequest(v1.ErrorReason_CICD_SCM_INVALID.String(), "invalid scm source")
	ErrSCMInUse           = errors.Conflict(v1.ErrorReason_CICD_SCM_IN_USE.String(), "scm source is still used by applications")
	ErrSCMUnreachable     = errors.New(502, v1.ErrorReason_CICD_SCM_UNREACHABLE.String(), "the code platform is unreachable or the token is invalid")
	ErrRegistryNotFound   = errors.NotFound(v1.ErrorReason_CICD_REGISTRY_NOT_FOUND.String(), "registry not found")
	ErrRegistryExists     = errors.Conflict(v1.ErrorReason_CICD_REGISTRY_EXISTS.String(), "registry name already exists")
	ErrRegistryInvalid    = errors.BadRequest(v1.ErrorReason_CICD_REGISTRY_INVALID.String(), "invalid registry")
	ErrRegistryInUse      = errors.Conflict(v1.ErrorReason_CICD_REGISTRY_IN_USE.String(), "registry is still used by applications")

	ErrRunnerNotFound = errors.NotFound(v1.ErrorReason_CICD_RUNNER_NOT_FOUND.String(), "runner not found")
	ErrRunnerExists   = errors.Conflict(v1.ErrorReason_CICD_RUNNER_EXISTS.String(), "runner name already exists")
	ErrRunnerInvalid  = errors.BadRequest(v1.ErrorReason_CICD_RUNNER_INVALID.String(), "invalid runner")

	ErrAppNotFound   = errors.NotFound(v1.ErrorReason_CICD_APP_NOT_FOUND.String(), "application not found")
	ErrAppExists     = errors.Conflict(v1.ErrorReason_CICD_APP_EXISTS.String(), "application name already exists")
	ErrAppInvalid    = errors.BadRequest(v1.ErrorReason_CICD_APP_INVALID.String(), "invalid application")
	ErrAppEnvInvalid = errors.BadRequest(v1.ErrorReason_CICD_APP_ENV_INVALID.String(), "invalid application environment binding")

	ErrPipelineNotFound     = errors.NotFound(v1.ErrorReason_CICD_PIPELINE_NOT_FOUND.String(), "pipeline not found")
	ErrPipelineExists       = errors.Conflict(v1.ErrorReason_CICD_PIPELINE_EXISTS.String(), "pipeline name already exists")
	ErrPipelineInvalid      = errors.BadRequest(v1.ErrorReason_CICD_PIPELINE_INVALID.String(), "invalid pipeline definition")
	ErrPipelineDisabled     = errors.Conflict(v1.ErrorReason_CICD_PIPELINE_DISABLED.String(), "pipeline is disabled")
	ErrPipelineUnauthorized = errors.Unauthorized(v1.ErrorReason_CICD_PIPELINE_UNAUTHORIZED.String(), "invalid pipeline token or signature")
	ErrInputsInvalid        = errors.BadRequest(v1.ErrorReason_CICD_INPUTS_INVALID.String(), "invalid inputs")

	ErrRunNotFound   = errors.NotFound(v1.ErrorReason_CICD_RUN_NOT_FOUND.String(), "run not found")
	ErrRunFinished   = errors.Conflict(v1.ErrorReason_CICD_RUN_FINISHED.String(), "run has already finished")
	ErrRunActive     = errors.Conflict(v1.ErrorReason_CICD_RUN_ACTIVE.String(), "run has not finished yet")
	ErrJobNotFound   = errors.NotFound(v1.ErrorReason_CICD_JOB_NOT_FOUND.String(), "job not found")
	ErrQuotaExceeded = errors.New(429, v1.ErrorReason_CICD_QUOTA_EXCEEDED.String(), "too many runs are queued; please try again later")

	ErrVersionNotFound = errors.NotFound(v1.ErrorReason_CICD_VERSION_NOT_FOUND.String(), "version not found")
	// ErrVersionDigestMismatch 同名版本已存在且指向不同镜像（版本名不可变）。
	ErrVersionDigestMismatch = errors.Conflict(v1.ErrorReason_CICD_VERSION_CONFLICT.String(), "version already exists with a different image")
	ErrReleaseNotFound       = errors.NotFound(v1.ErrorReason_CICD_RELEASE_NOT_FOUND.String(), "release not found")
	ErrReleaseConflict       = errors.Conflict(v1.ErrorReason_CICD_RELEASE_CONFLICT.String(), "another release of this application to this environment is in progress")
	ErrReleaseInvalid        = errors.BadRequest(v1.ErrorReason_CICD_RELEASE_INVALID.String(), "invalid release request")
	ErrReleaseFinished       = errors.Conflict(v1.ErrorReason_CICD_RELEASE_FINISHED.String(), "release has already finished")
	ErrApprovalUnavailable   = errors.Conflict(v1.ErrorReason_CICD_APPROVAL_UNAVAILABLE.String(), "this release requires approval but the environment has no usable approval template")
	ErrWebhookUnauthorized   = errors.Unauthorized(v1.ErrorReason_CICD_WEBHOOK_UNAUTHORIZED.String(), "invalid webhook signature")
	ErrWebhookInvalid        = errors.BadRequest(v1.ErrorReason_CICD_WEBHOOK_INVALID.String(), "unrecognized webhook payload")

	// P2：策略 / 豁免 / 发布单 / 派生放行 / 模板版本 / 制品 / 功能开关 / AI。
	ErrPolicyNotFound    = errors.NotFound(v1.ErrorReason_CICD_POLICY_NOT_FOUND.String(), "policy not found")
	ErrPolicyInvalid     = errors.BadRequest(v1.ErrorReason_CICD_POLICY_INVALID.String(), "invalid policy")
	ErrPolicyBlocked     = errors.Forbidden(v1.ErrorReason_CICD_POLICY_BLOCKED.String(), "blocked by policy")
	ErrExemptionNotFound = errors.NotFound(v1.ErrorReason_CICD_EXEMPTION_NOT_FOUND.String(), "policy exemption not found")
	ErrExemptionInvalid  = errors.BadRequest(v1.ErrorReason_CICD_EXEMPTION_INVALID.String(), "invalid policy exemption")
	ErrTrainNotFound     = errors.NotFound(v1.ErrorReason_CICD_TRAIN_NOT_FOUND.String(), "release train not found")
	ErrTrainInvalid      = errors.BadRequest(v1.ErrorReason_CICD_TRAIN_INVALID.String(), "invalid release train")
	ErrTrainState        = errors.Conflict(v1.ErrorReason_CICD_TRAIN_STATE.String(), "the release train is not in a state that allows this operation")
	ErrForkNotFound      = errors.NotFound(v1.ErrorReason_CICD_FORK_NOT_FOUND.String(), "fork merge request not found")
	ErrForkDecided       = errors.Conflict(v1.ErrorReason_CICD_FORK_DECIDED.String(), "fork merge request has already been decided")
	ErrTemplateNotFound  = errors.NotFound(v1.ErrorReason_CICD_TEMPLATE_NOT_FOUND.String(), "template version not found")
	ErrTemplateInvalid   = errors.BadRequest(v1.ErrorReason_CICD_TEMPLATE_INVALID.String(), "invalid template")
	ErrTemplateState     = errors.Conflict(v1.ErrorReason_CICD_TEMPLATE_STATE.String(), "the template version is not in a state that allows this operation")
	ErrArtifactNotFound  = errors.NotFound(v1.ErrorReason_CICD_ARTIFACT_NOT_FOUND.String(), "artifact not found")
	ErrFeatureDisabled   = errors.Forbidden(v1.ErrorReason_CICD_FEATURE_DISABLED.String(), "this feature is disabled by the platform")
	ErrAIUnavailable     = errors.ServiceUnavailable(v1.ErrorReason_CICD_AI_UNAVAILABLE.String(), "ai assistance is not available")
	// ErrDebugUnavailable 调试终端不可用（运行 / 作业不是失败态、工作区未保留或保留期已过、引擎未配置、节点未接入）。
	ErrDebugUnavailable = errors.Conflict(v1.ErrorReason_CICD_DEBUG_UNAVAILABLE.String(), "debug terminal is not available for this job")
	// ErrDebugTicketInvalid 调试终端票据无效（不存在 / 已用 / 过期）。
	ErrDebugTicketInvalid = errors.Unauthorized(v1.ErrorReason_CICD_DEBUG_TICKET_INVALID.String(), "debug terminal ticket is invalid or expired")
	// ErrRolloutState 发布当前不能推进 / 中止（不在执行中、不是渐进式发布）。
	ErrRolloutState = errors.Conflict(v1.ErrorReason_CICD_ROLLOUT_STATE.String(), "the release cannot be promoted or aborted in its current state")
	// ErrRolloutsNotInstalled 目标集群没有安装 Argo Rollouts。
	ErrRolloutsNotInstalled = errors.BadRequest(v1.ErrorReason_CICD_ROLLOUTS_NOT_INSTALLED.String(), "集群未安装 Argo Rollouts")
)

// 代码平台账号绑定。
var (
	// ErrIdentityTaken 这个代码平台账号已被别的平台用户绑定（不抢占；已验证的归属人可以顶替未验证的声明）。
	ErrIdentityTaken = errors.Conflict(v1.ErrorReason_CICD_IDENTITY_TAKEN.String(), "this code platform account is already bound to another platform user")
	// ErrIdentityVerifyRequired 代码源配置了 OAuth 应用：绑定必须经代码平台授权验证，不接受手填的登录名。
	ErrIdentityVerifyRequired = errors.BadRequest(v1.ErrorReason_CICD_IDENTITY_VERIFY_REQUIRED.String(), "this code source requires binding through authorization on the code platform")
	// ErrIdentityAuthFailed 授权绑定没有完成。对外不区分具体原因（细节只记服务端日志），不把代码平台侧的报错透给调用方。
	// 调用方已登录，所以是 400 而不是 401（401 会被客户端当作令牌失效）。
	ErrIdentityAuthFailed = errors.BadRequest(v1.ErrorReason_CICD_IDENTITY_AUTH_FAILED.String(), "binding through the code platform did not complete")
	// ErrIdentityNotFound 没有这条绑定。
	ErrIdentityNotFound = errors.NotFound(v1.ErrorReason_CICD_IDENTITY_NOT_FOUND.String(), "code platform account binding not found")
	// ErrIdentityStateNotFound 授权中间状态不存在 / 已过期 / 已用过（仓储内部哨兵，对外统一 ErrIdentityAuthFailed）。
	ErrIdentityStateNotFound = stderrors.New("identity state not found")
)

// detail 以哨兵错误的 code/reason 构造带具体说明的错误（errors.Is 按 code+reason 匹配，前端按 message 展示原因）。
// 说明里不得出现凭据内容。
func detail(base *errors.Error, format string, args ...any) error {
	return errors.New(int(base.Code), base.Reason, fmt.Sprintf(format, args...))
}

// Message 取错误里面向用户的说明（Kratos 结构化错误取其 message，其余取 Error()）。
func Message(err error) string {
	if e := errors.FromError(err); e != nil && e.Message != "" {
		return e.Message
	}
	return err.Error()
}

// Rejected 报告错误是否为「请求被业务规则拒绝」（4xx）：重试也不会成功。
func Rejected(err error) bool {
	e := errors.FromError(err)
	return e != nil && e.Code >= 400 && e.Code < 500
}
