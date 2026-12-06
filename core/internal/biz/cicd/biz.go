// Package biz 持续交付域（cicd）管理面的业务核心：项目 / 环境 / 数据范围、凭据、集成（代码源、镜像仓库）、
// 执行节点、应用、流水线（编译、触发、运行、取消、重跑）、版本、发布（审批、部署、观察、回滚），以及平台动作
// 作业的执行循环。定义仓储接口（依赖倒置），零驱动、零传输层 import。
//
// 执行引擎与执行节点（backend/cicd）是独立进程：两边共享的只有 cicd_* 表与 kit/cicdcontract。
// 安全边界：
//   - 凭据密文只写不读——本包只调用 SecretSealer.Seal；解密只在引擎派发时发生。例外是代码源的访问令牌：
//     core 读仓库文件、回写提交状态要用它，经 SecretOpener 解密后只进出站请求，不进日志与响应；
//   - 部署一律经 k8s 域（Deployer 窄接口）以真人身份执行：手动发布是发起人，自动部署是应用负责人；
//   - 任何以负责人身份的后台动作（定时、webhook、自动部署）都先按负责人此刻的权限与数据范围判定；
//   - 触发时把规格（已合并变量、已求值条件）冻结进运行记录，之后定义的任何改动都不影响已入队的运行。
package biz

import (
	"github.com/google/wire"

	kerrors "github.com/go-kratos/kratos/v3/errors"
)

// ProviderSet is 持续交付域 biz providers。跨域窄接口（Directory / RoleSource / Deployer / Approvals / SCM …）
// 在组合根 internal/biz 绑定。
var ProviderSet = wire.NewSet(
	NewScopeUsecase,
	wire.Struct(new(ProjectDeps), "*"), NewProjectUsecase,
	NewCredentialUsecase,
	wire.Struct(new(IntegrationDeps), "*"), NewIntegrationUsecase,
	NewRunnerUsecase,
	wire.Struct(new(ApplicationDeps), "*"), NewApplicationUsecase,
	wire.Struct(new(PipelineDeps), "*"), NewPipelineUsecase,
	wire.Struct(new(RunDeps), "*"), NewRunUsecase,
	wire.Struct(new(TriggerDeps), "*"), NewTriggerUsecase,
	wire.Struct(new(ReleaseDeps), "*"), NewReleaseUsecase, wire.Struct(new(ReleaseSyncerDeps), "*"), NewReleaseSyncer,
	wire.Struct(new(TrainDeps), "*"), NewTrainUsecase, NewTrainSyncer,
	wire.Struct(new(PlatformDeps), "*"), NewPlatformUsecase,
	wire.Struct(new(NotifyDeps), "*"), NewNotifyUsecase, NewFinishedConsumer, NewHousekeepUsecase, wire.Struct(new(StatsDeps), "*"), NewStatsUsecase,
	wire.Struct(new(PolicyDeps), "*"), NewPolicyUsecase, wire.Struct(new(ForkDeps), "*"), NewForkUsecase,
	// R2：功能开关、探针、模板版本、漂移、变更事件源、AI 辅助。
	NewFeatureUsecase, wire.Struct(new(ProbeDeps), "*"), NewProbeUsecase, wire.Struct(new(TemplateVersionDeps), "*"), NewTemplateVersionUsecase,
	wire.Struct(new(DriftDeps), "*"), NewDriftUsecase, NewChangeFeedUsecase, wire.Struct(new(AssistDeps), "*"), NewAssistUsecase,
	wire.Struct(new(DebugDeps), "*"), NewDebugUsecase,
	NewDoraUsecase,
	// P3：发布后自动回滚、合并请求评论命令。
	wire.Struct(new(AutoRollbackDeps), "*"), NewAutoRollbackUsecase, wire.Struct(new(MRCommandDeps), "*"), NewMRCommandUsecase,
	wire.Struct(new(ProvenanceDeps), "*"), NewProvenanceUsecase,
)

// errorsIs 按 code + reason 比较 Kratos 结构化错误。
func errorsIs(err, target error) bool { return kerrors.Is(err, target) }
