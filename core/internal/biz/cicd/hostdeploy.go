package biz

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
)

// 部署方式 5：主机应用经 job 域。环境的 host 目标记作业模板与参数映射；发布时以发布人身份提交（Trigger=CICD），
// 作业转入等待外部（external_ref = job:<执行 ID>）轮询执行结果；版本来自 upload-artifact 的 ARTIFACT / ARTIFACT_SHA256 输出。

// 作业输出：通用制品名与摘要（builtin/upload-artifact 产出；主机应用据此登记 VersionArtifact 版本）。
const (
	outputArtifact       = "ARTIFACT"
	outputArtifactSHA256 = "ARTIFACT_SHA256"
	// jobExternalRef 等待 job 域执行时记在作业上的外部引用前缀。
	jobExternalRef = "job:"
	// pollJob 轮询 job 执行结果的间隔。
	pollJob = 10 * time.Second
	// maxHostParams 一个主机目标的参数映射条数上限。
	maxHostParams = 50
)

// artifactOutputs 找到成功作业里的制品输出；没有返回空。
func artifactOutputs(jobs []*Job) (name, sha256 string) {
	for _, j := range jobs {
		if j.Status != cc.JobSucceeded {
			continue
		}
		if sum := strings.ToLower(strings.TrimSpace(j.Outputs[outputArtifactSHA256])); sum != "" {
			name, sha256 = strings.TrimSpace(j.Outputs[outputArtifact]), sum
		}
	}
	return name, sha256
}

// validArtifactSHA256 64 位十六进制。
func validArtifactSHA256(s string) bool {
	if len(s) != 64 {
		return false
	}
	for _, c := range s {
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

// normalizeHostTarget 校验一个主机目标：模板存在且启用；参数名在模板声明内；参数值长度受限。
func normalizeHostTarget(ctx context.Context, jobs HostJobs, owner string, t *DeployTarget) error {
	t.JobTemplateID = strings.TrimSpace(t.JobTemplateID)
	t.ClusterID, t.Namespace = "", ""
	if t.JobTemplateID == "" {
		return detail(ErrEnvInvalid, "host target requires job_template_id")
	}
	if len(t.Params) > maxHostParams {
		return detail(ErrEnvInvalid, "host target has more than %d params", maxHostParams)
	}
	for k, v := range t.Params {
		if strings.TrimSpace(k) == "" || len(k) > 64 || len(v) > 4096 || strings.ContainsRune(v, 0) {
			return detail(ErrEnvInvalid, "host target param %q is invalid", k)
		}
	}
	if jobs == nil {
		return detail(ErrEnvInvalid, "host deployment is not available: job integration is not configured")
	}
	tpl, err := jobs.Template(ctx, owner, t.JobTemplateID)
	if err != nil {
		return err
	}
	if tpl == nil {
		return detail(ErrEnvInvalid, "job template %s does not exist or is not visible to you", t.JobTemplateID)
	}
	if !tpl.Enabled {
		return detail(ErrEnvInvalid, "job template %s is disabled", tpl.Name)
	}
	declared := map[string]bool{}
	for _, c := range tpl.ParamCodes {
		declared[c] = true
	}
	for k := range t.Params {
		if !declared[k] {
			return detail(ErrEnvInvalid, "job template %s has no param %q", tpl.Name, k)
		}
	}
	return nil
}

// releaseVars 一次发布可供参数映射 / 清单渲染使用的变量。
func (uc *PlatformUsecase) releaseVars(ctx context.Context, rel *Release, app *Application) (map[string]string, error) {
	env, err := uc.d.Envs.Get(ctx, rel.EnvID)
	if err != nil {
		return nil, err
	}
	project, err := uc.d.Projects.Get(ctx, rel.ProjectID)
	if err != nil {
		return nil, err
	}
	version, err := uc.d.Versions.Get(ctx, rel.VersionID)
	if err != nil {
		return nil, err
	}
	artifact := ""
	if version.Kind == cc.VersionArtifact {
		artifact = version.Image
	}
	vars := map[string]string{
		"IMAGE": rel.Config.Image, "VERSION": version.Name, "APP": app.Name, "ENV": env.Name, "PROJECT": project.Code,
		"ARTIFACT": artifact, "ARTIFACT_SHA256": strings.TrimPrefix(version.Digest, "sha256:"), "RELEASE_ID": rel.ID, "COMMIT": version.CommitSHA,
	}
	for k, v := range rel.Config.Variables {
		vars[k] = v
	}
	return vars, nil
}

// expandHostParams 展开参数映射里的变量。
func expandHostParams(params, vars map[string]string) map[string]string {
	out := make(map[string]string, len(params))
	for k, v := range params {
		out[k] = cc.Expand(v, vars)
	}
	return out
}

// applyHost 以发布人身份提交主机目标的作业模板；返回带执行 ID 的结果（调用方转入等待）。
func (uc *PlatformUsecase) applyHost(ctx context.Context, rel *Release, app *Application, idx int, t DeployTarget) (*DeployResult, error) {
	if uc.d.HostJobs == nil {
		return nil, detail(ErrReleaseInvalid, "host deployment is not available: job integration is not configured")
	}
	if rel.Config.Method != cc.DeployHost {
		return nil, detail(ErrReleaseInvalid, "target %d is a host but the binding does not use the host deploy method", idx+1)
	}
	vars, err := uc.releaseVars(ctx, rel, app)
	if err != nil {
		return nil, err
	}
	id, err := uc.d.HostJobs.Submit(ctx, rel.Actor, HostJobSubmit{
		TemplateID: t.JobTemplateID, Params: expandHostParams(t.Params, vars), RequestID: requestID("release", rel.ID, strconv.Itoa(idx)),
	})
	if err != nil {
		return nil, err
	}
	return &DeployResult{ExecutionID: id}, nil
}

// hostExecutionOutcome 轮询一次执行：未结束 → (false, nil)；失败 → 失败分类与说明。
func (uc *PlatformUsecase) hostExecutionOutcome(ctx context.Context, executionID string, idx int) (finished bool, class, msg string, err error) {
	if uc.d.HostJobs == nil {
		return true, cc.FailureConfig, "job integration is not configured", nil
	}
	e, err := uc.d.HostJobs.Execution(ctx, executionID)
	if err != nil {
		return false, "", "", err
	}
	if !e.Finished {
		return false, "", "", nil
	}
	if e.Succeeded {
		return true, "", "", nil
	}
	class = cc.FailureUser
	if e.Infra {
		class = cc.FailureInfra
	}
	return true, class, fmt.Sprintf("目标 %d 的主机作业未成功：%s", idx+1, firstNonEmpty(e.Message, "状态 "+strconv.Itoa(int(e.Status)))), nil
}
