package biz

import (
	"context"
	stderrors "errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	v1 "github.com/lanyulei/reborn/backend/core/api/cicd/v1"
	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
	"github.com/lanyulei/reborn/backend/kit/idgen"
	"github.com/lanyulei/reborn/backend/kit/workq"

	"github.com/go-kratos/kratos/v3/errors"
)

// ---------------------------------------------------------------------------
// GitOps（部署方式 6）：发布 = 把本次镜像提交到配置仓库的一个文件，由集群里的 GitOps 控制器（Argo CD / Flux，不归平台管）
// 同步；平台从不直接写集群。提交用配置仓库所在代码源的令牌（集成身份，与回写提交状态 / 合并请求评论同一口径），
// 发布人的显示名记在提交说明的 Released-by 尾注里。文件怎么改见 gitops_edit.go。
// ---------------------------------------------------------------------------

// GitOps 的取值。
const (
	// GitOpsPinDigest / GitOpsPinTag kustomize 的固定方式：写 digest（有摘要时的缺省）或 newTag。
	GitOpsPinDigest = "digest"
	GitOpsPinTag    = "tag"
	// GitOpsValue* yaml_path 写入的内容：完整镜像引用（缺省）/ 只写标签 / 只写摘要。
	GitOpsValueImage  = "image"
	GitOpsValueTag    = "tag"
	GitOpsValueDigest = "digest"

	// gitopsMaxMessage 提交说明模板的字符上限；gitopsMaxDoc yaml_path 的文档下标上限。
	gitopsMaxMessage = 500
	gitopsMaxDoc     = 63
)

// GitOpsDeploy 部署方式 6 的参数（存于绑定的 deploy.gitops，发布时随配置快照冻结）。
type GitOpsDeploy struct {
	// ScmSourceID 配置仓库所在的代码源（可与应用自己的代码源不同）；Repo / Branch 仓库路径与目标分支（须已存在）。
	ScmSourceID string `json:"scm_source_id"`
	Repo        string `json:"repo"`
	Branch      string `json:"branch"`
	// Path 文件路径，可含 ${ENV} ${APP} ${NAMESPACE} 等发布变量；同一环境的多个目标展开到同一文件时只提交一次。
	Path string `json:"path"`
	// Kind 更新方式：cc.GitOpsKustomize / GitOpsYAMLPath / GitOpsHelmValue。
	Kind string `json:"kind"`
	// ImageName / Pin kustomize：要匹配的 images[].name（空 = 镜像仓库地址）与固定方式（空 = 有摘要写摘要）。
	ImageName string `json:"image_name,omitempty"`
	Pin       string `json:"pin,omitempty"`
	// Key / ValueFormat / Doc yaml_path：指到标量的点路径（序列用下标）、写入的内容、多文档文件里的文档下标。
	Key         string `json:"key,omitempty"`
	ValueFormat string `json:"value_format,omitempty"`
	Doc         int32  `json:"doc,omitempty"`
	// ImageKey / TagKey helm_value 二选一：镜像映射的键（写其下的 repository / tag），或只放标签的单个键。
	ImageKey string `json:"image_key,omitempty"`
	TagKey   string `json:"tag_key,omitempty"`
	// CommitMessage 提交说明模板（可含发布变量）；空 = 缺省说明。
	CommitMessage string `json:"commit_message,omitempty"`
	// WaitSync 提交后等环境各 K8s 目标上的工作负载（绑定的 workload）跑到新镜像且就绪；否则提交即成功。
	WaitSync bool `json:"wait_sync,omitempty"`
}

// GitOpsCommit 一次发布在配置仓库产生的提交（cicd_release.gitops_commits 的元素为 repo@sha）。
type GitOpsCommit struct {
	Repo string
	SHA  string
	// URL 提交在代码平台上的页面（用例按代码源地址推出；推不出为空）。
	URL string
}

// ParseGitOpsCommit 解析 repo@sha。
func ParseGitOpsCommit(ref string) GitOpsCommit {
	if i := strings.LastIndex(ref, "@"); i >= 0 {
		return GitOpsCommit{Repo: ref[:i], SHA: ref[i+1:]}
	}
	return GitOpsCommit{SHA: ref}
}

// GitOpsFilePreview 发布预览里一个配置文件的改动。
type GitOpsFilePreview struct {
	Repo   string
	Branch string
	Path   string
	// Changed 为假 = 文件已是目标内容，发布时不会产生提交。
	Changed bool
	Lines   []DiffLine
	Added   int
	Removed int
	// Error 读不到 / 改不了的原因（不阻止发起发布，发布时会以同样的原因失败）。
	Error string
}

// ErrSCMConflict 文件在读取之后被别人改过（data 层在乐观并发校验失败时返回；用例重读后重试一次）。
var ErrSCMConflict = stderrors.New("cicd: scm file changed concurrently")

// GitOps 的业务错误。
var (
	ErrGitOpsInvalid      = errors.BadRequest(v1.ErrorReason_CICD_GITOPS_INVALID.String(), "invalid gitops configuration")
	ErrGitOpsConflict     = errors.Conflict(v1.ErrorReason_CICD_GITOPS_CONFLICT.String(), "the configuration file was changed concurrently")
	ErrGitOpsForbidden    = errors.Forbidden(v1.ErrorReason_CICD_GITOPS_FORBIDDEN.String(), "the code source token cannot write to the configuration repository")
	ErrGitOpsFileNotFound = errors.NotFound(v1.ErrorReason_CICD_GITOPS_FILE_NOT_FOUND.String(), "the configuration file or branch does not exist")
)

var (
	gitopsPlaceholder = regexp.MustCompile(`\$\{[A-Za-z_][A-Za-z0-9_]{0,127}\}`)
	gitopsImageName   = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._:/-]{0,254}$`)
)

// ---------------------------------------------------------------------------
// 绑定校验
// ---------------------------------------------------------------------------

// normalizeGitOps 规整并校验 GitOps 绑定：功能开关、代码源存在且启用、仓库 / 分支 / 路径写法安全、各更新方式的必填项、
// 位置授权（gitops_authz.go，先于任何对配置仓库的访问）、分支在代码平台上存在；wait_sync 要求环境有 K8s 目标且给出工作负载。
func (uc *ApplicationUsecase) normalizeGitOps(ctx context.Context, caller gitopsCaller, env *Environment, in *AppEnvInput) error {
	if uc.d.Settings != nil {
		if err := requireFeature(ctx, uc.d.Settings, cc.FeatureGitOps); err != nil {
			return err
		}
	}
	g := in.Config.GitOps
	if g == nil {
		return detail(ErrGitOpsInvalid, "gitops settings are required")
	}
	out := &GitOpsDeploy{
		ScmSourceID: strings.TrimSpace(g.ScmSourceID), Repo: strings.Trim(strings.TrimSpace(g.Repo), "/"), Branch: strings.TrimSpace(g.Branch),
		Path: strings.Trim(strings.TrimSpace(g.Path), "/"), Kind: g.Kind, WaitSync: g.WaitSync,
		CommitMessage: strings.TrimSpace(strings.ReplaceAll(g.CommitMessage, "\r", "")),
	}
	switch {
	case !idgen.IsUUID(out.ScmSourceID):
		return detail(ErrGitOpsInvalid, "the code source of the configuration repository is required")
	case !cc.ValidRepoPath(out.Repo):
		return detail(ErrGitOpsInvalid, "repo must look like group/project")
	case !cc.ValidRef(out.Branch):
		return detail(ErrGitOpsInvalid, "invalid branch")
	case !cc.ValidSubdir(gitopsPlaceholder.ReplaceAllString(out.Path, "x")) || out.Path == "":
		return detail(ErrGitOpsInvalid, "path must be a file path inside the repository (placeholders like ${ENV} are allowed)")
	case utf8.RuneCountInString(out.CommitMessage) > gitopsMaxMessage || strings.ContainsFunc(out.CommitMessage, func(r rune) bool { return unicode.IsControl(r) && r != '\n' }):
		return detail(ErrGitOpsInvalid, "commit_message must be at most %d characters without control characters", gitopsMaxMessage)
	}
	switch out.Kind {
	case cc.GitOpsKustomize:
		out.ImageName, out.Pin = strings.TrimSpace(g.ImageName), g.Pin
		if out.ImageName != "" && !gitopsImageName.MatchString(out.ImageName) {
			return detail(ErrGitOpsInvalid, "image_name is not a valid image name")
		}
		if out.Pin != "" && out.Pin != GitOpsPinDigest && out.Pin != GitOpsPinTag {
			return detail(ErrGitOpsInvalid, "pin must be digest or tag")
		}
	case cc.GitOpsYAMLPath:
		out.Key, out.ValueFormat, out.Doc = strings.TrimSpace(g.Key), firstNonEmpty(g.ValueFormat, GitOpsValueImage), g.Doc
		switch {
		case !validGitOpsKey(out.Key):
			return detail(ErrGitOpsInvalid, "key must be a dot path to a scalar, e.g. spec.template.spec.containers.0.image")
		case out.ValueFormat != GitOpsValueImage && out.ValueFormat != GitOpsValueTag && out.ValueFormat != GitOpsValueDigest:
			return detail(ErrGitOpsInvalid, "value_format must be image, tag or digest")
		case out.Doc < 0 || out.Doc > gitopsMaxDoc:
			return detail(ErrGitOpsInvalid, "doc must be between 0 and %d", gitopsMaxDoc)
		}
	case cc.GitOpsHelmValue:
		out.ImageKey, out.TagKey = strings.TrimSpace(g.ImageKey), strings.TrimSpace(g.TagKey)
		switch {
		case (out.ImageKey == "") == (out.TagKey == ""):
			return detail(ErrGitOpsInvalid, "set exactly one of image_key (mapping holding repository / tag) or tag_key (single key holding the tag)")
		case !validGitOpsKey(out.ImageKey + out.TagKey):
			return detail(ErrGitOpsInvalid, "image_key / tag_key must be a dot path, e.g. image or app.image.tag")
		}
	default:
		return detail(ErrGitOpsInvalid, "kind must be kustomize, yaml_path or helm_value")
	}
	if !hasK8sTarget(env.Targets) {
		// 文件路径按目标展开、提交在部署目标上进行：没有 K8s 目标的环境什么都不会提交。
		return detail(ErrGitOpsInvalid, "environment %s has no kubernetes target", env.Name)
	}
	cfg := DeployConfig{GitOps: out}
	if out.WaitSync {
		w := in.Config.Workload
		if w == nil {
			return detail(ErrGitOpsInvalid, "wait_sync needs the workload to watch")
		}
		ref := WorkloadRef{Kind: strings.TrimSpace(w.Kind), Name: strings.TrimSpace(w.Name), Container: strings.TrimSpace(w.Container)}
		switch ref.Kind {
		case "Deployment", "StatefulSet", "DaemonSet":
		default:
			return detail(ErrGitOpsInvalid, "workload kind must be Deployment, StatefulSet or DaemonSet")
		}
		cfg.Workload = &ref
	}
	if err := uc.authorizeGitOps(ctx, caller, out, in.Variables); err != nil {
		return err
	}
	// 代码源：与应用自己的代码源同一口径（存在即可用），另要求启用；分支须已存在。
	src, client, err := uc.d.Integration.Client(ctx, out.ScmSourceID)
	switch {
	case errorsIs(err, ErrSCMNotFound):
		return detail(ErrGitOpsInvalid, "the code source of the configuration repository does not exist")
	case err != nil:
		return err
	case !src.Enabled:
		return detail(ErrGitOpsInvalid, "code source %s is disabled", src.Name)
	}
	if _, err := client.ResolveRef(ctx, out.Repo, out.Branch); err != nil {
		return detail(ErrGitOpsInvalid, "branch %s of %s is not accessible: %s", out.Branch, out.Repo, Message(err))
	}
	in.Config = cfg
	return nil
}

func hasK8sTarget(targets []DeployTarget) bool {
	for _, t := range targets {
		if t.Kind != cc.TargetKindHost {
			return true
		}
	}
	return false
}

// gitopsPath 展开文件路径里的变量并复核（变量值来自环境 / 绑定，可能带入 .. 或绝对路径）。
func gitopsPath(g *GitOpsDeploy, vars map[string]string, namespace string) (string, error) {
	local := make(map[string]string, len(vars)+1)
	for k, v := range vars {
		local[k] = v
	}
	local["NAMESPACE"] = namespace
	p := strings.Trim(cc.Expand(g.Path, local), "/")
	if p == "" || strings.Contains(p, "${") || !cc.ValidSubdir(p) {
		return "", detail(ErrGitOpsInvalid, "path %q does not expand to a valid file path", g.Path)
	}
	return p, nil
}

// ---------------------------------------------------------------------------
// 提交
// ---------------------------------------------------------------------------

// gitopsClient 取配置仓库的客户端；代码源已删除 / 停用时拒绝。
func gitopsClient(ctx context.Context, integration *IntegrationUsecase, g *GitOpsDeploy) (*ScmSource, SCMClient, error) {
	src, client, err := integration.Client(ctx, g.ScmSourceID)
	switch {
	case errorsIs(err, ErrSCMNotFound):
		return nil, nil, detail(ErrGitOpsInvalid, "the code source of the configuration repository no longer exists")
	case err != nil:
		return nil, nil, err
	case !src.Enabled:
		return nil, nil, detail(ErrGitOpsInvalid, "code source %s is disabled", src.Name)
	}
	return src, client, nil
}

// gitopsSCMError 把代码平台的错误换算成业务错误（说明里只有仓库 / 分支 / 路径，不含文件内容与令牌）。
func gitopsSCMError(err error, g *GitOpsDeploy, path string) error {
	switch {
	case stderrors.Is(err, ErrSCMConflict):
		return detail(ErrGitOpsConflict, "%s on branch %s of %s keeps changing while being updated; retry the release", path, g.Branch, g.Repo)
	case stderrors.Is(err, ErrSCMForbidden):
		return detail(ErrGitOpsForbidden, "the code source token cannot write %s on branch %s of %s (check the token scope and branch protection)", path, g.Branch, g.Repo)
	case stderrors.Is(err, ErrFileNotFound):
		return detail(ErrGitOpsFileNotFound, "%s does not exist on branch %s of %s", path, g.Branch, g.Repo)
	}
	return err
}

// commitGitOps 把镜像写进配置仓库的一个文件：读（带版本标记）→ 改 → 带版本标记提交；文件被并发修改时重读重试一次。
// 文件已是目标内容时不提交（changed 为假、提交号为空）——重投 / 重试因此幂等；此时分支的头提交可能是别人不相干的
// 提交，不能当成本次发布的提交返回。
func commitGitOps(ctx context.Context, client SCMClient, g *GitOpsDeploy, path, image, message string) (string, bool, error) {
	for attempt := 0; ; attempt++ {
		content, rev, err := client.GetFileRev(ctx, g.Repo, g.Branch, path)
		if err != nil {
			return "", false, gitopsSCMError(err, g, path)
		}
		out, changed, err := editGitOpsFile(content, g, image)
		if err != nil {
			return "", false, err
		}
		if !changed {
			return "", false, nil
		}
		sha, err := client.CommitFile(ctx, g.Repo, g.Branch, path, out, message, rev)
		if err == nil {
			return sha, true, nil
		}
		if !stderrors.Is(err, ErrSCMConflict) || attempt > 0 {
			return "", false, gitopsSCMError(err, g, path)
		}
	}
}

// gitopsCommitMessage 提交说明：模板（或缺省说明）展开变量，末尾加 Released-by 尾注（发布人的显示名，不写邮箱）。
func gitopsCommitMessage(g *GitOpsDeploy, rel *Release, vars map[string]string, actorName string) string {
	verb := "deploy"
	if rel.Kind == cc.ReleaseRollback {
		verb = "rollback"
	}
	msg := fmt.Sprintf("%s(%s): %s → %s [reborn release %s]", verb, vars["APP"], vars["VERSION"], vars["ENV"], rel.ID)
	if g.CommitMessage != "" {
		msg = truncateRunes(cc.Expand(g.CommitMessage, vars), 2*gitopsMaxMessage)
	}
	clean := func(s string, keepNewline bool) string {
		return strings.TrimSpace(strings.Map(func(r rune) rune {
			if unicode.IsControl(r) && (r != '\n' || !keepNewline) {
				return -1
			}
			return r
		}, s))
	}
	return clean(msg, true) + "\n\nReleased-by: " + firstNonEmpty(truncateRunes(clean(actorName, false), 100), "unknown")
}

// applyGitOps 部署方式 6 对一个目标的「写」：把镜像提交到该目标对应的配置文件。同一发布里前面的目标已展开到同一个
// 文件时跳过（那个目标已提交过）；重试靠 commitGitOps 的「无变化不提交」幂等。
func (uc *PlatformUsecase) applyGitOps(ctx context.Context, rel *Release, app *Application, idx int, t DeployTarget) (*DeployResult, error) {
	g := rel.Config.Deploy.GitOps
	if g == nil {
		return nil, detail(ErrReleaseInvalid, "gitops deployment is not configured for this environment")
	}
	vars, err := uc.releaseVars(ctx, rel, app)
	if err != nil {
		return nil, err
	}
	path, err := gitopsPath(g, vars, t.Namespace)
	if err != nil {
		return nil, err
	}
	for i := 0; i < idx && i < len(rel.Config.Targets); i++ {
		prev := rel.Config.Targets[i]
		if p, err := gitopsPath(g, vars, prev.Namespace); prev.Kind != cc.TargetKindHost && err == nil && p == path {
			return &DeployResult{}, nil
		}
	}
	_, client, err := gitopsClient(ctx, uc.d.Integration, g)
	if err != nil {
		return nil, err
	}
	names, _ := uc.d.Releases.d.Dir.UserNames(ctx, []string{rel.Actor})
	sha, changed, err := commitGitOps(ctx, client, g, path, rel.Config.Image, gitopsCommitMessage(g, rel, vars, names[rel.Actor]))
	if err != nil {
		return nil, err
	}
	if !changed {
		// 没有产生提交：不往发布上记提交号（分支头可能是别人的提交），只在作业输出里说明。
		return &DeployResult{Note: fmt.Sprintf("%s 已是目标内容，未产生提交", path)}, nil
	}
	if err := uc.d.Txs.WithinTx(ctx, func(tx Tx) error {
		return uc.d.Releases.d.Repo.AddGitOpsCommitTx(ctx, tx, rel.ID, g.Repo+"@"+sha)
	}); err != nil {
		// 提交已在配置仓库里，不因记账失败重做；记日志，发布继续。
		uc.d.Log.WarnContext(ctx, "cicd: record gitops commit failed", "release_id", rel.ID, "repo", g.Repo, "sha", sha, "error", err)
	}
	return &DeployResult{Changed: true}, nil
}

// ---------------------------------------------------------------------------
// 观察：等 GitOps 控制器把提交同步到集群
// ---------------------------------------------------------------------------

// gitopsObserveFactor GitOps 的同步循环比直接写集群慢：等待上限的缺省值取就绪观察缺省值的这么多倍。
const gitopsObserveFactor = 2

// gitopsImageSynced 集群里的镜像是否已是发布的镜像：两边都带摘要按摘要比；配置文件只写了标签时集群里的引用
// 不带摘要，去掉摘要后按仓库与标签比。
func gitopsImageSynced(expected, actual string) bool {
	if SameImage(expected, actual) {
		return true
	}
	if actual == "" || (imageDigest(expected) != "" && imageDigest(actual) != "") {
		return false
	}
	strip := func(ref string) string {
		ref, _, _ = strings.Cut(strings.TrimSpace(ref), "@")
		return normalizeImage(ref)
	}
	return strip(expected) == strip(actual)
}

// observeGitOps 部署方式 6 的就绪观察：wait_sync 关闭时提交即成功；开启时轮询各 K8s 目标上的工作负载，直到镜像
// 已是发布的镜像且就绪，超时则失败并指出哪些目标还在跑哪个镜像。只读集群（以发布人身份）。
func (uc *PlatformUsecase) observeGitOps(ctx context.Context, rel *Release, j *Job) (workq.Finisher, error) {
	g := rel.Config.Deploy.GitOps
	if g == nil || !g.WaitSync || rel.Config.Deploy.Workload == nil {
		return uc.done(j, map[string]string{"note": "已提交到配置仓库，不等待集群同步"}), nil
	}
	timeout := cc.DefaultObserveS * gitopsObserveFactor
	if v, err := strconv.Atoi(strings.TrimSpace(j.Spec.With["timeout"])); err == nil && v > 0 {
		timeout = int32(v) //nolint:gosec // 配置里的秒数
	}
	ref := *rel.Config.Deploy.Workload
	if ref.Name == "" {
		app, err := uc.d.Apps.Get(ctx, rel.AppID)
		if err != nil {
			return nil, err
		}
		ref.Name = app.Name
	}
	var pending []string
	observed := 0
	for _, t := range rel.Config.Targets {
		if t.Kind == cc.TargetKindHost {
			continue
		}
		observed++
		info, err := uc.d.Deployer.Workload(ctx, rel.Actor, t.ClusterID, t.Namespace, ref)
		switch {
		case stderrors.Is(err, ErrWorkloadNotFound):
			// 首次同步时工作负载可能还没被控制器创建出来：继续等。
			pending = append(pending, fmt.Sprintf("%s：工作负载 %s/%s 尚不存在", t.Namespace, ref.Kind, ref.Name))
			continue
		case err != nil && Rejected(err):
			return uc.fail(j, cc.FailureConfig, fmt.Sprintf("%s：%s", t.Namespace, Message(err))), nil
		case err != nil:
			return nil, err
		}
		if image := containerImage(info.Containers, ref.Container); !gitopsImageSynced(rel.Config.Image, image) {
			pending = append(pending, fmt.Sprintf("%s：仍在运行 %s", t.Namespace, firstNonEmpty(image, "（未知镜像）")))
			continue
		}
		h, err := uc.d.Deployer.Health(ctx, rel.Actor, t.ClusterID, t.Namespace, ref)
		if err != nil {
			if stderrors.Is(err, ErrWorkloadNotFound) || Rejected(err) {
				return uc.fail(j, cc.FailureConfig, fmt.Sprintf("%s：%s", t.Namespace, Message(err))), nil
			}
			return nil, err
		}
		if h.Desired < 0 || h.Ready < h.Desired || h.Updated < h.Desired || h.Available < h.Desired {
			pending = append(pending, fmt.Sprintf("%s：镜像已同步，就绪 %d/%d，已更新 %d，%s", t.Namespace, h.Ready, h.Desired, h.Updated, firstNonEmpty(h.Message, "等待中")))
		}
	}
	if len(pending) == 0 {
		return uc.done(j, map[string]string{"observed": strconv.Itoa(observed)}), nil
	}
	start := j.CreateTime
	if j.StartTime != nil {
		start = *j.StartTime
	}
	if uc.d.Clock().Sub(start) > time.Duration(timeout)*time.Second {
		return uc.fail(j, cc.FailureUser, fmt.Sprintf("集群未在 %d 秒内同步到新镜像：%s", timeout, strings.Join(pending, "；"))), nil
	}
	return nil, uc.wait(ctx, j, "", map[string]string{"pending": truncateRunes(strings.Join(pending, "；"), 1024)}, pollHealth)
}

// ---------------------------------------------------------------------------
// 发布用例侧：发起前检查、预览、提交链接
// ---------------------------------------------------------------------------

// checkGitOps 发起 / 预览前的检查（非 GitOps 方式直接通过）：功能开关只拦新的发布（回滚与应用配置不受影响）；
// 环境须有 K8s 目标，否则部署作业没有目标可走、什么都不会提交。
func (uc *ReleaseUsecase) checkGitOps(ctx context.Context, kind int32, cfg *ReleaseConfig) error {
	if cfg.Method != cc.DeployGitOps {
		return nil
	}
	if cfg.Deploy.GitOps == nil {
		return detail(ErrReleaseInvalid, "gitops deployment is not configured for this environment")
	}
	if kind == cc.ReleaseDeploy && uc.d.Settings != nil {
		if err := requireFeature(ctx, uc.d.Settings, cc.FeatureGitOps); err != nil {
			return err
		}
	}
	if !hasK8sTarget(cfg.Targets) {
		return detail(ErrReleaseInvalid, "the environment has no kubernetes target; a gitops release commits once per target file")
	}
	return nil
}

// previewGitOps 预览：每个目标标出它对应的配置文件，每个不同的文件给出一份改动（读取与编辑失败记在该文件的 Error 上）。
// 不写任何东西；GitOps 不直接写集群，目标上的「集群要求变更审批」不适用。
func (uc *ReleaseUsecase) previewGitOps(ctx context.Context, p *plan, actor string, out *ReleasePreview) {
	g := p.config.Deploy.GitOps
	if g == nil {
		return
	}
	vars := map[string]string{"IMAGE": p.config.Image, "VERSION": p.version.Name, "APP": p.app.Name, "ENV": p.env.Name, "PROJECT": p.project.Code, "COMMIT": p.version.CommitSHA}
	for k, v := range p.config.Variables {
		vars[k] = v
	}
	_, client, clientErr := gitopsClient(ctx, uc.d.Integration, g)
	seen := map[string]bool{}
	for i := range out.Targets {
		tp := &out.Targets[i]
		if tp.Target.Kind == cc.TargetKindHost {
			continue
		}
		tp.ApprovalRequired = false
		path, err := gitopsPath(g, vars, tp.Target.Namespace)
		if err != nil {
			tp.Error = Message(err)
			continue
		}
		tp.Workload = "GitOps/" + g.Repo + "@" + g.Branch + ":" + path
		if ref := p.config.Deploy.Workload; ref != nil {
			w := *ref
			w.Name = firstNonEmpty(w.Name, p.app.Name)
			if info, err := uc.d.Deployer.Workload(ctx, actor, tp.Target.ClusterID, tp.Target.Namespace, w); err == nil {
				tp.CurrentImage = containerImage(info.Containers, w.Container)
			}
		}
		if seen[path] {
			continue
		}
		seen[path] = true
		fp := GitOpsFilePreview{Repo: g.Repo, Branch: g.Branch, Path: path}
		switch {
		case clientErr != nil:
			fp.Error = Message(clientErr)
		default:
			before, _, err := client.GetFileRev(ctx, g.Repo, g.Branch, path)
			if err != nil {
				fp.Error = Message(gitopsSCMError(err, g, path))
				break
			}
			after, changed, err := editGitOpsFile(before, g, p.config.Image)
			if err != nil {
				fp.Error = Message(err)
				break
			}
			if fp.Changed = changed; changed {
				fp.Lines, fp.Added, fp.Removed = DiffLines(string(before), string(after))
			}
		}
		out.GitOpsFiles = append(out.GitOpsFiles, fp)
	}
}

// gitopsCommitURL 提交在代码平台上的页面：GitLab 为 /-/commit/<sha>，GitHub / Gitea / Gitee 为 /commit/<sha>。
func gitopsCommitURL(src *ScmSource, repo, sha string) string {
	base := strings.TrimRight(src.BaseURL, "/")
	if base == "" || repo == "" || !cc.ValidSHA(sha) {
		return ""
	}
	if src.Kind == cc.SCMGitLab {
		return base + "/" + repo + "/-/commit/" + sha
	}
	return base + "/" + repo + "/commit/" + sha
}

// fillGitOps 给发布的配置仓库提交补上页面链接（代码源已删除则留空）。
func (uc *ReleaseUsecase) fillGitOps(ctx context.Context, items []*Release) {
	sources := map[string]*ScmSource{}
	for _, r := range items {
		g := r.Config.Deploy.GitOps
		if len(r.GitOpsCommits) == 0 || g == nil || uc.d.Integration == nil {
			continue
		}
		src, ok := sources[g.ScmSourceID]
		if !ok {
			src, _ = uc.d.Integration.GetSCM(ctx, g.ScmSourceID)
			sources[g.ScmSourceID] = src
		}
		if src == nil {
			continue
		}
		for i, c := range r.GitOpsCommits {
			r.GitOpsCommits[i].URL = gitopsCommitURL(src, c.Repo, c.SHA)
		}
	}
}
