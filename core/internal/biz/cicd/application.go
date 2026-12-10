package biz

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
	"github.com/lanyulei/reborn/backend/kit/idgen"
	kc "github.com/lanyulei/reborn/backend/kit/k8scontract"
	"github.com/lanyulei/reborn/backend/kit/paging"
)

// ApplicationDeps 应用用例的依赖。
type ApplicationDeps struct {
	Repo         ApplicationRepo
	AppEnvs      AppEnvRepo
	Envs         EnvironmentRepo
	Projects     ProjectRepo
	Versions     VersionRepo
	Releases     ReleaseRepo
	PipelineRepo PipelineRepo
	Pipelines    *PipelineUsecase
	Scopes       *ScopeUsecase
	Dir          Directory
	Integration  *IntegrationUsecase
	Deployer     Deployer
	Perms        Permissions
	Accounts     Accounts
	Clock        Clock
	// Settings 功能开关（表单生成清单）。
	Settings SettingRepo
	// Drifts 漂移检测结果（环境泳道展示）。
	Drifts DriftRepo
}

// ApplicationUsecase 应用：接入向导（识别仓库、建主流水线、绑定环境、创建 webhook）、环境泳道、版本。
type ApplicationUsecase struct {
	d ApplicationDeps
}

// NewApplicationUsecase new an ApplicationUsecase.
func NewApplicationUsecase(d ApplicationDeps) *ApplicationUsecase {
	if d.Clock == nil {
		d.Clock = time.Now
	}
	return &ApplicationUsecase{d: d}
}

// List 分页查询应用（按数据范围）。
func (uc *ApplicationUsecase) List(ctx context.Context, userID string, filter ApplicationFilter, mine bool, page, pageSize int64) ([]*Application, int64, error) {
	page, pageSize = paging.Normalize(page, pageSize)
	access, err := uc.d.Scopes.Resolve(ctx, userID)
	if err != nil {
		return nil, 0, err
	}
	ids, ok := VisibleProjectIDs(access, filter.ProjectID)
	if !ok || (ids != nil && len(ids) == 0) {
		return nil, 0, nil
	}
	filter.ProjectIDs = ids
	filter.Keyword = strings.TrimSpace(filter.Keyword)
	if mine {
		filter.Owner = userID
	}
	items, total, err := uc.d.Repo.List(ctx, filter, page, pageSize)
	if err != nil {
		return nil, 0, err
	}
	uc.fill(ctx, items)
	return items, total, nil
}

// Get 应用详情与环境泳道（须项目查看档）。
func (uc *ApplicationUsecase) Get(ctx context.Context, userID, id string) (*Application, []*AppEnvView, error) {
	app, err := uc.d.Repo.Get(ctx, id)
	if err != nil {
		return nil, nil, err
	}
	if _, err := uc.d.Scopes.Require(ctx, userID, app.ProjectID, cc.LevelView); err != nil {
		if errorsIs(err, ErrProjectNotFound) {
			return nil, nil, ErrAppNotFound
		}
		return nil, nil, err
	}
	uc.fill(ctx, []*Application{app})
	views, err := uc.EnvViews(ctx, app)
	if err != nil {
		return nil, nil, err
	}
	return app, views, nil
}

// fill 填显示名。
func (uc *ApplicationUsecase) fill(ctx context.Context, items []*Application) {
	if len(items) == 0 {
		return
	}
	var users, projects []string
	for _, a := range items {
		users = append(users, a.Owner)
		projects = append(projects, a.ProjectID)
	}
	userNames, _ := uc.d.Dir.UserNames(ctx, users)
	projectNames, _ := uc.d.Projects.Names(ctx, projects)
	// 代码源 / 镜像仓库数量很少：各查一次建名字表，不按行查。
	scmNames, regNames := map[string]string{}, map[string]string{}
	if srcs, err := uc.d.Integration.ListSCM(ctx, ""); err == nil {
		for _, s := range srcs {
			scmNames[s.ID] = s.Name
		}
	}
	if regs, err := uc.d.Integration.ListRegistries(ctx, ""); err == nil {
		for _, r := range regs {
			regNames[r.ID] = r.Name
		}
	}
	for _, a := range items {
		a.OwnerName = userNames[a.Owner]
		a.ProjectName = projectNames[a.ProjectID]
		a.ScmSourceName = scmNames[a.ScmSourceID]
		a.RegistryName = regNames[a.RegistryID]
	}
}

// EnvViews 环境泳道：项目的全部环境 + 本应用的绑定 + 当前 / 进行中的发布 + 渲染后的目标。
func (uc *ApplicationUsecase) EnvViews(ctx context.Context, app *Application) ([]*AppEnvView, error) {
	project, err := uc.d.Projects.Get(ctx, app.ProjectID)
	if err != nil {
		return nil, err
	}
	envs, err := uc.d.Envs.List(ctx, app.ProjectID)
	if err != nil {
		return nil, err
	}
	bindings, err := uc.d.AppEnvs.List(ctx, app.ID)
	if err != nil {
		return nil, err
	}
	byEnv := make(map[string]*AppEnv, len(bindings))
	for _, b := range bindings {
		byEnv[b.EnvID] = b
	}
	current, err := uc.d.Releases.Current(ctx, app.ID)
	if err != nil {
		return nil, err
	}
	active, err := uc.d.Releases.Active(ctx, app.ID)
	if err != nil {
		return nil, err
	}
	var clusterIDs, userIDs, versionIDs []string
	for _, e := range envs {
		for _, t := range e.Targets {
			clusterIDs = append(clusterIDs, t.ClusterID)
		}
		if e.LockUser != "" {
			userIDs = append(userIDs, e.LockUser)
		}
	}
	for _, m := range []map[string]*Release{current, active} {
		for _, r := range m {
			userIDs = append(userIDs, r.Actor)
			versionIDs = append(versionIDs, r.VersionID)
		}
	}
	clusterNames, _ := uc.d.Deployer.ClusterNames(ctx, clusterIDs)
	userNames, _ := uc.d.Dir.UserNames(ctx, userIDs)
	versionNames, _ := uc.d.Versions.Names(ctx, versionIDs)
	drifts, _ := uc.d.Drifts.ByApp(ctx, app.ID)
	brief := func(r *Release) *ReleaseBrief {
		if r == nil {
			return nil
		}
		r.ActorName = userNames[r.Actor]
		r.VersionName = versionNames[r.VersionID]
		return r.Brief()
	}
	out := make([]*AppEnvView, 0, len(envs))
	for _, e := range envs {
		e.LockUserName = userNames[e.LockUser]
		v := &AppEnvView{Env: e, Binding: byEnv[e.ID], Current: brief(current[e.ID]), Active: brief(active[e.ID]), Drift: drifts[e.ID]}
		for _, t := range e.Targets {
			rendered := t
			rendered.Namespace = RenderNamespace(t.Namespace, project, e, app)
			rendered.ClusterName = clusterNames[t.ClusterID]
			v.Targets = append(v.Targets, rendered)
		}
		out = append(out, v)
	}
	return out, nil
}

// ---------------------------------------------------------------------------
// 接入
// ---------------------------------------------------------------------------

// CreateApplicationInput 接入向导的入参。
type CreateApplicationInput struct {
	App              ApplicationInput
	Template         string
	TemplateParams   map[string]string
	PipelineYAML     string
	RepoPipelinePath string
	Envs             []AppEnvBinding
	RunNow           bool
}

// AppEnvBinding 接入时的一条环境绑定。
type AppEnvBinding struct {
	EnvID string
	Spec  AppEnvInput
}

// CreateResult 接入结果。
type CreateResult struct {
	App         *Application
	RunID       string
	WebhookHint string
}

// normalize 规整并校验应用内容；负责人须能运行流水线；代码源与镜像仓库须存在。
func (uc *ApplicationUsecase) normalize(ctx context.Context, userID string, in *ApplicationInput) error {
	in.Name = strings.ToLower(strings.TrimSpace(in.Name))
	in.Repo = strings.Trim(strings.TrimSpace(in.Repo), "/")
	in.DefaultBranch = strings.TrimSpace(in.DefaultBranch)
	in.Subdir = strings.Trim(strings.TrimSpace(in.Subdir), "/")
	in.ImageRepo = strings.Trim(strings.TrimSpace(in.ImageRepo), "/")
	in.Description = strings.TrimSpace(in.Description)
	in.Owner = strings.TrimSpace(in.Owner)
	if in.Owner == "" {
		in.Owner = userID
	}
	if in.DefaultBranch == "" {
		in.DefaultBranch = "main"
	}
	switch {
	case !cc.ValidName(in.Name) || strings.Contains(in.Name, "_"):
		return detail(ErrAppInvalid, "name must be 1-64 lowercase letters, digits or hyphens, starting with a letter")
	case !cc.ValidAppKind(in.Kind):
		return detail(ErrAppInvalid, "unknown application kind")
	case !idgen.IsUUID(in.ScmSourceID):
		return detail(ErrAppInvalid, "scm source is required")
	case !cc.ValidRepoPath(in.Repo):
		return detail(ErrAppInvalid, "repo must look like group/project")
	case !cc.ValidRef(in.DefaultBranch):
		return detail(ErrAppInvalid, "invalid default branch")
	case !cc.ValidSubdir(in.Subdir):
		return detail(ErrAppInvalid, "invalid subdir")
	case in.ImageRepo != "" && !cc.ValidImage(in.ImageRepo):
		return detail(ErrAppInvalid, "image_repo must be a valid image path (no registry host, no tag)")
	case in.CmdbCIID != "" && !idgen.IsUUID(in.CmdbCIID):
		return detail(ErrAppInvalid, "invalid cmdb ci")
	}
	if err := validateVarNames(in.Variables, ErrAppInvalid); err != nil {
		return detail(ErrAppInvalid, "%s", Message(err))
	}
	if _, err := uc.d.Integration.GetSCM(ctx, in.ScmSourceID); err != nil {
		if errorsIs(err, ErrSCMNotFound) {
			return detail(ErrAppInvalid, "scm source does not exist")
		}
		return err
	}
	if in.RegistryID != "" {
		if _, err := uc.d.Integration.GetRegistry(ctx, in.RegistryID); err != nil {
			if errorsIs(err, ErrRegistryNotFound) {
				return detail(ErrAppInvalid, "registry does not exist")
			}
			return err
		}
	}
	active, err := uc.d.Accounts.Active(ctx, in.Owner)
	if err != nil || !active {
		return detail(ErrAppInvalid, "the owner is not an active user")
	}
	ok, err := uc.d.Perms.CanRun(ctx, in.Owner)
	if err != nil {
		return err
	}
	if !ok {
		return detail(ErrForbidden, "the owner has no permission to run pipelines")
	}
	return nil
}

// normalizeProtectedTags 规整并校验受保护标签规则；不涉及这一项时返回 (false, nil)。改它须项目管理档：这是「哪些标签
// 拿得到受保护凭据」的边界，不随应用的日常编辑权（开发档 / 负责人）下放。
//
// cur 是应用当前的规则（新建时为 nil）。提交的规则与当前一致不算修改：编辑页把读到的应用内容原样带回时，没有管理档的
// 负责人 / 开发档照常能保存别的字段。
func (uc *ApplicationUsecase) normalizeProtectedTags(ctx context.Context, userID, projectID string, in *ApplicationInput, cur *[]string) (bool, error) {
	if in.ProtectedTags == nil && !in.ClearProtectedTags {
		return false, nil
	}
	if in.ProtectedTags != nil && in.ClearProtectedTags {
		return false, detail(ErrAppInvalid, "protected_tags and clear_protected_tags cannot be set together")
	}
	if in.ProtectedTags == nil {
		if cur == nil {
			return false, nil
		}
		if _, err := uc.d.Scopes.Require(ctx, userID, projectID, cc.LevelAdmin); err != nil {
			return false, err
		}
		return true, nil
	}
	if len(*in.ProtectedTags) > cc.MaxProtectedTagPatterns {
		return false, detail(ErrAppInvalid, "at most %d protected tag patterns", cc.MaxProtectedTagPatterns)
	}
	out := make([]string, 0, len(*in.ProtectedTags))
	for _, p := range *in.ProtectedTags {
		p = strings.TrimSpace(p)
		if p == "" || len(p) > 128 || strings.ContainsAny(p, " \t\r\n") || strings.HasPrefix(p, "-") {
			return false, detail(ErrAppInvalid, "invalid protected tag pattern %q", p)
		}
		if !slices.Contains(out, p) {
			out = append(out, p)
		}
	}
	in.ProtectedTags = &out
	if cur != nil && slices.Equal(*cur, out) {
		return false, nil
	}
	if _, err := uc.d.Scopes.Require(ctx, userID, projectID, cc.LevelAdmin); err != nil {
		return false, err
	}
	return true, nil
}

// Create 接入应用。流程：校验 → 读仓库信息 → 建应用 → 建主流水线 → 绑定环境 → 创建 webhook → （可选）立即运行。
// 后面几步任一失败不回滚已建的应用（用户可在设置里补），错误原样返回给向导展示。
func (uc *ApplicationUsecase) Create(ctx context.Context, userID string, in CreateApplicationInput) (*CreateResult, error) {
	if _, err := uc.d.Scopes.Require(ctx, userID, in.App.ProjectID, cc.LevelDevelop); err != nil {
		return nil, err
	}
	if err := uc.normalize(ctx, userID, &in.App); err != nil {
		return nil, err
	}
	setTags, err := uc.normalizeProtectedTags(ctx, userID, in.App.ProjectID, &in.App, nil)
	if err != nil {
		return nil, err
	}
	sources := 0
	for _, s := range []string{in.Template, in.PipelineYAML, in.RepoPipelinePath} {
		if strings.TrimSpace(s) != "" {
			sources++
		}
	}
	if sources > 1 {
		return nil, detail(ErrAppInvalid, "choose one of template, pipeline_yaml or repo_pipeline_path")
	}
	if in.Template != "" && TemplateByKey(in.Template) == nil {
		return nil, detail(ErrAppInvalid, "unknown template %q", in.Template)
	}
	draft := &Application{ProjectID: in.App.ProjectID, Kind: in.App.Kind, ScmSourceID: in.App.ScmSourceID, Repo: in.App.Repo}
	for i := range in.Envs {
		if err := uc.normalizeBinding(ctx, userID, draft, nil, in.Envs[i].EnvID, &in.Envs[i].Spec); err != nil {
			return nil, err
		}
	}
	_, client, err := uc.d.Integration.Client(ctx, in.App.ScmSourceID)
	if err != nil {
		return nil, err
	}
	info, err := client.RepoInfo(ctx, in.App.Repo)
	if err != nil {
		return nil, detail(ErrAppInvalid, "repository %s is not accessible: %s", in.App.Repo, Message(err))
	}
	id, err := idgen.NewID()
	if err != nil {
		return nil, err
	}
	app := &Application{
		ID: id, ProjectID: in.App.ProjectID, Name: in.App.Name, Kind: in.App.Kind, ScmSourceID: in.App.ScmSourceID, Repo: in.App.Repo,
		RepoURL: info.URL, DefaultBranch: in.App.DefaultBranch, Subdir: in.App.Subdir, Owner: in.App.Owner, CmdbCIID: in.App.CmdbCIID,
		RegistryID: in.App.RegistryID, ImageRepo: in.App.ImageRepo, Variables: in.App.Variables, WebhookState: WebhookPending,
		Enabled: in.App.Enabled, Description: in.App.Description,
	}
	if err := uc.d.Repo.Create(ctx, app, userID); err != nil {
		return nil, err
	}
	if setTags {
		if err := uc.d.Repo.SetProtectedTags(ctx, app.ID, in.App.ProtectedTags, userID); err != nil {
			return nil, err
		}
		app.ProtectedTags = in.App.ProtectedTags
	}
	// 主流水线。
	var mainID string
	switch {
	case in.Template != "":
		yamlText, _, ref, err := uc.d.Pipelines.RenderTemplate(ctx, "", app.ProjectID, in.Template, in.TemplateParams)
		if err != nil {
			return nil, err
		}
		p, err := uc.d.Pipelines.Create(ctx, userID, PipelineInput{
			ProjectID: app.ProjectID, AppID: app.ID, Name: app.Name, Source: cc.SourcePlatform, YAML: yamlText, Owner: app.Owner, Enabled: true, IsMain: true,
			Description: "由模板「" + ref + "」创建", TemplateRef: ref, TemplateParams: in.TemplateParams,
		})
		if err != nil {
			return nil, err
		}
		mainID = p.ID
	case in.PipelineYAML != "":
		p, err := uc.d.Pipelines.Create(ctx, userID, PipelineInput{
			ProjectID: app.ProjectID, AppID: app.ID, Name: app.Name, Source: cc.SourcePlatform, YAML: in.PipelineYAML, Owner: app.Owner, Enabled: true, IsMain: true,
		})
		if err != nil {
			return nil, err
		}
		mainID = p.ID
	case in.RepoPipelinePath != "":
		p, err := uc.d.Pipelines.Create(ctx, userID, PipelineInput{
			ProjectID: app.ProjectID, AppID: app.ID, Name: app.Name, Source: cc.SourceRepo, RepoPath: in.RepoPipelinePath, Owner: app.Owner, Enabled: true, IsMain: true,
		})
		if err != nil {
			return nil, err
		}
		mainID = p.ID
	}
	for _, b := range in.Envs {
		if err := uc.d.AppEnvs.Put(ctx, &AppEnv{AppID: app.ID, EnvID: b.EnvID, Method: b.Spec.Method, Config: b.Spec.Config, Variables: b.Spec.Variables}, userID); err != nil {
			return nil, err
		}
	}
	result := &CreateResult{}
	// webhook：令牌权限不足时给出手动配置说明。
	hint, state := uc.createWebhook(ctx, client, app)
	_ = uc.d.Repo.SetWebhookState(ctx, app.ID, state)
	result.WebhookHint = hint
	if in.RunNow && mainID != "" {
		run, err := uc.d.Pipelines.Run(ctx, userID, mainID, app.DefaultBranch, nil)
		if err != nil {
			return nil, err
		}
		result.RunID = run.ID
	}
	created, err := uc.d.Repo.Get(ctx, app.ID)
	if err != nil {
		return nil, err
	}
	uc.fill(ctx, []*Application{created})
	result.App = created
	return result, nil
}

// createWebhook 在仓库上创建 webhook；返回手动配置提示与状态。
func (uc *ApplicationUsecase) createWebhook(ctx context.Context, client SCMClient, app *Application) (hint, state string) {
	secret, err := uc.d.Integration.WebhookSecret(ctx, app.ScmSourceID)
	if err != nil || secret == "" {
		return "无法读取代码源的 webhook 密钥，请在代码源上重新设置后手动配置 webhook", WebhookFailed
	}
	url := uc.d.Integration.WebhookURL(app.ScmSourceID)
	if err := client.CreateWebhook(ctx, app.Repo, url, secret); err != nil {
		if errors.Is(err, ErrSCMForbidden) {
			return fmt.Sprintf("代码源令牌没有仓库管理权限，请在仓库设置里手动添加 webhook：地址 %s，密钥见代码源配置，事件：推送、标签、合并请求、评论", url), WebhookManual
		}
		return fmt.Sprintf("创建 webhook 失败（%s），可在仓库设置里手动添加：地址 %s", Message(err), url), WebhookFailed
	}
	return "", WebhookOK
}

// Update 编辑应用（代码源与仓库不可改；须项目开发档，或应用负责人）。
func (uc *ApplicationUsecase) Update(ctx context.Context, userID, id string, in ApplicationInput, version int32) (*Application, error) {
	cur, err := uc.d.Repo.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	if err := uc.requireEdit(ctx, userID, cur); err != nil {
		return nil, err
	}
	in.ProjectID, in.ScmSourceID, in.Repo = cur.ProjectID, cur.ScmSourceID, cur.Repo
	if err := uc.normalize(ctx, userID, &in); err != nil {
		return nil, err
	}
	setTags, err := uc.normalizeProtectedTags(ctx, userID, cur.ProjectID, &in, cur.ProtectedTags)
	if err != nil {
		return nil, err
	}
	a := &Application{
		ID: id, ProjectID: cur.ProjectID, Name: in.Name, Kind: in.Kind, ScmSourceID: cur.ScmSourceID, Repo: cur.Repo, RepoURL: cur.RepoURL,
		DefaultBranch: in.DefaultBranch, Subdir: in.Subdir, Owner: in.Owner, CmdbCIID: in.CmdbCIID, RegistryID: in.RegistryID,
		ImageRepo: in.ImageRepo, Variables: in.Variables, Enabled: in.Enabled, Description: in.Description,
	}
	if err := uc.d.Repo.Update(ctx, a, version, userID); err != nil {
		return nil, err
	}
	if setTags {
		if err := uc.d.Repo.SetProtectedTags(ctx, id, in.ProtectedTags, userID); err != nil {
			return nil, err
		}
	}
	updated, err := uc.d.Repo.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	uc.fill(ctx, []*Application{updated})
	return updated, nil
}

// requireEdit 应用负责人或项目开发档可以编辑。
func (uc *ApplicationUsecase) requireEdit(ctx context.Context, userID string, app *Application) error {
	if app.Owner == userID {
		_, err := uc.d.Scopes.Require(ctx, userID, app.ProjectID, cc.LevelView)
		return err
	}
	_, err := uc.d.Scopes.Require(ctx, userID, app.ProjectID, cc.LevelDevelop)
	if errorsIs(err, ErrProjectNotFound) {
		return ErrAppNotFound
	}
	return err
}

// Delete 删除应用：解除管理（工作负载不动）。须项目开发档。
func (uc *ApplicationUsecase) Delete(ctx context.Context, userID, id string) error {
	cur, err := uc.d.Repo.Get(ctx, id)
	if err != nil {
		return err
	}
	if _, err := uc.d.Scopes.Require(ctx, userID, cur.ProjectID, cc.LevelDevelop); err != nil {
		return err
	}
	return uc.d.Repo.Delete(ctx, id, userID)
}

// Detect 读取仓库根目录识别语言 / 框架并推荐模板。
func (uc *ApplicationUsecase) Detect(ctx context.Context, userID, sourceID, repo, ref, subdir string) (*Detection, error) {
	repo = strings.Trim(strings.TrimSpace(repo), "/")
	subdir = strings.Trim(strings.TrimSpace(subdir), "/")
	if !cc.ValidRepoPath(repo) || !cc.ValidSubdir(subdir) {
		return nil, detail(ErrAppInvalid, "invalid repo or subdir")
	}
	_, client, err := uc.d.Integration.Client(ctx, sourceID)
	if err != nil {
		return nil, err
	}
	info, err := client.RepoInfo(ctx, repo)
	if err != nil {
		return nil, detail(ErrAppInvalid, "repository %s is not accessible: %s", repo, Message(err))
	}
	if ref = strings.TrimSpace(ref); ref == "" {
		ref = info.DefaultBranch
	}
	files, err := client.ListDir(ctx, repo, ref, subdir)
	if err != nil {
		return nil, detail(ErrAppInvalid, "cannot list %s@%s: %s", repo, ref, Message(err))
	}
	// .reborn 目录下的流水线文件。
	if containsStr(files, ".reborn") {
		dir := ".reborn"
		if subdir != "" {
			dir = subdir + "/.reborn"
		}
		if sub, err := client.ListDir(ctx, repo, ref, dir); err == nil {
			for _, f := range sub {
				files = append(files, ".reborn/"+f)
			}
		}
	}
	lang, dockerfile, pipelinePath := DetectLanguage(files)
	return &Detection{
		Language: lang, HasDockerfile: dockerfile, Template: RecommendTemplate(lang, dockerfile), PipelinePath: pipelinePath,
		DefaultBranch: info.DefaultBranch, Files: files,
	}, nil
}

// ---------------------------------------------------------------------------
// 环境绑定
// ---------------------------------------------------------------------------

// normalizeBinding 校验绑定：环境属于同一项目；部署方式与配置匹配；主机部署只对主机应用；表单清单受功能开关控制。
// cicd_app_env 的 method / config 只经这里写入（接入向导与 PutEnv）；cur 为已有的绑定（没有为 nil），GitOps 的位置授权要用。
func (uc *ApplicationUsecase) normalizeBinding(ctx context.Context, userID string, app *Application, cur *AppEnv, envID string, in *AppEnvInput) error {
	projectID, appKind := app.ProjectID, app.Kind
	env, err := uc.d.Envs.Get(ctx, envID)
	if err != nil {
		return err
	}
	if env.ProjectID != projectID {
		return detail(ErrAppEnvInvalid, "environment belongs to another project")
	}
	if err := validateVarNames(in.Variables, ErrAppEnvInvalid); err != nil {
		return detail(ErrAppEnvInvalid, "%s", Message(err))
	}
	switch in.Method {
	case cc.DeploySetImage:
		w := in.Config.Workload
		if w == nil {
			return detail(ErrAppEnvInvalid, "workload is required for the set-image method")
		}
		w.Kind, w.Name, w.Container = strings.TrimSpace(w.Kind), strings.TrimSpace(w.Name), strings.TrimSpace(w.Container)
		switch w.Kind {
		case "Deployment", "StatefulSet", "DaemonSet", "CronJob":
		case rolloutKind:
			if err := uc.requireProgressive(ctx); err != nil {
				return err
			}
		default:
			return detail(ErrAppEnvInvalid, "workload kind must be Deployment, StatefulSet, DaemonSet, CronJob or Rollout")
		}
		in.Config = DeployConfig{Workload: w}
	case cc.DeployManifest:
		p := strings.Trim(strings.TrimSpace(in.Config.ManifestPath), "/")
		if p == "" || !cc.ValidSubdir(p) {
			return detail(ErrAppEnvInvalid, "manifest_path must be a directory inside the repository")
		}
		in.Config = DeployConfig{ManifestPath: p}
	case cc.DeployHelm:
		h := in.Config.Helm
		if h == nil {
			return detail(ErrAppEnvInvalid, "helm settings are required")
		}
		h.ChartPath, h.RepoID, h.Chart = strings.TrimSpace(h.ChartPath), strings.TrimSpace(h.RepoID), strings.TrimSpace(h.Chart)
		h.ChartVersion, h.ReleaseName, h.ImageKey = strings.TrimSpace(h.ChartVersion), strings.TrimSpace(h.ReleaseName), strings.TrimSpace(h.ImageKey)
		h.ChartPath = strings.Trim(h.ChartPath, "/")
		// Chart 二选一：仓库内目录（chart_path）或已登记 Helm 仓库里的 Chart（repo_id + chart [+ chart_version]）。
		switch {
		case h.ChartPath != "" && (h.RepoID != "" || h.Chart != "" || h.ChartVersion != ""):
			return detail(ErrAppEnvInvalid, "chart_path and repo_id / chart are mutually exclusive: use either a chart directory in the repository or a chart from a Helm repository")
		case h.ChartPath != "" && !cc.ValidSubdir(h.ChartPath):
			return detail(ErrAppEnvInvalid, "chart_path must be a directory inside the repository")
		case h.ChartPath == "" && h.RepoID == "" && h.Chart == "":
			return detail(ErrAppEnvInvalid, "set chart_path (chart directory in the repository) or repo_id + chart (Helm repository)")
		case h.ChartPath == "" && !idgen.IsUUID(h.RepoID):
			return detail(ErrAppEnvInvalid, "helm repo_id is required")
		case h.ChartPath == "" && !kc.ValidHelmChartName(h.Chart):
			return detail(ErrAppEnvInvalid, "helm chart name is invalid")
		case h.ChartVersion != "" && !kc.ValidHelmVersion(h.ChartVersion):
			return detail(ErrAppEnvInvalid, "helm chart version is invalid")
		case h.ReleaseName != "" && !kc.ValidHelmReleaseName(h.ReleaseName):
			return detail(ErrAppEnvInvalid, "helm release name must be a DNS subdomain of at most 53 characters")
		case len(h.Values) > kc.MaxHelmValuesBytes:
			return detail(ErrAppEnvInvalid, "helm values exceed %d bytes", kc.MaxHelmValuesBytes)
		}
		if _, err := helmValues(h.Values, h.ImageKey, "registry.example/app:tag"); err != nil {
			return detail(ErrAppEnvInvalid, "helm values: %s", err.Error())
		}
		in.Config = DeployConfig{Helm: h}
	case cc.DeployForm:
		if uc.d.Settings != nil {
			if s, err := uc.d.Settings.Get(ctx); err == nil && !s.FeatureEnabled(cc.FeatureFormManifest) {
				return detail(ErrFeatureDisabled, "form-generated manifests are disabled by the platform")
			}
		}
		if err := normalizeForm(in.Config.Form); err != nil {
			return err
		}
		if in.Config.Form.Strategy != nil {
			if err := uc.requireProgressive(ctx); err != nil {
				return err
			}
		}
		in.Config = DeployConfig{Form: in.Config.Form}
	case cc.DeployHost:
		if appKind != cc.AppHost {
			return detail(ErrAppEnvInvalid, "the host deploy method is only for host applications (kind=3)")
		}
		hasHost := false
		for _, t := range env.Targets {
			if t.Kind == cc.TargetKindHost {
				hasHost = true
			}
		}
		if !hasHost {
			return detail(ErrAppEnvInvalid, "environment %s has no host target", env.Name)
		}
		in.Config = DeployConfig{}
	case cc.DeployGitOps:
		if err := uc.normalizeGitOps(ctx, gitopsCaller{UserID: userID, App: app, Cur: cur}, env, in); err != nil {
			return err
		}
	default:
		return detail(ErrAppEnvInvalid, "unknown deploy method")
	}
	return nil
}

// PutEnv 设置应用在某环境的绑定；已有发布的绑定改配置后标记「未生效」。
func (uc *ApplicationUsecase) PutEnv(ctx context.Context, userID, appID, envID string, in AppEnvInput) (*AppEnvView, error) {
	app, err := uc.d.Repo.Get(ctx, appID)
	if err != nil {
		return nil, err
	}
	if err := uc.requireEdit(ctx, userID, app); err != nil {
		return nil, err
	}
	cur, err := uc.d.AppEnvs.Get(ctx, appID, envID)
	if err != nil {
		return nil, err
	}
	if err := uc.normalizeBinding(ctx, userID, app, cur, envID, &in); err != nil {
		return nil, err
	}
	b := &AppEnv{AppID: appID, EnvID: envID, Method: in.Method, Config: in.Config, Variables: in.Variables}
	if cur != nil {
		b.CurrentReleaseID = cur.CurrentReleaseID
		b.PendingConfig = cur.CurrentReleaseID != "" && (cur.Method != in.Method || !configEqual(cur.Config, in.Config) || !mapsEqual(cur.Variables, in.Variables))
		if cur.PendingConfig {
			b.PendingConfig = true
		}
	}
	if err := uc.d.AppEnvs.Put(ctx, b, userID); err != nil {
		return nil, err
	}
	views, err := uc.EnvViews(ctx, app)
	if err != nil {
		return nil, err
	}
	for _, v := range views {
		if v.Env.ID == envID {
			return v, nil
		}
	}
	return nil, ErrEnvNotFound
}

func configEqual(a, b DeployConfig) bool {
	ra, _ := jsonMarshal(a)
	rb, _ := jsonMarshal(b)
	return string(ra) == string(rb)
}

func mapsEqual(a, b map[string]string) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if b[k] != v {
			return false
		}
	}
	return true
}

// DeleteEnv 解除绑定。
func (uc *ApplicationUsecase) DeleteEnv(ctx context.Context, userID, appID, envID string) error {
	app, err := uc.d.Repo.Get(ctx, appID)
	if err != nil {
		return err
	}
	if err := uc.requireEdit(ctx, userID, app); err != nil {
		return err
	}
	return uc.d.AppEnvs.Delete(ctx, appID, envID)
}

// Versions 应用的版本（附已到达的环境）。
func (uc *ApplicationUsecase) Versions(ctx context.Context, userID, appID string, page, pageSize int64) ([]*Version, int64, error) {
	page, pageSize = paging.Normalize(page, pageSize)
	app, err := uc.d.Repo.Get(ctx, appID)
	if err != nil {
		return nil, 0, err
	}
	if _, err := uc.d.Scopes.Require(ctx, userID, app.ProjectID, cc.LevelView); err != nil {
		if errorsIs(err, ErrProjectNotFound) {
			return nil, 0, ErrAppNotFound
		}
		return nil, 0, err
	}
	items, total, err := uc.d.Versions.List(ctx, appID, page, pageSize)
	if err != nil {
		return nil, 0, err
	}
	ids := make([]string, 0, len(items))
	for _, v := range items {
		ids = append(ids, v.ID)
	}
	envs, err := uc.d.Versions.Envs(ctx, ids)
	if err != nil {
		return nil, 0, err
	}
	for _, v := range items {
		v.Envs = envs[v.ID]
	}
	return items, total, nil
}
