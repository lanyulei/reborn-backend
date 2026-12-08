package biz

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"time"

	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
	"github.com/lanyulei/reborn/backend/kit/idgen"
	"github.com/lanyulei/reborn/backend/kit/paging"
	"github.com/lanyulei/reborn/backend/kit/txrun"
)

// 工单流程的终态：与 workflow 域的实例状态同值（组合根有编译期断言），监听器把实例状态原样传入。
const (
	TicketApproved   int32 = 2
	TicketRejected   int32 = 3
	TicketCancelled  int32 = 4
	TicketTerminated int32 = 5
)

// msgUnreviewed 流程以「通过」结束、却没有任何人审批过时写在发布上的原因。
const msgUnreviewed = "审批流程未产生有效审批：没有发起人以外的人实际审批过，发布未获批准"

// releaseStarter 发布的启动：把「排队」的发布变成一次发布流水线的运行。ReleaseUsecase 与 ReleaseSyncer
// 共用（后者在流程引擎的监听器里调用，不能依赖带审批适配器的 ReleaseUsecase，否则 wire 成环）。
type releaseStarter struct {
	repo      ReleaseRepo
	runs      *RunUsecase
	pipelines PipelineRepo
	apps      ApplicationRepo
	projects  ProjectRepo
	envs      EnvironmentRepo
	versions  VersionRepo
	// policy 审批后启动时重新判定发布阶段策略（发布窗口 / 封网 / 来源限制）；nil = 不判。
	policy *PolicyUsecase
}

// startTx 发布进入执行：建发布流水线的运行（Trigger=Release，以发布人身份），记到发布上并置为执行中。
// recheckPolicy 为真（审批通过后、距创建已过去一段时间）时重新判定发布阶段策略：被拦截则发布置为审批未通过（记策略说明）而不启动。
func (s *releaseStarter) startTx(ctx context.Context, tx Tx, rel *Release, recheckPolicy bool) error {
	// 事务里的只读查询（项目 / 环境 / 版本 / 设置 / 策略）复用本事务的连接：事务里再向连接池取一条，在连接池
	// 打满时会互相等死（审批通过时这里跑在流程引擎的事务里）。
	ctx = txrun.NewContext(ctx, tx)
	pipeline, err := s.pipelines.ReleasePipeline(ctx, tx, rel.ProjectID)
	if err != nil {
		return err
	}
	if pipeline == nil || pipeline.Spec == nil {
		return detail(ErrReleaseInvalid, "the project has no release pipeline")
	}
	app, err := s.apps.GetTx(ctx, tx, rel.AppID)
	if err != nil {
		return err
	}
	project, err := s.projects.Get(ctx, rel.ProjectID)
	if err != nil {
		return err
	}
	env, err := s.envs.Get(ctx, rel.EnvID)
	if err != nil {
		return err
	}
	if recheckPolicy && s.policy != nil && s.versions != nil {
		v, err := s.versions.Get(ctx, rel.VersionID)
		if err != nil {
			return err
		}
		if _, err := s.policy.Evaluate(ctx, &PolicySubject{
			Phase: PolicyPhaseRelease, ProjectID: project.ID, AppID: app.ID, Actor: rel.Actor, EnvClass: env.Class, Trigger: rel.Trigger,
			ReleaseID: rel.ID, Version: v, Rollback: rel.Kind == cc.ReleaseRollback,
		}); err != nil {
			if errorsIs(err, ErrPolicyBlocked) {
				return s.repo.SetStatusTx(ctx, tx, rel.ID, cc.ReleaseRejected, truncateRunes(Message(err), 1024))
			}
			return err
		}
	}
	run, err := s.runs.CreateTx(ctx, tx, &CreateRunInput{
		Pipeline: pipeline, Project: project, App: app, Spec: pipeline.Spec, Trigger: cc.TriggerRelease, TriggerRef: rel.ID, Actor: rel.Actor,
		Event: cc.Event{Ref: "release/" + rel.ID, Branch: env.Name}, ReleaseID: rel.ID, SkipMaintenance: true,
		Extra: map[string]string{"RELEASE_ID": rel.ID, "IMAGE": rel.Config.Image, "VERSION": rel.VersionName, "ENV": env.Name},
	})
	if err != nil {
		return err
	}
	if err := s.repo.SetRunTx(ctx, tx, rel.ID, run.ID); err != nil {
		return err
	}
	return s.repo.SetStatusTx(ctx, tx, rel.ID, cc.ReleaseRunning, "")
}

// ReleaseDeps 发布用例的依赖。
type ReleaseDeps struct {
	Txs         TxManager
	Repo        ReleaseRepo
	Apps        ApplicationRepo
	AppEnvs     AppEnvRepo
	Envs        EnvironmentRepo
	Projects    ProjectRepo
	Versions    VersionRepo
	Pipelines   PipelineRepo
	PipelineUC  *PipelineUsecase
	Runs        *RunUsecase
	RunRepo     RunRepo
	Scopes      *ScopeUsecase
	Dir         Directory
	Perms       Permissions
	Deployer    Deployer
	Integration *IntegrationUsecase
	Site        SiteURL
	Clock       Clock
	// Approvals 发布审批（组合根以工单 / 流程域适配）。
	Approvals Approvals
	// Policy 策略判定（来源限制 / 发布窗口 / 回滚审批）；测试可为 nil。
	Policy *PolicyUsecase
	// Settings 功能开关（表单生成清单）；测试可为 nil。
	Settings SettingRepo
	// PlatformJobs 放行批间等待；Batches 批间等待的查询（P2 分批发布）。
	PlatformJobs PlatformJobRepo
	Batches      BatchRepo
	// Rollouts 渐进式发布的进度快照与推进（P3）。
	Rollouts RolloutRepo
}

// ReleaseUsecase 发布：预览、发起（发布 / 回滚 / 应用配置）、审批衔接、取消、查询、收尾。
type ReleaseUsecase struct {
	d         ReleaseDeps
	starter   releaseStarter
	approvals Approvals
	// auto 发布后自动回滚的钩子（NewAutoRollbackUsecase 登记；未装配为 nil）。
	auto *AutoRollbackUsecase
}

// NewReleaseUsecase new a ReleaseUsecase.
func NewReleaseUsecase(d ReleaseDeps) *ReleaseUsecase {
	if d.Clock == nil {
		d.Clock = time.Now
	}
	return &ReleaseUsecase{d: d, approvals: d.Approvals, starter: releaseStarter{repo: d.Repo, runs: d.Runs, pipelines: d.Pipelines, apps: d.Apps, projects: d.Projects, envs: d.Envs, versions: d.Versions, policy: d.Policy}}
}

// ---------------------------------------------------------------------------
// 查询
// ---------------------------------------------------------------------------

// List 分页查询发布（按数据范围）。
func (uc *ReleaseUsecase) List(ctx context.Context, userID string, filter ReleaseFilter, page, pageSize int64) ([]*Release, int64, error) {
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
	items, total, err := uc.d.Repo.List(ctx, filter, page, pageSize)
	if err != nil {
		return nil, 0, err
	}
	uc.Fill(ctx, items)
	return items, total, nil
}

// Get 发布详情（须项目查看档）。
func (uc *ReleaseUsecase) Get(ctx context.Context, userID, id string) (*Release, error) {
	rel, err := uc.d.Repo.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	if _, err := uc.d.Scopes.Require(ctx, userID, rel.ProjectID, cc.LevelView); err != nil {
		if errorsIs(err, ErrProjectNotFound) {
			return nil, ErrReleaseNotFound
		}
		return nil, err
	}
	uc.Fill(ctx, []*Release{rel})
	return rel, nil
}

// GetByID 不带身份的读取（平台作业与通知用）。
func (uc *ReleaseUsecase) GetByID(ctx context.Context, id string) (*Release, error) {
	return uc.d.Repo.Get(ctx, id)
}

// Fill 填显示名。
func (uc *ReleaseUsecase) Fill(ctx context.Context, items []*Release) {
	if len(items) == 0 {
		return
	}
	var users, apps, envs, versions []string
	for _, r := range items {
		users = append(users, r.Actor)
		apps = append(apps, r.AppID)
		envs = append(envs, r.EnvID)
		versions = append(versions, r.VersionID)
	}
	userNames, _ := uc.d.Dir.UserNames(ctx, users)
	appNames, _ := uc.d.Apps.Names(ctx, apps)
	envNames, _ := uc.d.Envs.Names(ctx, envs)
	versionNames, _ := uc.d.Versions.Names(ctx, versions)
	uc.fillBatchWaiting(ctx, items)
	uc.fillRollout(ctx, items)
	uc.fillGitOps(ctx, items)
	for _, r := range items {
		r.ActorName = userNames[r.Actor]
		r.AppName = appNames[r.AppID]
		r.EnvName = envNames[r.EnvID]
		r.VersionName = versionNames[r.VersionID]
		if r.Image == "" {
			r.Image = r.Config.Image
		}
	}
	var prevIDs []string
	for _, r := range items {
		if r.PreviousReleaseID != "" {
			prevIDs = append(prevIDs, r.PreviousReleaseID)
		}
	}
	if len(prevIDs) == 0 {
		return
	}
	prevVersions, err := uc.d.Repo.VersionIDs(ctx, prevIDs)
	if err != nil {
		return
	}
	var missing []string
	for _, vid := range prevVersions {
		if vid != "" && versionNames[vid] == "" {
			missing = append(missing, vid)
		}
	}
	if len(missing) > 0 {
		if names, err := uc.d.Versions.Names(ctx, missing); err == nil {
			for k, v := range names {
				versionNames[k] = v
			}
		}
	}
	for _, r := range items {
		if vid := prevVersions[r.PreviousReleaseID]; vid != "" {
			r.PreviousVersionName = versionNames[vid]
		}
	}
}

// ListWindow 时间窗内的发布（incident 的变更关联）。
func (uc *ReleaseUsecase) ListWindow(ctx context.Context, appIDs []string, from, to time.Time, limit int) ([]*Release, error) {
	items, err := uc.d.Repo.ListWindow(ctx, appIDs, from, to, limit)
	if err != nil {
		return nil, err
	}
	uc.Fill(ctx, items)
	return items, nil
}

// ---------------------------------------------------------------------------
// 发起
// ---------------------------------------------------------------------------

// plan 一次发布在落库前算清的全部内容。
type plan struct {
	app      *Application
	env      *Environment
	project  *Project
	binding  *AppEnv
	version  *Version
	previous *Release
	config   ReleaseConfig
	// promotionOK / promotionHint 晋级检查。
	promotionOK   bool
	promotionHint string
	approvalName  string
}

// requireLevel 发布到非生产环境须开发档，生产环境须发布档。
func (uc *ReleaseUsecase) requireLevel(ctx context.Context, actor string, env *Environment) error {
	need := cc.LevelDevelop
	if env.Class == cc.EnvProd {
		need = cc.LevelRelease
	}
	_, err := uc.d.Scopes.Require(ctx, actor, env.ProjectID, need)
	return err
}

// resolve 校验请求并算出发布内容（不落库）。preview 为真时策略命中不留记录。
func (uc *ReleaseUsecase) resolve(ctx context.Context, req *ReleaseRequest, preview bool) (*plan, error) {
	if !cc.ValidTrigger(req.Trigger) {
		req.Trigger = cc.TriggerManual
	}
	app, err := uc.d.Apps.Get(ctx, req.AppID)
	if err != nil {
		return nil, err
	}
	env, err := uc.d.Envs.Get(ctx, req.EnvID)
	if err != nil {
		return nil, err
	}
	if env.ProjectID != app.ProjectID {
		return nil, detail(ErrReleaseInvalid, "environment belongs to another project")
	}
	if err := uc.requireLevel(ctx, req.Actor, env); err != nil {
		return nil, err
	}
	ok, err := uc.d.Perms.CanRelease(ctx, req.Actor)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, detail(ErrForbidden, "no permission to create releases")
	}
	project, err := uc.d.Projects.Get(ctx, app.ProjectID)
	if err != nil {
		return nil, err
	}
	binding, err := uc.d.AppEnvs.Get(ctx, app.ID, env.ID)
	if err != nil {
		return nil, err
	}
	if binding == nil {
		return nil, detail(ErrReleaseInvalid, "the application is not bound to environment %s yet", env.Name)
	}
	p := &plan{app: app, env: env, project: project, binding: binding, promotionOK: true}
	switch req.Kind {
	case cc.ReleaseDeploy:
		if !idgen.IsUUID(req.VersionID) {
			return nil, detail(ErrReleaseInvalid, "version is required")
		}
		v, err := uc.d.Versions.Get(ctx, req.VersionID)
		if err != nil {
			return nil, err
		}
		if v.AppID != app.ID {
			return nil, detail(ErrReleaseInvalid, "version belongs to another application")
		}
		p.version = v
		p.config = uc.configOf(binding, env, project, app, v)
	case cc.ReleaseRollback:
		if !idgen.IsUUID(req.ReleaseID) {
			return nil, detail(ErrReleaseInvalid, "the release to roll back to is required")
		}
		prev, err := uc.d.Repo.Get(ctx, req.ReleaseID)
		if err != nil {
			return nil, err
		}
		if prev.AppID != app.ID || prev.EnvID != env.ID || prev.Status != cc.ReleaseSucceeded {
			return nil, detail(ErrReleaseInvalid, "only a successful release of this application to this environment can be rolled back to")
		}
		v, err := uc.d.Versions.Get(ctx, prev.VersionID)
		if err != nil {
			return nil, err
		}
		p.version, p.previous = v, prev
		p.config = prev.Config
		if p.config.Image == "" {
			p.config.Image = v.ImageRef()
		}
	case cc.ReleaseConfig:
		if binding.CurrentReleaseID == "" {
			return nil, detail(ErrReleaseInvalid, "nothing has been released to this environment yet; release a version first")
		}
		cur, err := uc.d.Repo.Get(ctx, binding.CurrentReleaseID)
		if err != nil {
			return nil, err
		}
		v, err := uc.d.Versions.Get(ctx, cur.VersionID)
		if err != nil {
			return nil, err
		}
		p.version, p.previous = v, cur
		p.config = uc.configOf(binding, env, project, app, v)
	default:
		return nil, detail(ErrReleaseInvalid, "unknown release kind")
	}
	// 功能开关：表单生成清单关闭后不再接受新的表单方式发布（已存在的回滚不受影响）。
	if req.Kind == cc.ReleaseDeploy && p.config.Method == cc.DeployForm && uc.d.Settings != nil {
		if err := requireFeature(ctx, uc.d.Settings, cc.FeatureFormManifest); err != nil {
			return nil, err
		}
	}
	if err := uc.checkGitOps(ctx, req.Kind, &p.config); err != nil {
		return nil, err
	}
	// 策略：来源限制（受保护分支）、发布窗口 / 封网、回滚是否免审批。
	if uc.d.Policy != nil {
		decision, err := uc.d.Policy.Evaluate(ctx, &PolicySubject{
			Phase: PolicyPhaseRelease, ProjectID: project.ID, AppID: app.ID, Actor: req.Actor, EnvClass: env.Class, Trigger: req.Trigger,
			Version: p.version, Rollback: req.Kind == cc.ReleaseRollback, DryRun: preview,
		})
		if err != nil {
			return nil, err
		}
		if decision.RollbackSkipApproval {
			env.ApprovalRequired = false // 只影响本次解析用的副本，不回写环境
		}
	}
	// 晋级顺序：只对「发布」检查。
	if req.Kind == cc.ReleaseDeploy {
		p.promotionOK, p.promotionHint, err = uc.promotion(ctx, app, env, p.version)
		if err != nil {
			return nil, err
		}
	}
	// 发布单内的发布：审批由发布单承担，不再单独审批。
	if env.ApprovalRequired && req.TrainID == "" {
		// 审批不可用时仍返回已解析的内容：预览要据此把「审批未配置」展示出来，而不是整个预览失败。
		if uc.approvals == nil || env.ApprovalTemplateID == "" {
			return p, ErrApprovalUnavailable
		}
		name, err := uc.approvals.CheckTemplate(ctx, env.ApprovalTemplateID)
		if err != nil {
			return p, detail(ErrApprovalUnavailable, "approval template: %s", Message(err))
		}
		p.approvalName = name
	}
	return p, nil
}

// configOf 由绑定与环境算出配置快照。
func (uc *ReleaseUsecase) configOf(b *AppEnv, env *Environment, project *Project, app *Application, v *Version) ReleaseConfig {
	vars := map[string]string{}
	for k, val := range env.Variables {
		vars[k] = val
	}
	for k, val := range b.Variables {
		vars[k] = val
	}
	cfg := ReleaseConfig{Method: b.Method, Deploy: b.Config, Variables: vars, Image: v.ImageRef(), BatchSize: env.BatchSize, BatchPause: env.BatchPause}
	for _, t := range env.Targets {
		rendered := t
		rendered.Namespace = RenderNamespace(t.Namespace, project, env, app)
		cfg.Targets = append(cfg.Targets, rendered)
	}
	return cfg
}

// promotion 晋级检查：版本须在上一个（本应用绑定的）环境成功发布过。
func (uc *ReleaseUsecase) promotion(ctx context.Context, app *Application, env *Environment, v *Version) (bool, string, error) {
	envs, err := uc.d.Envs.List(ctx, app.ProjectID)
	if err != nil {
		return false, "", err
	}
	bindings, err := uc.d.AppEnvs.List(ctx, app.ID)
	if err != nil {
		return false, "", err
	}
	bound := map[string]bool{}
	for _, b := range bindings {
		bound[b.EnvID] = true
	}
	sort.Slice(envs, func(i, j int) bool { return envs[i].Position < envs[j].Position })
	var prev *Environment
	for _, e := range envs {
		if e.ID == env.ID {
			break
		}
		if bound[e.ID] {
			prev = e
		}
	}
	if prev == nil {
		return true, "", nil
	}
	ok, err := uc.d.Versions.DeployedTo(ctx, v.ID, prev.ID)
	if err != nil {
		return false, "", err
	}
	if ok {
		return true, "", nil
	}
	return false, fmt.Sprintf("版本 %s 尚未在环境 %s 成功发布过", v.Name, prev.Name), nil
}

// Preview 发布前预览。
func (uc *ReleaseUsecase) Preview(ctx context.Context, req ReleaseRequest) (*ReleasePreview, error) {
	p, err := uc.resolve(ctx, &req, true)
	if err != nil && (p == nil || !errorsIs(err, ErrApprovalUnavailable)) {
		return nil, err
	}
	out := &ReleasePreview{
		Version: p.version, ApprovalRequired: p.env.ApprovalRequired, ApprovalTemplateName: p.approvalName,
		PromotionOK: p.promotionOK, PromotionHint: p.promotionHint, Locked: p.env.Locked(),
	}
	if out.ApprovalRequired && out.ApprovalTemplateName == "" {
		out.ApprovalTemplateName = "（未配置）"
	}
	if out.Locked {
		names, _ := uc.d.Dir.UserNames(ctx, []string{p.env.LockUser})
		out.LockHint = fmt.Sprintf("环境已被 %s 锁定：%s", names[p.env.LockUser], p.env.LockReason)
	}
	if can, err := uc.d.Perms.CanSkipPromotion(ctx, req.Actor); err == nil {
		out.CanSkipPromotion = can
	}
	if p.binding.CurrentReleaseID != "" {
		if cur, err := uc.d.Repo.Get(ctx, p.binding.CurrentReleaseID); err == nil {
			out.ConfigChanged = !configEqual(cur.Config.Deploy, p.config.Deploy) || !mapsEqual(cur.Config.Variables, p.config.Variables) || cur.Config.Method != p.config.Method
		}
	}
	// 仓库目录里的 Chart 只打包一次，各目标共用。
	var repoChartArchive func() ([]byte, string, error)
	if h := p.config.Deploy.Helm; p.config.Method == cc.DeployHelm && h != nil && h.ChartPath != "" {
		var (
			archive []byte
			source  string
			err     error
			built   bool
		)
		repoChartArchive = func() ([]byte, string, error) {
			if !built {
				archive, source, err = repoChart(ctx, uc.d.Integration, p.app, p.version, h.ChartPath)
				built = true
			}
			return archive, source, err
		}
	}
	for _, t := range p.config.Targets {
		tp := TargetPreview{Target: t, Image: p.config.Image}
		if t.Kind == cc.TargetKindHost {
			tp.Workload = "JobTemplate/" + t.JobTemplateID
			if p.config.Method != cc.DeployHost {
				tp.Error = "主机目标要求绑定使用「主机部署」方式"
			}
			out.Targets = append(out.Targets, tp)
			continue
		}
		if names, err := uc.d.Deployer.ClusterNames(ctx, []string{t.ClusterID}); err == nil {
			tp.Target.ClusterName = names[t.ClusterID]
		}
		if req, err := uc.d.Deployer.ClusterApprovalRequired(ctx, t.ClusterID); err == nil {
			tp.ApprovalRequired = req
		}
		if p.config.Method == cc.DeployForm {
			ref := formWorkload(p.config.Deploy.Form, p.app.Name)
			tp.Workload = ref.Kind + "/" + ref.Name
			vars := map[string]string{"IMAGE": p.config.Image, "VERSION": p.version.Name, "APP": p.app.Name, "ENV": p.env.Name, "PROJECT": p.project.Code, "NAMESPACE": t.Namespace}
			for k, v := range p.config.Variables {
				vars[k] = v
			}
			if after, err := renderFormManifests(p.app.Name, p.config.Image, p.config.Deploy.Form, vars); err != nil {
				tp.Error = Message(err)
			} else {
				tp.AfterYAML = after
			}
			if info, err := uc.d.Deployer.Workload(ctx, req.Actor, t.ClusterID, t.Namespace, ref); err == nil {
				tp.BeforeYAML = info.YAML
				for _, img := range info.Containers {
					tp.CurrentImage = img
					break
				}
			}
		} else if p.config.Method == cc.DeployHelm && p.config.Deploy.Helm != nil {
			h := p.config.Deploy.Helm
			tp.Workload = "HelmRelease/" + firstNonEmpty(strings.TrimSpace(h.ReleaseName), p.app.Name)
			switch {
			case h.ChartPath == "" && (h.RepoID == "" || h.Chart == ""):
				tp.Error = "未配置 Chart：请填写仓库内的 Chart 目录，或 Helm 仓库与 Chart 名"
			default:
				values, err := helmValues(h.Values, h.ImageKey, p.config.Image)
				if err != nil {
					tp.Error = "values：" + err.Error()
					break
				}
				hr := HelmRequest{ReleaseName: firstNonEmpty(strings.TrimSpace(h.ReleaseName), p.app.Name), Values: values}
				if repoChartArchive != nil {
					if hr.Archive, hr.Source, err = repoChartArchive(); err != nil {
						tp.Error = Message(err)
						break
					}
				} else {
					hr.RepoID, hr.Chart, hr.Version = h.RepoID, h.Chart, h.ChartVersion
				}
				preview, err := uc.d.Deployer.HelmPreview(ctx, req.Actor, t.ClusterID, t.Namespace, hr)
				if err != nil {
					tp.Error = Message(err)
				} else {
					tp.CurrentImage = preview.CurrentChart
					tp.BeforeYAML, tp.AfterYAML = preview.CurrentManifest, preview.Manifest
				}
			}
		} else if p.config.Method == cc.DeploySetImage && p.config.Deploy.Workload != nil {
			ref := *p.config.Deploy.Workload
			if ref.Name == "" {
				ref.Name = p.app.Name
			}
			tp.Workload = ref.Kind + "/" + ref.Name
			if info, err := uc.d.Deployer.Workload(ctx, req.Actor, t.ClusterID, t.Namespace, ref); err != nil {
				tp.Error = Message(err)
			} else {
				if ref.Container != "" {
					tp.CurrentImage = info.Containers[ref.Container]
				} else {
					for _, img := range info.Containers {
						tp.CurrentImage = img
						break
					}
				}
				if before, after, err := uc.d.Deployer.PreviewImage(ctx, req.Actor, t.ClusterID, t.Namespace, ref, p.config.Image); err == nil {
					tp.BeforeYAML, tp.AfterYAML = before, after
				}
				tp.Rollout = uc.previewRollout(ctx, req.Actor, t, ref)
			}
		}
		out.Targets = append(out.Targets, tp)
	}
	if p.config.Method == cc.DeployGitOps {
		uc.previewGitOps(ctx, p, req.Actor, out)
	}
	return out, nil
}

// ensureReleasePipeline 项目的内置发布流水线（没有则按模板创建）。
func (uc *ReleaseUsecase) ensureReleasePipeline(ctx context.Context, projectID, actor string) error {
	var existing *Pipeline
	err := uc.d.Txs.WithinTx(ctx, func(tx Tx) error {
		var err error
		existing, err = uc.d.Pipelines.ReleasePipeline(ctx, tx, projectID)
		return err
	})
	if err != nil || existing != nil {
		return err
	}
	yamlText, spec, _, err := uc.d.PipelineUC.RenderTemplate(ctx, "", projectID, TemplateRelease, nil)
	if err != nil {
		return err
	}
	id, err := idgen.NewID()
	if err != nil {
		return err
	}
	p := &Pipeline{
		ID: id, ProjectID: projectID, Name: "release", Source: cc.SourcePlatform, YAML: yamlText, Spec: spec, Owner: actor, Enabled: true, IsRelease: true,
		Description: "内置发布流水线：部署 → 观察就绪",
	}
	if err := uc.d.Pipelines.Create(ctx, p, actor); err != nil && !errorsIs(err, ErrPipelineExists) {
		return err
	}
	return nil
}

// Create 发起发布。需要审批的先建工单（通过后由监听器启动）；否则同事务建运行。
func (uc *ReleaseUsecase) Create(ctx context.Context, req ReleaseRequest) (*Release, error) {
	p, err := uc.resolve(ctx, &req, false)
	if err != nil {
		return nil, err
	}
	if p.env.Locked() {
		names, _ := uc.d.Dir.UserNames(ctx, []string{p.env.LockUser})
		return nil, detail(ErrEnvLocked, "environment %s is locked by %s: %s", p.env.Name, names[p.env.LockUser], p.env.LockReason)
	}
	if !p.promotionOK {
		if !req.SkipPromotion {
			return nil, detail(ErrReleaseInvalid, "%s", p.promotionHint)
		}
		can, err := uc.d.Perms.CanSkipPromotion(ctx, req.Actor)
		if err != nil {
			return nil, err
		}
		if !can {
			return nil, detail(ErrForbidden, "no permission to skip the promotion order")
		}
	}
	if err := uc.ensureReleasePipeline(ctx, p.project.ID, req.Actor); err != nil {
		return nil, err
	}
	id, err := idgen.NewID()
	if err != nil {
		return nil, err
	}
	rel := &Release{
		ID: id, ProjectID: p.project.ID, AppID: p.app.ID, EnvID: p.env.ID, VersionID: p.version.ID, VersionName: p.version.Name, Image: p.config.Image,
		Kind: req.Kind, Trigger: req.Trigger, Actor: req.Actor, Config: p.config, Status: cc.ReleaseQueued, RequestID: req.RequestID,
		TrainID: req.TrainID, Batch: req.Batch,
	}
	// 发布单内的发布不单独审批（发布单已整体审批）。
	approvalRequired := p.env.ApprovalRequired && req.TrainID == ""
	// 「上一个」记发布前环境里正在跑的那次发布（回滚也一样：回滚的目标是 p.previous，但被替换掉的是当前发布）。
	if p.binding.CurrentReleaseID != "" {
		rel.PreviousReleaseID = p.binding.CurrentReleaseID
	} else if p.previous != nil {
		rel.PreviousReleaseID = p.previous.ID
	}
	if approvalRequired {
		rel.Status = cc.ReleasePendingApproval
	}
	created := false
	err = uc.d.Txs.WithinTx(ctx, func(tx Tx) error {
		rid, fresh, err := uc.d.Repo.CreateTx(ctx, tx, rel)
		if err != nil {
			return err
		}
		rel.ID, created = rid, fresh
		if !fresh || approvalRequired {
			return nil
		}
		// 刚在 resolve 里判定过策略，这里不重判。
		return uc.starter.startTx(ctx, tx, rel, false)
	})
	if err != nil {
		return nil, err
	}
	if created && approvalRequired {
		if err := uc.openApproval(ctx, rel, p); err != nil {
			return nil, err
		}
	}
	out, err := uc.d.Repo.Get(ctx, rel.ID)
	if err != nil {
		return nil, err
	}
	uc.Fill(ctx, []*Release{out})
	return out, nil
}

// kindText 发布类型的中文。
func kindText(k int32) string {
	switch k {
	case cc.ReleaseRollback:
		return "回滚"
	case cc.ReleaseConfig:
		return "应用配置"
	}
	return "发布"
}

// openApproval 建审批工单并记到发布上；流程发起即结束时直接落结果。
func (uc *ReleaseUsecase) openApproval(ctx context.Context, rel *Release, p *plan) error {
	site := strings.TrimRight(string(uc.d.Site), "/")
	title := fmt.Sprintf("%s审批：%s → %s（%s）", kindText(rel.Kind), p.app.Name, p.env.Name, p.version.Name)
	var targets []string
	for _, t := range p.config.Targets {
		targets = append(targets, t.ClusterID+"/"+t.Namespace)
	}
	id, number, finished, granted, err := uc.approvals.Create(ctx, ApprovalTicket{
		TemplateID: p.env.ApprovalTemplateID, Creator: rel.Actor, Title: truncateRunes(title, 200), RequestID: rel.ID,
		Fields: map[string]string{
			TicketFieldSummary: title, TicketFieldApp: p.app.Name, TicketFieldEnv: p.env.Name, TicketFieldVersion: p.version.Name,
			TicketFieldDetail: fmt.Sprintf("镜像：%s\n提交：%s\n目标：%s", p.config.Image, p.version.CommitSHA, strings.Join(targets, "，")),
			TicketFieldLink:   site + "/cicd/release/" + rel.ID,
		},
	})
	if err != nil {
		_ = uc.d.Txs.WithinTx(ctx, func(tx Tx) error {
			return uc.d.Repo.SetStatusTx(ctx, tx, rel.ID, cc.ReleaseFailed, "审批工单创建失败："+Message(err))
		})
		return detail(ErrApprovalUnavailable, "the approval ticket could not be created: %s", Message(err))
	}
	return uc.d.Txs.WithinTx(ctx, func(tx Tx) error {
		if err := uc.d.Repo.SetTicketTx(ctx, tx, rel.ID, id, number); err != nil {
			return err
		}
		if !finished {
			return nil
		}
		// 流程发起即结束（审批节点被自动跳过）：监听器触发时发布还没记下工单，这里补上结果。
		if !granted {
			return uc.d.Repo.SetStatusTx(ctx, tx, rel.ID, cc.ReleaseRejected, msgUnreviewed)
		}
		cur, err := uc.d.Repo.GetTx(ctx, tx, rel.ID)
		if err != nil {
			return err
		}
		if cur.Status != cc.ReleasePendingApproval {
			return nil
		}
		return uc.starter.startTx(ctx, tx, cur, false)
	})
}

// Cancel 取消发布：待审批的撤回工单；排队 / 执行中的取消其运行。
func (uc *ReleaseUsecase) Cancel(ctx context.Context, userID, id string) error {
	rel, err := uc.d.Repo.Get(ctx, id)
	if err != nil {
		return err
	}
	env, err := uc.d.Envs.Get(ctx, rel.EnvID)
	if err != nil {
		return err
	}
	if rel.Actor != userID {
		if err := uc.requireLevel(ctx, userID, env); err != nil {
			return err
		}
	}
	if !cc.ReleaseActive(rel.Status) {
		return ErrReleaseFinished
	}
	if rel.Status == cc.ReleasePendingApproval {
		if rel.TicketID == "" || uc.approvals == nil {
			return uc.cancelIfActive(ctx, rel.ID)
		}
		// 工单撤回后由监听器把发布置为已取消。
		return uc.approvals.Cancel(ctx, rel.TicketID, userID)
	}
	err = uc.d.Txs.WithinTx(ctx, func(tx Tx) error {
		// 先取消运行（锁序：作业 → 运行 → 发布，与平台作业结束时 finish → Settle → FinalizeTx 一致），再置发布状态。
		if rel.RunID != "" {
			if _, err := uc.d.RunRepo.CancelTx(ctx, tx, rel.RunID, userID); err != nil {
				return err
			}
			if _, err := cc.Settle(ctx, tx, rel.RunID); err != nil {
				return err
			}
		}
		// 预读到这里之间发布可能已经结束（运行刚成功并置为当前版本）：只在仍进行中时置为已取消，不覆盖终态；
		// 没改到就整体回滚，上面对运行的取消也随之撤销。
		changed, err := uc.d.Repo.CancelTx(ctx, tx, rel.ID, "已取消")
		if err != nil {
			return err
		}
		if !changed {
			return ErrReleaseFinished
		}
		return nil
	})
	if err == nil {
		// 取消已落库：进行到一半的灰度 / 蓝绿一并中止（尽力而为），不把半个新版本留在线上。
		uc.abortRolloutOnCancel(ctx, userID, rel)
	}
	return err
}

// cancelIfActive 仍进行中时置为已取消；已结束返回 ErrReleaseFinished。
func (uc *ReleaseUsecase) cancelIfActive(ctx context.Context, id string) error {
	return uc.d.Txs.WithinTx(ctx, func(tx Tx) error {
		changed, err := uc.d.Repo.CancelTx(ctx, tx, id, "已取消")
		if err != nil {
			return err
		}
		if !changed {
			return ErrReleaseFinished
		}
		return nil
	})
}

// FinalizeTx 发布流水线的运行到达终态后收尾：成功 → 发布成功、更新环境的当前发布；失败 / 取消 → 对应状态。
// 幂等：发布已是终态则不动。返回发布（nil = 该运行不属于发布，或发布已结束）。
func (uc *ReleaseUsecase) FinalizeTx(ctx context.Context, tx Tx, run *Run) (*Release, error) {
	if run.ReleaseID == "" {
		return nil, nil
	}
	rel, err := uc.d.Repo.GetTx(ctx, tx, run.ReleaseID)
	if err != nil {
		if errorsIs(err, ErrReleaseNotFound) {
			return nil, nil
		}
		return nil, err
	}
	if !cc.ReleaseActive(rel.Status) {
		return nil, nil
	}
	switch run.Status {
	case cc.RunSucceeded:
		if err := uc.d.Repo.SetStatusTx(ctx, tx, rel.ID, cc.ReleaseSucceeded, ""); err != nil {
			return nil, err
		}
		if err := uc.d.AppEnvs.SetCurrentTx(ctx, tx, rel.AppID, rel.EnvID, rel.ID); err != nil {
			return nil, err
		}
		rel.Status = cc.ReleaseSucceeded
	case cc.RunCancelled:
		if err := uc.d.Repo.SetStatusTx(ctx, tx, rel.ID, cc.ReleaseCancelled, "已取消"); err != nil {
			return nil, err
		}
		rel.Status = cc.ReleaseCancelled
	case cc.RunFailed, cc.RunUnknown:
		msg := run.Error
		if msg == "" {
			msg = "发布运行失败"
		}
		if err := uc.d.Repo.SetStatusTx(ctx, tx, rel.ID, cc.ReleaseFailed, truncateRunes(msg, 1024)); err != nil {
			return nil, err
		}
		rel.Status, rel.Error = cc.ReleaseFailed, msg
	default:
		return nil, nil
	}
	return rel, uc.afterFinalizeTx(ctx, tx, rel)
}

// ---------------------------------------------------------------------------
// 审批结果（流程引擎的监听器）
// ---------------------------------------------------------------------------

// ReleaseSyncer 工单流程结束时把结果落到发布上并启动它。独立于 ReleaseUsecase：它被登记到流程引擎的
// 监听器，而 ReleaseUsecase 经 Approvals 依赖工单 / 流程用例——合在一起会成环（与 k8s 变更单同一做法）。
type ReleaseSyncer struct {
	starter releaseStarter
}

// ReleaseSyncerDeps 审批监听器的依赖（不含 Approvals，避免 wire 成环）。
type ReleaseSyncerDeps struct {
	Repo      ReleaseRepo
	Runs      *RunUsecase
	Pipelines PipelineRepo
	Apps      ApplicationRepo
	Projects  ProjectRepo
	Envs      EnvironmentRepo
	Versions  VersionRepo
	// Policy 审批通过启动前重判发布阶段策略；测试可为 nil。
	Policy *PolicyUsecase
}

// NewReleaseSyncer new a ReleaseSyncer.
func NewReleaseSyncer(d ReleaseSyncerDeps) *ReleaseSyncer {
	return &ReleaseSyncer{starter: releaseStarter{repo: d.Repo, runs: d.Runs, pipelines: d.Pipelines, apps: d.Apps, projects: d.Projects, envs: d.Envs, versions: d.Versions, policy: d.Policy}}
}

// Resolve 在流程引擎的事务内落审批结果：通过且有人审批过 → 启动发布；否则 → 审批未通过 / 已取消。
// 工单没有对应的待审批发布时什么都不做。
func (s *ReleaseSyncer) Resolve(ctx context.Context, tx Tx, ticketID string, ticketStatus int32, granted bool) error {
	rel, err := s.starter.repo.PendingByTicketTx(ctx, tx, ticketID)
	if err != nil || rel == nil {
		return err
	}
	switch ticketStatus {
	case TicketApproved:
		if !granted {
			return s.starter.repo.SetStatusTx(ctx, tx, rel.ID, cc.ReleaseRejected, msgUnreviewed)
		}
		// 审批期间发布窗口 / 封网 / 来源限制可能已变化：启动前重判。
		return s.starter.startTx(ctx, tx, rel, true)
	case TicketCancelled:
		return s.starter.repo.SetStatusTx(ctx, tx, rel.ID, cc.ReleaseCancelled, "审批已撤回")
	case TicketRejected:
		return s.starter.repo.SetStatusTx(ctx, tx, rel.ID, cc.ReleaseRejected, "审批被驳回")
	case TicketTerminated:
		return s.starter.repo.SetStatusTx(ctx, tx, rel.ID, cc.ReleaseRejected, "审批流程被终止")
	default:
		return fmt.Errorf("resolve cicd release %s: ticket %s has no terminal status (%d)", rel.ID, ticketID, ticketStatus)
	}
}

// CheckApprover 发布的发起人不能审批自己的发布；系统的超时自动同意也不算数。
func (s *ReleaseSyncer) CheckApprover(ctx context.Context, tx Tx, ticketID, userID string) error {
	rel, err := s.starter.repo.PendingByTicketTx(ctx, tx, ticketID)
	if err != nil || rel == nil {
		return err
	}
	if userID == "" || userID == rel.Actor {
		return detail(ErrForbidden, "a release must be approved by someone other than its requester")
	}
	return nil
}
