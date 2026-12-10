package biz

import (
	"context"
	"encoding/json"
	"strings"
	"time"

	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
)

// ---------------------------------------------------------------------------
// 来源证明：把一个版本「是什么（镜像 + 摘要）、从哪来（仓库 / 提交 / 分支）、谁构建的（运行 / 流水线 / 节点 / 触发人）、
// 附了什么（SBOM / 签名）、去了哪（各环境的发布、谁发的、哪张审批单）」串成一张视图，并按登记的事实生成一份
// SLSA Provenance v1 statement 供下载。密码学意义上的证明是 sign 步骤附在镜像上的签名与 attestation（用 verify_command
// 自行核验）；这里的 statement 是同一批事实的可读副本，不带签名。
// ---------------------------------------------------------------------------

// provenanceDeploymentLimit 视图里列出的发布记录条数上限。
const provenanceDeploymentLimit = 50

// ProvenanceRepo 来源证明视图的只读查询。
type ProvenanceRepo interface {
	// Deployments 版本的发布记录（最新在前，至多 limit 条）。
	Deployments(ctx context.Context, versionID string, limit int) ([]*ProvenanceDeployment, error)
}

// ProvenanceDeployment 版本的一次发布：去了哪个环境、谁发的、哪张审批单、结果如何。
type ProvenanceDeployment struct {
	ReleaseID    string
	EnvID        string
	EnvName      string
	EnvClass     string
	Kind         int32
	Status       int32
	Actor        string
	ActorName    string
	TicketID     string
	TicketNumber string
	// Current 该环境此刻跑的就是这次发布（该应用在该环境最近一次成功的发布）。
	Current    bool
	CreateTime time.Time
	FinishTime *time.Time
}

// ProvenanceBuild 构建这个版本的运行与作业。
type ProvenanceBuild struct {
	RunID        string
	RunNumber    int64
	PipelineID   string
	PipelineName string
	Trigger      int32
	Actor        string
	ActorName    string
	// JobName / RunnerID / RunnerName 产出镜像的作业与执行它的节点（作业记录已不在时为空）。
	JobName    string
	RunnerID   string
	RunnerName string
	StartTime  *time.Time
	FinishTime *time.Time
}

// ProvenanceSource 源码。
type ProvenanceSource struct {
	RepoURL string
	Commit  string
	Ref     string
	// Protected 构建引用是否受保护（标签或应用缺省分支，且不是合并请求）；nil = 运行记录已清除，无从判断。
	Protected *bool
}

// Provenance 版本的来源证明视图。
type Provenance struct {
	Version *Version
	AppName string
	// Build 构建信息；nil = 运行记录已清除（版本不是由运行登记的，或运行已过保留期）。
	Build  *ProvenanceBuild
	Source ProvenanceSource
	// SBOM 已生成时非空；SBOMRunID 存放 SBOM 制品的运行；SBOMExpireTime 制品的到期时间（nil = 制品已不在，
	// 但 SBOM 若已作为 attestation 附到镜像上，仍可从镜像仓库取回）。
	SBOM           *cc.SBOMInfo
	SBOMRunID      string
	SBOMExpireTime *time.Time
	// Signature 已签名时非空；DigestMatch 签名的摘要与版本摘要一致。
	Signature   *cc.SignatureInfo
	DigestMatch bool
	Deployments []*ProvenanceDeployment
	// StatementJSON 按登记的事实生成的 in-toto statement（SLSA Provenance v1，缩进的 JSON）。
	StatementJSON string
	// VerifyCommand 核验镜像签名的命令；VerifyAttestationCommand 核验并取出来源证明 attestation 的命令（已附时非空）。
	VerifyCommand            string
	VerifyAttestationCommand string
}

// ProvenanceDeps ProvenanceUsecase 的依赖。
type ProvenanceDeps struct {
	Repo      ProvenanceRepo
	Versions  VersionRepo
	Apps      ApplicationRepo
	Runs      RunRepo
	Runners   RunnerRepo
	Artifacts ArtifactRepo
	Settings  SettingRepo
	Scopes    *ScopeUsecase
	Dir       Directory
}

// ProvenanceUsecase 版本的来源证明。
type ProvenanceUsecase struct {
	d ProvenanceDeps
}

// NewProvenanceUsecase new a ProvenanceUsecase.
func NewProvenanceUsecase(d ProvenanceDeps) *ProvenanceUsecase { return &ProvenanceUsecase{d: d} }

// Get 版本的来源证明视图：项目 LevelView；版本不存在或无权返回 ErrVersionNotFound。
func (uc *ProvenanceUsecase) Get(ctx context.Context, userID, versionID string) (*Provenance, error) {
	if err := requireFeature(ctx, uc.d.Settings, cc.FeatureSupplyChain); err != nil {
		return nil, err
	}
	v, err := uc.d.Versions.Get(ctx, versionID)
	if err != nil {
		return nil, err
	}
	if _, err := uc.d.Scopes.Require(ctx, userID, v.ProjectID, cc.LevelView); err != nil {
		if errorsIs(err, ErrProjectNotFound) {
			return nil, ErrVersionNotFound
		}
		return nil, err
	}
	app, err := uc.d.Apps.Get(ctx, v.AppID)
	if err != nil {
		return nil, err
	}
	out := &Provenance{
		Version: v, AppName: app.Name, Source: ProvenanceSource{RepoURL: app.RepoURL, Commit: v.CommitSHA, Ref: v.Ref},
		SBOM: v.Attestation.SBOM, Signature: v.Attestation.Signature, DigestMatch: v.Signed(),
	}
	// 运行记录有保留期：清除后版本仍在，构建信息缺省。
	var run *Run
	var job *Job
	if v.RunID != "" {
		switch r, err := uc.d.Runs.Get(ctx, v.RunID); {
		case err == nil:
			run = r
			jobs, err := uc.d.Runs.Jobs(ctx, r.ID)
			if err != nil {
				return nil, err
			}
			job = buildJob(jobs, v.Digest)
		case !errorsIs(err, ErrRunNotFound):
			return nil, err
		}
	}
	if run != nil {
		protected := protectedSource(run, app)
		out.Source.Protected = &protected
		out.Build = &ProvenanceBuild{
			RunID: run.ID, RunNumber: run.Number, PipelineID: run.PipelineID, PipelineName: run.PipelineName, Trigger: run.Trigger, Actor: run.Actor,
			StartTime: run.StartTime, FinishTime: run.FinishTime,
		}
		if job != nil {
			out.Build.JobName, out.Build.RunnerID, out.Build.StartTime, out.Build.FinishTime = job.Name, job.RunnerID, job.StartTime, job.FinishTime
		}
		if out.SBOM != nil {
			out.SBOMRunID = run.ID
			if arts, err := uc.d.Artifacts.ListByRun(ctx, run.ID); err == nil {
				for _, a := range arts {
					if a.Name == out.SBOM.Artifact {
						expire := a.ExpireTime
						out.SBOMExpireTime = &expire
					}
				}
			}
		}
	}
	if out.Deployments, err = uc.d.Repo.Deployments(ctx, v.ID, provenanceDeploymentLimit); err != nil {
		return nil, err
	}
	uc.fillNames(ctx, out)
	if v.Kind == cc.VersionImage {
		stmt, err := json.MarshalIndent(cc.BuildProvenance(provenanceFacts(v, app, run, job)), "", "  ")
		if err != nil {
			return nil, err
		}
		out.StatementJSON = string(stmt)
		out.VerifyCommand, out.VerifyAttestationCommand = verifyCommands(v)
	}
	return out, nil
}

// fillNames 填用户与节点的显示名（尽力而为）。
func (uc *ProvenanceUsecase) fillNames(ctx context.Context, p *Provenance) {
	var users []string
	if p.Build != nil && p.Build.Actor != "" {
		users = append(users, p.Build.Actor)
	}
	for _, d := range p.Deployments {
		if d.Actor != "" {
			users = append(users, d.Actor)
		}
	}
	if names, err := uc.d.Dir.UserNames(ctx, dedupe(users...)); err == nil {
		if p.Build != nil {
			p.Build.ActorName = names[p.Build.Actor]
		}
		for _, d := range p.Deployments {
			d.ActorName = names[d.Actor]
		}
	}
	if p.Build != nil && p.Build.RunnerID != "" {
		if names, err := uc.d.Runners.Names(ctx, []string{p.Build.RunnerID}); err == nil {
			p.Build.RunnerName = names[p.Build.RunnerID]
		}
	}
}

// buildJob 产出该镜像摘要的作业（成功且 IMAGE_DIGEST 一致）；没有返回 nil。
func buildJob(jobs []*Job, digest string) *Job {
	for _, j := range jobs {
		if j.Status == cc.JobSucceeded && digest != "" && j.Outputs[cc.OutputImageDigest] == digest {
			return j
		}
	}
	return nil
}

// protectedSource 构建引用是否受保护：与引擎下发受保护凭据的口径一致（合并请求不算；应用缺省分支算；标签按应用的受保护标签规则，未配置 = 都算）。
func protectedSource(run *Run, app *Application) bool {
	ev := &run.Event
	if ev.MR != nil {
		return false
	}
	if ev.Tag != "" {
		return cc.TagProtected(app.ProtectedTags, ev.Tag)
	}
	return ev.Branch != "" && ev.Branch == app.DefaultBranch
}

// provenanceFacts 由登记的事实拼出来源证明的输入（纯函数）。run / job 可为 nil（记录已清除）：对应字段留空。
// 与节点侧 sign 步骤附到镜像上的那份口径相同、来源不同：节点用它当时手上的任务事实，这里用库里登记的事实；
// builder 标识这里没有引擎地址，统一为 reborn-cicd/runner/<节点 ID>。
func provenanceFacts(v *Version, app *Application, run *Run, job *Job) cc.ProvenanceFacts {
	f := cc.ProvenanceFacts{
		Image: v.Image, Digest: v.Digest, RepoURL: app.RepoURL, Commit: v.CommitSHA,
		Ref: strings.TrimPrefix(strings.TrimPrefix(v.Ref, "refs/heads/"), "refs/tags/"),
	}
	if run != nil {
		f.InvocationID, f.Pipeline = run.ID, run.PipelineName
		if mr := run.Event.MR; mr != nil && mr.SourceBranch != "" {
			f.Ref = mr.SourceBranch
		}
		if run.StartTime != nil {
			f.StartedOn = *run.StartTime
		}
		if run.FinishTime != nil {
			f.FinishedOn = *run.FinishTime
		}
	}
	if job != nil {
		f.Job, f.RunnerID = job.Name, job.RunnerID
		if job.StartTime != nil {
			f.StartedOn = *job.StartTime
		}
		if job.FinishTime != nil {
			f.FinishedOn = *job.FinishTime
		}
	}
	return f
}

// verifyCommands 核验命令的提示：公钥文件由使用者自备（cosign.pub，与签名私钥成对）；自建环境通常没有透明日志，
// 故带 --insecure-ignore-tlog（sign 步骤开了 tlog 的可去掉）。未签名的版本也给出命令（执行会失败，即「未签名」的证明）。
func verifyCommands(v *Version) (verify, attestation string) {
	ref := cc.ImageDigestRef(v.Image, v.Digest)
	if ref == "" {
		return "", ""
	}
	verify = "cosign verify --key cosign.pub --insecure-ignore-tlog=true " + ref
	if sig := v.Attestation.Signature; v.Signed() && sig.Provenance {
		attestation = "cosign verify-attestation --key cosign.pub --insecure-ignore-tlog=true --type slsaprovenance1 " + ref
	}
	return verify, attestation
}
