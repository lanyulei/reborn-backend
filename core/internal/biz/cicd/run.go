package biz

import (
	"context"
	"encoding/json"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"

	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
	"github.com/lanyulei/reborn/backend/kit/idgen"
	"github.com/lanyulei/reborn/backend/kit/paging"
	"github.com/lanyulei/reborn/backend/kit/txrun"
)

// 读取上限。
const (
	// logPageBytes 一次增量读取返回的日志内容上限。
	logPageBytes = 1 << 20
	// recentRuns 流水线列表里的最近运行条数。
	recentRuns = 10
)

// RunDeps 运行用例的依赖。
type RunDeps struct {
	// Artifacts 运行制品元数据（只读；引擎写）。
	Artifacts ArtifactRepo
	Txs       TxManager
	Runs      RunRepo
	Pipelines PipelineRepo
	Apps      ApplicationRepo
	Projects  ProjectRepo
	Versions  VersionRepo
	Logs      LogRepo
	Archive   ArchiveStore
	Runners   RunnerRepo
	Settings  SettingRepo
	Scopes    *ScopeUsecase
	Dir       Directory
	Perms     Permissions
	Clock     Clock
	// Policy 策略判定（必含步骤 / 镜像白名单 / 自动部署范围 / 质量门禁）；测试可为 nil。
	Policy *PolicyUsecase
}

// RunUsecase 运行：建单（冻结规格、求值条件、展开变量、并发与配额）、查询、日志、取消、重跑。
// 运行状态由作业结算（kit/cicdcontract.Settle）推进：runner 作业由引擎推进，平台作业由 PlatformUsecase 推进。
type RunUsecase struct {
	d RunDeps
}

// NewRunUsecase new a RunUsecase.
func NewRunUsecase(d RunDeps) *RunUsecase {
	if d.Clock == nil {
		d.Clock = time.Now
	}
	return &RunUsecase{d: d}
}

// CreateRunInput 建单入参。
type CreateRunInput struct {
	Pipeline *Pipeline
	Project  *Project
	// App 流水线绑定的应用；工具流水线为 nil。
	App *Application
	// Spec 已编译的规格（仓库文件来源由调用方按提交编译）。
	Spec       *cc.Spec
	Trigger    int32
	TriggerRef string
	Actor      string
	Event      cc.Event
	Inputs     map[string]any
	// ReleaseID 发布流水线的运行所属的发布；Extra 额外注入的变量（如 RELEASE_ID）。
	ReleaseID string
	Extra     map[string]string
	// Reuse 重跑时沿用的成功作业：作业名 → 输出。
	Reuse map[string]map[string]string
	// SkipMaintenance 维护模式下仍允许（发布流水线）。
	SkipMaintenance bool
	// UpstreamRunID platform/trigger 触发时的上游运行。
	UpstreamRunID string
}

var branchSanitize = regexp.MustCompile(`[^a-z0-9-]+`)

// versionName 版本名：有 tag 用 tag；否则 <分支>-<日期>-<短提交号>（分支规整为小写字母数字连字符）。
func versionName(ev *cc.Event, now time.Time) string {
	if ev.Tag != "" {
		return ev.Tag
	}
	branch := branchSanitize.ReplaceAllString(strings.ToLower(ev.Branch), "-")
	branch = strings.Trim(branch, "-")
	if branch == "" {
		branch = "build"
	}
	if len(branch) > 40 {
		branch = branch[:40]
	}
	sha := ev.SHA
	if len(sha) > 7 {
		sha = sha[:7]
	}
	if sha == "" {
		return branch + "-" + now.Format("20060102-150405")
	}
	return branch + "-" + now.Format("20060102") + "-" + sha
}

// ImageRepo 应用的镜像引用（不含标签）：<仓库地址>/<前缀><image_repo>；没有镜像仓库时只有路径。
func ImageRepo(app *Application, project *Project, reg *Registry) string {
	path := app.ImageRepo
	if path == "" {
		path = project.Code + "/" + app.Name
	}
	if reg == nil {
		return path
	}
	return reg.Server + "/" + reg.Prefix + path
}

// systemVars 运行创建时就能确定的系统变量（也用于表达式求值与 ${} 展开）。
func (uc *RunUsecase) systemVars(in *CreateRunInput, number int64, image string, now time.Time) map[string]string {
	ev := &in.Event
	short := ev.SHA
	if len(short) > 7 {
		short = short[:7]
	}
	vars := map[string]string{
		"PIPELINE": in.Pipeline.Name, "PROJECT": in.Project.Code, "EVENT": cc.TriggerEvent(in.Trigger),
		"REF": ev.Ref, "BRANCH": ev.Branch, "TAG": ev.Tag, "COMMIT": ev.SHA, "COMMIT_SHORT": short, "SHA": ev.SHA,
		"RUN_NUMBER": strconv.FormatInt(number, 10), "ACTOR": in.Actor, "VERSION": versionName(ev, now),
	}
	if in.App != nil {
		vars["APP"] = in.App.Name
		vars["IMAGE"] = image
	}
	// 定义来源随运行冻结（系统变量优先级最高，定义里的 variables 盖不掉）：平台作业按运行创建时的来源判定，
	// 不受之后流水线被改成别的来源影响（见 PlatformUsecase.mrBlocked）。重跑经 Extra 沿用原运行的值。
	vars[varPipelineSource] = pipelineSourceName(in.Pipeline.Source)
	for k, v := range in.Extra {
		vars[k] = v
	}
	return vars
}

// varPipelineSource 系统变量：运行创建时流水线的定义来源（repo = 仓库文件，platform = 平台定义）。
const varPipelineSource = "PIPELINE_SOURCE"

func pipelineSourceName(source int32) string {
	if source == cc.SourceRepo {
		return "repo"
	}
	return "platform"
}

// mergeVars 变量按优先级合并（低 → 高）：应用 → 流水线 → 定义里的 variables → 系统变量；输入以 INPUT_<CODE> 注入。
func mergeVars(in *CreateRunInput, system map[string]string) map[string]string {
	out := map[string]string{}
	if in.App != nil {
		for k, v := range in.App.Variables {
			out[k] = v
		}
	}
	for k, v := range in.Pipeline.Variables {
		out[k] = v
	}
	for k, v := range in.Spec.Variables {
		out[k] = v
	}
	for k, v := range in.Inputs {
		out["INPUT_"+strings.ToUpper(k)] = fmt.Sprint(v)
	}
	for k, v := range system {
		out[k] = v
	}
	return out
}

// expandJob 展开作业里可在创建期确定的 ${VAR} 引用（镜像、参数、环境变量）。脚本内容不展开——它们在容器里
// 以环境变量形式拿到同一批值。
func expandJob(j *cc.JobSpec, vars map[string]string) {
	j.Image = cc.Expand(j.Image, vars)
	for k, v := range j.With {
		j.With[k] = cc.Expand(v, vars)
	}
	for k, v := range j.Env {
		j.Env[k] = cc.Expand(v, vars)
	}
	for i := range j.Services {
		j.Services[i].Image = cc.Expand(j.Services[i].Image, vars)
		for k, v := range j.Services[i].Env {
			j.Services[i].Env[k] = cc.Expand(v, vars)
		}
	}
	for i := range j.Steps {
		st := &j.Steps[i]
		st.Image = cc.Expand(st.Image, vars)
		for k, v := range st.With {
			st.With[k] = cc.Expand(v, vars)
		}
		for k, v := range st.Env {
			st.Env[k] = cc.Expand(v, vars)
		}
	}
}

// cloneSpec 深拷贝规格（冻结前不能改到流水线上缓存的那一份）。
func cloneSpec(s *cc.Spec) (*cc.Spec, error) {
	raw, err := json.Marshal(s)
	if err != nil {
		return nil, err
	}
	var out cc.Spec
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// CreateTx 在调用方事务里建单：编号、冻结规格、求值条件、展开变量、并发组、配额；之后结算一次让根作业排队。
// 返回的运行只带基本字段（调用方需要完整视图再 Get）。
func (uc *RunUsecase) CreateTx(ctx context.Context, tx Tx, in *CreateRunInput) (*Run, error) {
	// 事务里的只读查询（设置 / 策略 / 豁免）复用本事务的连接，不再向连接池另取一条。
	ctx = txrun.NewContext(ctx, tx)
	if !in.SkipMaintenance {
		if s, err := uc.d.Settings.Get(ctx); err != nil {
			return nil, err
		} else if s.Maintenance {
			return nil, detail(ErrMaintenance, "%s", maintenanceMessage(s))
		}
	}
	if !in.Pipeline.Enabled {
		return nil, ErrPipelineDisabled
	}
	spec, err := cloneSpec(in.Spec)
	if err != nil {
		return nil, err
	}
	spec.Normalize()
	if err := spec.Validate(); err != nil {
		return nil, detail(ErrPipelineInvalid, "%s", err.Error())
	}
	if err := requireMatrix(ctx, uc.d.Settings, spec); err != nil {
		return nil, err
	}
	if err := requireSupplyChain(ctx, uc.d.Settings, spec); err != nil {
		return nil, err
	}
	now := uc.d.Clock()
	number, err := uc.d.Pipelines.NextNumberTx(ctx, tx, in.Pipeline.ID)
	if err != nil {
		return nil, err
	}
	image := ""
	if in.App != nil {
		image = in.Extra["IMAGE"]
	}
	system := uc.systemVars(in, number, image, now)
	vars := mergeVars(in, system)
	spec.Variables = vars
	exprCtx := &cc.ExprContext{Values: system, Inputs: in.Inputs, Vars: vars}

	runID, err := idgen.NewID()
	if err != nil {
		return nil, err
	}
	// 策略：必含步骤就地注入、镜像白名单与自动部署范围校验（发布流水线的运行不受这些规则约束）。
	if uc.d.Policy != nil && in.Trigger != cc.TriggerRelease {
		subj := &PolicySubject{Phase: PolicyPhaseRun, ProjectID: in.Project.ID, PipelineID: in.Pipeline.ID, Actor: in.Actor, Trigger: in.Trigger, RunID: runID, Spec: spec, Vars: vars}
		if in.App != nil {
			subj.AppID = in.App.ID
		}
		if _, err := uc.d.Policy.Evaluate(ctx, subj); err != nil {
			return nil, err
		}
		if err := spec.Validate(); err != nil {
			return nil, detail(ErrPipelineInvalid, "after policy injection: %s", err.Error())
		}
	}
	group := ""
	if spec.Concurrency != nil {
		group = in.Pipeline.ID + ":" + cc.Expand(spec.Concurrency.Group, vars)
		if len(group) > 255 {
			group = group[:255]
		}
	}
	jobs := make([]*Job, 0, len(spec.Jobs))
	for i := range spec.Jobs {
		js := spec.Jobs[i]
		expandJob(&js, vars)
		spec.Jobs[i] = js
		jobID, err := idgen.NewID()
		if err != nil {
			return nil, err
		}
		j := &Job{
			ID: jobID, RunID: runID, ProjectID: in.Project.ID, Name: js.Name, Stage: js.Stage, Position: int32(i),
			Kind: js.Kind, Needs: js.Needs, RunOn: js.RunOn, Spec: js, Zone: js.RunsOn.Zone, Labels: js.RunsOn.Labels,
			Status: cc.JobWaiting, Attempt: 1, Steps: []cc.StepState{}, Outputs: map[string]string{},
		}
		if js.Kind == cc.JobKindPlatform {
			j.Attempt = 0 // 平台作业的尝试次数按领取累加（workq），第一次处理即 1
		}
		if js.Needs == nil {
			j.Needs = []string{}
		}
		if js.RunsOn.Labels == nil {
			j.Labels = []string{}
		}
		if ok, err := cc.Eval(js.If, exprCtx); err != nil {
			return nil, detail(ErrPipelineInvalid, "job %q: if: %s", js.Name, err.Error())
		} else if !ok {
			j.Status, j.Error = cc.JobSkipped, "条件不满足"
		}
		if outputs, ok := in.Reuse[js.Name]; ok {
			j.Status, j.Outputs, j.Error = cc.JobSucceeded, outputs, ""
			if j.Outputs == nil {
				j.Outputs = map[string]string{}
			}
		}
		for k := range js.Steps {
			j.Steps = append(j.Steps, cc.StepState{No: int32(k + 1), Name: js.Steps[k].Name, Status: cc.StepPending})
		}
		jobs = append(jobs, j)
	}
	held := false
	if in.Trigger != cc.TriggerRelease {
		active, err := uc.d.Runs.ActiveCount(ctx, tx, in.Project.ID)
		if err != nil {
			return nil, err
		}
		held = active >= int(in.Project.MaxConcurrent)
	}
	if spec.Concurrency != nil && spec.Concurrency.CancelInProgress {
		if _, err := uc.d.Runs.CancelGroupTx(ctx, tx, group, runID); err != nil {
			return nil, err
		}
	} else if group != "" && !held && in.Trigger != cc.TriggerRelease {
		// 排队型并发组：同组还有未结束的运行时暂缓，由准入循环在前一条结束后按建单顺序放行
		// （上面的 ActiveCount 已锁住项目行，同一项目的建单与放行串行，不会两条同时判为「组内空闲」）。
		busy, err := uc.d.Runs.GroupActiveTx(ctx, tx, group)
		if err != nil {
			return nil, err
		}
		held = busy
	}
	timeout := spec.TimeoutS
	if timeout <= 0 {
		timeout = cc.DefaultRunTimeoutS
	}
	run := &Run{
		ID: runID, ProjectID: in.Project.ID, PipelineID: in.Pipeline.ID, PipelineName: in.Pipeline.Name, Number: number,
		Trigger: in.Trigger, TriggerRef: in.TriggerRef, Actor: in.Actor, Event: in.Event, Inputs: in.Inputs, Spec: spec,
		Status: cc.RunQueued, Held: held, ConcurrencyGroup: group, ReleaseID: in.ReleaseID, TimeoutS: timeout, CreateTime: now, UpstreamRunID: in.UpstreamRunID,
	}
	if in.App != nil {
		run.AppID = in.App.ID
	}
	if err := uc.d.Runs.CreateTx(ctx, tx, &NewRun{Run: run, Jobs: jobs}); err != nil {
		return nil, err
	}
	if _, err := cc.Settle(ctx, tx, runID); err != nil {
		return nil, err
	}
	return run, nil
}

// maintenanceMessage 维护模式的提示。
func maintenanceMessage(s *Settings) string {
	if s.MaintenanceReason != "" {
		return "the delivery platform is in maintenance mode: " + s.MaintenanceReason
	}
	return "the delivery platform is in maintenance mode; please try again later"
}

// Create 独立事务建单。
func (uc *RunUsecase) Create(ctx context.Context, in *CreateRunInput) (*Run, error) {
	var run *Run
	err := uc.d.Txs.WithinTx(ctx, func(tx Tx) error {
		var err error
		run, err = uc.CreateTx(ctx, tx, in)
		return err
	})
	if err != nil {
		return nil, err
	}
	return uc.d.Runs.Get(ctx, run.ID)
}

// ---------------------------------------------------------------------------
// 查询
// ---------------------------------------------------------------------------

// List 分页查询运行（按数据范围过滤；mine 只看自己触发的）。
func (uc *RunUsecase) List(ctx context.Context, userID string, filter RunFilter, mine bool, page, pageSize int64) ([]*Run, int64, error) {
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
	if mine {
		filter.Actor = userID
	}
	items, total, err := uc.d.Runs.List(ctx, filter, page, pageSize)
	if err != nil {
		return nil, 0, err
	}
	uc.fill(ctx, items)
	return items, total, nil
}

// Get 运行详情与作业（须有项目查看档位）。
func (uc *RunUsecase) Get(ctx context.Context, userID, id string) (*Run, []*Job, error) {
	run, err := uc.d.Runs.Get(ctx, id)
	if err != nil {
		return nil, nil, err
	}
	if _, err := uc.d.Scopes.Require(ctx, userID, run.ProjectID, cc.LevelView); err != nil {
		if errorsIs(err, ErrProjectNotFound) {
			return nil, nil, ErrRunNotFound
		}
		return nil, nil, err
	}
	jobs, err := uc.d.Runs.Jobs(ctx, id)
	if err != nil {
		return nil, nil, err
	}
	uc.fill(ctx, []*Run{run})
	uc.fillJobs(ctx, jobs)
	return run, jobs, nil
}

// fill 填显示名。
func (uc *RunUsecase) fill(ctx context.Context, items []*Run) {
	var users, projects, apps, versions []string
	for _, r := range items {
		if r.Actor != "" {
			users = append(users, r.Actor)
		}
		if r.Event.AuthorUserID != "" {
			users = append(users, r.Event.AuthorUserID)
		}
		projects = append(projects, r.ProjectID)
		if r.AppID != "" {
			apps = append(apps, r.AppID)
		}
		if r.VersionID != "" {
			versions = append(versions, r.VersionID)
		}
	}
	userNames, _ := uc.d.Dir.UserNames(ctx, users)
	projectNames, _ := uc.d.Projects.Names(ctx, projects)
	appNames, _ := uc.d.Apps.Names(ctx, apps)
	versionNames, _ := uc.d.Versions.Names(ctx, versions)
	for _, r := range items {
		r.ActorName = userNames[r.Actor]
		r.EventAuthorName = userNames[r.Event.AuthorUserID]
		r.ProjectName = projectNames[r.ProjectID]
		r.AppName = appNames[r.AppID]
		r.VersionName = versionNames[r.VersionID]
	}
}

func (uc *RunUsecase) fillJobs(ctx context.Context, jobs []*Job) {
	var ids []string
	for _, j := range jobs {
		if j.RunnerID != "" {
			ids = append(ids, j.RunnerID)
		}
	}
	if len(ids) == 0 {
		return
	}
	names, err := uc.d.Runners.Names(ctx, ids)
	if err != nil {
		return
	}
	for _, j := range jobs {
		j.RunnerName = names[j.RunnerID]
	}
}

// Log 增量读取作业日志；日志已归档时从对象存储读取（整块返回）。
func (uc *RunUsecase) Log(ctx context.Context, userID, runID, jobID string, afterSeq int64, download bool) (*LogPage, error) {
	run, err := uc.d.Runs.Get(ctx, runID)
	if err != nil {
		return nil, err
	}
	if _, err := uc.d.Scopes.Require(ctx, userID, run.ProjectID, cc.LevelView); err != nil {
		if errorsIs(err, ErrProjectNotFound) {
			return nil, ErrRunNotFound
		}
		return nil, err
	}
	job, err := uc.d.Runs.Job(ctx, runID, jobID)
	if err != nil {
		return nil, err
	}
	page := &LogPage{Status: job.Status, Truncated: job.LogTruncated, Archived: job.LogArchived}
	if job.LogArchived {
		// 归档日志整块返回：只有从头读（afterSeq == 0）才取对象，跟随请求不白取一次全量。
		if afterSeq == 0 {
			raw, err := uc.d.Archive.Get(ctx, ArchiveKey(job))
			if err != nil {
				return nil, fmt.Errorf("read archived log: %w", err)
			}
			index, _ := uc.d.Archive.Get(ctx, ArchiveIndexKey(job))
			page.Chunks = splitArchive(raw, index, job.LogSeq)
		}
		page.LastSeq = job.LogSeq
		return page, nil
	}
	limit := logPageBytes
	if download {
		limit = cc.MaxLogBytes
	}
	chunks, err := uc.d.Logs.Read(ctx, jobID, afterSeq, limit)
	if err != nil {
		return nil, err
	}
	page.Chunks = chunks
	page.LastSeq = afterSeq
	if n := len(chunks); n > 0 {
		page.LastSeq = chunks[n-1].Seq
	}
	page.More = page.LastSeq < job.LogSeq
	return page, nil
}

// ArchiveKey 作业日志在对象存储里的键。
func ArchiveKey(j *Job) string { return "cicd/" + j.ProjectID + "/" + j.RunID + "/" + j.ID + ".log" }

// ArchiveIndexKey 归档日志的步骤边界索引（ArchiveSegment 数组，按正文字节顺序）。
func ArchiveIndexKey(j *Job) string { return ArchiveKey(j) + ".steps.json" }

// ArchiveSegment 归档正文里连续属于同一步骤的一段。
type ArchiveSegment struct {
	Step  int32 `json:"step"`
	Bytes int   `json:"bytes"`
}

// splitArchive 按步骤索引把归档正文切成块（索引缺失或不一致时整体算作业级一块）。
func splitArchive(raw []byte, index []byte, lastSeq int64) []LogChunk {
	var segments []ArchiveSegment
	total := 0
	if len(index) > 0 && json.Unmarshal(index, &segments) == nil {
		for _, s := range segments {
			total += s.Bytes
		}
	}
	if len(segments) == 0 || total != len(raw) {
		return []LogChunk{{Seq: lastSeq, Content: string(raw)}}
	}
	out := make([]LogChunk, 0, len(segments))
	off := 0
	for i, s := range segments {
		out = append(out, LogChunk{Seq: lastSeq - int64(len(segments)-1-i), Step: s.Step, Content: string(raw[off : off+s.Bytes])})
		off += s.Bytes
	}
	return out
}

// JobForStream 流式日志的前置：校验权限，返回作业（server 层据此轮询热表）。
func (uc *RunUsecase) JobForStream(ctx context.Context, userID, runID, jobID string) (*Job, error) {
	run, err := uc.d.Runs.Get(ctx, runID)
	if err != nil {
		return nil, err
	}
	if _, err := uc.d.Scopes.Require(ctx, userID, run.ProjectID, cc.LevelView); err != nil {
		if errorsIs(err, ErrProjectNotFound) {
			return nil, ErrRunNotFound
		}
		return nil, err
	}
	return uc.d.Runs.Job(ctx, runID, jobID)
}

// ReadChunks 流式日志用：读热表里序号大于 afterSeq 的块（不做权限检查，调用方已过 JobForStream）。
func (uc *RunUsecase) ReadChunks(ctx context.Context, jobID string, afterSeq int64) ([]LogChunk, error) {
	return uc.d.Logs.Read(ctx, jobID, afterSeq, logPageBytes)
}

// JobState 流式日志用：作业当前状态与日志进度。
func (uc *RunUsecase) JobState(ctx context.Context, runID, jobID string) (*Job, error) {
	return uc.d.Runs.Job(ctx, runID, jobID)
}

// ---------------------------------------------------------------------------
// 取消 / 重跑
// ---------------------------------------------------------------------------

// Cancel 取消运行：须开发档，或本人触发的。排队中的作业直接取消；执行中的等节点得知；结算后运行落为已取消。
func (uc *RunUsecase) Cancel(ctx context.Context, userID, id string) error {
	run, err := uc.d.Runs.Get(ctx, id)
	if err != nil {
		return err
	}
	if run.Actor != userID {
		if _, err := uc.d.Scopes.Require(ctx, userID, run.ProjectID, cc.LevelDevelop); err != nil {
			if errorsIs(err, ErrProjectNotFound) {
				return ErrRunNotFound
			}
			return err
		}
	} else if _, err := uc.d.Scopes.Require(ctx, userID, run.ProjectID, cc.LevelView); err != nil {
		return err
	}
	if !cc.RunActive(run.Status) {
		return ErrRunFinished
	}
	return uc.d.Txs.WithinTx(ctx, func(tx Tx) error {
		changed, err := uc.d.Runs.CancelTx(ctx, tx, id, userID)
		if err != nil {
			return err
		}
		if !changed {
			return ErrRunFinished
		}
		// 排队 / 等待中的作业已被置为已取消；执行中的要等节点报结束。此时结算：若已无未结束作业，运行即落终态。
		_, err = cc.Settle(ctx, tx, id)
		return err
	})
}

// Rerun 重跑：同一提交、同一输入新建一次运行；failedOnly 时成功作业的输出直接沿用。
func (uc *RunUsecase) Rerun(ctx context.Context, userID, id string, failedOnly bool) (*Run, error) {
	run, err := uc.d.Runs.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	if _, err := uc.d.Scopes.Require(ctx, userID, run.ProjectID, cc.LevelDevelop); err != nil {
		if errorsIs(err, ErrProjectNotFound) {
			return nil, ErrRunNotFound
		}
		return nil, err
	}
	if cc.RunActive(run.Status) {
		return nil, ErrRunActive
	}
	if run.Trigger == cc.TriggerRelease {
		return nil, detail(ErrRunActive, "release runs cannot be rerun; create a new release instead")
	}
	pipeline, err := uc.d.Pipelines.Get(ctx, run.PipelineID)
	if err != nil {
		return nil, err
	}
	project, err := uc.d.Projects.Get(ctx, run.ProjectID)
	if err != nil {
		return nil, err
	}
	var app *Application
	if run.AppID != "" {
		if app, err = uc.d.Apps.Get(ctx, run.AppID); err != nil {
			return nil, err
		}
	}
	var reuse map[string]map[string]string
	if failedOnly {
		jobs, err := uc.d.Runs.Jobs(ctx, id)
		if err != nil {
			return nil, err
		}
		reuse = map[string]map[string]string{}
		for _, j := range jobs {
			if j.Status == cc.JobSucceeded {
				reuse[j.Name] = j.Outputs
			}
		}
	}
	// 重跑沿用冻结的规格（含当时的变量与镜像）：系统变量里的 RUN_NUMBER / ACTOR 换成这次的。
	spec, err := cloneSpec(run.Spec)
	if err != nil {
		return nil, err
	}
	extra := map[string]string{}
	for _, k := range []string{"IMAGE", "VERSION", varPipelineSource} {
		if v, ok := run.Spec.Variables[k]; ok {
			extra[k] = v
		}
	}
	return uc.Create(ctx, &CreateRunInput{
		Pipeline: pipeline, Project: project, App: app, Spec: spec, Trigger: run.Trigger, TriggerRef: run.ID,
		Actor: userID, Event: run.Event, Inputs: run.Inputs, Extra: extra, Reuse: reuse,
	})
}

// ---------------------------------------------------------------------------
// 版本登记（运行产出）
// ---------------------------------------------------------------------------

// EnsureVersionTx 由运行的作业输出登记版本（幂等）：找到带 IMAGE_DIGEST 的作业输出 → 以 VERSION 为名建版本并记到运行上。
// 没有镜像输出返回 (nil, nil)。
func (uc *RunUsecase) EnsureVersionTx(ctx context.Context, tx Tx, run *Run, jobs []*Job) (*Version, error) {
	if run.AppID == "" {
		return nil, nil
	}
	if run.VersionID != "" {
		// 版本已登记（部署作业先于签名作业结束）：把之后才产出的签名 / SBOM 补记上。
		v, err := uc.d.Versions.GetTx(ctx, tx, run.VersionID)
		if err != nil {
			return nil, err
		}
		return v, uc.attestVersionTx(ctx, tx, v, jobs)
	}
	var image, digest string
	var reports *cc.Reports
	for _, j := range jobs {
		if d := j.Outputs[cc.OutputImageDigest]; d != "" && j.Status == cc.JobSucceeded {
			digest = d
			image = j.Outputs[cc.OutputImage]
		}
		if j.Reports != nil {
			reports = mergeReports(reports, j.Reports)
		}
	}
	// 质量门禁：不通过则不登记版本（该次运行的产物不能发布）；命中由 Evaluate 记录。
	if uc.d.Policy != nil {
		if _, err := uc.d.Policy.Evaluate(ctx, &PolicySubject{
			Phase: PolicyPhaseReport, ProjectID: run.ProjectID, AppID: run.AppID, PipelineID: run.PipelineID, Actor: run.Actor, Trigger: run.Trigger, RunID: run.ID, Reports: reports,
		}); err != nil {
			return nil, err
		}
	}
	kind := cc.VersionImage
	if digest == "" {
		// 没有镜像输出：有通用制品输出（upload-artifact 的 ARTIFACT / ARTIFACT_SHA256）时登记为制品版本（主机应用）。
		name, sum := artifactOutputs(jobs)
		if sum == "" {
			return nil, nil
		}
		if !validArtifactSHA256(sum) || !cc.ValidArtifactName(name) {
			return nil, detail(ErrPipelineInvalid, "job outputs ARTIFACT %q / ARTIFACT_SHA256 %q are not a valid artifact reference", name, sum)
		}
		image, digest, kind = name, "sha256:"+sum, cc.VersionArtifact
	}
	if kind == cc.VersionImage {
		if !cc.ValidDigest(digest) {
			return nil, detail(ErrPipelineInvalid, "job output IMAGE_DIGEST %q is not a valid sha256 digest", digest)
		}
		if image == "" {
			image = run.Spec.Variables["IMAGE"] + ":" + run.Spec.Variables["VERSION"]
		}
		if i := strings.Index(image, "@"); i >= 0 {
			image = image[:i]
		}
		if !cc.ValidImage(image) {
			return nil, detail(ErrPipelineInvalid, "job output IMAGE %q is not a valid image reference", image)
		}
	}
	name := run.Spec.Variables["VERSION"]
	if v := run.Spec.Variables["OUTPUT_VERSION"]; v != "" {
		name = v
	}
	for _, j := range jobs {
		if v := j.Outputs[cc.OutputVersion]; v != "" {
			name = v
		}
	}
	if name == "" || len(name) > 128 {
		return nil, detail(ErrPipelineInvalid, "version name %q is invalid", name)
	}
	id, err := idgen.NewID()
	if err != nil {
		return nil, err
	}
	v := &Version{
		ID: id, ProjectID: run.ProjectID, AppID: run.AppID, Name: name, Kind: kind, Image: image, Digest: digest,
		CommitSHA: run.Event.SHA, CommitTime: eventCommitTime(run.Event), Ref: run.Event.Ref, RunID: run.ID, Reports: reports,
	}
	vid, _, err := uc.d.Versions.CreateTx(ctx, tx, v)
	if err != nil {
		return nil, err
	}
	v.ID = vid
	if err := uc.d.Runs.SetVersionTx(ctx, tx, run.ID, vid); err != nil {
		return nil, err
	}
	return v, uc.attestVersionTx(ctx, tx, v, jobs)
}

// mergeReports 合并多个作业的报告摘要（取各自有的部分）。
func mergeReports(a, b *cc.Reports) *cc.Reports {
	if a == nil {
		cp := *b
		return &cp
	}
	if b.Tests != nil {
		a.Tests = b.Tests
	}
	if b.Coverage != nil {
		a.Coverage = b.Coverage
	}
	if b.Vulns != nil {
		a.Vulns = b.Vulns
	}
	return a
}

// SiteLink 运行详情的站内路径。
func RunPath(runID string) string { return "/cicd/run/" + runID }
