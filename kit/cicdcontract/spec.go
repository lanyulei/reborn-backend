package cicdcontract

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"
)

// ---------------------------------------------------------------------------
// 规范化的流水线规格（cicd_pipeline.spec / cicd_run.spec）：YAML 或阶段模型编译后的唯一形态；
// 运行时冻结在运行上，之后定义怎么改都不影响已入队的运行。
// ---------------------------------------------------------------------------

// Spec 一条流水线的规范化规格。
type Spec struct {
	// Version 规格格式版本（当前为 1）。
	Version int `json:"version"`
	// Name 流水线显示名（可空，取流水线对象的名字）。
	Name string `json:"name,omitempty"`
	// Triggers 触发规则（YAML 的 on）。
	Triggers Triggers `json:"on"`
	// Concurrency 并发策略；nil = 不限。
	Concurrency *Concurrency `json:"concurrency,omitempty"`
	// Variables 流水线级变量（非密文）。
	Variables map[string]string `json:"variables,omitempty"`
	// TimeoutS 整条运行的最长时长；0 = DefaultRunTimeoutS。
	TimeoutS int32 `json:"timeout_s,omitempty"`
	// Jobs 作业，按定义顺序（DAG 关系在 Needs 里）。
	Jobs []JobSpec `json:"jobs"`
}

// Triggers 触发规则。空结构 = 只能手动 / API 触发。
type Triggers struct {
	Push         *PushTrigger      `json:"push,omitempty"`
	Tag          *TagTrigger       `json:"tag,omitempty"`
	MergeRequest *MRTrigger        `json:"merge_request,omitempty"`
	Schedules    []ScheduleTrigger `json:"schedule,omitempty"`
	Manual       *ManualTrigger    `json:"manual,omitempty"`
}

// PushTrigger 推送触发：分支通配（空 = 全部）、路径过滤（空 = 不过滤）。
type PushTrigger struct {
	Branches    []string `json:"branches,omitempty"`
	Paths       []string `json:"paths,omitempty"`
	IgnorePaths []string `json:"ignore_paths,omitempty"`
}

// TagTrigger 打标签触发：标签通配（空 = 全部）。
type TagTrigger struct {
	Tags []string `json:"tags,omitempty"`
}

// MRTrigger 合并请求触发：目标分支通配（空 = 全部）；Draft 为真时草稿 MR 也触发。
type MRTrigger struct {
	Branches []string `json:"branches,omitempty"`
	Draft    bool     `json:"draft,omitempty"`
}

// ScheduleTrigger 定时触发。
type ScheduleTrigger struct {
	Cron     string `json:"cron"`
	Timezone string `json:"tz,omitempty"`
	// Branch 定时运行用的分支；空 = 应用的缺省分支。
	Branch string `json:"branch,omitempty"`
}

// ManualTrigger 手动触发：输入表单（formschema 字段）。
type ManualTrigger struct {
	Inputs []Input `json:"inputs,omitempty"`
}

// Input 手动触发的一个输入项（与 internal/pkg/formschema 的字段形状一致，供前端渲染表单与后端校验）。
type Input struct {
	Code        string   `json:"code"`
	Name        string   `json:"name,omitempty"`
	Type        string   `json:"type"`
	Required    bool     `json:"required,omitempty"`
	Default     string   `json:"default,omitempty"`
	Options     []string `json:"options,omitempty"`
	Description string   `json:"description,omitempty"`
}

// 输入项类型。
const (
	InputString = "string"
	InputText   = "text"
	InputInt    = "int"
	InputBool   = "bool"
	InputEnum   = "enum"
)

// ValidInputType 报告输入项类型是否受支持。
func ValidInputType(t string) bool {
	switch t {
	case InputString, InputText, InputInt, InputBool, InputEnum:
		return true
	}
	return false
}

// Concurrency 并发策略：同组的运行互斥；CancelInProgress 为真时新运行取消同组尚未结束的旧运行，否则排队。
type Concurrency struct {
	// Group 分组表达式（可含 ${PIPELINE} / ${REF} 等变量），渲染后落在 cicd_run.concurrency_group。
	Group            string `json:"group"`
	CancelInProgress bool   `json:"cancel_in_progress,omitempty"`
}

// JobSpec 一个作业。Kind 为 runner 作业时 Image + Steps 必填；为平台作业时 Uses 必填。
type JobSpec struct {
	Name string `json:"name"`
	// Stage 阶段名（阶段模型）；YAML 直接写 needs 的作业可以没有阶段。
	Stage string `json:"stage,omitempty"`
	// Needs 前置作业名；由阶段推导出的也写在这里（运行时只看它）。
	Needs []string `json:"needs,omitempty"`
	Kind  int32    `json:"kind"`
	// If 运行条件表达式（已在编译期对事件上下文求值过：为假的作业在运行创建时即置为跳过）。
	If string `json:"if,omitempty"`
	// RunOn 相对前置作业的运行条件（RunOn*），由 If 里的 always() / failure() 推出。
	RunOn string `json:"run_on,omitempty"`

	// 以下仅 runner 作业。
	RunsOn    RunsOn            `json:"runs_on,omitempty"`
	Image     string            `json:"image,omitempty"`
	Resources Resources         `json:"resources,omitempty"`
	Services  []ServiceSpec     `json:"services,omitempty"`
	Steps     []StepSpec        `json:"steps,omitempty"`
	Env       map[string]string `json:"env,omitempty"`
	// TimeoutS 作业最长时长；0 = DefaultJobTimeoutS。
	TimeoutS int32 `json:"timeout_s,omitempty"`

	// 以下仅平台作业。
	Uses string            `json:"uses,omitempty"`
	With map[string]string `json:"with,omitempty"`

	// 以下仅矩阵展开出的作业（strategy.matrix 在编译期展开，见 p3.go）：MatrixOf 原作业名、Matrix 本条组合的取值。
	MatrixOf string            `json:"matrix_of,omitempty"`
	Matrix   map[string]string `json:"matrix,omitempty"`
	// MatrixFailFast 同一矩阵里有组合失败时，尚未开始的其余组合置为跳过（结算时判定，见 SQLSkipMatrixSiblings）。
	MatrixFailFast bool `json:"matrix_fail_fast,omitempty"`
}

// RunsOn 作业的调度要求：区域（空 = 任意）、节点必须具备的全部标签，以及执行器类型（空 = 任意）。
type RunsOn struct {
	Zone   string   `json:"zone,omitempty"`
	Labels []string `json:"labels,omitempty"`
	// Executor 要求的执行器：ExecutorNameDocker / ExecutorNameKubernetes；空 = 不限。引擎按节点心跳上报的执行器过滤。
	Executor string `json:"executor,omitempty"`
}

// 执行器名（RunsOn.Executor；与 Executor* 数值一一对应）。
const (
	ExecutorNameDocker     = "docker"
	ExecutorNameKubernetes = "kubernetes"
)

// ExecutorName 执行器数值 → 名字；未知返回空。
func ExecutorName(e int32) string {
	switch e {
	case ExecutorDocker:
		return ExecutorNameDocker
	case ExecutorKubernetes:
		return ExecutorNameKubernetes
	}
	return ""
}

// ValidExecutorName 报告 RunsOn.Executor 是否合法（空 = 不限）。
func ValidExecutorName(s string) bool {
	return s == "" || s == ExecutorNameDocker || s == ExecutorNameKubernetes
}

// Resources 作业的资源规格（docker 执行器作为容器限额；kubernetes 执行器作为 Pod requests / limits）。
type Resources struct {
	// CPUMillis 毫核；0 = 不限（docker）/ 节点缺省（kubernetes）。
	CPUMillis int32 `json:"cpu_millis,omitempty"`
	// MemoryMiB MiB；0 = 同上。
	MemoryMiB int32 `json:"memory_mib,omitempty"`
}

// ServiceSpec 作业的服务容器（数据库、缓存等），与步骤容器同一网络，按 Name 可达。
type ServiceSpec struct {
	Name    string            `json:"name"`
	Image   string            `json:"image"`
	Env     map[string]string `json:"env,omitempty"`
	Command []string          `json:"command,omitempty"`
}

// StepSpec 一个步骤：用户脚本（Run）或内置步骤（Uses: builtin/*）二选一。
type StepSpec struct {
	Name string `json:"name,omitempty"`
	// Run 脚本内容（以 Shell 解释，缺省 sh -e）。
	Run   string `json:"run,omitempty"`
	Shell string `json:"shell,omitempty"`
	// Image 覆盖本步骤的镜像；空 = 作业镜像。
	Image string `json:"image,omitempty"`
	// Uses 内置步骤（builtin/<name>@<ver>）；With 其参数。
	Uses string            `json:"uses,omitempty"`
	With map[string]string `json:"with,omitempty"`
	Env  map[string]string `json:"env,omitempty"`
	// If 步骤运行条件：空 = 前面的步骤都成功才运行；always() = 总是运行；failure() = 前面有失败才运行。
	If string `json:"if,omitempty"`
	// WorkingDir 相对工作区的目录；空 = 工作区根。
	WorkingDir string `json:"working_dir,omitempty"`
	// TimeoutS 步骤超时；0 = 不单独限制（受作业超时约束）。
	TimeoutS int32 `json:"timeout_s,omitempty"`
	// ContinueOnError 失败不算作业失败。
	ContinueOnError bool `json:"continue_on_error,omitempty"`
}

// StepState 步骤的运行时状态（cicd_run_job.steps 的元素，执行节点上报）。
type StepState struct {
	No         int32      `json:"no"`
	Name       string     `json:"name"`
	Status     int32      `json:"status"`
	ExitCode   int32      `json:"exit_code,omitempty"`
	StartTime  *time.Time `json:"start_time,omitempty"`
	FinishTime *time.Time `json:"finish_time,omitempty"`
}

// Event 触发事件快照（cicd_run.event）：运行详情展示与表达式求值都用它。
type Event struct {
	// Ref 完整引用（refs/heads/main、refs/tags/v1.2.3）；Branch / Tag 为其短名之一。
	Ref    string `json:"ref,omitempty"`
	Branch string `json:"branch,omitempty"`
	Tag    string `json:"tag,omitempty"`
	// SHA 提交号；BeforeSHA 推送前的提交（首次推送为空）。
	SHA       string `json:"sha,omitempty"`
	BeforeSHA string `json:"before_sha,omitempty"`
	Message   string `json:"message,omitempty"`
	// CommitTime 提交时间（RFC3339，UTC）：webhook 载荷带了才有；登记版本时记为 DORA 前置时间的起点。
	CommitTime string `json:"commit_time,omitempty"`
	// Author / AuthorEmail 提交作者（代码平台账号）；AuthorUserID 经账号映射得到的平台用户。
	Author       string `json:"author,omitempty"`
	AuthorEmail  string `json:"author_email,omitempty"`
	AuthorUserID string `json:"author_user_id,omitempty"`
	// URL 提交 / 合并请求在代码平台的页面地址。
	URL string `json:"url,omitempty"`
	// MR 合并请求事件的信息。
	MR *MergeRequest `json:"mr,omitempty"`
	// Paths 本次推送改动的文件（至多若干条，路径过滤用；空 = 未知，按匹配处理）。
	Paths []string `json:"paths,omitempty"`
}

// MergeRequest 合并请求的信息。
type MergeRequest struct {
	IID          int64  `json:"iid"`
	Title        string `json:"title,omitempty"`
	SourceBranch string `json:"source_branch"`
	TargetBranch string `json:"target_branch"`
	// Fork 来自派生仓库。
	Fork  bool   `json:"fork,omitempty"`
	Draft bool   `json:"draft,omitempty"`
	URL   string `json:"url,omitempty"`
}

// ---------------------------------------------------------------------------
// 规格校验与 DAG（core 保存时、引擎派发前都按同一口径判定）
// ---------------------------------------------------------------------------

// ErrSpecInvalid 规格不合法；具体原因以 %w 包装。
var ErrSpecInvalid = errors.New("invalid pipeline spec")

func specErr(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrSpecInvalid, fmt.Sprintf(format, args...))
}

// Validate 校验规格：作业名唯一且合法、needs 指向存在的作业且无环、runner 作业有镜像与步骤、平台作业有
// 合法的 uses、变量名合法、各项在限额内。只看形状，不解析表达式（表达式由 CheckExpr 校验）。
func (s *Spec) Validate() error {
	if s.Version != 1 {
		return specErr("version must be 1")
	}
	if len(s.Jobs) == 0 {
		return specErr("at least one job is required")
	}
	if len(s.Jobs) > MaxJobs {
		return specErr("at most %d jobs", MaxJobs)
	}
	if err := validateVars(s.Variables, "variables"); err != nil {
		return err
	}
	if s.TimeoutS < 0 || s.TimeoutS > MaxJobTimeoutS*2 {
		return specErr("timeout_s out of range")
	}
	if s.Concurrency != nil && strings.TrimSpace(s.Concurrency.Group) == "" {
		return specErr("concurrency.group is required")
	}
	if s.Triggers.Manual != nil {
		if err := validateInputs(s.Triggers.Manual.Inputs); err != nil {
			return err
		}
	}
	for _, sc := range s.Triggers.Schedules {
		if strings.TrimSpace(sc.Cron) == "" {
			return specErr("schedule.cron is required")
		}
		if sc.Branch != "" && !ValidRef(sc.Branch) {
			return specErr("schedule.branch %q is invalid", sc.Branch)
		}
	}
	names := make(map[string]int, len(s.Jobs))
	for i := range s.Jobs {
		j := &s.Jobs[i]
		if j.MatrixOf != "" {
			if !ValidMatrixJobName(j.Name, j.MatrixOf) {
				return specErr("matrix job name %q is invalid (expected %q followed by the combination in parentheses, at most %d bytes)", j.Name, j.MatrixOf, MaxJobNameLen)
			}
		} else if !ValidName(j.Name) {
			return specErr("job name %q is invalid (lowercase letters, digits, _ and -, start with a letter)", j.Name)
		}
		if _, dup := names[j.Name]; dup {
			return specErr("duplicate job %q", j.Name)
		}
		names[j.Name] = i
		if j.Stage != "" && !ValidStage(j.Stage) {
			return specErr("job %q: stage name %q is invalid", j.Name, j.Stage)
		}
		if j.RunOn != "" && j.RunOn != RunOnSuccess && j.RunOn != RunOnAlways && j.RunOn != RunOnFailure {
			return specErr("job %q: unknown run_on %q", j.Name, j.RunOn)
		}
		if j.TimeoutS < 0 || j.TimeoutS > MaxJobTimeoutS {
			return specErr("job %q: timeout_s must be within 0-%d", j.Name, MaxJobTimeoutS)
		}
		if err := j.validateBody(); err != nil {
			return err
		}
	}
	for _, j := range s.Jobs {
		seen := map[string]struct{}{}
		for _, n := range j.Needs {
			if n == j.Name {
				return specErr("job %q needs itself", j.Name)
			}
			if _, ok := names[n]; !ok {
				return specErr("job %q needs unknown job %q", j.Name, n)
			}
			if _, dup := seen[n]; dup {
				return specErr("job %q lists %q twice in needs", j.Name, n)
			}
			seen[n] = struct{}{}
		}
	}
	if _, err := s.Order(); err != nil {
		return err
	}
	return nil
}

// MaxJobNameLen 作业名的字节数上限（cicd_run_job.name / cicd_artifact.job_name 为 varchar(64)）。
const MaxJobNameLen = 64

// ValidMatrixJobName 报告 name 是否为矩阵作业 of 展开出的合法作业名：「<of> (<取值…>)」，可打印字符、不超过 MaxJobNameLen 字节。
// 普通作业名只允许小写字母数字与 _ -，所以展开出的名字不会与手写的作业名相撞。
func ValidMatrixJobName(name, of string) bool {
	if !ValidName(of) || len(name) > MaxJobNameLen || !utf8.ValidString(name) {
		return false
	}
	inner, ok := strings.CutPrefix(name, of+" (")
	if !ok || len(inner) < 2 || !strings.HasSuffix(inner, ")") {
		return false
	}
	return strings.IndexFunc(name, func(r rune) bool { return !unicode.IsPrint(r) }) < 0
}

// validateBody 校验作业的执行内容。
func (j *JobSpec) validateBody() error {
	switch j.Kind {
	case JobKindRunner:
		if j.Uses != "" {
			return specErr("job %q: a runner job cannot have uses", j.Name)
		}
		if !ValidZone(j.RunsOn.Zone) {
			return specErr("job %q: runs_on.zone is invalid", j.Name)
		}
		for _, l := range j.RunsOn.Labels {
			if !ValidLabel(l) {
				return specErr("job %q: label %q is invalid", j.Name, l)
			}
		}
		if !ValidExecutorName(j.RunsOn.Executor) {
			return specErr("job %q: runs_on.executor must be docker or kubernetes", j.Name)
		}
		if j.Image != "" && !ValidImage(j.Image) {
			return specErr("job %q: image %q is invalid", j.Name, j.Image)
		}
		if j.Resources.CPUMillis < 0 || j.Resources.MemoryMiB < 0 {
			return specErr("job %q: resources must not be negative", j.Name)
		}
		if err := validateVars(j.Env, "job "+j.Name+" env"); err != nil {
			return err
		}
		if len(j.Services) > MaxServices {
			return specErr("job %q: at most %d services", j.Name, MaxServices)
		}
		svcNames := map[string]struct{}{}
		for _, svc := range j.Services {
			if !ValidName(svc.Name) || !ValidImage(svc.Image) {
				return specErr("job %q: service %q has an invalid name or image", j.Name, svc.Name)
			}
			if _, dup := svcNames[svc.Name]; dup {
				return specErr("job %q: duplicate service %q", j.Name, svc.Name)
			}
			svcNames[svc.Name] = struct{}{}
			if err := validateVars(svc.Env, "service "+svc.Name+" env"); err != nil {
				return err
			}
		}
		if len(j.Steps) == 0 {
			return specErr("job %q: at least one step is required", j.Name)
		}
		if len(j.Steps) > MaxSteps {
			return specErr("job %q: at most %d steps", j.Name, MaxSteps)
		}
		needImage := false
		for i, st := range j.Steps {
			if err := st.validate(j.Name, i); err != nil {
				return err
			}
			if st.Run != "" && st.Image == "" {
				needImage = true
			}
		}
		if needImage && j.Image == "" {
			return specErr("job %q: image is required because it has script steps", j.Name)
		}
	case JobKindPlatform:
		scope, _, _, ok := ParseUses(j.Uses)
		if !ok || scope != "platform" {
			return specErr("job %q: uses must be platform/<name>@<ver>", j.Name)
		}
		if len(j.Steps) > 0 || j.Image != "" || len(j.Services) > 0 {
			return specErr("job %q: a platform job cannot have image, steps or services", j.Name)
		}
	default:
		return specErr("job %q: unknown kind %d", j.Name, j.Kind)
	}
	return nil
}

// validate 校验一个步骤。
func (st *StepSpec) validate(job string, i int) error {
	where := fmt.Sprintf("job %q step %d", job, i+1)
	switch {
	case st.Run != "" && st.Uses != "":
		return specErr("%s: run and uses are mutually exclusive", where)
	case st.Run == "" && st.Uses == "":
		return specErr("%s: run or uses is required", where)
	case len(st.Run) > MaxScriptBytes:
		return specErr("%s: script exceeds %d bytes", where, MaxScriptBytes)
	case strings.ContainsRune(st.Run, 0):
		return specErr("%s: script contains a NUL byte", where)
	case st.Image != "" && !ValidImage(st.Image):
		return specErr("%s: image %q is invalid", where, st.Image)
	case st.TimeoutS < 0 || st.TimeoutS > MaxJobTimeoutS:
		return specErr("%s: timeout_s out of range", where)
	case st.WorkingDir != "" && !ValidSubdir(st.WorkingDir):
		return specErr("%s: working_dir is invalid", where)
	case st.Shell != "" && st.Shell != "sh" && st.Shell != "bash":
		return specErr("%s: shell must be sh or bash", where)
	}
	if st.Uses != "" {
		scope, name, _, ok := ParseUses(st.Uses)
		if !ok || scope != "builtin" {
			return specErr("%s: uses must be builtin/<name>@<ver>", where)
		}
		if err := ValidateSupplyChainStep(name, st.With); err != nil {
			return specErr("%s: %s", where, err.Error())
		}
	}
	return validateVars(st.Env, where+" env")
}

// validateVars 校验一组变量名。
func validateVars(vars map[string]string, where string) error {
	if len(vars) > MaxVariables {
		return specErr("%s: at most %d entries", where, MaxVariables)
	}
	for k, v := range vars {
		if !ValidEnvName(k) {
			return specErr("%s: variable name %q is invalid", where, k)
		}
		if len(v) > MaxOutputBytes*4 || strings.ContainsRune(v, 0) {
			return specErr("%s: value of %q is too long or contains NUL", where, k)
		}
	}
	return nil
}

// validateInputs 校验手动触发的输入项。
func validateInputs(inputs []Input) error {
	if len(inputs) > MaxVariables {
		return specErr("manual.inputs: at most %d entries", MaxVariables)
	}
	seen := map[string]struct{}{}
	for _, in := range inputs {
		switch {
		case !ValidName(in.Code):
			return specErr("manual.inputs: code %q is invalid", in.Code)
		case !ValidInputType(in.Type):
			return specErr("manual.inputs: %q has unknown type %q", in.Code, in.Type)
		case in.Type == InputEnum && len(in.Options) == 0:
			return specErr("manual.inputs: %q needs options", in.Code)
		}
		if _, dup := seen[in.Code]; dup {
			return specErr("manual.inputs: duplicate code %q", in.Code)
		}
		seen[in.Code] = struct{}{}
	}
	return nil
}

// Order 拓扑排序作业名（前置在前；同层按定义顺序）；有环返回 ErrSpecInvalid。
func (s *Spec) Order() ([]string, error) {
	index := make(map[string]int, len(s.Jobs))
	for i, j := range s.Jobs {
		index[j.Name] = i
	}
	const (
		white = 0
		gray  = 1
		black = 2
	)
	color := make([]int, len(s.Jobs))
	out := make([]string, 0, len(s.Jobs))
	var visit func(i int) error
	visit = func(i int) error {
		switch color[i] {
		case gray:
			return specErr("jobs form a cycle through %q", s.Jobs[i].Name)
		case black:
			return nil
		}
		color[i] = gray
		for _, n := range s.Jobs[i].Needs {
			k, ok := index[n]
			if !ok {
				return specErr("job %q needs unknown job %q", s.Jobs[i].Name, n)
			}
			if err := visit(k); err != nil {
				return err
			}
		}
		color[i] = black
		out = append(out, s.Jobs[i].Name)
		return nil
	}
	for i := range s.Jobs {
		if err := visit(i); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// Job 按名字取作业；不存在返回 nil。
func (s *Spec) Job(name string) *JobSpec {
	for i := range s.Jobs {
		if s.Jobs[i].Name == name {
			return &s.Jobs[i]
		}
	}
	return nil
}

// Stages 规格里出现过的阶段名，按首次出现顺序。
func (s *Spec) Stages() []string {
	var out []string
	for _, j := range s.Jobs {
		if j.Stage != "" && !slices.Contains(out, j.Stage) {
			out = append(out, j.Stage)
		}
	}
	return out
}

// Normalize 补缺省值：作业类型按 uses 推断、RunOn 缺省 success、超时缺省；Needs 去重排序。
// 编译器与保存前都调用它，所以落库的规格总是规范形态。
func (s *Spec) Normalize() {
	if s.Version == 0 {
		s.Version = 1
	}
	if s.TimeoutS == 0 {
		s.TimeoutS = DefaultRunTimeoutS
	}
	for i := range s.Jobs {
		j := &s.Jobs[i]
		if j.Kind == 0 {
			if j.Uses != "" {
				j.Kind = JobKindPlatform
			} else {
				j.Kind = JobKindRunner
			}
		}
		if j.RunOn == "" {
			j.RunOn = RunOnOf(j.If)
		}
		if j.Kind == JobKindRunner && j.TimeoutS == 0 {
			j.TimeoutS = DefaultJobTimeoutS
		}
		if len(j.Needs) > 1 {
			slices.Sort(j.Needs)
			j.Needs = slices.Compact(j.Needs)
		}
		for k := range j.Steps {
			st := &j.Steps[k]
			if st.Name == "" {
				if st.Uses != "" {
					_, name, _, _ := ParseUses(st.Uses)
					st.Name = name
				} else {
					st.Name = firstLine(st.Run)
				}
			}
		}
	}
}

// firstLine 脚本的第一行（去掉首尾空白，至多 64 字符）作为缺省步骤名。
func firstLine(s string) string {
	line, _, _ := strings.Cut(strings.TrimSpace(s), "\n")
	line = strings.TrimSpace(line)
	if r := []rune(line); len(r) > 64 {
		return string(r[:64])
	}
	if line == "" {
		return "run"
	}
	return line
}

// MatchGlob 按流水线的分支 / 标签 / 路径通配匹配：* 匹配除 / 外的任意字符，** 匹配任意字符（含 /）。
// patterns 为空 = 匹配一切。
func MatchGlob(patterns []string, s string) bool {
	if len(patterns) == 0 {
		return true
	}
	for _, p := range patterns {
		if globMatch(p, s) {
			return true
		}
	}
	return false
}

// MaxProtectedTagPatterns 应用的受保护标签规则至多多少条。
const MaxProtectedTagPatterns = 20

// TagProtected 标签上的运行是否算受保护引用。patterns 是应用的受保护标签规则：nil = 未配置，所有标签受保护
// （缺省）；空 = 没有标签受保护；否则须匹配其中任一通配。core（来源证明）与引擎（受保护凭据 / 缓存）同用这一份判定。
func TagProtected(patterns *[]string, tag string) bool {
	if tag == "" {
		return false
	}
	if patterns == nil {
		return true
	}
	if len(*patterns) == 0 {
		return false
	}
	return MatchGlob(*patterns, tag)
}

// DecodeProtectedTags 解出库里的受保护标签规则（to_jsonb(行) -> 'protected_tags' 的结果）：SQL NULL、JSON null 或
// 该列还不存在（库结构落后于程序）都是 nil = 未配置。解不出来按未配置处理并返回 error 供调用方记日志。
func DecodeProtectedTags(raw []byte) (*[]string, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return nil, nil
	}
	out := []string{}
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// globMatch 单个通配匹配（递归回溯，模式与输入都短）。
func globMatch(p, s string) bool {
	for len(p) > 0 {
		switch {
		case strings.HasPrefix(p, "**"):
			rest := strings.TrimPrefix(p, "**")
			rest = strings.TrimPrefix(rest, "/")
			if rest == "" {
				return true
			}
			for i := 0; i <= len(s); i++ {
				if (i == 0 || s[i-1] == '/') && globMatch(rest, s[i:]) {
					return true
				}
			}
			return false
		case p[0] == '*':
			for i := 0; i <= len(s); i++ {
				if i > 0 && s[i-1] == '/' {
					break
				}
				if globMatch(p[1:], s[i:]) {
					return true
				}
			}
			return false
		case p[0] == '?':
			if s == "" || s[0] == '/' {
				return false
			}
		default:
			if s == "" || s[0] != p[0] {
				return false
			}
		}
		p, s = p[1:], s[1:]
	}
	return s == ""
}
