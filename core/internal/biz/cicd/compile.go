package biz

import (
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"

	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"

	"gopkg.in/yaml.v3"
)

// ---------------------------------------------------------------------------
// 编译：流水线 YAML → 规范化规格（kit/cicdcontract.Spec）。
//
// YAML 的词汇取自 GitHub Actions（开发者最熟悉），外加阶段模型：有 stage、没写 needs 的作业自动依赖上一阶段的
// 全部作业（阶段顺序按 stages 列表，缺省按首次出现）。编译只做结构转换与静态校验，不解析运行期才知道的值。
// ---------------------------------------------------------------------------

// LintIssue 一条校验问题。
type LintIssue struct {
	Line    int
	Message string
}

// yamlDoc 流水线 YAML 的顶层结构。
type yamlDoc struct {
	Version     int               `yaml:"version"`
	Name        string            `yaml:"name"`
	On          yamlOn            `yaml:"on"`
	Concurrency *yamlConcurrency  `yaml:"concurrency"`
	Variables   map[string]string `yaml:"variables"`
	Timeout     yamlDuration      `yaml:"timeout"`
	Stages      []string          `yaml:"stages"`
	Jobs        yaml.Node         `yaml:"jobs"`
}

type yamlOn struct {
	Push         *yamlPush      `yaml:"push"`
	Tag          *yamlTag       `yaml:"tag"`
	MergeRequest *yamlMR        `yaml:"merge_request"`
	Schedule     []yamlSchedule `yaml:"schedule"`
	Manual       *yamlManual    `yaml:"manual"`
	Node         yaml.Node      `yaml:"-"`
}

type yamlPush struct {
	Branches    yamlStrings `yaml:"branches"`
	Paths       yamlStrings `yaml:"paths"`
	IgnorePaths yamlStrings `yaml:"ignore_paths"`
}

type yamlTag struct {
	Tags yamlStrings `yaml:"tags"`
}

// UnmarshalYAML tag 可以写成列表（['v*']）或映射（{tags: [...]}）。
func (t *yamlTag) UnmarshalYAML(n *yaml.Node) error {
	if n.Kind == yaml.SequenceNode {
		return n.Decode(&t.Tags)
	}
	type plain yamlTag
	return n.Decode((*plain)(t))
}

type yamlMR struct {
	Branches yamlStrings `yaml:"branches"`
	Draft    bool        `yaml:"draft"`
}

type yamlSchedule struct {
	Cron     string `yaml:"cron"`
	Timezone string `yaml:"tz"`
	Branch   string `yaml:"branch"`
}

type yamlManual struct {
	Inputs []yamlInput `yaml:"inputs"`
}

type yamlInput struct {
	Code        string   `yaml:"code"`
	Name        string   `yaml:"name"`
	Type        string   `yaml:"type"`
	Required    bool     `yaml:"required"`
	Default     yamlAny  `yaml:"default"`
	Options     []string `yaml:"options"`
	Description string   `yaml:"description"`
}

type yamlConcurrency struct {
	Group            string `yaml:"group"`
	CancelInProgress bool   `yaml:"cancel_in_progress"`
}

type yamlJob struct {
	Stage     string             `yaml:"stage"`
	Needs     yamlStrings        `yaml:"needs"`
	If        string             `yaml:"if"`
	RunsOn    yamlRunsOn         `yaml:"runs_on"`
	Image     string             `yaml:"image"`
	Resources yamlResources      `yaml:"resources"`
	Services  yaml.Node          `yaml:"services"`
	Steps     []yamlStep         `yaml:"steps"`
	Env       map[string]string  `yaml:"env"`
	Uses      string             `yaml:"uses"`
	With      map[string]yamlAny `yaml:"with"`
	Timeout   yamlDuration       `yaml:"timeout"`
	// Strategy 矩阵（strategy.matrix / fail_fast / max_parallel），见 matrix.go。
	Strategy yaml.Node `yaml:"strategy"`
}

type yamlRunsOn struct {
	Zone     string      `yaml:"zone"`
	Labels   yamlStrings `yaml:"labels"`
	Executor string      `yaml:"executor"`
}

// UnmarshalYAML runs_on 可以直接写区域名。
func (r *yamlRunsOn) UnmarshalYAML(n *yaml.Node) error {
	if n.Kind == yaml.ScalarNode {
		r.Zone = n.Value
		return nil
	}
	type plain yamlRunsOn
	return n.Decode((*plain)(r))
}

type yamlResources struct {
	CPU    string `yaml:"cpu"`
	Memory string `yaml:"memory"`
}

type yamlService struct {
	Image   string            `yaml:"image"`
	Env     map[string]string `yaml:"env"`
	Command yamlStrings       `yaml:"command"`
}

// UnmarshalYAML 服务可以直接写镜像名。
func (s *yamlService) UnmarshalYAML(n *yaml.Node) error {
	if n.Kind == yaml.ScalarNode {
		s.Image = n.Value
		return nil
	}
	type plain yamlService
	return n.Decode((*plain)(s))
}

type yamlStep struct {
	Name            string             `yaml:"name"`
	Run             string             `yaml:"run"`
	Shell           string             `yaml:"shell"`
	Image           string             `yaml:"image"`
	Uses            string             `yaml:"uses"`
	With            map[string]yamlAny `yaml:"with"`
	Env             map[string]string  `yaml:"env"`
	If              string             `yaml:"if"`
	WorkingDir      string             `yaml:"working_dir"`
	Timeout         yamlDuration       `yaml:"timeout"`
	ContinueOnError bool               `yaml:"continue_on_error"`
}

// yamlStrings 字符串列表，也接受单个字符串。
type yamlStrings []string

func (s *yamlStrings) UnmarshalYAML(n *yaml.Node) error {
	if n.Kind == yaml.ScalarNode {
		*s = []string{n.Value}
		return nil
	}
	var list []string
	if err := n.Decode(&list); err != nil {
		return err
	}
	*s = list
	return nil
}

// yamlAny 标量按原文保留为字符串（with / default 里的 true / 3 / "x" 都转成文本）。
type yamlAny string

func (a *yamlAny) UnmarshalYAML(n *yaml.Node) error {
	if n.Kind != yaml.ScalarNode {
		return fmt.Errorf("line %d: expected a scalar value", n.Line)
	}
	*a = yamlAny(n.Value)
	return nil
}

// yamlDuration 时长：接受 "1h30m" / "90s" / 纯数字（秒）。
type yamlDuration int32

func (d *yamlDuration) UnmarshalYAML(n *yaml.Node) error {
	if n.Kind != yaml.ScalarNode {
		return fmt.Errorf("line %d: duration must be a scalar", n.Line)
	}
	v := strings.TrimSpace(n.Value)
	if v == "" {
		*d = 0
		return nil
	}
	if secs, err := strconv.Atoi(v); err == nil {
		*d = yamlDuration(secs) //nolint:gosec // 配置里的秒数
		return nil
	}
	dur, err := time.ParseDuration(v)
	if err != nil || dur < 0 {
		return fmt.Errorf("line %d: invalid duration %q (e.g. 90s, 30m, 1h)", n.Line, n.Value)
	}
	*d = yamlDuration(dur / time.Second) //nolint:gosec // 已校验非负且有上限
	return nil
}

var (
	cpuPattern = regexp.MustCompile(`^([0-9]+(\.[0-9]+)?)(m)?$`)
	memPattern = regexp.MustCompile(`^([0-9]+)(Mi|Gi|M|G|m|g)?$`)
)

// parseCPU "2" → 2000 毫核；"500m" → 500。
func parseCPU(s string) (int32, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return 0, nil
	}
	m := cpuPattern.FindStringSubmatch(s)
	if m == nil {
		return 0, fmt.Errorf("invalid cpu %q (e.g. 2, 0.5, 500m)", s)
	}
	f, _ := strconv.ParseFloat(m[1], 64)
	if m[3] == "" {
		f *= 1000
	}
	if f <= 0 || f > 64000 {
		return 0, fmt.Errorf("cpu %q out of range", s)
	}
	return int32(f), nil
}

// parseMemory "4Gi" → 4096 MiB；"512Mi" → 512；"2G" 按 Gi。
func parseMemory(s string) (int32, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return 0, nil
	}
	m := memPattern.FindStringSubmatch(s)
	if m == nil {
		return 0, fmt.Errorf("invalid memory %q (e.g. 512Mi, 4Gi)", s)
	}
	n, _ := strconv.Atoi(m[1])
	switch strings.ToLower(m[2]) {
	case "gi", "g":
		n *= 1024
	}
	if n <= 0 || n > 512*1024 {
		return 0, fmt.Errorf("memory %q out of range", s)
	}
	return int32(n), nil //nolint:gosec // 已限定范围
}

// CompileYAML 把流水线 YAML 编译为规范化规格；失败返回 ErrPipelineInvalid 与定位信息。
// 含 uses: repo/… 跨仓库引用的定义须用 CompileYAMLWith 提供解析器，否则报错。
func CompileYAML(src string) (*cc.Spec, []LintIssue) { return CompileYAMLWith(src, nil) }

// CompileYAMLWith 同 CompileYAML，并以 resolve 内联 uses: repo/… 的跨仓库作业（见 include.go）。
func CompileYAMLWith(src string, resolve IncludeResolver) (*cc.Spec, []LintIssue) {
	if len(src) > cc.MaxYAMLBytes {
		return nil, []LintIssue{{Message: fmt.Sprintf("definition exceeds %d bytes", cc.MaxYAMLBytes)}}
	}
	var doc yamlDoc
	if err := yaml.Unmarshal([]byte(src), &doc); err != nil {
		return nil, []LintIssue{yamlIssue(err)}
	}
	spec, err := compileDoc(&doc, resolve)
	if err != nil {
		return nil, []LintIssue{yamlIssue(err)}
	}
	return spec, nil
}

// yamlIssue 把错误换成带行号的校验问题（yaml.v3 的错误文本形如 "yaml: line 12: ..."）。
var linePattern = regexp.MustCompile(`line (\d+)`)

func yamlIssue(err error) LintIssue {
	msg := err.Error()
	line := 0
	if m := linePattern.FindStringSubmatch(msg); m != nil {
		line, _ = strconv.Atoi(m[1])
	}
	msg = strings.TrimPrefix(msg, "yaml: ")
	msg = strings.TrimPrefix(msg, cc.ErrSpecInvalid.Error()+": ")
	return LintIssue{Line: line, Message: msg}
}

type compileErr struct {
	line int
	msg  string
}

func (e *compileErr) Error() string {
	if e.line > 0 {
		return fmt.Sprintf("line %d: %s", e.line, e.msg)
	}
	return e.msg
}

func cerr(line int, format string, args ...any) error {
	return &compileErr{line: line, msg: fmt.Sprintf(format, args...)}
}

// compileDoc 结构转换 + 阶段推导 + 校验（resolve 内联跨仓库作业，可为 nil）。
func compileDoc(doc *yamlDoc, resolve IncludeResolver) (*cc.Spec, error) {
	if doc.Version == 0 {
		doc.Version = 1
	}
	if doc.Version != 1 {
		return nil, cerr(0, "version must be 1")
	}
	spec := &cc.Spec{Version: 1, Name: strings.TrimSpace(doc.Name), Variables: doc.Variables, TimeoutS: int32(doc.Timeout)}
	if doc.Concurrency != nil {
		spec.Concurrency = &cc.Concurrency{Group: strings.TrimSpace(doc.Concurrency.Group), CancelInProgress: doc.Concurrency.CancelInProgress}
	}
	spec.Triggers = compileTriggers(&doc.On)
	if doc.Jobs.Kind == 0 {
		return nil, cerr(0, "jobs is required")
	}
	if doc.Jobs.Kind != yaml.MappingNode {
		return nil, cerr(doc.Jobs.Line, "jobs must be a mapping of <name>: <job>")
	}
	type rawJob struct {
		name string
		line int
		job  yamlJob
	}
	raws := make([]rawJob, 0, len(doc.Jobs.Content)/2)
	for i := 0; i+1 < len(doc.Jobs.Content); i += 2 {
		k, v := doc.Jobs.Content[i], doc.Jobs.Content[i+1]
		var j yamlJob
		if err := v.Decode(&j); err != nil {
			return nil, cerr(v.Line, "job %q: %s", k.Value, strings.TrimPrefix(err.Error(), "yaml: "))
		}
		raws = append(raws, rawJob{name: k.Value, line: k.Line, job: j})
	}
	// 阶段顺序：stages 列表优先，其余按首次出现。
	stages := append([]string(nil), doc.Stages...)
	for _, r := range raws {
		if r.job.Stage != "" && !containsStr(stages, r.job.Stage) {
			stages = append(stages, r.job.Stage)
		}
	}
	byStage := map[string][]string{}
	for _, r := range raws {
		if r.job.Stage != "" {
			byStage[r.job.Stage] = append(byStage[r.job.Stage], r.name)
		}
	}
	includes := 0
	var matrices matrixExpander
	for _, r := range raws {
		if err := matrices.detach(r.name, &r.job); err != nil {
			return nil, err
		}
		j, err := compileJob(r.name, r.line, &r.job)
		if err != nil {
			return nil, err
		}
		if strings.HasPrefix(j.Uses, includePrefix) {
			if resolve == nil {
				return nil, cerr(r.line, "job %q: %s needs repository access to resolve; save it as a pipeline", r.name, j.Uses)
			}
			if includes++; includes > maxIncludesPerSpec {
				return nil, cerr(r.line, "job %q: at most %d jobs per pipeline may use repo/…", r.name, maxIncludesPerSpec)
			}
			if err := resolve(j); err != nil {
				return nil, cerr(r.line, "job %q: %s", r.name, err.Error())
			}
		}
		if j.Stage != "" && len(j.Needs) == 0 {
			if idx := indexStr(stages, j.Stage); idx > 0 {
				// 依赖上一个「有作业」的阶段的全部作业。
				for p := idx - 1; p >= 0; p-- {
					if prev := byStage[stages[p]]; len(prev) > 0 {
						j.Needs = append([]string(nil), prev...)
						break
					}
				}
			}
		}
		spec.Jobs = append(spec.Jobs, *j)
	}
	jobs, err := matrices.expand(spec.Jobs)
	if err != nil {
		return nil, err
	}
	spec.Jobs = jobs
	spec.Normalize()
	defaultExecutors(spec)
	if err := spec.Validate(); err != nil {
		return nil, err
	}
	return spec, nil
}

// defaultExecutors 混合节点池下的缺省执行器：用了 checkout 以外内置步骤（build-image / cache / junit / trivy / 制品 …）
// 的 runner 作业只有 docker 执行器能跑，未指定 runs_on.executor 时定为 docker，免得被 kubernetes 节点领走后以配置错误失败。
func defaultExecutors(spec *cc.Spec) {
	for i := range spec.Jobs {
		j := &spec.Jobs[i]
		if j.Kind != cc.JobKindRunner || j.RunsOn.Executor != "" {
			continue
		}
		for _, st := range j.Steps {
			if scope, name, _, ok := cc.ParseUses(st.Uses); ok && scope == "builtin" && name != cc.BuiltinCheckout {
				j.RunsOn.Executor = cc.ExecutorNameDocker
				break
			}
		}
	}
}

func containsStr(list []string, s string) bool { return indexStr(list, s) >= 0 }

func indexStr(list []string, s string) int {
	for i, v := range list {
		if v == s {
			return i
		}
	}
	return -1
}

// compileTriggers 触发规则。
func compileTriggers(on *yamlOn) cc.Triggers {
	var t cc.Triggers
	if on.Push != nil {
		t.Push = &cc.PushTrigger{Branches: on.Push.Branches, Paths: on.Push.Paths, IgnorePaths: on.Push.IgnorePaths}
	}
	if on.Tag != nil {
		t.Tag = &cc.TagTrigger{Tags: on.Tag.Tags}
	}
	if on.MergeRequest != nil {
		t.MergeRequest = &cc.MRTrigger{Branches: on.MergeRequest.Branches, Draft: on.MergeRequest.Draft}
	}
	for _, s := range on.Schedule {
		t.Schedules = append(t.Schedules, cc.ScheduleTrigger{Cron: strings.TrimSpace(s.Cron), Timezone: strings.TrimSpace(s.Timezone), Branch: strings.TrimSpace(s.Branch)})
	}
	if on.Manual != nil {
		m := &cc.ManualTrigger{}
		for _, in := range on.Manual.Inputs {
			typ := in.Type
			if typ == "" {
				typ = cc.InputString
			}
			m.Inputs = append(m.Inputs, cc.Input{Code: in.Code, Name: in.Name, Type: typ, Required: in.Required, Default: string(in.Default), Options: in.Options, Description: in.Description})
		}
		t.Manual = m
	}
	return t
}

// compileJob 一个作业。
func compileJob(name string, line int, y *yamlJob) (*cc.JobSpec, error) {
	j := &cc.JobSpec{
		Name: strings.TrimSpace(name), Stage: strings.TrimSpace(y.Stage), Needs: y.Needs, If: strings.TrimSpace(y.If),
		RunsOn: cc.RunsOn{Zone: strings.TrimSpace(y.RunsOn.Zone), Labels: y.RunsOn.Labels, Executor: strings.TrimSpace(y.RunsOn.Executor)},
		Image:  strings.TrimSpace(y.Image), Env: y.Env, Uses: strings.TrimSpace(y.Uses), TimeoutS: int32(y.Timeout),
	}
	if j.If != "" {
		if cc.ReferencesNeeds(j.If) {
			return nil, cerr(line, "job %q: referencing needs.* in if is not supported yet", name)
		}
		if err := cc.CheckExpr(j.If); err != nil {
			return nil, cerr(line, "job %q: if: %s", name, strings.TrimPrefix(err.Error(), cc.ErrExprInvalid.Error()+": "))
		}
	}
	cpu, err := parseCPU(y.Resources.CPU)
	if err != nil {
		return nil, cerr(line, "job %q: resources: %s", name, err)
	}
	mem, err := parseMemory(y.Resources.Memory)
	if err != nil {
		return nil, cerr(line, "job %q: resources: %s", name, err)
	}
	j.Resources = cc.Resources{CPUMillis: cpu, MemoryMiB: mem}
	if len(y.With) > 0 {
		j.With = make(map[string]string, len(y.With))
		for k, v := range y.With {
			j.With[k] = string(v)
		}
	}
	if y.Services.Kind == yaml.MappingNode {
		for i := 0; i+1 < len(y.Services.Content); i += 2 {
			k, v := y.Services.Content[i], y.Services.Content[i+1]
			var svc yamlService
			if err := v.Decode(&svc); err != nil {
				return nil, cerr(v.Line, "job %q: service %q: %s", name, k.Value, strings.TrimPrefix(err.Error(), "yaml: "))
			}
			j.Services = append(j.Services, cc.ServiceSpec{Name: k.Value, Image: strings.TrimSpace(svc.Image), Env: svc.Env, Command: svc.Command})
		}
	} else if y.Services.Kind != 0 {
		return nil, cerr(y.Services.Line, "job %q: services must be a mapping of <name>: <image | {image, env}>", name)
	}
	for i, s := range y.Steps {
		st := cc.StepSpec{
			Name: strings.TrimSpace(s.Name), Run: s.Run, Shell: strings.TrimSpace(s.Shell), Image: strings.TrimSpace(s.Image),
			Uses: strings.TrimSpace(s.Uses), Env: s.Env, If: strings.TrimSpace(s.If), WorkingDir: strings.TrimSpace(s.WorkingDir),
			TimeoutS: int32(s.Timeout), ContinueOnError: s.ContinueOnError,
		}
		if len(s.With) > 0 {
			st.With = make(map[string]string, len(s.With))
			for k, v := range s.With {
				st.With[k] = string(v)
			}
		}
		if st.If != "" {
			compact := strings.ReplaceAll(st.If, " ", "")
			if compact != "always()" && compact != "failure()" && compact != "success()" {
				return nil, cerr(line, "job %q step %d: if only supports always(), failure() or success()", name, i+1)
			}
		}
		j.Steps = append(j.Steps, st)
	}
	return j, nil
}

// Lint 校验 YAML；通过时返回规格。
func Lint(src string) (*cc.Spec, []LintIssue) {
	spec, issues := CompileYAML(src)
	if len(issues) > 0 {
		return nil, issues
	}
	return spec, nil
}

// ErrCompile 编译失败（包装成 ErrPipelineInvalid）。
func compileError(issues []LintIssue) error {
	if len(issues) == 0 {
		return errors.New("compile failed")
	}
	return detail(ErrPipelineInvalid, "%s", issues[0].Error())
}

// Error 一行文本。
func (i LintIssue) Error() string {
	if i.Line > 0 {
		return fmt.Sprintf("line %d: %s", i.Line, i.Message)
	}
	return i.Message
}
