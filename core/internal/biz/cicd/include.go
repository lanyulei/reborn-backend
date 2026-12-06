package biz

import (
	"context"
	"fmt"
	"strings"
	"time"

	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"

	"gopkg.in/yaml.v3"
)

// ---------------------------------------------------------------------------
// 跨仓库可复用作业：YAML 里作业写 `uses: repo/<代码源名或 ID>/<group>/<project>/<path/to/job.yaml>@<ref>` + `with`，
// 编译时读远端单作业定义（image / steps / services / env / resources / timeout / inputs）内联进该作业，with 以
// INPUT_<CODE> 注入 env；调用方的 stage / needs / if / runs_on 保留。只支持一层（被引用文件里不能再 uses: repo/…），
// 文件 ≤ 64 KiB。落库的是内联后的规格；YAML 原文保留 uses（定义历史能看到来源）。引擎只见内联结果。
// ---------------------------------------------------------------------------

const (
	includePrefix   = "repo/"
	includeMaxBytes = 64 << 10
	// maxIncludesPerSpec 一条流水线里 uses: repo/… 作业的上限；includeTimeout 一次编译里读远端文件的总时限。
	maxIncludesPerSpec = 10
	includeTimeout     = 15 * time.Second
)

// includeScope 解析 uses: repo/… 时的可见性口径：交互路径（校验 / 保存）带 UserID——被引用仓库须登记为某个应用且调用人
// 对其项目有查看档；后台路径（webhook / 定时 / 运行解析）只带 ProjectID——被引用仓库须登记为同项目的应用。
// 否则任何能提交 YAML 的人都能借平台令牌读任意仓库的文件。
type includeScope struct {
	UserID    string
	ProjectID string
}

// IncludeResolver 把 uses: repo/… 的作业就地替换为内联结果；错误说明里带文件路径。
type IncludeResolver func(job *cc.JobSpec) error

// includeRef 解析后的引用。
type includeRef struct {
	Source string
	Repo   string
	Path   string
	Ref    string
}

// parseIncludeRef 拆解 repo/<source>/<group>/<project>/<path>@<ref>（仓库固定两段 group/project，其后为文件路径）。
func parseIncludeRef(uses string) (*includeRef, error) {
	rest := strings.TrimPrefix(uses, includePrefix)
	at := strings.LastIndex(rest, "@")
	if at <= 0 || at == len(rest)-1 {
		return nil, fmt.Errorf("uses %q: missing @<ref>", uses)
	}
	ref := rest[at+1:]
	parts := strings.SplitN(rest[:at], "/", 4)
	if len(parts) < 4 || parts[0] == "" {
		return nil, fmt.Errorf("uses %q: expected repo/<source>/<group>/<project>/<path>@<ref>", uses)
	}
	r := &includeRef{Source: parts[0], Repo: parts[1] + "/" + parts[2], Path: parts[3], Ref: ref}
	switch {
	case !cc.ValidRepoPath(r.Repo):
		return nil, fmt.Errorf("uses %q: invalid repository %q", uses, r.Repo)
	case !cc.ValidFilePath(r.Path):
		return nil, fmt.Errorf("uses %q: path must be a .yml / .yaml file inside the repository", uses)
	case !cc.ValidRef(ref):
		return nil, fmt.Errorf("uses %q: invalid ref %q", uses, ref)
	}
	return r, nil
}

// includeDoc 单作业定义文件：作业体 + 可声明的输入（缺省值）。
type includeDoc struct {
	yamlJob `yaml:",inline"`
	Inputs  map[string]yamlAny `yaml:"inputs"`
}

// parseIncludeDoc 解析远端作业定义并把 with 展开为 INPUT_<CODE>。file 只用于错误说明。
func parseIncludeDoc(file string, raw []byte, with map[string]string) (*cc.JobSpec, error) {
	if len(raw) > includeMaxBytes {
		return nil, fmt.Errorf("%s exceeds %d bytes", file, includeMaxBytes)
	}
	var doc includeDoc
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		return nil, fmt.Errorf("%s: %s", file, strings.TrimPrefix(err.Error(), "yaml: "))
	}
	if doc.Uses != "" {
		return nil, fmt.Errorf("%s: a reusable job cannot itself use another job (depth 1 only)", file)
	}
	if len(doc.Steps) == 0 {
		return nil, fmt.Errorf("%s: steps is required", file)
	}
	doc.With = nil
	job, err := compileJob("included", 0, &doc.yamlJob)
	if err != nil {
		return nil, fmt.Errorf("%s: %s", file, err.Error())
	}
	env := map[string]string{}
	for k, v := range job.Env {
		env[k] = v
	}
	for code, def := range doc.Inputs {
		env[inputEnvName(code)] = string(def)
	}
	for code, v := range with {
		if len(doc.Inputs) > 0 {
			if _, ok := doc.Inputs[code]; !ok {
				return nil, fmt.Errorf("%s: unknown input %q (declared: %s)", file, code, strings.Join(sortedKeys(doc.Inputs), ", "))
			}
		}
		env[inputEnvName(code)] = v
	}
	job.Env = env
	return job, nil
}

// inputEnvName 输入码 → INPUT_<CODE>（大写，非字母数字 → 下划线）。
func inputEnvName(code string) string {
	var b strings.Builder
	b.WriteString("INPUT_")
	for _, r := range strings.ToUpper(code) {
		if (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') {
			b.WriteRune(r)
		} else {
			b.WriteByte('_')
		}
	}
	return b.String()
}

func sortedKeys(m map[string]yamlAny) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	for i := 1; i < len(out); i++ {
		for j := i; j > 0 && out[j] < out[j-1]; j-- {
			out[j], out[j-1] = out[j-1], out[j]
		}
	}
	return out
}

// inlineJob 把内联结果写回调用方作业：保留 stage / needs / if / runs_on，其余取被引用文件；调用方 env 覆盖同名项。
func inlineJob(job, inc *cc.JobSpec) {
	callerEnv := job.Env
	job.Image, job.Resources, job.Services, job.Steps, job.TimeoutS = inc.Image, inc.Resources, inc.Services, inc.Steps, inc.TimeoutS
	job.Env = map[string]string{}
	for k, v := range inc.Env {
		job.Env[k] = v
	}
	for k, v := range callerEnv {
		job.Env[k] = v
	}
	job.Uses, job.With, job.Kind = "", nil, cc.JobKindRunner
}

// includeResolver 读远端文件的解析器：代码源按名字或 ID 找（须启用），被引用仓库须是本平台登记的应用且对 scope 可见，
// 文件经代码源令牌读取。
func (uc *PipelineUsecase) includeResolver(ctx context.Context, scope includeScope) IncludeResolver {
	return func(job *cc.JobSpec) error {
		ref, err := parseIncludeRef(job.Uses)
		if err != nil {
			return err
		}
		src, err := uc.findSCM(ctx, ref.Source)
		if err != nil {
			return err
		}
		if err := uc.requireIncludeVisible(ctx, scope, src.ID, ref.Repo); err != nil {
			return fmt.Errorf("uses %q: %s", job.Uses, Message(err))
		}
		_, client, err := uc.d.Integration.Client(ctx, src.ID)
		if err != nil {
			return fmt.Errorf("uses %q: %s", job.Uses, Message(err))
		}
		file := ref.Repo + "/" + ref.Path + "@" + ref.Ref
		raw, err := client.GetFile(ctx, ref.Repo, ref.Ref, ref.Path)
		if err != nil {
			if errorsIs(err, ErrFileNotFound) || err == ErrFileNotFound {
				return fmt.Errorf("reusable job file %s not found", file)
			}
			return fmt.Errorf("reusable job file %s: %s", file, Message(err))
		}
		inc, err := parseIncludeDoc(file, raw, job.With)
		if err != nil {
			return err
		}
		inlineJob(job, inc)
		return nil
	}
}

// requireIncludeVisible 被引用仓库须登记为应用：交互路径要求调用人对其中某个应用的项目有查看档；后台路径要求与流水线同项目。
func (uc *PipelineUsecase) requireIncludeVisible(ctx context.Context, scope includeScope, sourceID, repo string) error {
	apps, err := uc.d.Apps.ByRepo(ctx, sourceID, repo)
	if err != nil {
		return err
	}
	if len(apps) == 0 {
		return fmt.Errorf("repository %s is not registered as an application on this platform", repo)
	}
	for _, app := range apps {
		if scope.UserID != "" {
			if _, err := uc.d.Scopes.Require(ctx, scope.UserID, app.ProjectID, cc.LevelView); err == nil {
				return nil
			}
		} else if app.ProjectID == scope.ProjectID {
			return nil
		}
	}
	if scope.UserID != "" {
		return fmt.Errorf("you have no access to the project of repository %s", repo)
	}
	return fmt.Errorf("repository %s belongs to another project", repo)
}

// findSCM 按 ID 或名字找启用的代码源。
func (uc *PipelineUsecase) findSCM(ctx context.Context, key string) (*ScmSource, error) {
	items, err := uc.d.Integration.ListSCM(ctx, "")
	if err != nil {
		return nil, err
	}
	for _, s := range items {
		if s.ID == key || s.Name == key {
			if !s.Enabled {
				return nil, fmt.Errorf("scm source %q is disabled", key)
			}
			return s, nil
		}
	}
	return nil, fmt.Errorf("scm source %q not found", key)
}

// Compile 编译 YAML 并解析跨仓库引用（保存与运行解析都走这里）；远端文件读取整体限时 includeTimeout。
func (uc *PipelineUsecase) Compile(ctx context.Context, scope includeScope, src string) (*cc.Spec, []LintIssue) {
	ctx, cancel := context.WithTimeout(ctx, includeTimeout)
	defer cancel()
	return CompileYAMLWith(src, uc.includeResolver(ctx, scope))
}

// Lint 校验 YAML（含跨仓库引用的解析，以调用人的可见范围）；通过时返回规格。
func (uc *PipelineUsecase) Lint(ctx context.Context, userID, src string) (*cc.Spec, []LintIssue) {
	return uc.Compile(ctx, includeScope{UserID: userID}, src)
}
