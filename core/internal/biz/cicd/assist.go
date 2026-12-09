package biz

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"time"
	"unicode/utf8"

	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
	"github.com/lanyulei/reborn/backend/kit/idgen"
)

// ---------------------------------------------------------------------------
// AI 辅助（§9 assistant）：按描述生成流水线 YAML、解释失败运行。经窄接口 Advisor 调 AI 网关域的一次性补全；
// 受功能开关 ai 控制。安全：不把变量值 / 凭据发给模型；日志已由执行节点掩码，再截到尾部 200 行 / 16 KiB。
// ---------------------------------------------------------------------------

// Advisor AI 一次性补全（组合根以 aiplane 域的 Completer 适配）。
type Advisor interface {
	Available() bool
	Complete(ctx context.Context, purpose, system, prompt string, maxBytes int) (string, error)
}

// AssistDeps AI 辅助用例的依赖。
type AssistDeps struct {
	Advisor  Advisor
	Settings SettingRepo
	Scopes   *ScopeUsecase
	Apps     ApplicationRepo
	Runs     RunRepo
	Logs     LogRepo
	Archive  ArchiveStore
	Clock    Clock
	Log      *slog.Logger
}

// AssistUsecase AI 辅助。
type AssistUsecase struct {
	d AssistDeps
}

// NewAssistUsecase new an AssistUsecase.
func NewAssistUsecase(d AssistDeps) *AssistUsecase {
	if d.Clock == nil {
		d.Clock = time.Now
	}
	if d.Log == nil {
		d.Log = slog.Default()
	}
	return &AssistUsecase{d: d}
}

// 补全的输出上限与日志尾部上限。
const (
	assistMaxBytes   = 16 << 10
	assistLogLines   = 200
	assistLogBytes   = 16 << 10
	assistLogChunks  = 400
	purposeGenerate  = "cicd.generate"
	purposeExplain   = "cicd.explain"
	assistMaxDescLen = 4000
)

// GenerateInput 生成流水线的输入。
type GenerateInput struct {
	ProjectID   string
	AppID       string
	Description string
	Language    string
	DeployEnv   string
}

// GenerateResult 生成结果。
type GenerateResult struct {
	YAML   string
	Notes  string
	LintOK bool
	Issues []LintIssue
}

// ready 功能开关与可用性。
func (uc *AssistUsecase) ready(ctx context.Context) error {
	if err := requireFeature(ctx, uc.d.Settings, cc.FeatureAI); err != nil {
		return err
	}
	if uc.d.Advisor == nil || !uc.d.Advisor.Available() {
		return ErrAIUnavailable
	}
	return nil
}

// Generate 按描述生成 YAML（须项目开发档）：模型输出先编译校验，不通过时带着问题再让模型修一次（最多两轮）。
func (uc *AssistUsecase) Generate(ctx context.Context, userID string, in GenerateInput) (*GenerateResult, error) {
	if err := uc.ready(ctx); err != nil {
		return nil, err
	}
	if _, err := uc.d.Scopes.Require(ctx, userID, in.ProjectID, cc.LevelDevelop); err != nil {
		return nil, err
	}
	in.Description = strings.TrimSpace(in.Description)
	if in.Description == "" || utf8.RuneCountInString(in.Description) > assistMaxDescLen {
		return nil, detail(ErrInputsInvalid, "description must be 1-%d characters", assistMaxDescLen)
	}
	var app *Application
	if in.AppID != "" {
		if !idgen.IsUUID(in.AppID) {
			return nil, ErrAppNotFound
		}
		a, err := uc.d.Apps.Get(ctx, in.AppID)
		if err != nil {
			return nil, err
		}
		if a.ProjectID != in.ProjectID {
			return nil, detail(ErrInputsInvalid, "application belongs to another project")
		}
		app = a
	}
	prompt := generatePrompt(in, app)
	text, err := uc.d.Advisor.Complete(ctx, purposeGenerate, generateSystemPrompt, prompt, assistMaxBytes)
	if err != nil {
		return nil, uc.aiErr(ctx, err)
	}
	yamlText, notes := splitYAML(text)
	_, issues := Lint(yamlText)
	if len(issues) > 0 {
		retry := prompt + "\n\n你上一次的输出：\n```yaml\n" + yamlText + "\n```\n编译报错：\n" + issuesText(issues) + "\n请修正后只输出完整的 YAML。"
		if text2, err := uc.d.Advisor.Complete(ctx, purposeGenerate, generateSystemPrompt, retry, assistMaxBytes); err == nil {
			if y2, n2 := splitYAML(text2); strings.TrimSpace(y2) != "" {
				if _, issues2 := Lint(y2); len(issues2) <= len(issues) {
					yamlText, issues = y2, issues2
					if n2 != "" {
						notes = n2
					}
				}
			}
		}
	}
	return &GenerateResult{YAML: yamlText, Notes: truncateRunes(notes, 2000), LintOK: len(issues) == 0, Issues: issues}, nil
}

// Explanation 失败解释。
type Explanation struct {
	Conclusion string
	Category   string
	Causes     []string
	Fixes      []string
	Links      []AssistLink
}

// AssistLink 相关链接。
type AssistLink struct {
	Title string
	URL   string
}

// Explain 解释一次失败运行（须项目查看档）：失败作业的步骤、失败分类与日志尾部交给模型；输出结论 / 原因 / 修复建议。
func (uc *AssistUsecase) Explain(ctx context.Context, userID, runID string) (*Explanation, error) {
	if err := uc.ready(ctx); err != nil {
		return nil, err
	}
	if !idgen.IsUUID(runID) {
		return nil, ErrRunNotFound
	}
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
	links := []AssistLink{{Title: "运行详情", URL: RunPath(run.ID)}, {Title: "流水线设置", URL: "/cicd/pipeline/" + run.PipelineID}}
	if cc.RunActive(run.Status) {
		return &Explanation{Conclusion: "运行尚未结束，等它结束后再分析。", Category: "waiting", Links: links}, nil
	}
	if run.Status == cc.RunSucceeded {
		return &Explanation{Conclusion: "这次运行已成功，没有需要解释的失败。", Category: "user", Links: links}, nil
	}
	jobs, err := uc.d.Runs.Jobs(ctx, runID)
	if err != nil {
		return nil, err
	}
	var failed []*Job
	for _, j := range jobs {
		if j.Status == cc.JobFailed || j.Status == cc.JobUnknown {
			failed = append(failed, j)
		}
	}
	var b strings.Builder
	fmt.Fprintf(&b, "运行：%s #%d，状态 %d，失败分类 %q，错误：%s\n", run.PipelineName, run.Number, run.Status, run.FailureClass, truncateRunes(run.Error, 500))
	fmt.Fprintf(&b, "触发：%d，分支 / 标签：%s，提交：%s\n", run.Trigger, firstNonEmpty(run.Event.Branch, run.Event.Tag), run.Event.SHA)
	for i, j := range failed {
		if i >= 2 {
			break
		}
		fmt.Fprintf(&b, "\n## 失败作业 %s（阶段 %s，类型 %d，失败分类 %q）\n错误：%s\n", j.Name, j.Stage, j.Kind, j.FailureClass, truncateRunes(j.Error, 500))
		if j.Spec.Uses != "" {
			fmt.Fprintf(&b, "平台动作：%s\n", j.Spec.Uses)
		}
		for _, st := range j.Steps {
			fmt.Fprintf(&b, "- 步骤 %d %s：状态 %d 退出码 %d\n", st.No, st.Name, st.Status, st.ExitCode)
		}
		if tail := uc.logTail(ctx, j); tail != "" {
			fmt.Fprintf(&b, "日志尾部：\n```\n%s\n```\n", tail)
		}
	}
	if len(failed) == 0 {
		fmt.Fprintf(&b, "\n没有失败的作业（运行状态 %d：可能是取消或超时）。\n", run.Status)
	}
	text, err := uc.d.Advisor.Complete(ctx, purposeExplain, explainSystemPrompt, b.String(), assistMaxBytes)
	if err != nil {
		return nil, uc.aiErr(ctx, err)
	}
	out := parseExplanation(text, run.FailureClass)
	out.Links = append(out.Links, links...)
	if run.FailureClass == cc.FailureConfig && run.AppID != "" {
		out.Links = append(out.Links, AssistLink{Title: "应用设置", URL: "/cicd/app/" + run.AppID})
	}
	return out, nil
}

// logTail 失败作业的日志尾部（≤ assistLogLines 行、≤ assistLogBytes 字节）。
func (uc *AssistUsecase) logTail(ctx context.Context, j *Job) string {
	var raw string
	if j.LogArchived {
		data, err := uc.d.Archive.Get(ctx, ArchiveKey(j))
		if err != nil {
			return ""
		}
		raw = string(data)
	} else {
		after := max(j.LogSeq-assistLogChunks, 0)
		chunks, err := uc.d.Logs.Read(ctx, j.ID, after, 4*assistLogBytes)
		if err != nil {
			return ""
		}
		var sb strings.Builder
		for _, c := range chunks {
			sb.WriteString(c.Content)
		}
		raw = sb.String()
	}
	lines := strings.Split(strings.TrimRight(raw, "\n"), "\n")
	if len(lines) > assistLogLines {
		lines = lines[len(lines)-assistLogLines:]
	}
	tail := strings.Join(lines, "\n")
	if len(tail) > assistLogBytes {
		tail = tail[len(tail)-assistLogBytes:]
	}
	return tail
}

// aiErr 数据面错误统一成「AI 不可用」：网关 / 模型的报错细节（可能含上游地址、配额信息）只进日志，不进用户错误。
func (uc *AssistUsecase) aiErr(ctx context.Context, err error) error {
	uc.d.Log.WarnContext(ctx, "cicd: ai completion failed", "error", err)
	return detail(ErrAIUnavailable, "the AI assistant is unavailable right now; please try again later")
}

// splitYAML 从模型输出里取 ```yaml 代码块（没有代码块则整段当 YAML），其余文本作为说明。
func splitYAML(text string) (yamlText, notes string) {
	text = strings.TrimSpace(text)
	start := strings.Index(text, "```")
	if start < 0 {
		return text, ""
	}
	rest := text[start+3:]
	if nl := strings.Index(rest, "\n"); nl >= 0 {
		rest = rest[nl+1:]
	}
	end := strings.Index(rest, "```")
	if end < 0 {
		return strings.TrimSpace(rest), strings.TrimSpace(text[:start])
	}
	notes = strings.TrimSpace(text[:start] + "\n" + rest[end+3:])
	return strings.TrimSpace(rest[:end]), notes
}

func issuesText(issues []LintIssue) string {
	var b strings.Builder
	for _, it := range issues {
		b.WriteString("- " + it.Error() + "\n")
	}
	return b.String()
}

// parseExplanation 解析模型的 JSON 输出；解析不了就把整段当结论。
func parseExplanation(text, failureClass string) *Explanation {
	category := failureClass
	if category == "" {
		category = "user"
	}
	raw := strings.TrimSpace(text)
	if i := strings.Index(raw, "{"); i >= 0 {
		if j := strings.LastIndex(raw, "}"); j > i {
			raw = raw[i : j+1]
		}
	}
	var parsed struct {
		Conclusion string   `json:"conclusion"`
		Category   string   `json:"category"`
		Causes     []string `json:"causes"`
		Fixes      []string `json:"fixes"`
	}
	if err := json.Unmarshal([]byte(raw), &parsed); err != nil || parsed.Conclusion == "" {
		return &Explanation{Conclusion: truncateRunes(strings.TrimSpace(text), 2000), Category: category}
	}
	switch parsed.Category {
	case "user", "config", "policy", "infra", "waiting":
		category = parsed.Category
	}
	return &Explanation{
		Conclusion: truncateRunes(parsed.Conclusion, 1000), Category: category,
		Causes: trimList(parsed.Causes, 10, 500), Fixes: trimList(parsed.Fixes, 10, 500),
	}
}

func trimList(items []string, n, maxLen int) []string {
	out := make([]string, 0, min(len(items), n))
	for _, s := range items {
		s = strings.TrimSpace(s)
		if s == "" {
			continue
		}
		out = append(out, truncateRunes(s, maxLen))
		if len(out) == n {
			break
		}
	}
	return out
}

// generatePrompt 生成任务的用户提示（不含任何变量值 / 凭据）。
func generatePrompt(in GenerateInput, app *Application) string {
	var b strings.Builder
	b.WriteString("请为下面的需求生成一条流水线 YAML。\n需求：" + in.Description + "\n")
	if in.Language != "" {
		b.WriteString("主要语言：" + truncateRunes(in.Language, 32) + "\n")
	}
	if in.DeployEnv != "" {
		b.WriteString("构建成功后自动部署到环境：" + truncateRunes(in.DeployEnv, 64) + "（用 platform/deploy@1，with.environment 填环境名）\n")
	} else {
		b.WriteString("没有指定自动部署环境：不要加部署作业。\n")
	}
	if app != nil {
		fmt.Fprintf(&b, "绑定的应用：%s（仓库 %s，缺省分支 %s", app.Name, app.Repo, app.DefaultBranch)
		if app.Subdir != "" {
			b.WriteString("，子目录 " + app.Subdir)
		}
		b.WriteString("）；镜像引用用 ${IMAGE}:${VERSION}。\n")
	} else {
		b.WriteString("没有绑定应用：这是工具流水线，不要用 builtin/build-image 与 platform/deploy。\n")
	}
	return b.String()
}

// generateSystemPrompt 流水线 YAML 的语法摘要（kit/cicdcontract Spec 与 compile.go 的词汇）。
const generateSystemPrompt = `你是持续交付平台的流水线助手。只输出一个 ` + "```yaml" + ` 代码块（完整的流水线定义）和最多 5 行说明，不要输出其它内容。

YAML 语法（词汇取自 GitHub Actions，外加阶段模型）：
version: 1
name: <可选名字>
on:                      # 触发，至少一种
  push: {branches: ['main'], paths: [], ignore_paths: []}
  tag: ['v*']
  merge_request: {branches: ['main'], draft: false}
  schedule: [{cron: '0 2 * * *', tz: Asia/Shanghai, branch: main}]   # 5 段 cron
  manual: {inputs: [{code: env, name: 环境, type: enum, options: [dev, test], default: dev, required: true}]}   # type: string/text/int/bool/enum
concurrency: {group: '${PIPELINE}-${REF}', cancel_in_progress: true}
variables: {KEY: value}  # 非密文变量
timeout: 1h
stages: [测试, 构建, 部署]  # 可选，缺省按首次出现顺序
jobs:
  <作业名>:               # 作业名小写字母数字连字符
    stage: 测试
    needs: [<作业名>]     # 有 stage 没写 needs 时自动依赖上一阶段全部作业
    if: "event == 'push' && branch == 'main'"   # 条件表达式；可用 event/branch/tag/inputs.<code>
    image: golang:1.26    # 容器镜像（容器作业）
    runs_on: {zone: '', labels: [docker]}
    resources: {cpu: '2', memory: 4Gi}
    services: {db: {image: postgres:16, env: {POSTGRES_PASSWORD: test}}}
    env: {GOFLAGS: -mod=readonly}
    timeout: 30m
    steps:
      - name: 单元测试
        run: go test ./...          # 脚本步骤；可加 shell/image/working_dir/env/if/timeout/continue_on_error
      - uses: builtin/build-image@1   # 内置步骤
        with: {dockerfile: Dockerfile, tags: '${IMAGE}:${VERSION}'}
  deploy:                 # 平台动作作业：没有 steps，用 uses + with
    stage: 部署
    uses: platform/deploy@1
    with: {environment: dev}
    if: "event == 'push' && branch == 'main'"

内置步骤：builtin/checkout@1（缺省自动执行，一般不用写）、builtin/build-image@1（with: dockerfile, context, tags, build_args.<k>）、
builtin/cache@1（with: key, paths）、builtin/junit-report@1（with: paths）、builtin/coverage-report@1（with: file, format）、
builtin/trivy@1（with: image 或 path, severity）、builtin/upload-artifact@1（with: name, paths）、builtin/download-artifact@1（with: name, path）、
builtin/sbom@1（推送镜像后生成 SBOM；with: image, artifact）、builtin/sign@1（cosign 签名；with: key（存私钥的凭据名，必填）, key_password, attest_sbom, attest_provenance）。
平台动作（作业级 uses）：platform/deploy@1（with.environment）、platform/wait@1（with.seconds）、platform/trigger@1（with.pipeline, ref, wait）、
platform/job@1（with.template）、platform/approval@1（with.template）。
变量：${IMAGE}（应用镜像仓库地址）、${VERSION}（版本号）、${REF}、${PIPELINE}、${APP}、${PROJECT}。
规则：作业必须有 steps 或 uses；merge_request 事件不要构建镜像（加 if: "event != 'merge_request'"）；不要写任何密码 / 令牌，凭据用平台凭据注入。`

// explainSystemPrompt 失败解释的系统提示。
const explainSystemPrompt = `你是持续交付平台的运行诊断助手。根据给出的运行信息、失败作业的步骤与日志尾部，用中文给出诊断。
只输出一个 JSON 对象：{"conclusion": "一句话结论", "category": "user|config|policy|infra|waiting", "causes": ["可能原因…"], "fixes": ["修复建议…"]}
分类口径：user = 代码 / 测试 / 脚本问题（用户自己能改）；config = 流水线定义、参数、凭据、镜像引用不对（去设置里改）；
policy = 被策略拦截（找项目管理员申请豁免）；infra = 拉不到镜像、节点失联、仓库 / 集群不可达、引擎故障（不是用户的问题，联系管理员）；
waiting = 还在等审批 / 外部结果。失败分类字段是平台判定，可参考但以日志为准。建议具体到步骤与命令，不要空话。`
