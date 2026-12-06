package biz

import (
	"fmt"
	"regexp"
	"sort"
	"strings"

	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
)

// ---------------------------------------------------------------------------
// 内置模板：一份 YAML + 参数声明。参数以 ${param.<code>} 引用，渲染后仍是普通 YAML（不引入模板语言）。
// 应用接入向导按识别出的语言推荐模板；渲染结果可直接保存为平台流水线，也可以再改。
// ---------------------------------------------------------------------------

// TemplateParam 模板参数。
type TemplateParam struct {
	Code        string
	Name        string
	Type        string
	Required    bool
	Default     string
	Options     []string
	Description string
}

// Template 内置模板。
type Template struct {
	Key         string
	Name        string
	Description string
	Languages   []string
	Params      []TemplateParam
	Release     bool
	// Version 版本号（0 = 内置）；Ref 引用 <key>@<version>；Status released / canary / builtin。
	Version int32
	Ref     string
	Status  string
	yaml    string
}

// 模板标识。
const (
	TemplateGo         = "go"
	TemplateJavaMaven  = "java-maven"
	TemplateNode       = "node"
	TemplateStatic     = "static"
	TemplatePython     = "python"
	TemplateDockerfile = "dockerfile"
	TemplateRelease    = "release"
)

// 公共的参数。
var (
	paramImageTag = TemplateParam{Code: "image_tag", Name: "镜像标签", Type: cc.InputString, Default: "${VERSION}", Description: "推送的镜像标签；缺省为版本号（tag 或 分支-日期-短提交号）"}
	paramDocker   = TemplateParam{Code: "dockerfile", Name: "Dockerfile 路径", Type: cc.InputString, Default: "Dockerfile", Description: "相对应用目录"}
	paramTests    = TemplateParam{Code: "run_tests", Name: "运行测试", Type: cc.InputBool, Default: "true"}
	paramDeployTo = TemplateParam{Code: "auto_deploy_env", Name: "自动部署到", Type: cc.InputString, Default: "dev", Description: "主干推送成功后自动部署到的环境名；留空 = 不自动部署"}
	paramBranch   = TemplateParam{Code: "main_branch", Name: "主干分支", Type: cc.InputString, Default: "main"}
)

// deployJob 自动部署作业（auto_deploy_env 非空时）。
const deployJobYAML = `
  deploy:
    stage: 部署
    uses: platform/deploy@1
    with:
      environment: ${param.auto_deploy_env}
    if: "event == 'push' && branch == '${param.main_branch}'"
`

const templateHeader = `version: 1
on:
  push:
    branches: ['${param.main_branch}']
  tag: ['v*']
  merge_request: {}
  manual: {}
concurrency:
  group: '${PIPELINE}-${REF}'
  cancel_in_progress: true
`

var templates = []*Template{
	{
		Key: TemplateGo, Name: "Go 服务", Description: "go test → 构建镜像 → 自动部署到开发环境", Languages: []string{"go"},
		Params: []TemplateParam{
			paramBranch,
			{Code: "go_image", Name: "Go 镜像", Type: cc.InputString, Default: "golang:1.26", Description: "测试用的镜像"},
			paramTests, paramDocker, paramImageTag, paramDeployTo,
		},
		yaml: templateHeader + `jobs:
  test:
    stage: 测试
    image: ${param.go_image}
    if: "'${param.run_tests}' == 'true'"
    env:
      GOFLAGS: -mod=readonly
      GOPROXY: https://goproxy.cn,direct
    steps:
      - name: 单元测试
        run: go test ./...
  build:
    stage: 构建
    needs: [test]
    if: "event != 'merge_request'"
    steps:
      - uses: builtin/build-image@1
        with:
          dockerfile: ${param.dockerfile}
          tags: '${IMAGE}:${param.image_tag}'
` + deployJobYAML,
	},
	{
		Key: TemplateJavaMaven, Name: "Java（Maven）", Description: "mvn test → 构建镜像 → 自动部署到开发环境", Languages: []string{"java"},
		Params: []TemplateParam{
			paramBranch,
			{Code: "maven_image", Name: "Maven 镜像", Type: cc.InputString, Default: "maven:3.9-eclipse-temurin-21"},
			paramTests, paramDocker, paramImageTag, paramDeployTo,
		},
		yaml: templateHeader + `jobs:
  test:
    stage: 测试
    image: ${param.maven_image}
    if: "'${param.run_tests}' == 'true'"
    steps:
      - name: 单元测试
        run: mvn -B -q test
  build:
    stage: 构建
    needs: [test]
    if: "event != 'merge_request'"
    steps:
      - uses: builtin/build-image@1
        with:
          dockerfile: ${param.dockerfile}
          tags: '${IMAGE}:${param.image_tag}'
` + deployJobYAML,
	},
	{
		Key: TemplateNode, Name: "Node 服务", Description: "npm ci && npm test → 构建镜像 → 自动部署到开发环境", Languages: []string{"node"},
		Params: []TemplateParam{
			paramBranch,
			{Code: "node_image", Name: "Node 镜像", Type: cc.InputString, Default: "node:22"},
			{Code: "package_manager", Name: "包管理器", Type: cc.InputEnum, Default: "npm", Options: []string{"npm", "pnpm", "yarn"}},
			paramTests, paramDocker, paramImageTag, paramDeployTo,
		},
		yaml: templateHeader + `jobs:
  test:
    stage: 测试
    image: ${param.node_image}
    if: "'${param.run_tests}' == 'true'"
    steps:
      - name: 安装依赖并测试
        run: |
          if [ "${param.package_manager}" = "pnpm" ]; then corepack enable && pnpm install --frozen-lockfile && pnpm test; \
          elif [ "${param.package_manager}" = "yarn" ]; then corepack enable && yarn install --immutable && yarn test; \
          else npm ci && npm test; fi
  build:
    stage: 构建
    needs: [test]
    if: "event != 'merge_request'"
    steps:
      - uses: builtin/build-image@1
        with:
          dockerfile: ${param.dockerfile}
          tags: '${IMAGE}:${param.image_tag}'
` + deployJobYAML,
	},
	{
		Key: TemplateStatic, Name: "前端静态站点", Description: "安装依赖并构建 → 以 Dockerfile 打包静态文件镜像 → 自动部署", Languages: []string{"static"},
		Params: []TemplateParam{
			paramBranch,
			{Code: "node_image", Name: "Node 镜像", Type: cc.InputString, Default: "node:22"},
			{Code: "build_command", Name: "构建命令", Type: cc.InputString, Default: "npm ci && npm run build"},
			paramDocker, paramImageTag, paramDeployTo,
		},
		yaml: templateHeader + `jobs:
  build:
    stage: 构建
    image: ${param.node_image}
    if: "event != 'merge_request'"
    steps:
      - name: 构建
        run: ${param.build_command}
      - uses: builtin/build-image@1
        with:
          dockerfile: ${param.dockerfile}
          tags: '${IMAGE}:${param.image_tag}'
` + deployJobYAML,
	},
	{
		Key: TemplatePython, Name: "Python 服务", Description: "pytest → 构建镜像 → 自动部署到开发环境", Languages: []string{"python"},
		Params: []TemplateParam{
			paramBranch,
			{Code: "python_image", Name: "Python 镜像", Type: cc.InputString, Default: "python:3.12"},
			paramTests, paramDocker, paramImageTag, paramDeployTo,
		},
		yaml: templateHeader + `jobs:
  test:
    stage: 测试
    image: ${param.python_image}
    if: "'${param.run_tests}' == 'true'"
    steps:
      - name: 单元测试
        run: |
          pip install -q -r requirements.txt
          pip install -q pytest && pytest -q
  build:
    stage: 构建
    needs: [test]
    if: "event != 'merge_request'"
    steps:
      - uses: builtin/build-image@1
        with:
          dockerfile: ${param.dockerfile}
          tags: '${IMAGE}:${param.image_tag}'
` + deployJobYAML,
	},
	{
		Key: TemplateDockerfile, Name: "仅 Dockerfile 构建", Description: "不跑测试，直接构建并推送镜像 → 自动部署到开发环境", Languages: []string{"unknown", "go", "java", "node", "python", "static"},
		Params: []TemplateParam{paramBranch, paramDocker, paramImageTag, paramDeployTo},
		yaml: templateHeader + `jobs:
  build:
    stage: 构建
    if: "event != 'merge_request'"
    steps:
      - uses: builtin/build-image@1
        with:
          dockerfile: ${param.dockerfile}
          tags: '${IMAGE}:${param.image_tag}'
` + deployJobYAML,
	},
	{
		Key: TemplateRelease, Name: "标准发布", Description: "把版本部署到环境的各目标 → 观察工作负载就绪；每个项目自动拥有一条，可改", Release: true,
		yaml: `version: 1
name: 标准发布
jobs:
  deploy:
    stage: 部署
    uses: platform/deploy-target@1
  observe:
    stage: 观察
    needs: [deploy]
    uses: platform/observe@1
    with:
      timeout: '300'
`,
	},
}

// Templates 全部内置模板（按定义顺序）。
func Templates() []*Template {
	out := make([]*Template, 0, len(templates))
	for _, t := range templates {
		cp := *t
		out = append(out, &cp)
	}
	return out
}

// TemplateByKey 按标识取模板；不存在返回 nil。
func TemplateByKey(key string) *Template {
	for _, t := range templates {
		if t.Key == key {
			cp := *t
			return &cp
		}
	}
	return nil
}

// RecommendTemplate 按识别出的语言推荐模板。
func RecommendTemplate(language string, hasDockerfile bool) string {
	switch language {
	case "go":
		return TemplateGo
	case "java":
		return TemplateJavaMaven
	case "node":
		return TemplateNode
	case "static":
		return TemplateStatic
	case "python":
		return TemplatePython
	}
	if hasDockerfile {
		return TemplateDockerfile
	}
	return TemplateDockerfile
}

var paramRefPattern = regexp.MustCompile(`\$\{param\.([a-z_][a-z0-9_]*)\}`)

// Render 按参数渲染模板为 YAML（缺省值补齐；未知参数拒绝；布尔 / 枚举按声明校验）。
// 「auto_deploy_env 为空」时去掉自动部署作业。
func (t *Template) Render(params map[string]string) (string, error) {
	values := make(map[string]string, len(t.Params))
	for _, p := range t.Params {
		values[p.Code] = p.Default
	}
	for k, v := range params {
		if _, ok := values[k]; !ok {
			return "", detail(ErrPipelineInvalid, "unknown template parameter %q", k)
		}
		values[k] = strings.TrimSpace(v)
	}
	for _, p := range t.Params {
		if p.Type == cc.InputBool && values[p.Code] == "" {
			values[p.Code] = p.Default // 布尔参数留空按缺省值，不能留成「既不是 true 也不是 false」
		}
		v := values[p.Code]
		switch {
		case p.Required && v == "":
			return "", detail(ErrPipelineInvalid, "template parameter %q is required", p.Code)
		case p.Type == cc.InputBool && v != "" && v != "true" && v != "false":
			return "", detail(ErrPipelineInvalid, "template parameter %q must be true or false", p.Code)
		case p.Type == cc.InputEnum && v != "" && !containsStr(p.Options, v):
			return "", detail(ErrPipelineInvalid, "template parameter %q must be one of %v", p.Code, p.Options)
		case strings.ContainsAny(v, "\n\r"):
			return "", detail(ErrPipelineInvalid, "template parameter %q must be a single line", p.Code)
		}
	}
	src := t.yaml
	if env, ok := values["auto_deploy_env"]; ok && env == "" {
		src = strings.Replace(src, deployJobYAML, "\n", 1)
	}
	if v, ok := values["run_tests"]; ok && v == "false" {
		// 不能只让 test 作业的 if 为假：被跳过的前置会让 needs 它的 build 一起被跳过。直接去掉作业与依赖。
		src = dropTestJob(src)
	}
	out := paramRefPattern.ReplaceAllStringFunc(src, func(ref string) string {
		code := paramRefPattern.FindStringSubmatch(ref)[1]
		return yamlEscapeInline(values[code])
	})
	return out, nil
}

// dropTestJob 从渲染源里去掉 test 作业（到下一个作业 build 之前）以及 build 对它的依赖。
func dropTestJob(src string) string {
	const testHead, buildHead = "\n  test:\n", "\n  build:\n"
	if i := strings.Index(src, testHead); i >= 0 {
		if j := strings.Index(src[i+1:], buildHead); j >= 0 {
			src = src[:i] + src[i+1+j:]
		}
	}
	return strings.Replace(src, "    needs: [test]\n", "", 1)
}

// yamlEscapeInline 参数值进 YAML 标量：含特殊字符的用单引号包起来（单引号翻倍）。只用于行内位置。
func yamlEscapeInline(v string) string {
	if v == "" || strings.ContainsAny(v, ":#{}[],&*!|>'\"%@`") || strings.HasPrefix(v, " ") || strings.HasSuffix(v, " ") {
		if strings.ContainsAny(v, "'") {
			return "'" + strings.ReplaceAll(v, "'", "''") + "'"
		}
		return v
	}
	return v
}

// TemplateParamsOf 参数转成手动输入表单（前端渲染）。
func (t *Template) Inputs() []cc.Input {
	out := make([]cc.Input, 0, len(t.Params))
	for _, p := range t.Params {
		out = append(out, cc.Input{Code: p.Code, Name: p.Name, Type: p.Type, Required: p.Required, Default: p.Default, Options: p.Options, Description: p.Description})
	}
	return out
}

// DetectLanguage 由仓库根目录的文件名识别语言。
func DetectLanguage(files []string) (language string, hasDockerfile bool, pipelinePath string) {
	set := make(map[string]struct{}, len(files))
	for _, f := range files {
		set[strings.ToLower(f)] = struct{}{}
	}
	has := func(names ...string) bool {
		for _, n := range names {
			if _, ok := set[strings.ToLower(n)]; ok {
				return true
			}
		}
		return false
	}
	hasDockerfile = has("Dockerfile")
	for _, p := range []string{".reborn/pipeline.yaml", ".reborn/pipeline.yml"} {
		if has(p) {
			pipelinePath = p
		}
	}
	switch {
	case has("go.mod"):
		language = "go"
	case has("pom.xml", "build.gradle", "build.gradle.kts"):
		language = "java"
	case has("package.json"):
		language = "node"
		if has("index.html", "vite.config.ts", "vite.config.js", "next.config.js", "umi.config.ts", ".umirc.ts") && !has("server.js") {
			language = "static"
		}
	case has("requirements.txt", "pyproject.toml", "setup.py"):
		language = "python"
	default:
		language = "unknown"
	}
	return language, hasDockerfile, pipelinePath
}

// SortedTemplateKeys 调试用。
func SortedTemplateKeys() []string {
	keys := make([]string, 0, len(templates))
	for _, t := range templates {
		keys = append(keys, t.Key)
	}
	sort.Strings(keys)
	return keys
}

var _ = fmt.Sprintf
