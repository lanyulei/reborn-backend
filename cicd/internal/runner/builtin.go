package runner

import (
	"bytes"
	"context"
	"encoding/json"
	"encoding/xml"
	"fmt"
	"io"
	"io/fs"
	"math"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"syscall"
	"time"

	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
)

// 内置步骤由节点自带实现执行（不需要额外镜像）；trivy 以引擎下发的镜像在容器里运行。

// maxReportFileBytes 节点读取工作区内报告文件（JUnit / 覆盖率）的大小上限。
const maxReportFileBytes = 32 << 20

// runBuiltin 分发内置步骤。
func (j *job) runBuiltin(ctx context.Context, stepNo int32, name string, st *cc.StepSpec, outputs map[string]string) (int, *cc.Reports, error) {
	switch name {
	case cc.BuiltinCheckout:
		// 检出在作业开始时已完成（Task.Checkout）；显式写出的步骤只是占位。
		if j.task.Checkout == nil {
			return 1, nil, fmt.Errorf("本作业没有可检出的仓库（流水线未绑定应用）")
		}
		j.logf(ctx, stepNo, "代码已在作业开始时检出")
		return 0, nil, nil
	case cc.BuiltinBuildImage:
		return j.buildImage(ctx, stepNo, st, outputs)
	case cc.BuiltinJUnitReport:
		rep, err := j.junitReport(ctx, stepNo, st)
		return 0, rep, err
	case cc.BuiltinCoverageReport:
		rep, err := j.coverageReport(ctx, stepNo, st)
		return 0, rep, err
	case cc.BuiltinTrivy:
		return j.trivy(ctx, stepNo, st, outputs)
	case cc.BuiltinSBOM:
		return j.sbom(ctx, stepNo, st, outputs)
	case cc.BuiltinSign:
		return j.sign(ctx, stepNo, st, outputs)
	case cc.BuiltinCache:
		return j.cacheRestore(ctx, stepNo, st)
	case cc.BuiltinUploadArtifact:
		return j.uploadArtifact(ctx, stepNo, st)
	case cc.BuiltinDownloadArtifact:
		return j.downloadArtifact(ctx, stepNo, st)
	}
	return 1, nil, fmt.Errorf("不支持的内置步骤 %q", name)
}

// workTree 工作区里应用所在目录（宿主机路径）。
func (j *job) workTree() string {
	if sub := j.subdir(); sub != "" {
		return filepath.Join(j.dir, sub)
	}
	return j.dir
}

// resolveInTree 把步骤参数里的相对路径限制在工作区内（词法层面；符号链接由 realInTree / fileInTree 再查）。
func (j *job) resolveInTree(rel string) (string, error) {
	root := j.workTree()
	p := filepath.Clean(filepath.Join(root, rel))
	if p != root && !strings.HasPrefix(p, root+string(filepath.Separator)) {
		return "", fmt.Errorf("路径 %q 越出工作区", rel)
	}
	return p, nil
}

// realInTree 解析符号链接后确认 p 仍在工作树内（工作区由容器写，里面的链接可以指向宿主机任何地方），返回真实路径。
func (j *job) realInTree(p string) (string, error) {
	root, err := filepath.EvalSymlinks(j.workTree())
	if err != nil {
		return "", err
	}
	real, err := filepath.EvalSymlinks(p)
	if err != nil {
		return "", err
	}
	if real != root && !strings.HasPrefix(real, root+string(filepath.Separator)) {
		return "", fmt.Errorf("路径 %q 经符号链接越出工作区", p)
	}
	return real, nil
}

// fileInTree 确认 p 是工作树内的普通文件（本身不是符号链接，所在目录也没有链出工作区），返回真实路径。
func (j *job) fileInTree(p string) (string, error) {
	fi, err := os.Lstat(p)
	if err != nil {
		return "", err
	}
	if !fi.Mode().IsRegular() {
		return "", fmt.Errorf("%q 不是普通文件", p)
	}
	return j.realInTree(p)
}

// readLimited 读一个普通文件（不跟随符号链接），超过 limit 字节即报错。
func readLimited(p string, limit int64) ([]byte, error) {
	fi, err := os.Lstat(p)
	if err != nil {
		return nil, err
	}
	if !fi.Mode().IsRegular() {
		return nil, fmt.Errorf("%q 不是普通文件", p)
	}
	f, err := os.OpenFile(p, os.O_RDONLY|syscall.O_NOFOLLOW, 0)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	raw, err := io.ReadAll(io.LimitReader(f, limit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(raw)) > limit {
		return nil, fmt.Errorf("文件 %q 超过 %d 字节", p, limit)
	}
	return raw, nil
}

// ---------------------------------------------------------------------------
// checkout（作业开始时隐式执行）
// ---------------------------------------------------------------------------

// checkout 用宿主机 git 把仓库检出到工作区：令牌经环境变量形式的一次性配置（GIT_CONFIG_*）作为只对仓库所在
// scheme://host/ 生效的 http.<url>.extraHeader 传递（不进命令行、不进 .git/config；子模块等子进程继承同一环境，
// 但别的主机上的子模块收不到令牌）。
func (j *job) checkout(ctx context.Context) error {
	co := j.task.Checkout
	dest := j.dir
	gitEnv, err := checkoutEnv(co)
	if err != nil {
		return err
	}
	env := append(baseEnv(), gitEnv...)
	var configs []string
	if co.CACert != "" {
		// 放在本作业的 DOCKER_CONFIG 目录（工作区之外，步骤容器看不到、改不了），随它在 cleanup 一起删除。
		caPath := filepath.Join(j.dock.configDir, "scm-ca.pem")
		if err := os.WriteFile(caPath, []byte(co.CACert), 0o600); err != nil {
			return err
		}
		configs = append(configs, "-c", "http.sslCAInfo="+caPath)
	}
	git := func(args ...string) error {
		full := append(append([]string{}, configs...), args...)
		cmd := exec.CommandContext(ctx, j.cfg.Git, full...)
		cmd.Env = env
		cmd.Dir = dest
		var out bytes.Buffer
		cmd.Stdout, cmd.Stderr = &out, &out
		err := cmd.Run()
		if text := strings.TrimSpace(out.String()); text != "" {
			j.logf(ctx, logStepJob, "%s", text)
		}
		if err != nil {
			return fmt.Errorf("git %s: %w", args[0], err)
		}
		return nil
	}
	if err := git("init", "--quiet", "."); err != nil {
		return err
	}
	if err := git("remote", "add", "origin", co.URL); err != nil {
		return err
	}
	depth := co.Depth
	if depth <= 0 {
		depth = 50
	}
	// 引用名（已经校验过形状）放在 --end-of-options 之后，不会被当成选项。
	fetchArgs := []string{"fetch", "--quiet", "--no-tags", "--depth", strconv.Itoa(int(depth)), "origin", "--end-of-options"}
	target := co.Ref
	if co.SHA != "" {
		target = co.SHA
	}
	if err := git(append(fetchArgs, target)...); err != nil {
		// 浅克隆按提交号可能被服务端拒绝：退回拉整个引用。
		if co.SHA == "" || git(append(fetchArgs, co.Ref)...) != nil {
			return err
		}
	}
	checkoutTarget := "FETCH_HEAD"
	if co.SHA != "" {
		checkoutTarget = co.SHA
	}
	if err := git("-c", "advice.detachedHead=false", "checkout", "--quiet", "--force", "--end-of-options", checkoutTarget); err != nil {
		return err
	}
	if co.MergeTarget != "" {
		if err := git(append(fetchArgs, co.MergeTarget)...); err != nil {
			return err
		}
		if err := git("-c", "user.name=reborn", "-c", "user.email=ci@reborn.local", "merge", "--quiet", "--no-edit", "--no-ff", "FETCH_HEAD"); err != nil {
			return fmt.Errorf("合并目标分支 %s 失败（存在冲突？）: %w", co.MergeTarget, err)
		}
	}
	if co.Submodules {
		if err := git("submodule", "update", "--init", "--recursive", "--depth", "1"); err != nil {
			return err
		}
	}
	// 容器里的非 root 用户也能写（含 .git：步骤里常见 git describe / 子命令要写 index 锁）。元数据目录保持 0755
	// （见 prepareWorkspace）：脚本 / 输出文件的替换由 writeMetaFile 的属主与硬链接检查兜底。
	_ = filepath.WalkDir(dest, func(p string, d fs.DirEntry, err error) error {
		if err != nil || !d.IsDir() {
			return nil
		}
		if p != dest && d.Name() == metaDir {
			return fs.SkipDir
		}
		_ = os.Chmod(p, 0o777) //nolint:gosec // 工作区目录对容器任意 uid 可写
		return nil
	})
	return nil
}

// checkoutEnv 检出用的密闭 git 环境（docker 执行器的宿主机 git 与 kubernetes 执行器的 init 容器共用）：不读宿主机用户 /
// 系统级 git 配置（代理、凭据助手、URL 改写都可能把令牌带去别处或让检出失败）；令牌以 GIT_CONFIG_* 形式作为只对仓库所在
// scheme://host/ 生效的 http.<url>.extraHeader 传递（不进命令行、不进 .git/config）。
func checkoutEnv(co *cc.Checkout) ([]string, error) {
	env := []string{"GIT_TERMINAL_PROMPT=0", "GIT_ALLOW_PROTOCOL=http:https", "GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL=/dev/null"}
	if co.Auth.Password != "" {
		u, err := url.Parse(co.URL)
		if err != nil || u.Scheme == "" || u.Host == "" {
			return nil, fmt.Errorf("仓库地址 %q 不合法", co.URL)
		}
		env = append(env,
			"GIT_CONFIG_COUNT=1", "GIT_CONFIG_KEY_0=http."+u.Scheme+"://"+u.Host+"/.extraHeader",
			"GIT_CONFIG_VALUE_0=Authorization: Basic "+basicAuth(firstNonEmpty(co.Auth.Username, "oauth2"), co.Auth.Password),
		)
	}
	return env, nil
}

// ---------------------------------------------------------------------------
// build-image
// ---------------------------------------------------------------------------

// buildImage 在节点上 docker build 并推送；输出 IMAGE 与 IMAGE_DIGEST。
// with: context（缺省 .）、dockerfile（缺省 Dockerfile）、tags（逗号分隔；缺省 ${IMAGE}:${VERSION}）、build_args（K=V,逗号分隔）、push（缺省 true）。
func (j *job) buildImage(ctx context.Context, stepNo int32, st *cc.StepSpec, outputs map[string]string) (int, *cc.Reports, error) {
	if !j.cfg.PrivilegedBuild {
		return 1, nil, fmt.Errorf("本节点未允许镜像构建（runner.allow_privileged_build=false）")
	}
	env := j.stepEnv(st)
	expand := func(s string) string { return cc.Expand(s, env) }
	contextRel := firstNonEmpty(expand(st.With["context"]), ".")
	contextDir, err := j.resolveInTree(contextRel)
	if err != nil {
		return 1, nil, err
	}
	// 构建上下文与 Dockerfile 都由 docker CLI 在宿主机上读：解析符号链接后必须仍在工作树内。
	if contextDir, err = j.realInTree(contextDir); err != nil {
		return 1, nil, fmt.Errorf("构建上下文不可用：%w", err)
	}
	if fi, err := os.Stat(contextDir); err != nil || !fi.IsDir() {
		return 1, nil, fmt.Errorf("构建上下文 %q 不是目录", contextRel)
	}
	dockerfile := firstNonEmpty(expand(st.With["dockerfile"]), "Dockerfile")
	dockerfilePath, err := j.resolveInTree(filepath.Join(contextRel, dockerfile))
	if err != nil {
		return 1, nil, err
	}
	if dockerfilePath, err = j.fileInTree(dockerfilePath); err != nil {
		return 1, nil, fmt.Errorf("构建文件 %s 不可用：%w", dockerfile, err)
	}
	var tags []string
	for _, t := range strings.Split(expand(st.With["tags"]), ",") {
		if t = strings.TrimSpace(t); t != "" {
			tags = append(tags, t)
		}
	}
	if len(tags) == 0 {
		// with.tags 缺省（或只有空白 / 逗号）：${IMAGE}:${VERSION}。
		if env["IMAGE"] == "" {
			return 1, nil, fmt.Errorf("没有镜像引用：流水线未绑定应用或未配置镜像仓库，请在 with.tags 指定")
		}
		tags = []string{env["IMAGE"] + ":" + firstNonEmpty(env["VERSION"], "latest")}
	}
	for _, t := range tags {
		if !cc.ValidImage(t) {
			return 1, nil, fmt.Errorf("镜像引用不合法：%s", t)
		}
		// 节点上各项目的作业共用一个本机镜像库：不能把构建结果打成节点自己要运行的工具镜像的名字（扫描、签名、清理
		// 这些容器会拿到别的项目的仓库口令与签名私钥）。
		if j.reservedImage(t) {
			return 1, nil, fmt.Errorf("镜像引用 %s 与执行节点使用的工具镜像同名，不能作为构建标签", t)
		}
	}
	// 先构建到本作业独有的本地标签，再打成用户标签：并发作业若用同一个用户标签，构建期间不会互相覆盖对方的镜像。
	local := fmt.Sprintf("reborn-build-%s:%d", shortID(j.task.JobID), stepNo)
	args := []string{"build", "--file", dockerfilePath, "--label", labelJob + "=" + j.task.JobID, "--tag", local}
	for _, kv := range strings.Split(expand(st.With["build_args"]), ",") {
		if kv = strings.TrimSpace(kv); kv != "" {
			args = append(args, "--build-arg", kv)
		}
	}
	args = append(args, contextDir)
	// rmi 尽力而为、限时：本地标签用完即删，免得节点磁盘被构建产物撑满。
	rmi := func(ref string) {
		rmCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 60*time.Second)
		defer cancel()
		_, _ = j.dock.cmdOutput(rmCtx, "rmi", ref)
	}
	defer rmi(local)
	j.logf(ctx, stepNo, "构建镜像 %s", strings.Join(tags, ", "))
	if err := j.streamCmd(ctx, stepNo, j.cfg.Docker, args, j.dock.env(nil)); err != nil {
		return 1, nil, fmt.Errorf("镜像构建失败：%w", err)
	}
	// 用户标签只为推送而存在：不管推没推、推没推成，步骤结束时一律从本机删掉（只删标签，镜像层留在缓存里）。
	// 留在本机的用户标签会被同节点上别的作业当成「本机已有的镜像」直接运行——那等于让一个项目替换另一个项目的镜像。
	for _, t := range tags {
		if _, err := j.dock.cmdOutput(ctx, "tag", local, t); err != nil {
			return 1, nil, fmt.Errorf("镜像打标签失败：%w", err)
		}
		defer rmi(t)
	}
	push := strings.ToLower(firstNonEmpty(st.With["push"], "true")) != "false"
	digest := ""
	if push {
		for _, t := range tags {
			j.logf(ctx, stepNo, "推送镜像 %s", t)
			if err := j.streamCmd(ctx, stepNo, j.cfg.Docker, []string{"push", t}, j.dock.env(nil)); err != nil {
				return 1, nil, fmt.Errorf("推送镜像失败：%w", err)
			}
		}
		// 摘要从本地标签（与用户标签同一镜像）的 RepoDigests 里取仓库与 tags[0] 一致的那条：用户标签此刻可能已被并发作业改指向别的镜像。
		out, err := j.dock.cmdOutput(ctx, "inspect", "--format", "{{range .RepoDigests}}{{println .}}{{end}}", local)
		if err == nil {
			repo := tags[0]
			if i := strings.LastIndex(repo, ":"); i > strings.LastIndex(repo, "/") {
				repo = repo[:i]
			}
			for _, line := range strings.Split(out, "\n") {
				if strings.HasPrefix(line, repo+"@") {
					digest = strings.TrimPrefix(line, repo+"@")
					break
				}
			}
		}
	}
	outputs[cc.OutputImage] = tags[0]
	if digest != "" {
		outputs[cc.OutputImageDigest] = digest
		j.logf(ctx, stepNo, "镜像摘要 %s", digest)
	}
	if v := env["VERSION"]; v != "" {
		outputs[cc.OutputVersion] = v
	}
	return 0, nil, nil
}

// reservedImage 报告镜像引用是否与本节点会直接运行的工具镜像同仓库名（不看标签与摘要）：引擎下发的内置步骤镜像、
// 它们的兜底缺省值、清理 / 检出用的辅助镜像。
func (j *job) reservedImage(ref string) bool {
	repo := imageRepository(ref)
	reserved := []string{"aquasec/trivy:0.58.0", defaultCosignImage, defaultImage, defaultGitImage, defaultHelperImage, j.cfg.DefaultImage}
	for _, img := range j.task.Builtin {
		reserved = append(reserved, img)
	}
	if j.cfg.Kube != nil {
		reserved = append(reserved, j.cfg.Kube.GitImage, j.cfg.Kube.HelperImage)
	}
	for _, img := range reserved {
		if img != "" && imageRepository(img) == repo {
			return true
		}
	}
	return false
}

// imageRepository 镜像引用的规范仓库名：去掉标签与摘要，Docker Hub 的几种写法归一（docker.io/、index.docker.io/、
// 省略 library/ 的官方镜像），主机名小写。只用来判断两个引用是不是同一个仓库。
func imageRepository(ref string) string {
	ref = strings.TrimSpace(ref)
	if i := strings.Index(ref, "@"); i >= 0 {
		ref = ref[:i]
	}
	if i := strings.LastIndex(ref, ":"); i > strings.LastIndex(ref, "/") {
		ref = ref[:i]
	}
	host, rest := "", ref
	if i := strings.Index(ref, "/"); i >= 0 {
		// 第一段含 . 或 : 或为 localhost 才是仓库主机，否则是 Docker Hub 上的命名空间。
		if first := ref[:i]; strings.ContainsAny(first, ".:") || first == "localhost" {
			host, rest = strings.ToLower(first), ref[i+1:]
		}
	}
	switch host {
	case "", "docker.io", "index.docker.io", "registry-1.docker.io":
		host = "docker.io"
		if !strings.Contains(rest, "/") {
			rest = "library/" + rest
		}
	}
	return host + "/" + rest
}

// stepEnv 步骤可见的变量：作业环境 + 步骤环境（不含密文）。
func (j *job) stepEnv(st *cc.StepSpec) map[string]string {
	env := map[string]string{}
	for k, v := range j.task.Env {
		env[k] = v
	}
	for k, v := range j.task.Job.Env {
		env[k] = v
	}
	for k, v := range st.Env {
		env[k] = v
	}
	return env
}

// streamCmd 在宿主机运行一条命令，输出掩码后进日志。
func (j *job) streamCmd(ctx context.Context, stepNo int32, bin string, args, env []string) error {
	cmd := exec.CommandContext(ctx, bin, args...)
	cmd.Env = env
	cmd.Dir = j.workTree()
	write, flush := j.sink(stepNo)
	w := &sinkWriter{fn: write}
	cmd.Stdout, cmd.Stderr = w, w
	err := cmd.Run()
	flush()
	return err
}

type sinkWriter struct{ fn func([]byte) }

func (w *sinkWriter) Write(p []byte) (int, error) {
	w.fn(p)
	return len(p), nil
}

// ---------------------------------------------------------------------------
// junit-report / coverage-report
// ---------------------------------------------------------------------------

type junitSuite struct {
	Tests    int             `xml:"tests,attr"`
	Failures int             `xml:"failures,attr"`
	Errors   int             `xml:"errors,attr"`
	Skipped  int             `xml:"skipped,attr"`
	Cases    []junitTestCase `xml:"testcase"`
	Suites   []junitSuite    `xml:"testsuite"`
}

type junitTestCase struct {
	Name      string    `xml:"name,attr"`
	ClassName string    `xml:"classname,attr"`
	Failure   *struct{} `xml:"failure"`
	Error     *struct{} `xml:"error"`
	Skipped   *struct{} `xml:"skipped"`
}

// junitReport 解析 JUnit XML（with.path 为 glob，缺省 **/junit*.xml 与 **/TEST-*.xml）。
func (j *job) junitReport(ctx context.Context, stepNo int32, st *cc.StepSpec) (*cc.Reports, error) {
	patterns := []string{"**/junit*.xml", "**/TEST-*.xml", "**/report*.xml"}
	if p := strings.TrimSpace(st.With["path"]); p != "" {
		patterns = strings.Split(p, ",")
	}
	files := j.glob(patterns)
	rep := &cc.TestReport{}
	for _, f := range files {
		p, err := j.fileInTree(f)
		if err != nil {
			continue
		}
		raw, err := readLimited(p, maxReportFileBytes)
		if err != nil {
			continue
		}
		var root junitSuite
		if err := xml.Unmarshal(raw, &root); err != nil {
			// 可能是 <testsuites> 包裹
			var wrapper struct {
				Suites []junitSuite `xml:"testsuite"`
			}
			if xml.Unmarshal(raw, &wrapper) != nil {
				continue
			}
			root.Suites = wrapper.Suites
		}
		walkSuite(&root, rep)
	}
	j.logf(ctx, stepNo, "测试报告：%d 个文件，%d 用例，%d 失败，%d 跳过", len(files), rep.Total, rep.Failed, rep.Skipped)
	if len(rep.Failures) > 20 {
		rep.Failures = rep.Failures[:20]
	}
	return &cc.Reports{Tests: rep}, nil
}

func walkSuite(s *junitSuite, rep *cc.TestReport) {
	for i := range s.Cases {
		c := &s.Cases[i]
		rep.Total++
		switch {
		case c.Failure != nil || c.Error != nil:
			rep.Failed++
			name := c.Name
			if c.ClassName != "" {
				name = c.ClassName + "." + c.Name
			}
			rep.Failures = append(rep.Failures, name)
		case c.Skipped != nil:
			rep.Skipped++
		default:
			rep.Passed++
		}
	}
	for i := range s.Suites {
		walkSuite(&s.Suites[i], rep)
	}
}

var (
	lcovLines    = regexp.MustCompile(`(?m)^(LF|LH):(\d+)$`)
	coberturaRe  = regexp.MustCompile(`line-rate="([0-9.]+)"`)
	goCoverTotal = regexp.MustCompile(`(?m)total:\s+\(statements\)\s+([0-9.]+)%`)
	percentRe    = regexp.MustCompile(`([0-9]+(?:\.[0-9]+)?)\s*%`)
)

// coverageReport 解析覆盖率：with.path（必填）与 with.format（lcov / cobertura / go / percent，缺省按内容识别）。
func (j *job) coverageReport(ctx context.Context, stepNo int32, st *cc.StepSpec) (*cc.Reports, error) {
	path := strings.TrimSpace(st.With["path"])
	if path == "" {
		return nil, fmt.Errorf("coverage-report 需要 with.path")
	}
	p, err := j.resolveInTree(path)
	if err != nil {
		return nil, err
	}
	if p, err = j.fileInTree(p); err != nil {
		return nil, fmt.Errorf("读取覆盖率文件失败：%w", err)
	}
	raw, err := readLimited(p, maxReportFileBytes)
	if err != nil {
		return nil, fmt.Errorf("读取覆盖率文件失败：%w", err)
	}
	text := string(raw)
	format := strings.ToLower(strings.TrimSpace(st.With["format"]))
	// 文件由容器写：数值可能不是数、无穷或 NaN，一律不收；比例最终夹到 [0, 100]。
	var percent float64
	var perr error
	num := func(s string) float64 {
		v, err := parseFinite(s)
		if err != nil && perr == nil {
			perr = err
		}
		return v
	}
	switch {
	case format == "lcov" || (format == "" && strings.Contains(text, "\nLF:")):
		var found, hit float64
		for _, m := range lcovLines.FindAllStringSubmatch(text, -1) {
			n := num(m[2])
			if m[1] == "LF" {
				found += n
			} else {
				hit += n
			}
		}
		if found > 0 {
			percent = hit / found * 100
		}
	case format == "cobertura" || (format == "" && strings.Contains(text, "<coverage")):
		if m := coberturaRe.FindStringSubmatch(text); m != nil {
			percent = num(m[1]) * 100
		}
	case format == "go" || (format == "" && goCoverTotal.MatchString(text)):
		if m := goCoverTotal.FindStringSubmatch(text); m != nil {
			percent = num(m[1])
		}
	default:
		if m := percentRe.FindStringSubmatch(text); m != nil {
			percent = num(m[1])
		}
	}
	if perr != nil {
		return nil, fmt.Errorf("覆盖率文件里的数值不合法：%w", perr)
	}
	percent = min(max(percent, 0), 100)
	j.logf(ctx, stepNo, "覆盖率：%.1f%%", percent)
	return &cc.Reports{Coverage: &cc.CoverageReport{Percent: percent}}, nil
}

// parseFinite 解析一个非负的有限数。
func parseFinite(s string) (float64, error) {
	v, err := strconv.ParseFloat(s, 64)
	if err != nil {
		return 0, err
	}
	if math.IsInf(v, 0) || math.IsNaN(v) || v < 0 {
		return 0, fmt.Errorf("数值 %q 不合法", s)
	}
	return v, nil
}

// glob 在工作树里按 ** 通配找普通文件（不跟随符号链接；至多 200 个）。
func (j *job) glob(patterns []string) []string {
	root := j.workTree()
	var out []string
	_ = filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() || len(out) >= 200 {
			if d != nil && d.IsDir() && (d.Name() == ".git" || d.Name() == "node_modules" || d.Name() == metaDir) {
				return filepath.SkipDir
			}
			return nil
		}
		if !d.Type().IsRegular() {
			return nil
		}
		rel, _ := filepath.Rel(root, p)
		if cc.MatchGlob(patterns, filepath.ToSlash(rel)) {
			out = append(out, p)
		}
		return nil
	})
	return out
}

// ---------------------------------------------------------------------------
// trivy
// ---------------------------------------------------------------------------

// trivyCacheRoot 工作目录下存放各作业 trivy 漏洞库缓存的目录：在工作区之外，步骤容器写不到它的父目录，也就换不成符号链接。
const trivyCacheRoot = ".trivy"

// trivyCacheDir 本作业的 trivy 缓存目录（宿主机路径），cleanup 时删除。
func (j *job) trivyCacheDir() string {
	return filepath.Join(j.cfg.WorkDir, trivyCacheRoot, j.task.JobID)
}

// trivy 用引擎下发的 trivy 镜像扫描本作业构建的镜像（with.image，缺省上一步输出的 IMAGE），统计各级别漏洞数；
// with.fail_on（critical / high）达到即失败。扫描容器与步骤容器同样加固、不挂 docker socket：镜像从仓库远端读取
// （--image-src remote，须已推送），仓库凭据经 docker CLI 的环境以 --env KEY 引用传入。
func (j *job) trivy(ctx context.Context, stepNo int32, st *cc.StepSpec, outputs map[string]string) (int, *cc.Reports, error) {
	image := firstNonEmpty(cc.Expand(st.With["image"], j.stepEnv(st)), outputs[cc.OutputImage], j.task.Env[cc.OutputImage])
	if image == "" {
		return 1, nil, fmt.Errorf("trivy 需要 with.image 或上游 build-image 的输出")
	}
	if !cc.ValidImage(image) {
		return 1, nil, fmt.Errorf("镜像引用不合法：%s", image)
	}
	scanner := firstNonEmpty(j.task.Builtin[cc.BuiltinTrivy], "aquasec/trivy:0.58.0")
	j.logf(ctx, stepNo, "扫描镜像 %s（%s）", image, scanner)
	args, env, err := j.trivyArgs(fmt.Sprintf("trivy%d", stepNo), image)
	if err != nil {
		return 1, nil, err
	}
	args = append(args, scanner, "image", "--quiet", "--format", "json", "--scanners", "vuln", "--image-src", "remote", image)
	cmd := exec.CommandContext(ctx, j.cfg.Docker, args...)
	cmd.Env = j.dock.env(env)
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	if err := cmd.Run(); err != nil {
		j.logf(ctx, stepNo, "%s", tail(stderr.String(), 4000))
		return 1, nil, fmt.Errorf("trivy 扫描失败：%w", err)
	}
	var result struct {
		Results []struct {
			Vulnerabilities []struct {
				Severity string `json:"Severity"`
			} `json:"Vulnerabilities"`
		} `json:"Results"`
	}
	if err := json.Unmarshal(stdout.Bytes(), &result); err != nil {
		return 1, nil, fmt.Errorf("解析 trivy 输出失败：%w", err)
	}
	rep := &cc.VulnReport{}
	for _, r := range result.Results {
		for _, v := range r.Vulnerabilities {
			switch strings.ToUpper(v.Severity) {
			case "CRITICAL":
				rep.Critical++
			case "HIGH":
				rep.High++
			case "MEDIUM":
				rep.Medium++
			case "LOW":
				rep.Low++
			}
		}
	}
	j.logf(ctx, stepNo, "漏洞：严重 %d，高危 %d，中危 %d，低危 %d", rep.Critical, rep.High, rep.Medium, rep.Low)
	code := 0
	switch strings.ToLower(strings.TrimSpace(st.With["fail_on"])) {
	case "critical":
		if rep.Critical > 0 {
			code = 1
		}
	case "high":
		if rep.Critical > 0 || rep.High > 0 {
			code = 1
		}
	}
	return code, &cc.Reports{Vulns: rep}, nil
}
