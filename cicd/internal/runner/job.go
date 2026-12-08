package runner

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
	"github.com/lanyulei/reborn/backend/kit/idgen"
)

// 作业终止原因。
type cause int

const (
	causeNone cause = iota
	causeCancel
	causeTimeout
	causeShutdown
	causeLeaseLost
)

const (
	// workspaceMount 工作区在容器里的挂载点。
	workspaceMount = "/workspace"
	// metaDir 工作区下存脚本 / 输出文件的目录（不进代码检出目录）。不含凭据，对容器里任意 uid 可读。
	metaDir = ".reborn"
	// serviceStartTimeout 服务容器等待健康的上限。
	serviceStartTimeout = 2 * time.Minute
	// reportBackoffMax 上报失败后的退避上限。
	reportBackoffMax = 30 * time.Second
	// finalizeAttempts 收尾阶段（最后上报与结束）遇到持续失败时最多重试多少轮。
	finalizeAttempts = 60
	// logStepJob 作业级日志（准备 / 检出 / 拉镜像）的步骤号。
	logStepJob = 0
	// maxOutputFileBytes 步骤输出文件（$REBORN_OUTPUT）的读取上限。
	maxOutputFileBytes = 64 << 10
)

// job 一个在途作业：工作区、容器、日志缓冲、上报循环。容器运行时只经 exec（执行器）接触。
type job struct {
	cfg  *Config
	eng  engine
	log  *slog.Logger
	task *cc.Task
	exec executor
	dock *docker
	mask *masker
	buf  *logBuffer
	// truncated 引擎已答复日志被截断（本地随之丢弃后续输出）。
	truncated atomic.Bool
	dir       string // 工作区根（宿主机路径）
	netID     string
	ctx       context.Context // 作业 ctx：容器输出进缓冲时等空间等到它取消为止（取消后缓冲满则丢弃，不卡住排空）
	// keeper 调试终端的工作区保留表（launch 注入）；retained 本作业结束后保留工作区（run 在清理前决定，cleanup / finalize 读）。
	keeper   *debugKeeper
	retained bool

	mu       sync.Mutex
	steps    []cc.StepState
	cause    cause
	cancelFn context.CancelFunc
	services []string
	// reportedSteps 上次成功上报的步骤状态（只在上报循环 / 收尾里读写，两者不并发）。
	reportedSteps []cc.StepState
	// cacheMisses 未命中的缓存步骤：步骤全部成功后按键打包上传（见 saveCaches）。只在执行 goroutine 里读写。
	cacheMisses []cacheMiss
}

// newJob 校验任务并构造作业；kube 非 nil 时用 kubernetes 执行器，否则 docker。
func newJob(cfg *Config, eng engine, logger *slog.Logger, task *cc.Task, kube *kubeClient) (*job, error) {
	if !idgen.IsUUID(task.JobID) || task.LeaseToken == "" {
		return nil, errors.New("task has an invalid job id or lease token")
	}
	if len(task.Job.Steps) > cc.MaxSteps {
		return nil, errors.New("task has too many steps")
	}
	if co := task.Checkout; co != nil {
		// 引用名进 git 命令行的位置参数：只接受合法的分支 / 标签 / 提交号形状。
		if !cc.ValidRef(co.Ref) {
			return nil, fmt.Errorf("检出引用不合法：%q", co.Ref)
		}
		if co.SHA != "" && !cc.ValidSHA(co.SHA) {
			return nil, fmt.Errorf("检出提交号不合法：%q", co.SHA)
		}
		if co.MergeTarget != "" && !cc.ValidRef(co.MergeTarget) {
			return nil, fmt.Errorf("合并目标分支不合法：%q", co.MergeTarget)
		}
	}
	j := &job{
		cfg: cfg, eng: eng, log: logger.With("job_id", task.JobID, "run_id", task.RunID), task: task,
		dock: &docker{bin: cfg.Docker, configDir: filepath.Join(cfg.WorkDir, dockerConfigDir, task.JobID)},
		mask: newMasker(taskSecrets(task)...), buf: newLogBuffer(chunkTarget, bufferLimit),
		dir: filepath.Join(cfg.WorkDir, task.JobID), netID: "reborn-" + shortID(task.JobID), ctx: context.Background(),
	}
	for i, st := range task.Job.Steps {
		j.steps = append(j.steps, cc.StepState{No: int32(i + 1), Name: stepName(st, i), Status: cc.StepPending}) //nolint:gosec // ≤ MaxSteps
	}
	if kube != nil {
		j.exec = &kubeExecutor{j: j, k: kube}
	} else {
		j.exec = &dockerExecutor{j: j}
	}
	return j, nil
}

func stepName(st cc.StepSpec, i int) string {
	if st.Name != "" {
		return st.Name
	}
	if st.Uses != "" {
		return st.Uses
	}
	return fmt.Sprintf("step-%d", i+1)
}

// interrupt 请求终止作业（取消 / 停机 / 超时 / 租约失效）。
func (j *job) interrupt(c cause) {
	j.mu.Lock()
	if j.cause == causeNone {
		j.cause = c
	}
	cancel := j.cancelFn
	j.mu.Unlock()
	if cancel != nil {
		cancel()
	}
}

func (j *job) interrupted() cause {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.cause
}

// logf 写一段作业级日志（已掩码、每行带时间戳）。
func (j *job) logf(ctx context.Context, step int32, format string, args ...any) {
	text := j.mask.Mask(fmt.Sprintf(format, args...))
	if !strings.HasSuffix(text, "\n") {
		text += "\n"
	}
	_ = j.buf.Append(ctx, step, newStamper().stamp(text))
}

// group 开启一个可折叠的日志段（::group::<标题>，界面据此折叠），返回结束它的函数。
func (j *job) group(ctx context.Context, step int32, title string) func() {
	j.logf(ctx, step, "%s%s", cc.LogGroupStart, title)
	return func() { j.logf(ctx, step, "%s", cc.LogGroupEnd) }
}

// stamper 按日志约定给每个行首加 UTC 时间戳。一条输出流一个实例：容器输出按任意字节边界到达，
// 跨两次写入被切开的行只在真正的行首加一次。在掩码之后使用，不影响凭据跨块匹配。
type stamper struct{ atLineStart bool }

func newStamper() *stamper { return &stamper{atLineStart: true} }

// stamp 给 text 里每个行首加时间戳（同一次调用用同一个时刻）。
func (s *stamper) stamp(text string) string {
	if text == "" {
		return ""
	}
	prefix := time.Now().UTC().Format(cc.LogTimestampLayout) + " "
	var b strings.Builder
	b.Grow(len(text) + len(prefix)*(strings.Count(text, "\n")+1))
	for len(text) > 0 {
		if s.atLineStart {
			b.WriteString(prefix)
		}
		i := strings.IndexByte(text, '\n')
		if i < 0 {
			b.WriteString(text)
			s.atLineStart = false
			break
		}
		b.WriteString(text[:i+1])
		s.atLineStart = true
		text = text[i+1:]
	}
	return b.String()
}

func (j *job) setStep(i int, fn func(st *cc.StepState)) {
	j.mu.Lock()
	fn(&j.steps[i])
	j.mu.Unlock()
}

func (j *job) snapshot() []cc.StepState {
	j.mu.Lock()
	defer j.mu.Unlock()
	return append([]cc.StepState(nil), j.steps...)
}

// run 作业主流程：准备 → 执行 → 收尾。hardCtx 取消 = 硬停止（放弃一切等待）。
// 上报循环一直跑到清理结束（而不是作业 ctx 取消）：取消后容器还在排空输出、日志还要进缓冲，得有人确认序号腾出空间；
// 引擎不可达时没有确认，取消后缓冲一满 Append 立即放弃（见 sink），排空与收尾不会被卡住。
func (j *job) run(hardCtx context.Context) {
	timeout := time.Duration(j.task.Job.TimeoutS) * time.Second
	if timeout <= 0 {
		timeout = time.Duration(cc.DefaultJobTimeoutS) * time.Second
	}
	ctx, cancel := context.WithCancel(hardCtx)
	j.mu.Lock()
	j.cancelFn = cancel
	j.ctx = ctx
	j.mu.Unlock()
	defer cancel()
	timer := time.AfterFunc(timeout, func() { j.interrupt(causeTimeout) })
	defer timer.Stop()

	execDone := make(chan struct{})
	// 执行途中 panic（由 launch 兜住）时也要让上报循环退出，不能让它一直续租。
	closeExec := sync.OnceFunc(func() { close(execDone) })
	defer closeExec()
	reportDone := make(chan struct{})
	go func() {
		defer close(reportDone)
		j.reportLoop(hardCtx, execDone)
	}()

	outcome, errMsg, class, outputs, reports := j.execute(ctx)
	timer.Stop()
	cancel()
	j.retained = shouldRetain(j.cfg.DebugRetention, j.exec, outcome, j.snapshot())
	j.cleanup(hardCtx)
	closeExec()
	<-reportDone
	j.finalize(hardCtx, outcome, errMsg, class, outputs, reports)
}

// execute 执行作业：执行器准备（工作区 → 网络 → 登录仓库 → 检出 → 服务）→ 步骤。返回结束方式与结果。
func (j *job) execute(ctx context.Context) (outcome, errMsg, class string, outputs map[string]string, reports *cc.Reports) {
	outputs = map[string]string{}
	fail := func(cls, format string, args ...any) (string, string, string, map[string]string, *cc.Reports) {
		msg := j.mask.Mask(fmt.Sprintf(format, args...))
		j.logf(ctx, logStepJob, "错误：%s", msg)
		if c := j.interrupted(); c != causeNone {
			return outcomeOf(c), msg, "", outputs, reports
		}
		return cc.OutcomeError, msg, cls, outputs, reports
	}
	if cls, err := j.exec.prepare(ctx); err != nil {
		return fail(cls, "%v", err)
	}
	var failed bool
	outcome, failed, outputs, reports = j.runSteps(ctx, outputs)
	if outcome == cc.OutcomeExited && !failed {
		j.saveCaches(ctx)
	}
	return outcome, "", "", outputs, reports
}

func canceledNone() cause { return causeNone }

// shouldRetain 作业结束后是否保留工作区供调试终端使用：只有 docker 执行器（kubernetes 的工作区随 Pod 消失）、配置了保留期、
// 且是「真失败」——步骤失败而结束，或根本没能执行（检出 / 拉镜像失败）；取消、超时、停机、租约失效一律不保留。
func shouldRetain(retention time.Duration, exec executor, outcome string, steps []cc.StepState) bool {
	if retention <= 0 {
		return false
	}
	if _, ok := exec.(*dockerExecutor); !ok {
		return false
	}
	switch outcome {
	case cc.OutcomeError:
		return true
	case cc.OutcomeExited:
		return cc.FinalJobStatus(outcome, steps) == cc.JobFailed
	}
	return false
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if v != "" {
			return v
		}
	}
	return ""
}

func sortedKeys(m map[string]struct{}) map[string]struct{} {
	return m // 遍历顺序对拉取没有影响；保留函数名以示意
}

// prepareWorkspace 建私有工作区、元数据目录与本作业的 DOCKER_CONFIG 目录。
func (j *job) prepareWorkspace() error {
	if err := os.RemoveAll(j.dir); err != nil {
		return err
	}
	// 元数据目录里只有脚本与输出文件（不含凭据），容器里的非 root 用户也要能读。
	if err := os.MkdirAll(filepath.Join(j.dir, metaDir), 0o755); err != nil { //nolint:gosec // 见上
		return err
	}
	// 每一步的脚本与输出文件在任何容器运行之前就建好（见 createMetaFile），之后只往这些文件里写；输出文件容器里任意 uid 要能写。
	for i := range j.task.Job.Steps {
		stepNo := int32(i + 1) //nolint:gosec // ≤ MaxSteps
		script, out := metaFileNames(stepNo)
		if err := createMetaFile(filepath.Join(j.dir, metaDir, script), 0o644); err != nil {
			return err
		}
		if err := createMetaFile(filepath.Join(j.dir, metaDir, out), 0o666); err != nil {
			return err
		}
	}
	if err := os.RemoveAll(j.dock.configDir); err != nil {
		return err
	}
	if err := os.MkdirAll(j.dock.configDir, 0o700); err != nil {
		return err
	}
	// 工作区对容器里的非 root 用户可写。不加粘滞位：步骤里 rm -rf dist / git clean 删顶层目录是常规操作；
	// 元数据目录被改名 / 替换时 writeMetaFile 的属主检查会让该步骤失败，不会写到别处。
	return os.Chmod(j.dir, 0o777) //nolint:gosec // 步骤容器以任意 uid 运行，须能写工作区
}

// metaFileNames 第 stepNo 步的脚本与输出文件名（都在元数据目录下）。
func metaFileNames(stepNo int32) (script, out string) {
	return fmt.Sprintf("step-%d.sh", stepNo), fmt.Sprintf("output-%d", stepNo)
}

// createMetaFile 在任何容器运行之前创建一个元数据文件：先删掉同名条目，再以 O_EXCL|O_NOFOLLOW 新建并显式设权限
// （umask 会削掉 OpenFile 给的权限位），之后的写入只落在节点进程自己创建的普通文件上。
func createMetaFile(path string, perm os.FileMode) error {
	if err := os.Remove(path); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL|syscall.O_NOFOLLOW, perm)
	if err != nil {
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return os.Chmod(path, perm)
}

// writeMetaFile 往已创建的元数据文件写内容（覆盖）。元数据目录在容器可写的工作区里：前一步可能把文件换成指向宿主机的
// 符号链接或别的用户的文件，写之前确认它还是本进程创建的普通文件，打开时不跟随链接，打开后再按 fd 确认一次。
func writeMetaFile(path string, content []byte) error {
	fi, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if !ownedRegular(fi) {
		return fmt.Errorf("工作区元数据文件 %s 被替换", filepath.Base(path))
	}
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_TRUNC|syscall.O_NOFOLLOW, 0)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	if fi, err = f.Stat(); err != nil || !ownedRegular(fi) {
		return fmt.Errorf("工作区元数据文件 %s 被替换", filepath.Base(path))
	}
	if _, err := f.Write(content); err != nil {
		return err
	}
	return f.Close()
}

// ownedRegular 报告 fi 是否是本进程用户拥有、且没有别的硬链接的普通文件。
func ownedRegular(fi os.FileInfo) bool {
	if !fi.Mode().IsRegular() {
		return false
	}
	st, ok := fi.Sys().(*syscall.Stat_t)
	return ok && int(st.Uid) == os.Getuid() && st.Nlink == 1
}

// runSteps 顺序运行步骤：前面失败后，只有 if: always() / failure() 的步骤仍运行。failed 报告是否有步骤以失败结束
// （continue_on_error 的不算）。
func (j *job) runSteps(ctx context.Context, outputs map[string]string) (outcome string, failed bool, _ map[string]string, _ *cc.Reports) {
	var reports *cc.Reports
	for i, st := range j.task.Job.Steps {
		if c := j.interrupted(); c != causeNone {
			j.setStep(i, func(s *cc.StepState) { s.Status = cc.StepCancelled })
			continue
		}
		run := true
		switch strings.TrimSpace(st.If) {
		case "always()":
		case "failure()":
			run = failed
		default:
			run = !failed
		}
		if !run {
			j.setStep(i, func(s *cc.StepState) { s.Status = cc.StepSkipped })
			continue
		}
		start := time.Now()
		j.setStep(i, func(s *cc.StepState) { s.Status, s.StartTime = cc.StepRunning, &start })
		stepNo := int32(i + 1) //nolint:gosec // ≤ MaxSteps
		j.logf(ctx, stepNo, "▶ %s", j.steps[i].Name)
		code, rep, err := j.runStep(ctx, i, &st, outputs)
		if rep != nil {
			reports = mergeReports(reports, rep)
		}
		finish := time.Now()
		status := cc.StepSucceeded
		switch {
		case j.interrupted() != causeNone:
			status = cc.StepCancelled
		case err != nil:
			status = cc.StepFailed
			j.logf(ctx, stepNo, "错误：%v", err)
		case code != 0:
			status = cc.StepFailed
			j.logf(ctx, stepNo, "步骤以退出码 %d 结束", code)
		}
		if status == cc.StepFailed && st.ContinueOnError {
			j.logf(ctx, stepNo, "continue_on_error：忽略本步骤的失败")
			status = cc.StepSucceeded
		}
		if status == cc.StepFailed {
			failed = true
		}
		j.setStep(i, func(s *cc.StepState) {
			s.Status, s.ExitCode, s.FinishTime = status, int32(code), &finish //nolint:gosec // 退出码 0-255
		})
	}
	if c := j.interrupted(); c != causeNone {
		return outcomeOf(c), failed, outputs, reports
	}
	return cc.OutcomeExited, failed, outputs, reports
}

func outcomeOf(c cause) string {
	switch c {
	case causeTimeout:
		return cc.OutcomeTimeout
	case causeLeaseLost:
		return cc.OutcomeCancelled
	default:
		return cc.OutcomeCancelled
	}
}

// runStep 运行一个步骤：内置步骤由节点自带实现执行；用户步骤在容器里跑脚本。返回退出码与报告。
func (j *job) runStep(ctx context.Context, i int, st *cc.StepSpec, outputs map[string]string) (int, *cc.Reports, error) {
	stepNo := int32(i + 1) //nolint:gosec // ≤ MaxSteps
	stepCtx := ctx
	if st.TimeoutS > 0 {
		var cancel context.CancelFunc
		stepCtx, cancel = context.WithTimeout(ctx, time.Duration(st.TimeoutS)*time.Second)
		defer cancel()
	}
	if st.Uses != "" {
		_, name, _, ok := cc.ParseUses(st.Uses)
		if !ok {
			return 1, nil, fmt.Errorf("无法识别的内置步骤 %q", st.Uses)
		}
		return j.runBuiltin(stepCtx, stepNo, name, st, outputs)
	}
	code, err := j.exec.runScript(ctx, stepCtx, stepNo, st, outputs)
	return code, nil, err
}

// stepWorkdir 第 stepNo 步在容器里的工作目录：工作区挂载点 + 应用子目录 + 步骤 working_dir。
func (j *job) stepWorkdir(st *cc.StepSpec) string {
	workdir := workspaceMount
	if sub := j.subdir(); sub != "" {
		workdir = workspaceMount + "/" + sub
	}
	if st.WorkingDir != "" {
		workdir = workdir + "/" + strings.Trim(st.WorkingDir, "/")
	}
	return workdir
}

// shellCommand 运行步骤脚本的解释器参数：sh / bash 加 -e（任一命令失败即停）。
func shellCommand(st *cc.StepSpec) []string {
	shell := firstNonEmpty(st.Shell, "sh")
	if shell == "sh" || shell == "bash" {
		return []string{shell, "-e"}
	}
	return []string{shell}
}

// subdir 应用所在子目录（相对工作区）。
func (j *job) subdir() string {
	if j.task.Checkout == nil {
		return ""
	}
	return strings.Trim(j.task.Checkout.Subdir, "/")
}

// hardenArgs 本作业所有容器（步骤 / 服务 / 扫描）共用的参数：标签、加固、资源限制、作业网络。
func (j *job) hardenArgs() []string {
	args := []string{
		"--label", labelJob + "=" + j.task.JobID, "--label", labelRunner + "=" + j.cfg.RunnerID,
		"--cap-drop", "ALL", "--security-opt", "no-new-privileges", "--pids-limit", "4096",
	}
	if j.cfg.NetworkMode == "bridge" {
		args = append(args, "--network", j.netID)
	} else {
		args = append(args, "--network", "host")
	}
	if r := j.task.Job.Resources; r.CPUMillis > 0 {
		args = append(args, "--cpus", fmt.Sprintf("%.2f", float64(r.CPUMillis)/1000))
	}
	if r := j.task.Job.Resources; r.MemoryMiB > 0 {
		args = append(args, "--memory", fmt.Sprintf("%dm", r.MemoryMiB))
	}
	return args
}

// containerArgs 步骤容器的公共参数：加固、工作区、环境变量（不含镜像与命令）。
// 密文以 --env KEY（不带值）引用，值放在返回的 secretEnv 里交给 docker CLI 进程，不进命令行。
func (j *job) containerArgs(name, workdir string) (args, secretEnv []string, err error) {
	args = append([]string{"--name", name, "--init"}, j.hardenArgs()...)
	args = append(args, "--volume", j.dir+":"+workspaceMount, "--workdir", workdir)
	env := map[string]string{}
	for k, v := range j.task.Env {
		env[k] = v
	}
	for k, v := range j.task.Job.Env {
		env[k] = v
	}
	for _, k := range sortedStringKeys(env) {
		if _, secret := j.task.Secrets[k]; secret {
			continue
		}
		args = append(args, "--env", k+"="+env[k])
	}
	for _, k := range sortedStringKeys(j.task.Secrets) {
		if forbiddenEnvName(k) {
			return nil, nil, fmt.Errorf("密文名 %s 为执行节点保留，不能使用", k)
		}
		args = append(args, "--env", k)
		secretEnv = append(secretEnv, k+"="+j.task.Secrets[k])
	}
	return args, secretEnv, nil
}

// forbiddenEnvName 报告某个名字是否不能作为密文 / 服务环境变量：这些值经 docker CLI 进程的环境传入（--env KEY 不带值），
// 同名会覆盖 CLI 自身的 PATH / HOME / DOCKER_* 等，把 CLI 指到别的守护进程、证书或配置上。
func forbiddenEnvName(k string) bool {
	switch k {
	case "PATH", "HOME", "LANG", "DOCKER_CONFIG", "DOCKER_HOST", "DOCKER_CERT_PATH", "DOCKER_TLS_VERIFY", "DOCKER_CONTEXT", "DOCKER_API_VERSION":
		return true
	}
	return strings.HasPrefix(k, "DOCKER_")
}

func sortedStringKeys(m map[string]string) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

// sink 把容器输出掩码后送进日志缓冲（背压：Append 阻塞时容器输出随之阻塞）。用作业 ctx 等空间：取消后上报循环
// 仍在确认序号，有空间就照常进缓冲；没有空间（引擎不可达）则立即丢弃，这样停掉的容器能把管道排空、步骤才能返回。
// 掩码之后再按行加时间戳（见 stamper）。flush 在输出结束时调用，吐出掩码器留存的尾巴；输出不以换行结尾时补一个，
// 之后的作业级日志行才不会接在它后面。
func (j *job) sink(step int32) (write func([]byte), flush func()) {
	m := newMasker(taskSecrets(j.task)...)
	s := newStamper()
	write = func(p []byte) {
		if text := m.Write(p); text != "" {
			_ = j.buf.Append(j.ctx, step, s.stamp(text))
		}
	}
	flush = func() {
		text := m.Flush()
		if text != "" {
			text = s.stamp(text)
		}
		if !s.atLineStart {
			text += "\n"
			s.atLineStart = true
		}
		if text != "" {
			_ = j.buf.Append(j.ctx, step, text)
		}
	}
	return write, flush
}

// startServices 启动服务容器并等待健康（有健康检查的等 healthy；没有的等 3 秒仍在运行）。
// 服务容器与步骤容器同样加固；环境变量以 --env KEY 引用、值经 docker CLI 的环境传入。
func (j *job) startServices(ctx context.Context) error {
	for _, s := range j.task.Job.Services {
		name := "reborn-" + shortID(j.task.JobID) + "-svc-" + s.Name
		// 服务镜像（postgres / mysql / redis 官方镜像）多以 root 起步再 chown、切到服务用户：在 cap-drop ALL 之上
		// 只补回这几项降权所需的能力，仍不含 NET_ADMIN / SYS_ADMIN 等。
		args := append([]string{"--name", name}, j.hardenArgs()...)
		args = append(args, "--cap-add", "CHOWN", "--cap-add", "SETUID", "--cap-add", "SETGID", "--cap-add", "DAC_OVERRIDE", "--cap-add", "FOWNER", "--cap-add", "FSETID", "--cap-add", "KILL")
		if j.cfg.NetworkMode == "bridge" {
			args = append(args, "--network-alias", s.Name)
		}
		var env []string
		for _, k := range sortedStringKeys(s.Env) {
			if forbiddenEnvName(k) {
				return fmt.Errorf("服务 %s 的环境变量名 %s 为执行节点保留，不能使用", s.Name, k)
			}
			args = append(args, "--env", k)
			env = append(env, k+"="+s.Env[k])
		}
		args = append(args, s.Image)
		args = append(args, s.Command...)
		j.logf(ctx, logStepJob, "启动服务容器 %s（%s）", s.Name, s.Image)
		id, err := j.dock.runDetached(ctx, args, env)
		if err != nil {
			return err
		}
		j.mu.Lock()
		j.services = append(j.services, id)
		j.mu.Unlock()
		deadline := time.Now().Add(serviceStartTimeout)
		for {
			st, err := j.dock.inspectHealth(ctx, id)
			if err != nil {
				return err
			}
			if st == "healthy" {
				break
			}
			if st == "exited" {
				return fmt.Errorf("服务容器 %s 已退出", s.Name)
			}
			if st == "none" && time.Since(deadline.Add(-serviceStartTimeout)) > 3*time.Second {
				break
			}
			if time.Now().After(deadline) {
				return fmt.Errorf("服务容器 %s 在 %s 内未就绪", s.Name, serviceStartTimeout)
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(time.Second):
			}
		}
	}
	return nil
}

// cleanup 删除本作业的一切残留（由执行器实现）。
func (j *job) cleanup(hardCtx context.Context) {
	j.exec.cleanup(hardCtx)
}

// removeDir 删一个容器写过的宿主机目录：先直接删；容器以别的 uid 写过的文件删不掉时，借一个只挂这个目录（不挂整个
// 工作目录）的容器清空它的内容——挂载点本身在容器里删不掉，但清空后目录就只剩节点进程自己建的那一层，再直接删。
// 清理容器打上与步骤容器相同的标签（清到一半进程崩了，下次启动按标签一并清掉）、不联网、限进程数；保留默认能力（要删别的 uid 的文件）。
func removeDir(ctx context.Context, d *docker, image, runnerID, jobID, dir string) error {
	if err := os.RemoveAll(dir); err == nil {
		return nil
	}
	args := []string{"run", "--rm", "--init", "--network", "none", "--pids-limit", "256", "--label", labelRunner + "=" + runnerID}
	if jobID != "" {
		args = append(args, "--label", labelJob+"="+jobID)
	}
	args = append(args, "--volume", dir+":/w", image, "sh", "-c", "rm -rf /w/* /w/.[!.]* /w/..?*")
	_, _ = d.cmdOutput(ctx, args...)
	return os.RemoveAll(dir)
}

// reportLoop 周期上报：续租、日志、步骤状态；引擎答复取消 → 终止作业；租约失效或令牌被拒等永久性错误 → 丢弃。
// 一直跑到 done 关闭（执行与清理都结束）或硬停止；此后的最后一轮由 finalize 负责。
func (j *job) reportLoop(hardCtx context.Context, done <-chan struct{}) {
	lease := time.Duration(j.task.LeaseSeconds) * time.Second
	if lease <= 0 {
		lease = 60 * time.Second
	}
	every := min(j.cfg.reportEvery, lease/4)
	flush := time.NewTicker(time.Second)
	defer flush.Stop()
	t := time.NewTimer(every)
	defer t.Stop()
	failures := 0
	for {
		select {
		case <-done:
			return
		case <-hardCtx.Done():
			return
		case <-flush.C:
			j.buf.Flush()
			continue
		case <-j.buf.Ready():
		case <-t.C:
		}
		err := j.reportOnce(hardCtx)
		switch {
		case err == nil:
			failures = 0
			t.Reset(every)
		case errors.Is(err, errLeaseLost) || permanent(err):
			// 续租再试也不会好转（401 / 403 / 其他 4xx）：作业在引擎侧已不归本节点，按租约失效放弃。
			j.log.Warn("job lease lost, abandoning", "error", err)
			j.buf.Discard()
			j.interrupt(causeLeaseLost)
			return
		default:
			failures++
			if failures == 1 || failures%20 == 0 {
				j.log.Error("report failed", "error", err, "failures", failures)
			}
			t.Reset(min(every<<min(failures, 4), reportBackoffMax))
		}
	}
}

// reportOnce 一次上报。
func (j *job) reportOnce(ctx context.Context) error {
	chunks := j.buf.Pending(cc.MaxLogChunks, reportMaxBytes)
	// 步骤状态与上次成功上报的一样时不带（引擎对空值保留原样）：有输出的作业约每秒上报一次，不必每次都让引擎重写整组步骤。
	snap := j.snapshot()
	steps := snap
	if j.reportedSteps != nil && sameSteps(j.reportedSteps, snap) {
		steps = nil
	}
	resp, err := j.eng.Report(ctx, &cc.ReportRequest{JobID: j.task.JobID, LeaseToken: j.task.LeaseToken, Steps: steps, Chunks: chunks})
	if err != nil {
		return err
	}
	j.reportedSteps = snap
	j.buf.Ack(resp.AckSeq)
	if resp.Truncated && !j.truncated.Swap(true) {
		// 引擎已达日志总量上限、不再保存：之后的输出不必再占缓冲与带宽（步骤状态照常上报）。
		j.log.Warn("job log truncated by engine; further output is dropped locally")
		j.buf.Discard()
	}
	if resp.Cancel {
		j.interrupt(causeCancel)
	}
	return nil
}

// sameSteps 两组步骤状态是否逐项相同。
func sameSteps(a, b []cc.StepState) bool {
	sameTime := func(x, y *time.Time) bool {
		if x == nil || y == nil {
			return x == y
		}
		return x.Equal(*y)
	}
	return slices.EqualFunc(a, b, func(x, y cc.StepState) bool {
		return x.No == y.No && x.Name == y.Name && x.Status == y.Status && x.ExitCode == y.ExitCode &&
			sameTime(x.StartTime, y.StartTime) && sameTime(x.FinishTime, y.FinishTime)
	})
}

// finalize 收尾：把剩余日志全部交出（直到缓冲排空），再上报结束。持续失败退避重试；令牌被拒等永久性错误则放弃。
func (j *job) finalize(hardCtx context.Context, outcome, errMsg, class string, outputs map[string]string, reports *cc.Reports) {
	if j.interrupted() == causeLeaseLost {
		j.log.Warn("job abandoned: lease lost")
		return
	}
	switch j.interrupted() {
	case causeShutdown:
		errMsg = firstNonEmpty(errMsg, "执行节点已停止，作业被取消")
	case causeTimeout:
		errMsg = firstNonEmpty(errMsg, "作业超过最长时长，已终止")
	case causeCancel:
		errMsg = firstNonEmpty(errMsg, "已按请求取消")
	}
	// 上报循环已退出，没人再确认序号：用已取消的作业 ctx 写，缓冲满时立即放弃而不是卡住收尾。
	j.logf(j.ctx, logStepJob, "作业结束：%s", outcome)
	j.buf.Flush()
	wait := time.Second
	for attempt := 0; attempt < finalizeAttempts; attempt++ {
		if hardCtx.Err() != nil {
			j.log.Error("hard stop before the job could be finalized")
			return
		}
		var err error
		if !j.buf.Drained() {
			err = j.reportOnce(hardCtx)
		} else {
			err = j.eng.Finish(hardCtx, &cc.FinishRequest{
				JobID: j.task.JobID, LeaseToken: j.task.LeaseToken, Outcome: outcome, Error: errMsg, FailureClass: class,
				Steps: j.snapshot(), Outputs: outputs, Reports: reports, Retained: j.retained,
			})
			if err == nil {
				j.log.Info("job finished", "outcome", outcome)
				return
			}
		}
		if err == nil {
			continue
		}
		if errors.Is(err, errLeaseLost) || permanent(err) {
			j.log.Error("finalize abandoned", "error", err)
			return
		}
		j.log.Warn("finalize retry", "error", err, "attempt", attempt+1)
		select {
		case <-hardCtx.Done():
			return
		case <-time.After(wait):
		}
		wait = min(wait*2, reportBackoffMax)
	}
	j.log.Error("finalize gave up after repeated failures")
}

// readOutputs 读步骤写出的 key=value 行。输出文件由容器写：只读普通文件、不跟随符号链接、限制大小；
// 值里含有任务凭据的输出丢弃（输出会进库、给下游作业，不能带凭据出去）。
func (j *job) readOutputs(ctx context.Context, stepNo int32, path string, into map[string]string) {
	raw, err := readLimited(path, maxOutputFileBytes)
	if err != nil {
		j.logf(ctx, stepNo, "读取步骤输出失败：%v", err)
		return
	}
	j.parseOutputs(ctx, stepNo, raw, into)
}

// parseOutputs 解析输出文件内容（readOutputs 与 kubernetes 执行器共用）。
func (j *job) parseOutputs(ctx context.Context, stepNo int32, raw []byte, into map[string]string) {
	for _, line := range strings.Split(string(raw), "\n") {
		k, v, ok := strings.Cut(strings.TrimSpace(line), "=")
		if !ok {
			continue
		}
		k = strings.TrimSpace(k)
		if cc.ReservedOutput(k) {
			// 供应链输出（SBOM_* / SIGN*）只有内置步骤能写：脚本写同名键不算数，否则一行 echo 就能伪造「已签名」。
			j.logf(ctx, stepNo, "输出 %s 保留给内置步骤，已丢弃", k)
			continue
		}
		if (cc.ValidEnvName(k) || k == cc.OutputImage || k == cc.OutputImageDigest || k == cc.OutputVersion) && len(into) < cc.MaxOutputs {
			if len(v) > cc.MaxOutputBytes {
				v = v[:cc.MaxOutputBytes]
			}
			v = strings.TrimSpace(v)
			if j.mask.Mask(v) != v {
				j.logf(ctx, stepNo, "输出 %s 含有凭据，已丢弃", k)
				continue
			}
			into[k] = v
		}
	}
}

// mergeReports 合并两份报告（后者覆盖非空字段）。
func mergeReports(a, b *cc.Reports) *cc.Reports {
	if a == nil {
		return b
	}
	if b == nil {
		return a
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

// shortID 取 ID 的末 12 位作容器 / 网络 / 本地镜像名里的短标识。不能取开头：ID 是 UUIDv7，前 8 位是毫秒时间戳的
// 高 32 位，约 65 秒才变一次——同一次运行里并行的作业（矩阵组合尤其如此）开头完全相同，会互相删掉对方的网络。
// 末段是随机位。
func shortID(id string) string {
	if len(id) <= 12 {
		return id
	}
	return id[len(id)-12:]
}
