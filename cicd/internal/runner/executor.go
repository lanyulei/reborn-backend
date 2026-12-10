package runner

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"time"

	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
)

// executor 执行器：作业编排（job.go）只经它接触容器运行时。docker（节点所在机器的 Docker / Podman，P1）与 kubernetes
// （节点运行在集群内，每个作业一个 Pod，P2）共用同一份作业规格、同一套协议与日志约定。
type executor interface {
	// prepare 作业开始：准备工作区与运行环境（docker：网络、登录仓库、检出、拉取镜像、服务容器；kubernetes：建 Pod、
	// 等 init 容器检出与服务 sidecar 就绪），各阶段写作业级日志。失败返回失败分类（被中断时为空）与原因（不含凭据）。
	prepare(ctx context.Context) (class string, err error)
	// runScript 运行第 stepNo 步的用户脚本：ctx 为作业 ctx，stepCtx 叠加了步骤超时；输出（掩码后）进日志；
	// 步骤写出的 $REBORN_OUTPUT 解析进 outputs。返回退出码；执行器自身出错返回 (1, err)。
	runScript(ctx, stepCtx context.Context, stepNo int32, st *cc.StepSpec, outputs map[string]string) (int, error)
	// cleanup 删除本作业的一切残留（容器 / 网络 / Pod / 工作区 / 登录态）。
	cleanup(hardCtx context.Context)
}

// dockerExecutor docker 执行器：工作区是宿主机目录（挂进每个容器）、作业私有网络、服务容器、每步一个 docker run。
type dockerExecutor struct {
	j *job
}

var _ executor = (*dockerExecutor)(nil)

// prepare implements executor：工作区 → 网络 → 登录仓库 → 检出 → 拉取镜像 → 服务容器。
func (d *dockerExecutor) prepare(ctx context.Context) (string, error) {
	j := d.j
	if err := j.prepareWorkspace(); err != nil {
		return cc.FailureInfra, fmt.Errorf("准备工作区失败：%v", err)
	}
	j.logf(ctx, logStepJob, "作业 %s 开始（第 %d 次尝试，节点 %s）", j.task.Job.Name, j.task.Attempt, j.cfg.Hostname)
	if j.cfg.NetworkMode == "bridge" {
		if err := j.dock.networkCreate(ctx, j.netID, j.task.JobID, j.cfg.RunnerID); err != nil {
			return cc.FailureInfra, fmt.Errorf("创建作业网络失败：%v", err)
		}
	}
	for _, r := range j.task.Registries {
		if r.Username == "" {
			continue
		}
		if err := j.dock.login(ctx, r.Server, r.Username, r.Password); err != nil {
			return cc.FailureConfig, fmt.Errorf("登录镜像仓库 %s 失败：%v", r.Server, err)
		}
	}
	if j.task.Checkout != nil {
		endGroup := j.group(ctx, logStepJob, "检出代码")
		j.logf(ctx, logStepJob, "检出 %s @ %s", j.task.Checkout.URL, firstNonEmpty(j.task.Checkout.SHA, j.task.Checkout.Ref))
		err := j.checkout(ctx)
		endGroup()
		if err != nil {
			if j.interrupted() != causeNone {
				return "", fmt.Errorf("检出被中断")
			}
			return cc.FailureInfra, fmt.Errorf("检出代码失败：%v", err)
		}
	}
	images := map[string]struct{}{}
	for _, st := range j.task.Job.Steps {
		if st.Uses == "" {
			images[firstNonEmpty(st.Image, j.task.Job.Image, j.cfg.DefaultImage)] = struct{}{}
		}
	}
	for _, s := range j.task.Job.Services {
		images[s.Image] = struct{}{}
	}
	for img := range sortedKeys(images) {
		if j.cfg.PullPolicy == "if-not-present" && j.dock.imagePresent(ctx, img) {
			j.logf(ctx, logStepJob, "镜像 %s 本机已有，按 pull_policy 不拉取", img)
			continue
		}
		endGroup := j.group(ctx, logStepJob, "拉取镜像 "+img)
		out, err := j.dock.pull(ctx, img)
		if out != "" {
			j.logf(ctx, logStepJob, "%s", out)
		}
		endGroup()
		if err != nil && j.interrupted() == causeNone && j.dock.imagePresent(ctx, img) {
			// 仓库 / 代理暂时不可用但本机已有该镜像：告警后沿用本机的，不让作业因为拉取失败而倒下。
			j.logf(ctx, logStepJob, "警告：拉取镜像 %s 失败（%v），沿用本机已有的镜像", img, err)
			err = nil
		}
		if err != nil {
			if j.interrupted() != causeNone {
				return "", fmt.Errorf("拉取镜像被中断")
			}
			return cc.FailureInfra, fmt.Errorf("拉取镜像 %s 失败：%v", img, err)
		}
	}
	if len(j.task.Job.Services) > 0 {
		endGroup := j.group(ctx, logStepJob, "启动服务容器")
		err := j.startServices(ctx)
		endGroup()
		if err != nil {
			if j.interrupted() != canceledNone() {
				return "", fmt.Errorf("启动服务容器被中断")
			}
			return cc.FailureConfig, fmt.Errorf("启动服务容器失败：%v", err)
		}
	}
	return "", nil
}

// runScript implements executor：把脚本写进工作区元数据目录，docker run 一个步骤容器执行它。
func (d *dockerExecutor) runScript(ctx, stepCtx context.Context, stepNo int32, st *cc.StepSpec, outputs map[string]string) (int, error) {
	j := d.j
	// 元数据目录在容器可写的工作区里：前一步可能把它换成指向宿主机的符号链接，写脚本前先确认它还是普通目录。
	if fi, err := os.Lstat(filepath.Join(j.dir, metaDir)); err != nil || !fi.IsDir() {
		return 1, fmt.Errorf("工作区元数据目录 %s 已被替换或删除", metaDir)
	}
	script := st.Run
	scriptName, outFile := metaFileNames(stepNo)
	// 脚本就是用户写在流水线里的 run 文本（密文只经环境变量注入，不在其中），容器里任意 uid 可读。文件在 prepareWorkspace 已建好。
	if err := writeMetaFile(filepath.Join(j.dir, metaDir, scriptName), []byte(script)); err != nil {
		return 1, fmt.Errorf("写入脚本失败：%w", err)
	}
	// 输出文件：步骤把 key=value 写进 $REBORN_OUTPUT。
	outPath := filepath.Join(j.dir, metaDir, outFile)
	if err := writeMetaFile(outPath, nil); err != nil {
		return 1, fmt.Errorf("准备输出文件失败：%w", err)
	}
	image := firstNonEmpty(st.Image, j.task.Job.Image, j.cfg.DefaultImage)
	args, secretEnv, err := j.containerArgs("reborn-"+shortID(j.task.JobID)+fmt.Sprintf("-s%d", stepNo), j.stepWorkdir(st))
	if err != nil {
		return 1, err
	}
	args = append(args, "--env", "REBORN_OUTPUT="+workspaceMount+"/"+metaDir+"/"+outFile, "--env", "REBORN_STEP="+fmt.Sprint(stepNo))
	for k, v := range st.Env {
		args = append(args, "--env", k+"="+v)
	}
	args = append(args, image)
	args = append(args, shellCommand(st)...)
	args = append(args, workspaceMount+"/"+metaDir+"/"+scriptName)
	write, flush := j.sink(stepNo)
	code, err := j.dock.stepRun(stepCtx, args, secretEnv, write, j.cfg.CancelGrace)
	flush()
	if err != nil {
		return 1, err
	}
	if stepCtx.Err() != nil && ctx.Err() == nil {
		return code, fmt.Errorf("步骤超时（%d 秒）", st.TimeoutS)
	}
	j.readOutputs(ctx, stepNo, outPath, outputs)
	return code, nil
}

// cleanup implements executor：删除服务容器、残留的步骤容器、网络、工作区、trivy 缓存、缓存打包暂存目录与本作业的
// DOCKER_CONFIG（登录态）。作业要保留工作区供调试终端使用时只留工作区目录（交给 keeper 到期清理），其余照删——
// 调试容器用节点级的 DOCKER_CONFIG，不带作业的登录态与凭据。
func (d *dockerExecutor) cleanup(hardCtx context.Context) {
	j := d.j
	ctx, cancel := context.WithTimeout(context.WithoutCancel(hardCtx), 2*time.Minute)
	defer cancel()
	j.mu.Lock()
	services := append([]string(nil), j.services...)
	j.mu.Unlock()
	for _, id := range services {
		j.dock.rm(ctx, id)
	}
	for _, id := range j.dock.listByLabel(ctx, labelJob+"="+j.task.JobID) {
		j.dock.rm(ctx, id)
	}
	if j.cfg.NetworkMode == "bridge" {
		j.dock.networkRemove(ctx, j.netID)
	}
	if j.retained && j.keeper != nil && dirExists(j.dir) {
		until := time.Now().Add(j.cfg.DebugRetention)
		j.keeper.retain(retainedWorkspace{
			jobID: j.task.JobID, dir: j.dir, image: firstNonEmpty(j.task.Job.Image, j.cfg.DefaultImage), workdir: j.stepWorkdir(&cc.StepSpec{}), until: until,
			cpuMillis: j.task.Job.Resources.CPUMillis, memoryMiB: j.task.Job.Resources.MemoryMiB,
		})
		j.log.Info("job workspace retained for the debug terminal", "until", until.Format(time.RFC3339))
	} else {
		j.retained = false
		if err := removeDir(ctx, j.dock, j.cfg.DefaultImage, j.cfg.RunnerID, j.task.JobID, j.dir); err != nil {
			j.log.Error("remove job workspace failed", "error", err)
		}
	}
	if err := removeDir(ctx, j.dock, j.cfg.DefaultImage, j.cfg.RunnerID, j.task.JobID, j.trivyCacheDir()); err != nil {
		j.log.Error("remove job trivy cache failed", "error", err)
	}
	// 暂存目录只有节点进程自己写过，直接删。
	if err := os.RemoveAll(j.cacheStagingDir()); err != nil {
		j.log.Error("remove job cache staging dir failed", "error", err)
	}
	// 供应链目录（SBOM、签名密钥的残留）同样只有节点进程自己写过。
	if err := os.RemoveAll(j.supplyChainDir()); err != nil {
		j.log.Error("remove job supply chain dir failed", "error", err)
	}
	if err := os.RemoveAll(j.dock.configDir); err != nil {
		j.log.Error("remove job docker config dir failed", "error", err)
	}
}

// dirExists 目录是否存在（不跟随符号链接）。
func dirExists(dir string) bool {
	fi, err := os.Lstat(dir)
	return err == nil && fi.IsDir()
}
