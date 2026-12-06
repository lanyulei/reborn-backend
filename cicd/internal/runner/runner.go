package runner

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
	"github.com/lanyulei/reborn/backend/kit/idgen"
)

// claimBackoffMax 领取失败后的退避上限。
const claimBackoffMax = 30 * time.Second

// dockerConfigDir 工作目录下存放 DOCKER_CONFIG 的目录：runner/ 给节点级命令，<作业 ID>/ 给作业（登录态互不串用、
// 不碰节点进程的 ~/.docker）。在工作区之外，步骤容器看不到。
const dockerConfigDir = ".docker"

// Runner 执行节点：心跳循环 + 领取循环 + 每个作业一组 goroutine。实现 kratos transport.Server。
type Runner struct {
	cfg *Config
	eng engine
	log *slog.Logger
	// kube kubernetes 执行器的集群连接；docker 执行器下为 nil。
	kube *kubeClient
	// debug 调试终端：失败作业的工作区保留表与会话接入。
	debug *debugKeeper

	enabled     atomic.Bool
	maintenance atomic.Bool

	mu      sync.Mutex
	jobs    map[string]*job
	cancel  context.CancelFunc
	hard    context.CancelFunc
	done    chan struct{}
	wg      sync.WaitGroup
	lock    *os.File
	stopped bool
}

// New 构造执行节点。
func New(cfg *Config, logger *slog.Logger) (*Runner, error) {
	c, err := newClient(cfg)
	if err != nil {
		return nil, err
	}
	r := &Runner{cfg: cfg, eng: c, log: logger, jobs: map[string]*job{}}
	if cfg.Kube != nil {
		if r.kube, err = newKubeClient(cfg.Kube); err != nil {
			return nil, err
		}
	}
	r.debug = newDebugKeeper(cfg, logger, &docker{bin: cfg.Docker, configDir: filepath.Join(cfg.WorkDir, dockerConfigDir, "runner")}, c.dialDebug)
	return r, nil
}

// executor 心跳上报的执行器类型。
func (r *Runner) executor() int32 {
	if r.kube != nil {
		return cc.ExecutorKubernetes
	}
	return cc.ExecutorDocker
}

func (r *Runner) running() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.jobs)
}

// Start implements transport.Server：阻塞运行直至 Stop。
func (r *Runner) Start(ctx context.Context) error {
	if err := r.prepareWorkDir(ctx); err != nil {
		return err
	}
	base := context.WithoutCancel(ctx)
	loopCtx, cancel := context.WithCancel(base)
	hardCtx, hard := context.WithCancel(base)
	done := make(chan struct{})
	r.mu.Lock()
	if r.stopped {
		r.mu.Unlock()
		cancel()
		hard()
		return nil
	}
	r.cancel, r.hard, r.done = cancel, hard, done
	r.mu.Unlock()
	defer close(done)
	defer hard()

	r.log.Info("cicd runner started", "engine", r.cfg.EngineURL, "executor", r.cfg.Executor, "capacity", r.cfg.Capacity, "work_dir", r.cfg.WorkDir, "version", r.cfg.Version, "labels", r.cfg.Labels)
	hbDone := make(chan struct{})
	go func() {
		defer close(hbDone)
		r.heartbeatLoop(hardCtx)
	}()
	sweepDone := make(chan struct{})
	go func() {
		defer close(sweepDone)
		r.debug.run(hardCtx)
	}()
	r.claimLoop(loopCtx, hardCtx)
	r.wg.Wait()
	hard()
	<-hbDone
	<-sweepDone
	r.log.Info("cicd runner stopped")
	return nil
}

// Stop implements transport.Server：停止领取 → 等在途作业 drain_timeout → 取消它们 → 再等收尾 → 硬停止。
func (r *Runner) Stop(_ context.Context) error {
	r.mu.Lock()
	cancel, hard, done := r.cancel, r.hard, r.done
	r.stopped = true
	r.mu.Unlock()
	if cancel == nil {
		return nil
	}
	cancel()
	r.debug.stopAll()
	if n := r.running(); n > 0 {
		r.log.Info("runner stopping: waiting for running jobs", "jobs", n, "drain_timeout", r.cfg.DrainTimeout)
	}
	if waitDone(done, r.cfg.DrainTimeout) {
		return nil
	}
	r.mu.Lock()
	for _, j := range r.jobs {
		j.interrupt(causeShutdown)
	}
	n := len(r.jobs)
	r.mu.Unlock()
	r.log.Warn("runner stopping: drain timeout reached, canceling running jobs", "jobs", n)
	if waitDone(done, r.cfg.CancelGrace+r.cfg.finalizeSlack) {
		return nil
	}
	r.log.Error("runner stopping: jobs did not finalize in time, forcing stop")
	hard()
	<-done
	return nil
}

// Wait 等执行节点完全停止或 ctx 到期。
func (r *Runner) Wait(ctx context.Context) {
	r.mu.Lock()
	done := r.done
	r.mu.Unlock()
	if done == nil {
		return
	}
	select {
	case <-done:
	case <-ctx.Done():
	}
}

func waitDone(done <-chan struct{}, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-done:
		return true
	case <-t.C:
		return false
	}
}

// prepareWorkDir 建工作目录、取独占锁，并清掉上次进程留下的容器、网络与工作区（kubernetes 执行器：按标签删残留 Pod）。
func (r *Runner) prepareWorkDir(ctx context.Context) error {
	if err := os.MkdirAll(r.cfg.WorkDir, 0o755); err != nil { //nolint:gosec // 工作区需对容器可见
		return fmt.Errorf("create runner.work_dir: %w", err)
	}
	lock, err := os.OpenFile(filepath.Join(r.cfg.WorkDir, ".lock"), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return fmt.Errorf("open runner.work_dir lock: %w", err)
	}
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = lock.Close()
		return fmt.Errorf("runner.work_dir %s is in use by another runner process: %w", r.cfg.WorkDir, err)
	}
	r.lock = lock
	if r.kube != nil {
		cctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
		defer cancel()
		if err := r.kube.startup(cctx, r.cfg.RunnerID, r.log); err != nil {
			return err
		}
		if err := os.RemoveAll(filepath.Join(r.cfg.WorkDir, cacheStagingRoot)); err != nil {
			r.log.Error("remove stale cache staging dir failed", "error", err)
		}
		r.log.Info("kubernetes executor ready", "namespace", r.kube.ns)
		return nil
	}
	configRoot := filepath.Join(r.cfg.WorkDir, dockerConfigDir)
	if err := os.RemoveAll(configRoot); err != nil {
		return fmt.Errorf("clean docker config dir: %w", err)
	}
	d := &docker{bin: r.cfg.Docker, configDir: filepath.Join(configRoot, "runner")}
	if err := os.MkdirAll(d.configDir, 0o700); err != nil {
		return fmt.Errorf("create docker config dir: %w", err)
	}
	cctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	if _, err := d.cmdOutput(cctx, "version", "--format", "{{.Server.Version}}"); err != nil {
		return fmt.Errorf("docker is not available: %w", err)
	}
	// 只清本节点打过标签的容器与网络：同一 docker 主机上可能还有别的节点在跑。
	for _, id := range d.listByLabel(cctx, labelRunner+"="+r.cfg.RunnerID) {
		d.rm(cctx, id)
	}
	for _, net := range d.networksByLabel(cctx, labelRunner+"="+r.cfg.RunnerID) {
		d.networkRemove(cctx, net)
	}
	entries, err := os.ReadDir(r.cfg.WorkDir)
	if err != nil {
		return fmt.Errorf("read runner.work_dir: %w", err)
	}
	for _, e := range entries {
		if !e.IsDir() || !idgen.IsUUID(e.Name()) {
			continue
		}
		if err := removeDir(cctx, d, r.cfg.DefaultImage, r.cfg.RunnerID, e.Name(), filepath.Join(r.cfg.WorkDir, e.Name())); err != nil {
			r.log.Error("remove stale job workspace failed", "dir", e.Name(), "error", err)
			continue
		}
		r.log.Warn("removed stale job workspace left by a previous run", "dir", e.Name())
	}
	if err := removeDir(cctx, d, r.cfg.DefaultImage, r.cfg.RunnerID, "", filepath.Join(r.cfg.WorkDir, trivyCacheRoot)); err != nil {
		r.log.Error("remove stale trivy caches failed", "error", err)
	}
	// 缓存打包暂存目录只有节点进程自己写过，直接删。
	if err := os.RemoveAll(filepath.Join(r.cfg.WorkDir, cacheStagingRoot)); err != nil {
		r.log.Error("remove stale cache staging dir failed", "error", err)
	}
	// 供应链目录同上：上次进程崩在签名途中时，这里可能还留着私钥文件。
	if err := os.RemoveAll(filepath.Join(r.cfg.WorkDir, supplyChainRoot)); err != nil {
		r.log.Error("remove stale supply chain dir failed", "error", err)
	}
	return nil
}

// heartbeatLoop 周期心跳并记下引擎答复的启用 / 维护状态。
func (r *Runner) heartbeatLoop(ctx context.Context) {
	t := time.NewTicker(r.cfg.HeartbeatInterval)
	defer t.Stop()
	failures := 0
	for {
		resp, err := r.eng.Heartbeat(ctx, &cc.HeartbeatRequest{
			AgentVersion: r.cfg.Version, Hostname: r.cfg.Hostname, Executor: r.executor(), Labels: r.cfg.Labels,
			Capacity: int32(r.cfg.Capacity), Running: int32(r.running()), //nolint:gosec // 个位数
		})
		switch {
		case err == nil:
			if failures > 0 {
				r.log.Info("heartbeat recovered", "failures", failures)
			}
			failures = 0
			if was := r.enabled.Swap(resp.Enabled); was != resp.Enabled {
				r.log.Info("runner enabled state changed", "enabled", resp.Enabled)
			}
			if was := r.maintenance.Swap(resp.Maintenance); was != resp.Maintenance {
				r.log.Info("runner maintenance state changed", "maintenance", resp.Maintenance)
			}
			r.debug.notice(ctx, resp.DebugSessions)
		case ctx.Err() != nil:
			return
		default:
			if errors.Is(err, errUnauthorized) {
				r.enabled.Store(false)
			}
			if failures++; failures == 1 || failures%30 == 0 {
				r.log.Error("heartbeat failed", "error", err, "failures", failures)
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// claimLoop 领取：有空位且节点已启用、不在维护中才领取（长轮询至多 30 秒）。
func (r *Runner) claimLoop(loopCtx, hardCtx context.Context) {
	failures := 0
	for {
		wait := r.cfg.PollInterval
		if failures > 0 {
			wait = min(r.cfg.PollInterval<<min(failures, 5), claimBackoffMax)
		}
		select {
		case <-loopCtx.Done():
			return
		case <-time.After(wait):
		}
		for loopCtx.Err() == nil && r.enabled.Load() && !r.maintenance.Load() && r.running() < r.cfg.Capacity {
			task, err := r.eng.Claim(hardCtx, claimWaitSeconds)
			if errors.Is(err, errDisabled) {
				r.enabled.Store(false)
				r.log.Info("runner is disabled, claiming paused")
				break
			}
			if err != nil {
				if failures++; failures == 1 || failures%30 == 0 {
					r.log.Error("claim failed", "error", err, "failures", failures)
				}
				break
			}
			failures = 0
			if task == nil {
				break
			}
			if loopCtx.Err() != nil {
				// 停机期间领到的任务不再开始：按基础设施失败交回引擎（没有步骤开始过，引擎会换节点重试）。
				r.log.Warn("runner is stopping, handing the claimed job back", "job_id", task.JobID)
				r.finishUnstarted(hardCtx, task, nil, cc.FailureInfra, "执行节点正在停止，作业未开始")
				return
			}
			r.launch(hardCtx, task)
		}
	}
}

// finishUnstarted 把一个尚未开始执行（或执行中节点自身出错）的作业直接报结束（节点停机交回 / 任务校验不通过 / panic）。
// steps 是作业对象已存在时的步骤快照：引擎据此判断有没有步骤开始过、能不能换节点重试。
func (r *Runner) finishUnstarted(ctx context.Context, task *cc.Task, steps []cc.StepState, class, msg string) {
	if !idgen.IsUUID(task.JobID) || task.LeaseToken == "" {
		return
	}
	fctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), reportTimeout)
	defer cancel()
	err := r.eng.Finish(fctx, &cc.FinishRequest{
		JobID: task.JobID, LeaseToken: task.LeaseToken, Outcome: cc.OutcomeError, Error: msg, FailureClass: class, Steps: steps,
	})
	if err != nil {
		r.log.Error("finish unstarted job failed", "job_id", task.JobID, "error", err)
	}
}

// launch 登记并启动一个作业。
func (r *Runner) launch(ctx context.Context, task *cc.Task) {
	j, err := newJob(r.cfg, r.eng, r.log, task, r.kube)
	if err != nil {
		r.log.Error("claimed task rejected", "job_id", task.JobID, "error", err)
		r.finishUnstarted(ctx, task, nil, cc.FailureConfig, "任务不合法："+err.Error())
		return
	}
	j.keeper = r.debug
	r.mu.Lock()
	if _, dup := r.jobs[task.JobID]; dup {
		r.mu.Unlock()
		r.log.Error("claimed a job that is already running here, ignored", "job_id", task.JobID)
		return
	}
	r.jobs[task.JobID] = j
	r.wg.Add(1)
	r.mu.Unlock()
	r.log.Info("job claimed", "job_id", task.JobID, "run_id", task.RunID, "job", task.Job.Name, "steps", len(task.Job.Steps))
	go func() {
		defer r.wg.Done()
		defer func() {
			r.mu.Lock()
			delete(r.jobs, task.JobID)
			r.mu.Unlock()
		}()
		// 节点自身的缺陷不能带崩整个进程（别的作业还在跑）：兜住 panic，尽力清理，按基础设施错误把作业交回引擎。
		defer func() {
			if p := recover(); p != nil {
				r.log.Error("job goroutine panicked", "job_id", task.JobID, "panic", p, "stack", string(debug.Stack()))
				func() {
					defer func() { _ = recover() }()
					j.cleanup(ctx)
				}()
				// 带上步骤快照：引擎据此判断有没有步骤开始过，没有才换节点重试。
				r.finishUnstarted(ctx, task, j.snapshot(), cc.FailureInfra, "执行节点内部错误")
			}
		}()
		j.run(ctx)
	}()
}
