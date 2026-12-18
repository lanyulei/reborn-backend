package biz

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lanyulei/reborn/backend/cicd/internal/pkg/textx"
	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
	"github.com/lanyulei/reborn/backend/kit/idgen"
	"github.com/lanyulei/reborn/backend/kit/throttle"
)

// knownRunnerNegativeTTL 「节点不存在」结论的缓存时长：伪造节点 ID 刷认证失败时，每个 ID 在这段时间内只查一次库；
// 新登记的节点最多晚这么久才按自己的桶计认证失败（不影响认证本身）。
const knownRunnerNegativeTTL = 10 * time.Second

const (
	// DefaultLease 缺省租约；MinLease / MaxLease 租约下限 / 上限（太长会让失联节点的检测晚得离谱）。
	DefaultLease = 60 * time.Second
	MinLease     = 10 * time.Second
	MaxLease     = 10 * time.Minute
	// maxDispatchAttempts 一次领取请求里最多连续处理多少条「领取后无法派发」的作业。
	maxDispatchAttempts = 20
	// settleTimeout 领取后的撤销用的独立超时（请求 ctx 可能已被取消）。
	settleTimeout = 5 * time.Second
	// 心跳列宽。
	maxAgentVersionLen = 32
	maxHostnameLen     = 255
	maxLabels          = 20
	// trivyDefaultImage 未配置时 trivy 内置步骤用的镜像。
	trivyDefaultImage = "aquasec/trivy:0.58.0"
	// cosignDefaultImage 未配置时 sign 内置步骤用的镜像。
	cosignDefaultImage = "ghcr.io/sigstore/cosign/cosign:v2.4.1"
)

// 派发失败原因（写入 cicd_run_job.error，不含凭据）。
const (
	reasonBadSpec    = "作业内容无法解析"
	reasonAppDeleted = "应用已被删除，无法执行"
	reasonScmDeleted = "代码源已被删除，无法检出代码"
)

// claimEmptyHint 一次领取发现队列为空后，多久之内「同一视图」的其它领取不再查库（同一进程内共享；作业结束时清除）。
// 几百个空闲节点各自每 2 秒长轮询一次，否则就是几百次 / 秒的排序查询打在作业表上。视图 = 区域 + 项目 + 标签集：
// 不同视图能看到的作业不同，一个共享节点领不到 gpu 作业不代表 gpu 节点也领不到。
const claimEmptyHint = 1500 * time.Millisecond

// maxDispatchFailures 组装任务（解密凭据、读应用）连续失败多少次后不再放回队列、直接置为失败。每次放回都按次退避，
// 避免同一条作业被所有节点反复领取、卡住队头。
const maxDispatchFailures = 8

// dispatchBackoff 第 n 次组装失败后的退避。
func dispatchBackoff(n int32) time.Duration {
	d := 5 * time.Second
	for i := int32(1); i < n && d < 2*time.Minute; i++ {
		d *= 2
	}
	return min(d, 2*time.Minute)
}

// RunnerOptions 执行节点协议用例的参数。
type RunnerOptions struct {
	// Lease 作业租约；≤0 取 DefaultLease，低于 MinLease 取 MinLease。
	Lease time.Duration
	// BuiltinImages 内置步骤名 → 镜像引用。
	BuiltinImages map[string]string
}

// RunnerUsecase 执行节点协议的用例：鉴权、心跳、领取、上报、结束。进程内只有一个「队列为空」的提示时间戳
// （纯优化，丢了无非多查一次库），可多实例并发。
type RunnerUsecase struct {
	runners   RunnerRepo
	queue     QueueRepo
	materials MaterialRepo
	progress  ProgressRepo
	secrets   SecretOpener
	obs       Observer
	log       *slog.Logger
	lease     time.Duration
	builtin   map[string]string
	// knownRunners 「节点存在」的正向缓存（kit/throttle.Known），给协议监听的认证失败窗口按节点分桶用。
	knownRunners *throttle.Known
	// emptyViews 视图键 → 在此之前认为该视图的队列为空（UnixNano）。
	emptyViews sync.Map
	// emptyEpoch 每次队列可能变化时 +1；提示里记录写入时的纪元，纪元变了提示即失效。
	emptyEpoch atomic.Int64
}

type emptyHint struct {
	until int64
	epoch int64
}

// viewKey 节点能看到的作业集合的标识。
func viewKey(r *Runner) string {
	labels := append([]string(nil), r.Labels...)
	slices.Sort(labels)
	return r.Zone + "\x00" + r.ProjectID + "\x00" + cc.ExecutorName(r.Executor) + "\x00" + strings.Join(labels, ",")
}

// queueMaybeChanged 作业队列可能有了新内容（作业结束解锁下游、重新排队）：让全部空队列提示失效。
func (uc *RunnerUsecase) queueMaybeChanged() { uc.emptyEpoch.Add(1) }

func (uc *RunnerUsecase) queueKnownEmpty(r *Runner) bool {
	v, ok := uc.emptyViews.Load(viewKey(r))
	if !ok {
		return false
	}
	h := v.(emptyHint)
	return h.epoch == uc.emptyEpoch.Load() && time.Now().UnixNano() < h.until
}

// markQueueEmpty 记录某视图的队列为空；epoch 须是发起查询之前读到的纪元——查询期间发生的结算会推进纪元，
// 使这条提示立刻失效，而不是把刚解锁的作业再掩盖一个窗口。
func (uc *RunnerUsecase) markQueueEmpty(r *Runner, epoch int64) {
	uc.emptyViews.Store(viewKey(r), emptyHint{until: time.Now().Add(claimEmptyHint).UnixNano(), epoch: epoch})
}

// NewRunnerUsecase new a RunnerUsecase（租约取缺省值，WithOptions 覆盖）。
func NewRunnerUsecase(runners RunnerRepo, queue QueueRepo, materials MaterialRepo, progress ProgressRepo, secrets SecretOpener, obs Observer, logger *slog.Logger) *RunnerUsecase {
	return &RunnerUsecase{
		runners: runners, queue: queue, materials: materials, progress: progress, secrets: secrets, obs: obs, log: logger,
		lease: DefaultLease, builtin: map[string]string{cc.BuiltinTrivy: trivyDefaultImage, cc.BuiltinImageCosign: cosignDefaultImage},
		knownRunners: throttle.NewKnown(throttle.KnownOptions{NegativeTTL: knownRunnerNegativeTTL}),
	}
}

// KnownRunner 这个节点 ID 是否真实存在（不论启用与否）。协议监听的认证失败窗口用它决定令牌里声明的节点 ID 能否单独
// 计数：真实节点按（节点, 来源地址）计，伪造的 ID 落在来源地址的共用桶里。结论缓存一分钟（只缓存存在的）；
// 查库出错按不存在处理（退回按地址计，不放宽）。节点 ID 不是秘密（令牌形态是「<id>.<secret>」）。
func (uc *RunnerUsecase) KnownRunner(ctx context.Context, id string) bool {
	if !idgen.IsUUID(id) {
		return false
	}
	return uc.knownRunners.Check(id, func() bool {
		_, err := uc.runners.Find(ctx, id)
		return err == nil
	})
}

// WithOptions 注入参数（装配阶段调用一次，非并发安全）。
func (uc *RunnerUsecase) WithOptions(o RunnerOptions) {
	switch {
	case o.Lease <= 0:
		uc.lease = DefaultLease
	case o.Lease < MinLease:
		uc.lease = MinLease
	case o.Lease > MaxLease:
		uc.lease = MaxLease
	default:
		uc.lease = o.Lease
	}
	for k, v := range o.BuiltinImages {
		if v = strings.TrimSpace(v); v != "" {
			uc.builtin[k] = v
		}
	}
}

// Lease 生效的作业租约。
func (uc *RunnerUsecase) Lease() time.Duration { return uc.lease }

// Authenticate 校验接入令牌并返回节点。令牌格式不对、节点不存在、密钥不匹配一律返回 ErrUnauthorized。
func (uc *RunnerUsecase) Authenticate(ctx context.Context, token string) (*Runner, error) {
	id, secret, ok := cc.ParseRunnerToken(token)
	if !ok || !idgen.IsUUID(id) {
		return nil, ErrUnauthorized
	}
	r, err := uc.runners.Find(ctx, id)
	if errors.Is(err, ErrNotFound) {
		cc.RunnerSecretMatches(secret, make([]byte, 32)) // 等长比较，不泄露节点 ID 是否存在
		return nil, ErrUnauthorized
	}
	if err != nil {
		return nil, fmt.Errorf("find runner: %w", err)
	}
	if !cc.RunnerSecretMatches(secret, r.TokenHash) {
		return nil, ErrUnauthorized
	}
	return r, nil
}

// Heartbeat 回写节点心跳并返回启用 / 维护状态。
func (uc *RunnerUsecase) Heartbeat(ctx context.Context, r *Runner, req *cc.HeartbeatRequest) (resp *cc.HeartbeatResponse, err error) {
	defer func() { uc.obs.ObserveCall(ctx, OpHeartbeat, resultOf(err)) }()
	labels := make([]string, 0, min(len(req.Labels), maxLabels))
	for _, l := range req.Labels {
		if l = textx.TruncateRunes(textx.Clean(strings.TrimSpace(l)), 64); l != "" && len(labels) < maxLabels {
			labels = append(labels, l)
		}
	}
	executor := req.Executor
	if !cc.ValidExecutor(executor) {
		executor = cc.ExecutorDocker
	}
	enabled, maintenance, err := uc.runners.Heartbeat(ctx, r.ID, Heartbeat{
		AgentVersion: textx.TruncateRunes(textx.Clean(req.AgentVersion), maxAgentVersionLen),
		Hostname:     textx.TruncateRunes(textx.Clean(req.Hostname), maxHostnameLen),
		Executor:     executor, Labels: labels, Capacity: max(req.Capacity, 0), Running: max(req.Running, 0),
	})
	if errors.Is(err, ErrNotFound) {
		return nil, ErrUnauthorized
	}
	if err != nil {
		return nil, fmt.Errorf("write heartbeat: %w", err)
	}
	return &cc.HeartbeatResponse{Enabled: enabled, Maintenance: maintenance}, nil
}

// Claim 为节点领取一条作业并组装任务；没有可执行的返回 (nil, nil)。节点已停用返回 ErrRunnerDisabled；维护中返回空。
func (uc *RunnerUsecase) Claim(ctx context.Context, r *Runner) (task *cc.Task, err error) {
	defer func() {
		result := resultOf(err)
		if err == nil && task == nil {
			result = ResultEmpty
		}
		uc.obs.ObserveCall(ctx, OpClaim, result)
	}()
	if !r.Enabled {
		return nil, ErrRunnerDisabled
	}
	if r.Maintenance {
		return nil, nil
	}
	if uc.queueKnownEmpty(r) {
		return nil, nil
	}
	epoch := uc.emptyEpoch.Load()
	for range maxDispatchAttempts {
		token, err := newLeaseToken()
		if err != nil {
			return nil, err
		}
		c, err := uc.queue.ClaimNext(ctx, r, token, uc.lease)
		if err != nil {
			return nil, fmt.Errorf("claim job: %w", err)
		}
		if c == nil {
			uc.markQueueEmpty(r, epoch)
			return nil, nil
		}
		task, reason, err := uc.buildTask(ctx, c, token)
		if err != nil {
			// 瞬时故障（数据库、解密）：放回队列并按次退避；连续失败到上限就当作配置问题置为失败，不让它卡住队头。
			if c.DispatchFailures+1 >= maxDispatchFailures {
				msg := "组装任务连续失败：" + textx.TruncateRunes(textx.Clean(err.Error()), 200)
				uc.log.WarnContext(ctx, "job cannot be dispatched after repeated failures, marked failed", "job_id", c.ID, "error", err)
				uc.settle(ctx, c.ID, "fail", func(sctx context.Context) error { return uc.queue.Fail(sctx, c.ID, token, cc.FailureInfra, msg) })
				uc.obs.AddJobs(ctx, EventDispatchFailed, 1)
				continue
			}
			uc.settle(ctx, c.ID, "release", func(sctx context.Context) error {
				return uc.queue.ReleaseAfter(sctx, c.ID, token, dispatchBackoff(c.DispatchFailures+1))
			})
			return nil, fmt.Errorf("build task for job %s: %w", c.ID, err)
		}
		if reason != "" {
			uc.log.WarnContext(ctx, "job cannot be dispatched, marked failed", "job_id", c.ID, "reason", reason)
			uc.settle(ctx, c.ID, "fail", func(sctx context.Context) error { return uc.queue.Fail(sctx, c.ID, token, cc.FailureConfig, reason) })
			uc.obs.AddJobs(ctx, EventDispatchFailed, 1)
			continue
		}
		uc.obs.AddJobs(ctx, EventClaimed, 1)
		uc.log.InfoContext(ctx, "job dispatched", "job_id", c.ID, "run_id", c.RunID, "runner_id", r.ID, "attempt", c.Attempt)
		return task, nil
	}
	return nil, nil
}

// Unclaim 把刚领取、但应答没能送达节点的作业放回队列。
func (uc *RunnerUsecase) Unclaim(ctx context.Context, jobID, leaseToken string) {
	uc.settle(ctx, jobID, "unclaim", func(sctx context.Context) error { return uc.queue.Release(sctx, jobID, leaseToken) })
}

func (uc *RunnerUsecase) settle(ctx context.Context, jobID, action string, fn func(ctx context.Context) error) {
	sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), settleTimeout)
	defer cancel()
	if err := fn(sctx); err != nil {
		uc.log.ErrorContext(ctx, "settle claimed job failed", "job_id", jobID, "action", action, "error", err)
	}
}

// buildTask 由领取到的作业组装任务。reason 非空 = 该作业永远无法派发（置为失败）；err 非空 = 瞬时故障（放回队列）。
func (uc *RunnerUsecase) buildTask(ctx context.Context, c *Claimed, leaseToken string) (task *cc.Task, reason string, err error) {
	var js cc.JobSpec
	if err := json.Unmarshal(c.Spec, &js); err != nil || js.Kind != cc.JobKindRunner {
		return nil, reasonBadSpec, nil
	}
	var rs struct {
		Variables map[string]string `json:"variables"`
	}
	if len(c.RunSpec) > 0 {
		if err := json.Unmarshal(c.RunSpec, &rs); err != nil {
			return nil, reasonBadSpec, nil
		}
	}
	var ev cc.Event
	if len(c.Event) > 0 {
		dec := json.NewDecoder(bytes.NewReader(c.Event))
		if err := dec.Decode(&ev); err != nil {
			return nil, reasonBadSpec, nil
		}
	}
	env := map[string]string{"CI": "true", "REBORN_CI": "true", "REBORN_RUN_ID": c.RunID, "REBORN_JOB_ID": c.ID, "REBORN_JOB": js.Name}
	for k, v := range rs.Variables {
		env[k] = v
	}
	// 前置作业的输出：NEEDS_<作业名>_<键>；镜像 / 版本输出没有被本层覆盖时直接可见。
	for name, outs := range c.Outputs {
		for k, v := range outs {
			env["NEEDS_"+envKey(name)+"_"+envKey(k)] = v
			if (k == cc.OutputImage || k == cc.OutputImageDigest || k == cc.OutputVersion) && env[k] == "" {
				env[k] = v
			}
		}
	}
	task = &cc.Task{
		JobID: c.ID, RunID: c.RunID, LeaseToken: leaseToken, LeaseSeconds: int32(uc.lease / time.Second), //nolint:gosec // 分钟量级
		Job: js, Env: env, Secrets: map[string]string{}, Attempt: c.Attempt, Builtin: map[string]string{},
	}
	for k, v := range uc.builtin {
		task.Builtin[k] = v
	}

	// 凭据：全局 + 项目级；受保护的只注入受保护引用（非合并请求，且是标签或应用缺省分支）或发布运行。
	creds, err := uc.materials.Credentials(ctx, c.ProjectID)
	if err != nil {
		return nil, "", fmt.Errorf("load credentials: %w", err)
	}
	var app *Application
	if c.AppID != "" {
		app, err = uc.materials.Application(ctx, c.AppID)
		if errors.Is(err, ErrNotFound) {
			return nil, reasonAppDeleted, nil
		}
		if err != nil {
			return nil, "", fmt.Errorf("load application: %w", err)
		}
	}
	protected := protectedRun(&ev, c.Trigger, app)
	for _, cr := range creds {
		if cr.Protected && !protected {
			continue
		}
		plain, err := uc.secrets.Open(cr.Secret)
		if err != nil {
			// 解密失败是引擎环境问题（主密钥未配置 / 轮换后不一致），不是这条作业的问题：按瞬时故障放回队列，
			// 否则一个坏密钥会在几秒内把整个项目的排队作业全部置为失败。
			return nil, "", fmt.Errorf("decrypt credential %q: %w", cr.Name, err)
		}
		task.Secrets[cr.Name] = plain
		if cr.Kind == cc.CredentialUserPass && cr.Username != "" {
			task.Env[cr.Name+"_USERNAME"] = cr.Username
		}
	}

	if app != nil {
		src, err := uc.materials.ScmSource(ctx, app.ScmSourceID)
		if errors.Is(err, ErrNotFound) {
			return nil, reasonScmDeleted, nil
		}
		if err != nil {
			return nil, "", fmt.Errorf("load scm source: %w", err)
		}
		co := &cc.Checkout{URL: app.RepoURL, Ref: ev.Branch, SHA: ev.SHA, Subdir: app.Subdir, Depth: 50, CACert: src.CACert}
		if ev.Tag != "" {
			co.Ref = ev.Tag
		}
		if co.Ref == "" {
			co.Ref = app.DefaultBranch
		}
		if ev.MR != nil && ev.MR.TargetBranch != "" {
			co.Ref, co.MergeTarget = ev.MR.SourceBranch, ev.MR.TargetBranch
		}
		if len(src.Token) > 0 {
			tok, err := uc.secrets.Open(src.Token)
			if err != nil {
				return nil, "", fmt.Errorf("decrypt scm token: %w", err)
			}
			co.Auth = cc.GitAuth{Username: gitUserFor(src.Kind), Password: tok}
		}
		task.Checkout = co
		if app.RegistryID != "" {
			reg, err := uc.materials.Registry(ctx, app.RegistryID)
			if err != nil && !errors.Is(err, ErrNotFound) {
				return nil, "", fmt.Errorf("load registry: %w", err)
			}
			if reg != nil {
				auth := cc.RegistryAuth{Server: reg.Server, Username: reg.Username, Insecure: reg.Insecure}
				if len(reg.Secret) > 0 {
					if auth.Password, err = uc.secrets.Open(reg.Secret); err != nil {
						return nil, "", fmt.Errorf("decrypt registry secret: %w", err)
					}
				}
				task.Registries = append(task.Registries, auth)
			}
		}
	}
	return task, "", nil
}

// protectedRun 报告运行是否来自受保护的引用：发布运行恒受保护；合并请求不受保护；应用缺省分支受保护；标签按应用的
// 受保护标签规则判（未配置 = 所有标签受保护，见 cc.TagProtected）；
// 没有应用的工具流水线按手动 / 定时 / API 触发视为受保护（只有有权限的人能触发）。
func protectedRun(ev *cc.Event, trigger int32, app *Application) bool {
	if trigger == cc.TriggerRelease {
		return true
	}
	if ev.MR != nil {
		return false
	}
	if app == nil {
		return trigger == cc.TriggerManual || trigger == cc.TriggerSchedule || trigger == cc.TriggerAPI
	}
	if ev.Tag != "" {
		return cc.TagProtected(app.ProtectedTags, ev.Tag)
	}
	return ev.Branch != "" && ev.Branch == app.DefaultBranch
}

// gitUserFor 令牌认证用的用户名：GitLab 用 oauth2，其余平台只看令牌。
func gitUserFor(kind int32) string {
	if kind == cc.SCMGitLab {
		return "oauth2"
	}
	return "x-access-token"
}

// envKey 把作业名 / 输出键规整成环境变量片段（大写，非字母数字 → 下划线）。
func envKey(s string) string {
	var b strings.Builder
	for _, r := range strings.ToUpper(s) {
		if (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') {
			b.WriteRune(r)
		} else {
			b.WriteByte('_')
		}
	}
	return b.String()
}

// newLeaseToken 生成领取令牌：32 字节随机数的十六进制（64 字符）。
func newLeaseToken() (string, error) {
	buf := make([]byte, 32)
	if _, err := rand.Read(buf); err != nil {
		return "", fmt.Errorf("generate lease token: %w", err)
	}
	return hex.EncodeToString(buf), nil
}
