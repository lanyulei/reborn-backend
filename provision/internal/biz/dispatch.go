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
	"time"

	"github.com/lanyulei/reborn/backend/kit/idgen"
	"github.com/lanyulei/reborn/backend/kit/provisioncontract"
	"github.com/lanyulei/reborn/backend/kit/throttle"
)

const (
	// DefaultLease 缺省租约；MinLease 租约下限（过短会让正常的网络抖动被判为节点失联，而失联的运行不会重派）。
	DefaultLease = 60 * time.Second
	MinLease     = 10 * time.Second
	// DefaultStopGrace 缺省的节点收尾宽限。
	DefaultStopGrace = 5 * time.Minute
	// maxClaimAttempts 一次领取请求里最多看多少条候选：候选在选出时已按可派发条件过滤，这里只为并发竞争
	// 与「永远无法派发、置为失败」的情形留余量；用完仍没有可派发的就应答无任务，节点下一轮再来。
	maxClaimAttempts = 10
	// 心跳列宽（provision_runner.agent_version / hostname）。
	maxAgentVersionLen = 64
	maxHostnameLen     = 255
)

// 无法派发的原因（写入 provision_run.error，不含凭据）。
const (
	reasonStateMoved      = "状态在提交之后变过"
	reasonReferenceMoved  = "引用的下层栈输出已变化"
	reasonProduction      = "生产环境的栈不能用这个云账号执行：写凭据不是可续取的临时凭据，且管理员没有为它放行生产环境"
	reasonRevisionMissing = "修订不存在"
	reasonRevisionBad     = "修订的变量或引用无法解析"
	reasonTemplateMissing = "模板版本不存在"
	reasonTemplateBad     = "模板版本的文件或 provider 清单无法解析"
	reasonFilesDigest     = "模板文件与登记的摘要不一致"
	reasonDecrypt         = "凭据或敏感变量解密失败：引擎的主密钥与管理面不一致"
	reasonEnvBad          = "云账号凭据的内容无法解析"
	reasonPlanMissing     = "要执行的计划不存在"
	reasonPlanNotApplying = "计划不处于执行中，或不是由这次运行执行"
	reasonPlanEpoch       = "计划建立之后声明过灾难恢复，已作废"
	reasonPlanFileMissing = "计划文件不存在"
	reasonPlanFileCorrupt = "计划文件读不出来：解密失败或摘要不符"
)

// 跳过的原因（只进日志）。
const (
	skipEpoch       = "recovery epoch changed"
	skipPaused      = "paused"
	skipConcurrency = "account concurrency limit reached"
	skipStackBusy   = "stack row busy or gone"
	skipStackLocked = "stack locked, not the active run, or deleted"
	skipFenced      = "stack fenced after a lost run"
)

// Admission 候选运行的准入结论：Skip 非空 = 本轮跳过（留在队列里）；Fail 非 nil = 永远无法派发；两者皆空 = 继续组装。
type Admission struct {
	Skip string
	Fail *Failure
}

// Failure 运行无法派发：置为失败时写入的结束方式与原因。
type Failure struct {
	Outcome string
	Reason  string
}

// Dispatcher 派发的判定规则：准入（Admit）与任务组装（Build）。两者都是纯计算（解密只用 CPU），
// 由 DispatchRepo.ClaimNext 在领取事务里调用。零值不可用，经 NewDispatcher 构造。
type Dispatcher struct {
	cipher Cipher
	lease  time.Duration
}

// NewDispatcher new a Dispatcher；lease 是下发给节点的租约。
func NewDispatcher(cipher Cipher, lease time.Duration) *Dispatcher {
	return &Dispatcher{cipher: cipher, lease: lease}
}

// Admit 判定候选运行此刻能否派发。顺序即优先级：恢复纪元 → 暂停 → 账号名额 → 栈锁 → 状态序号 → 生产环境许可。
func (d *Dispatcher) Admit(c *Candidate) Admission {
	run := &c.Run
	if run.RecoveryEpoch != c.Control.RecoveryEpoch {
		return Admission{Skip: skipEpoch} // 由 core 撤销
	}
	if provisioncontract.RunWritesCloud(run.Kind) && (c.Control.Paused || c.Account.Paused) {
		return Admission{Skip: skipPaused}
	}
	if c.Account.Running >= c.Account.MaxConcurrency {
		return Admission{Skip: skipConcurrency}
	}
	s := c.Stack
	if s == nil {
		return Admission{Skip: skipStackBusy}
	}
	if s.Deleted || s.LockRunID != "" || s.ActiveRunID != run.ID {
		return Admission{Skip: skipStackLocked}
	}
	if provisioncontract.RunWritesState(run.Kind) && s.Fenced {
		return Admission{Skip: skipFenced}
	}
	if s.StateSerial != run.BaseSerial {
		return Admission{Fail: &Failure{Outcome: provisioncontract.OutcomeStale, Reason: reasonStateMoved}}
	}
	if run.Kind == provisioncontract.RunApply && s.Production && !c.Account.AllowProduction && !c.Account.WriteFenceable {
		return Admission{Fail: &Failure{Outcome: provisioncontract.OutcomeError, Reason: reasonProduction}}
	}
	return Admission{}
}

// Build 由候选运行与只读材料组装任务（围栏令牌由仓储拿到栈锁后填入）。任何一块缺失或对不上都返回 Failure：
// 绝不下发不完整的任务。返回的任务含凭据与敏感变量的明文，不得写入日志。
func (d *Dispatcher) Build(c *Candidate, m *Materials, leaseToken string) (*provisioncontract.Task, *Failure) {
	run := &c.Run
	fail := func(outcome, reason string) (*provisioncontract.Task, *Failure) {
		return nil, &Failure{Outcome: outcome, Reason: reason}
	}
	if m.Revision == nil {
		return fail(provisioncontract.OutcomeError, reasonRevisionMissing)
	}
	if m.Template == nil {
		return fail(provisioncontract.OutcomeError, reasonTemplateMissing)
	}
	var files map[string]string
	var providers []string
	if decodeJSON(m.Template.Files, &files) != nil || decodeJSON(m.Template.Providers, &providers) != nil || len(files) == 0 {
		return fail(provisioncontract.OutcomeError, reasonTemplateBad)
	}
	if provisioncontract.FilesDigest(files) != m.Template.FilesSHA256 {
		return fail(provisioncontract.OutcomeError, reasonFilesDigest)
	}

	vars := map[string]json.RawMessage{}
	var refs []provisioncontract.ReferenceSnapshot
	if decodeJSON(m.Revision.Variables, &vars) != nil || decodeJSON(m.Revision.Refs, &refs) != nil {
		return fail(provisioncontract.OutcomeError, reasonRevisionBad)
	}
	var sensitive []string
	if len(m.Revision.SecretVariables) > 0 {
		plain, err := d.cipher.Open(m.Revision.SecretVariables)
		if err != nil {
			return fail(provisioncontract.OutcomeError, reasonDecrypt)
		}
		var secrets map[string]json.RawMessage
		if decodeJSON([]byte(plain), &secrets) != nil {
			return fail(provisioncontract.OutcomeError, reasonRevisionBad)
		}
		for name, v := range secrets {
			vars[name] = v
			sensitive = append(sensitive, name)
		}
		slices.Sort(sensitive)
	}
	for i := range refs {
		v, ok := referenceValue(&refs[i], m.Sources[refs[i].SourceStackID])
		if !ok {
			return fail(provisioncontract.OutcomeStale, reasonReferenceMoved)
		}
		vars[refs[i].Variable] = v
	}
	tags, err := json.Marshal(map[string]string{provisioncontract.TagStack: run.StackID})
	if err != nil {
		return fail(provisioncontract.OutcomeError, reasonRevisionBad)
	}
	vars[provisioncontract.VarPlatformTags] = tags
	region, err := json.Marshal(c.Stack.Region)
	if err != nil {
		return fail(provisioncontract.OutcomeError, reasonRevisionBad)
	}
	vars[provisioncontract.VarPlatformRegion] = region

	// 只有会改动云上资源的运行拿写凭据。
	sealedEnv := c.Account.ReadEnv
	if provisioncontract.RunWritesCloud(run.Kind) {
		sealedEnv = c.Account.WriteEnv
	}
	plainEnv, err := d.cipher.Open(sealedEnv)
	if err != nil {
		return fail(provisioncontract.OutcomeError, reasonDecrypt)
	}
	var env map[string]string
	if decodeJSON([]byte(plainEnv), &env) != nil {
		return fail(provisioncontract.OutcomeError, reasonEnvBad)
	}

	task := &provisioncontract.Task{
		RunID:              run.ID,
		LeaseToken:         leaseToken,
		LeaseSeconds:       int32(d.lease / time.Second), //nolint:gosec // 租约为分钟量级，不会溢出
		DeadlineSeconds:    run.TimeoutS,
		Kind:               run.Kind,
		Destroy:            run.Destroy,
		StackID:            run.StackID,
		Files:              files,
		FilesSHA256:        m.Template.FilesSHA256,
		Variables:          vars,
		SensitiveVariables: sensitive,
		Env:                env,
		AllowedProviders:   providers,
	}
	if run.Kind != provisioncontract.RunApply {
		return task, nil
	}
	plan, f := d.taskPlan(run, m.Plan)
	if f != nil {
		return nil, f
	}
	task.Plan = plan
	return task, nil
}

// taskPlan 核对并取出执行类运行要执行的计划：计划须处于执行中、由这次运行执行、恢复纪元未变，计划文件须
// 解得开且摘要相符。
func (d *Dispatcher) taskPlan(run *QueuedRun, p *PlanMaterial) (*provisioncontract.TaskPlan, *Failure) {
	switch {
	case p == nil:
		return nil, &Failure{Outcome: provisioncontract.OutcomeStale, Reason: reasonPlanMissing}
	case p.Status != provisioncontract.PlanApplying || p.ApplyRunID != run.ID:
		return nil, &Failure{Outcome: provisioncontract.OutcomeStale, Reason: reasonPlanNotApplying}
	case p.RecoveryEpoch != run.RecoveryEpoch:
		return nil, &Failure{Outcome: provisioncontract.OutcomeStale, Reason: reasonPlanEpoch}
	case p.File == nil:
		return nil, &Failure{Outcome: provisioncontract.OutcomeError, Reason: reasonPlanFileMissing}
	}
	file, err := openBlob(d.cipher, p.File.Content, p.File.SHA256, provisioncontract.MaxPlanFileBytes)
	if err != nil {
		return nil, &Failure{Outcome: provisioncontract.OutcomeError, Reason: reasonPlanFileCorrupt}
	}
	return &provisioncontract.TaskPlan{
		PlanID: p.ID, File: file, FileSHA256: strings.TrimSpace(p.File.SHA256), ChangeSetDigest: strings.TrimSpace(p.ChangeSetDigest),
	}, nil
}

// referenceValue 取一条跨栈引用此刻的值：下层栈的状态序号须与修订记下的一致，输出须存在、非敏感，
// 值的摘要须与修订记下的一致。任何一项不符返回 ok = false（计划作废，重新计划时取新值）。
func referenceValue(snap *provisioncontract.ReferenceSnapshot, src *SourceState) (json.RawMessage, bool) {
	if src == nil || src.StateSerial != snap.StateSerial || src.Outputs == nil {
		return nil, false
	}
	var outputs map[string]provisioncontract.StateOutput
	if decodeJSON(src.Outputs, &outputs) != nil {
		return nil, false
	}
	out, ok := outputs[snap.Output]
	if !ok || out.Sensitive || len(out.Value) == 0 {
		return nil, false
	}
	digest, err := provisioncontract.OutputDigest(out.Value)
	if err != nil || digest != snap.Digest {
		return nil, false
	}
	return out.Value, true
}

// decodeJSON 解码落库的 JSON（数字保持原文，不经 float64）；空输入视为不合法。
func decodeJSON(raw []byte, v any) error {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(v); err != nil {
		return err
	}
	if dec.More() {
		return errors.New("trailing data")
	}
	return nil
}

// RunnerOptions 执行节点协议用例的参数。
type RunnerOptions struct {
	// Lease 运行租约；≤0 取 DefaultLease，低于 MinLease 取 MinLease。
	Lease time.Duration
	// StopGrace 节点收尾宽限；≤0 取 DefaultStopGrace。
	StopGrace time.Duration
}

// RunnerUsecase 执行节点协议的用例：鉴权、心跳、领取、上报、结束。无跨请求状态，可多实例并发。
type RunnerUsecase struct {
	runners    RunnerRepo
	queue      DispatchRepo
	progress   ProgressRepo
	cipher     Cipher
	obs        Observer
	log        *slog.Logger
	lease      time.Duration
	stopGrace  time.Duration
	dispatcher *Dispatcher
	// knownRunners 「节点存在」的正向缓存（kit/throttle.Known），给协议监听的认证失败窗口按节点分桶用；
	// 只是缓存，不承担正确性。
	knownRunners *throttle.Known
}

// NewRunnerUsecase new a RunnerUsecase（租约与收尾宽限取缺省值，WithOptions 覆盖）。
func NewRunnerUsecase(runners RunnerRepo, queue DispatchRepo, progress ProgressRepo, cipher Cipher, obs Observer, logger *slog.Logger) *RunnerUsecase {
	uc := &RunnerUsecase{
		runners: runners, queue: queue, progress: progress, cipher: cipher, obs: obs, log: logger,
		knownRunners: throttle.NewKnown(throttle.KnownOptions{}),
	}
	uc.WithOptions(RunnerOptions{})
	return uc
}

// WithOptions 注入参数（装配阶段调用一次，非并发安全）。
func (uc *RunnerUsecase) WithOptions(o RunnerOptions) {
	switch {
	case o.Lease <= 0:
		uc.lease = DefaultLease
	case o.Lease < MinLease:
		uc.lease = MinLease
	default:
		uc.lease = o.Lease
	}
	uc.stopGrace = DefaultStopGrace
	if o.StopGrace > 0 {
		uc.stopGrace = o.StopGrace
	}
	uc.dispatcher = NewDispatcher(uc.cipher, uc.lease)
}

// Lease 生效的运行租约。
func (uc *RunnerUsecase) Lease() time.Duration { return uc.lease }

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

// Authenticate 校验接入令牌并返回节点。令牌格式不对、节点不存在、密钥不匹配一律返回
// ErrUnauthorized（对外不区分）；令牌不写入日志与错误。
func (uc *RunnerUsecase) Authenticate(ctx context.Context, token string) (*Runner, error) {
	id, secret, ok := provisioncontract.ParseRunnerToken(token)
	if !ok || !idgen.IsUUID(id) {
		return nil, ErrUnauthorized
	}
	r, err := uc.runners.Find(ctx, id)
	if errors.Is(err, ErrNotFound) {
		// 节点不存在时也做一次等长的摘要比较，不让响应时间泄露节点 ID 是否存在。
		provisioncontract.RunnerSecretMatches(secret, make([]byte, 32))
		return nil, ErrUnauthorized
	}
	if err != nil {
		return nil, fmt.Errorf("find runner: %w", err)
	}
	if !provisioncontract.RunnerSecretMatches(secret, r.TokenHash) {
		return nil, ErrUnauthorized
	}
	return r, nil
}

// Heartbeat 回写节点心跳并返回节点是否启用。
func (uc *RunnerUsecase) Heartbeat(ctx context.Context, r *Runner, req *provisioncontract.HeartbeatRequest) (resp *provisioncontract.HeartbeatResponse, err error) {
	defer func() { uc.obs.ObserveCall(ctx, OpHeartbeat, resultOf(err)) }()
	enabled, err := uc.runners.Heartbeat(ctx, r.ID, Heartbeat{
		AgentVersion: column(req.AgentVersion, maxAgentVersionLen),
		Hostname:     column(req.Hostname, maxHostnameLen),
		Capacity:     max(req.Capacity, 0),
		Running:      max(req.Running, 0),
		Draining:     req.Draining,
		Contract:     max(req.ContractVersion, 0),
	})
	if errors.Is(err, ErrNotFound) {
		// 鉴权之后节点被删除。
		return nil, ErrUnauthorized
	}
	if err != nil {
		return nil, fmt.Errorf("write heartbeat: %w", err)
	}
	return &provisioncontract.HeartbeatResponse{Enabled: enabled}, nil
}

// Claim 为节点领取一条运行并组装任务；没有可执行的返回 (nil, nil)。节点已停用返回 ErrRunnerDisabled；
// 节点正在排空，或它心跳上报的契约版本低于引擎的，不派发也不算错（做不了不记为失败）。
//
// 每条候选在一个事务里完成「核对 → 组装 → 拿栈锁 → 置为执行中」（DispatchRepo.ClaimNext）。永远无法派发的
// （状态已变、引用已变、计划或材料缺失）在同一事务里置为失败，然后看下一条；此刻不能派发的（暂停、账号名额已满、
// 栈被锁）留在队列里，本次请求绕过它；某一条读取出错时同样绕过它看下一条——一条读不出来的运行不堵住整个队列，
// 它自己留在队列里，绝不因为引擎的故障被判为失败。一次请求至多返回一个任务。
//
// 领取应答没能送达节点时不放回队列：无法确认节点是否已经拿到任务，而重复执行比结果未知更糟——
// 它会在租约到期后被判为结果未知，由人发起只读核对。
func (uc *RunnerUsecase) Claim(ctx context.Context, r *Runner) (task *provisioncontract.Task, err error) {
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
	if r.Draining || r.Contract < provisioncontract.ContractVersion {
		return nil, nil
	}
	var skip []string
	for range maxClaimAttempts {
		token, err := newLeaseToken()
		if err != nil {
			return nil, err
		}
		res, err := uc.queue.ClaimNext(ctx, ClaimInput{
			RunnerID: r.ID, LeaseToken: token, Lease: uc.lease, StopGrace: uc.stopGrace, Skip: skip,
		}, uc.dispatcher)
		if err != nil {
			if res.RunID == "" || ctx.Err() != nil {
				return nil, fmt.Errorf("claim run: %w", err)
			}
			uc.log.ErrorContext(ctx, "claim run failed, left in queue", "run_id", res.RunID, "error", err)
			skip = append(skip, res.RunID)
			continue
		}
		switch res.Verdict {
		case ClaimDispatched:
			uc.obs.AddRuns(ctx, EventDispatched, 1)
			uc.log.InfoContext(ctx, "run dispatched", "run_id", res.RunID, "runner_id", r.ID, "kind", res.Task.Kind, "fence_token", res.Task.FenceToken)
			return res.Task, nil
		case ClaimFailed:
			uc.obs.AddRuns(ctx, EventDispatchFailed, 1)
			uc.log.WarnContext(ctx, "run cannot be dispatched, marked failed", "run_id", res.RunID, "reason", res.Reason)
		case ClaimSkipped:
			uc.log.DebugContext(ctx, "run not dispatchable now, left in queue", "run_id", res.RunID, "reason", res.Reason)
			skip = append(skip, res.RunID)
		default:
			return nil, nil
		}
	}
	return nil, nil
}

// newLeaseToken 生成领取令牌：32 字节随机数的十六进制（64 字符，provision_run.lease_token 的列宽）。
func newLeaseToken() (string, error) {
	buf := make([]byte, 32)
	if _, err := rand.Read(buf); err != nil {
		return "", fmt.Errorf("generate lease token: %w", err)
	}
	return hex.EncodeToString(buf), nil
}
