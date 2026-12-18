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
	"github.com/lanyulei/reborn/backend/kit/secretmask"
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
	// maxParallelism 单次运行内并发度的上限（下发给执行器的 -parallelism）。
	maxParallelism = 64
	// issueTimeout 一次领取里签发临时凭据的总时限（含重试）；settleTimeout 签发失败后把运行置为失败的时限。
	issueTimeout  = 12 * time.Second
	settleTimeout = 10 * time.Second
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
	reasonSTSBad          = "云账号的临时凭据签发配置无法解析"
	reasonSTSKeyMissing   = "云账号的写凭据里没有签发临时凭据要用的访问密钥"
	reasonSTSTooShort     = "运行的时限加收尾宽限超过了云账号上登记的角色最大会话时长：调大角色的最大会话时长并同步到云账号，或调小运行时限"
	reasonSTSFailed       = "临时凭据签发失败"
	reasonPlanMissing     = "要执行的计划不存在"
	reasonPlanCorrupt     = "计划记录的变更集或状态操作清单读不出来"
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
	cipher    Cipher
	lease     time.Duration
	stopGrace time.Duration
	// parallelism 下发给节点的单次运行并发度；0 = 沿用执行器缺省。
	parallelism int32
}

// NewDispatcher new a Dispatcher；lease 是下发给节点的租约，stopGrace 是节点收尾宽限（临时凭据的有效期要覆盖到
// 运行的最迟结束时间 = 时限 + 它）；parallelism 是单次运行内执行器对云接口的并发度。
func NewDispatcher(cipher Cipher, lease, stopGrace time.Duration, parallelism int32) *Dispatcher {
	return &Dispatcher{cipher: cipher, lease: lease, stopGrace: stopGrace, parallelism: parallelism}
}

// Admit 判定候选运行此刻能否派发。顺序即优先级：恢复纪元 → 暂停 → 账号名额 → 栈锁 → 状态序号 → 生产环境许可。
// 不属于栈的运行（模板校验）只看恢复纪元：它不碰云账号、栈与状态。
func (d *Dispatcher) Admit(c *Candidate) Admission {
	run := &c.Run
	if run.RecoveryEpoch != c.Control.RecoveryEpoch {
		return Admission{Skip: skipEpoch} // 由 core 撤销
	}
	if !provisioncontract.RunNeedsStack(run.Kind) {
		return Admission{}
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
//
// 云账号配置了临时凭据签发时，执行类运行的任务里不放写凭据的长期密钥：Assignment.Credential 带着签发入参返回，
// 由调用方在事务之外向云换取临时凭据后填入（事务里不做网络调用）。
func (d *Dispatcher) Build(c *Candidate, m *Materials, leaseToken string) (*Assignment, *Failure) {
	run := &c.Run
	fail := func(outcome, reason string) (*Assignment, *Failure) {
		return nil, &Failure{Outcome: outcome, Reason: reason}
	}
	if m.Template == nil {
		return fail(provisioncontract.OutcomeError, reasonTemplateMissing)
	}
	if !provisioncontract.RunNeedsStack(run.Kind) {
		return d.buildStackless(c, m.Template, leaseToken, fail)
	}
	if m.Revision == nil {
		return fail(provisioncontract.OutcomeError, reasonRevisionMissing)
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
		src := m.Sources[refs[i].SourceStackID]
		v, ok := referenceValue(&refs[i], src)
		if !ok && runReadsCloud(run.Kind) {
			v, ok = frozenReferenceValue(&refs[i], src)
		}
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

	// 只有会改动云上资源的运行拿写凭据。一份只动状态的计划（导入、移出、改地址）即使由执行类运行来执行，
	// 也只给只读凭据：计划文件里没有写云的动作，真要去写也会被云拒绝。
	writes := provisioncontract.RunWritesCloud(run.Kind) && (m.Plan == nil || !m.Plan.StateOnly)
	sealedEnv := c.Account.ReadEnv
	if writes {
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
	var cred *CredentialRequest
	if writes && len(c.Account.WriteSTS) > 0 {
		var f *Failure
		if cred, f = d.credentialRequest(run, c.Account.WriteSTS, env); f != nil {
			return nil, f
		}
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
		// 与执行器缺省值相同的并发度不必下发：节点只认 1 到 64 之间、且不等于缺省值的取值。
		Parallelism: d.parallelism,
		Revert:      run.Kind == provisioncontract.RunPlan && run.Revert,
	}
	// 豁免入库前已经校验过；这里再规范化一遍——有一条不合法就整组不下发（多报差异，不让任务失败）。
	if ws, err := provisioncontract.NormalizeWaivers(m.Waivers); err == nil {
		task.Waivers = ws
	}
	// 状态操作清单同理：不合法就整组不下发（计划里也就不会有导入 / 移出，core 落账时把清单项记为失败）。
	if ops, err := provisioncontract.NormalizeStateOps(m.StateOps); err == nil {
		task.Imports, task.Forgets = provisioncontract.SplitStateOps(ops)
	}
	out := &Assignment{Task: task, Credential: cred}
	if run.Kind != provisioncontract.RunApply {
		return out, nil
	}
	plan, f := d.taskPlan(run, m.Plan)
	if f != nil {
		return nil, f
	}
	task.Plan = plan
	return out, nil
}

// buildStackless 组装不属于栈的运行（模板校验）的任务：只有模板版本的文件与 provider 清单，没有变量、凭据、
// 跨栈引用与状态后端。节点对它做 init + validate，不读云、不写状态。
func (d *Dispatcher) buildStackless(c *Candidate, tv *TemplateVersion, leaseToken string, fail func(string, string) (*Assignment, *Failure)) (*Assignment, *Failure) {
	var files map[string]string
	var providers []string
	if decodeJSON(tv.Files, &files) != nil || decodeJSON(tv.Providers, &providers) != nil || len(files) == 0 {
		return fail(provisioncontract.OutcomeError, reasonTemplateBad)
	}
	if provisioncontract.FilesDigest(files) != tv.FilesSHA256 {
		return fail(provisioncontract.OutcomeError, reasonFilesDigest)
	}
	return &Assignment{Task: &provisioncontract.Task{
		RunID: c.Run.ID, LeaseToken: leaseToken, LeaseSeconds: int32(d.lease / time.Second), //nolint:gosec // 租约为分钟量级，不会溢出
		DeadlineSeconds: c.Run.TimeoutS, Kind: c.Run.Kind,
		Files: files, FilesSHA256: tv.FilesSHA256, Variables: map[string]json.RawMessage{}, Env: map[string]string{},
		AllowedProviders: providers,
	}}, nil
}

// credentialRequest 由签发配置与解密后的写凭据组出签发入参，并把长期密钥从 env 里拿掉（任务里不带它）。
// 配置读不出来、写凭据里没有那两个变量、运行所需的有效期超过角色的最大会话时长，都判为无法派发：
// 宁可不执行，也不把长期密钥当作退路下发，或签发一份会在运行中途过期的凭据。
func (d *Dispatcher) credentialRequest(run *QueuedRun, rawConfig []byte, env map[string]string) (*CredentialRequest, *Failure) {
	fail := func(reason string) (*CredentialRequest, *Failure) {
		return nil, &Failure{Outcome: provisioncontract.OutcomeError, Reason: reason}
	}
	var cfg provisioncontract.WriteSTS
	if decodeJSON(rawConfig, &cfg) != nil || cfg.Validate() != nil {
		return fail(reasonSTSBad)
	}
	names, ok := provisioncontract.STSEnvNames(cfg.Kind)
	if !ok {
		return fail(reasonSTSBad)
	}
	keyID, secret := env[names.KeyID], env[names.Secret]
	if keyID == "" || secret == "" {
		return fail(reasonSTSKeyMissing)
	}
	duration, ok := provisioncontract.STSDuration(int64(run.TimeoutS)+int64(d.stopGrace/time.Second), cfg.MaxDurationSeconds)
	if !ok {
		return fail(reasonSTSTooShort)
	}
	delete(env, names.KeyID)
	delete(env, names.Secret)
	delete(env, names.Token)
	return &CredentialRequest{
		Config: cfg, KeyID: keyID, Secret: secret, DurationSeconds: duration,
		SessionName: provisioncontract.STSSessionName(run.ID),
	}, nil
}

// taskPlan 核对并取出执行类运行要执行的计划：计划须处于执行中、由这次运行执行、恢复纪元未变，计划文件须
// 解得开且摘要相符。
func (d *Dispatcher) taskPlan(run *QueuedRun, p *PlanMaterial) (*provisioncontract.TaskPlan, *Failure) {
	switch {
	case p == nil:
		return nil, &Failure{Outcome: provisioncontract.OutcomeStale, Reason: reasonPlanMissing}
	case p.Corrupt:
		return nil, &Failure{Outcome: provisioncontract.OutcomeError, Reason: reasonPlanCorrupt}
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
		DriftDigest: strings.TrimSpace(p.DriftDigest),
	}, nil
}

// runReadsCloud 只读核对与状态同步：只读云上资源、不改它，拿到的取值是当初创建这些资源时固化的那一份。
func runReadsCloud(kind string) bool {
	return kind == provisioncontract.RunCheck || kind == provisioncontract.RunSync
}

// referenceValue 取一条跨栈引用此刻的值：下层栈的状态序号须与修订记下的一致，输出须存在、非敏感，
// 值的摘要须与修订记下的一致。任何一项不符返回 ok = false（计划作废，重新计划时取新值）。
func referenceValue(snap *provisioncontract.ReferenceSnapshot, src *SourceState) (json.RawMessage, bool) {
	if src == nil || src.StateSerial != snap.StateSerial {
		return nil, false
	}
	return outputValue(snap, src.Outputs)
}

// frozenReferenceValue 取修订固化这条引用时那一版状态里的值：下层栈的输出在那之后变过，只读核对 / 状态同步照样
// 能做——它们本来就是对照「已创建的资源」，用的应当是当初的取值。不这样的话，带着过期引用的栈永远核对通不过，
// 恢复之后卡在「需要核对」里出不来（那时只允许只读核对）。摘要仍须与修订记下的一致；那一版状态读不到返回 false。
func frozenReferenceValue(snap *provisioncontract.ReferenceSnapshot, src *SourceState) (json.RawMessage, bool) {
	if src == nil || src.FrozenSerial != snap.StateSerial {
		return nil, false
	}
	return outputValue(snap, src.FrozenOutputs)
}

// outputValue 从一份状态版本的输出里取修订记下的那个输出，核对摘要。
func outputValue(snap *provisioncontract.ReferenceSnapshot, raw []byte) (json.RawMessage, bool) {
	if raw == nil {
		return nil, false
	}
	var outputs map[string]provisioncontract.StateOutput
	if decodeJSON(raw, &outputs) != nil {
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
	// Parallelism 单次运行内执行器对云接口的并发度；超出 1 到 64 的取值视为未配置（沿用执行器缺省）。
	Parallelism int32
	// IssueBackoff 签发遇到暂时性错误时两次尝试之间的等待；nil 取缺省（300ms、1s）。测试用。
	IssueBackoff []time.Duration
}

// RunnerUsecase 执行节点协议的用例：鉴权、心跳、领取、上报、结束。无跨请求状态，可多实例并发。
type RunnerUsecase struct {
	runners      RunnerRepo
	queue        DispatchRepo
	progress     ProgressRepo
	cipher       Cipher
	obs          Observer
	log          *slog.Logger
	lease        time.Duration
	stopGrace    time.Duration
	dispatcher   *Dispatcher
	issuer       CredentialIssuer
	issueBackoff []time.Duration
	// knownRunners 「节点存在」的正向缓存（kit/throttle.Known），给协议监听的认证失败窗口按节点分桶用；
	// 只是缓存，不承担正确性。
	knownRunners *throttle.Known
}

// RunnerDeps RunnerUsecase 的依赖（wire.Struct 填充）。Issuer 可选：nil = 本实例不能签发临时凭据，
// 配置了签发的云账号上的执行类运行会被置为失败（不退回长期密钥）；其余必填。
type RunnerDeps struct {
	Runners  RunnerRepo
	Queue    DispatchRepo
	Progress ProgressRepo
	Cipher   Cipher
	Issuer   CredentialIssuer
	Obs      Observer
	Logger   *slog.Logger
}

// NewRunnerUsecase new a RunnerUsecase（租约与收尾宽限取缺省值，WithOptions 覆盖）。
func NewRunnerUsecase(d RunnerDeps) *RunnerUsecase {
	uc := &RunnerUsecase{
		runners: d.Runners, queue: d.Queue, progress: d.Progress, cipher: d.Cipher, issuer: d.Issuer, obs: d.Obs, log: d.Logger,
		knownRunners: throttle.NewKnown(throttle.KnownOptions{NegativeTTL: knownRunnerNegativeTTL}),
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
	parallelism := o.Parallelism
	if parallelism < 1 || parallelism > maxParallelism {
		parallelism = 0 // 未配置或越界：沿用执行器缺省
	}
	uc.dispatcher = NewDispatcher(uc.cipher, uc.lease, uc.stopGrace, parallelism)
	uc.issueBackoff = o.IssueBackoff
	if uc.issueBackoff == nil {
		uc.issueBackoff = defaultIssueBackoff
	}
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
	if r.Draining || r.Contract < provisioncontract.ContractVersion2 {
		// 契约版本低于 2 的节点不认识豁免与回滚，什么也不派给它；契约 2 的节点照常领取不依赖新能力的运行，
		// 需要契约 3 的运行（模板校验、迁出、带导入 / 移出清单的计划）只派给升级过的节点。
		return nil, nil
	}
	var skip []string
	for range maxClaimAttempts {
		token, err := newLeaseToken()
		if err != nil {
			return nil, err
		}
		res, err := uc.queue.ClaimNext(ctx, ClaimInput{
			RunnerID: r.ID, LeaseToken: token, Lease: uc.lease, StopGrace: uc.stopGrace, Skip: skip, Contract: r.Contract,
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
			if res.Credential != nil {
				if !uc.attachCredential(ctx, r, &res) {
					// 已置为失败（或留给租约清扫）：这一条不下发，本次请求到此为止，节点下一轮再来。
					uc.obs.AddRuns(ctx, EventDispatchFailed, 1)
					return nil, nil
				}
			}
			uc.obs.AddRuns(ctx, EventDispatched, 1)
			uc.log.InfoContext(ctx, "run dispatched", "run_id", res.RunID, "runner_id", r.ID, "kind", res.Task.Kind,
				"fence_token", res.Task.FenceToken, "temporary_credential", res.Credential != nil)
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

// knownRunnerNegativeTTL 「节点不存在」结论的缓存时长：伪造节点 ID 刷认证失败时，每个 ID 在这段时间内只查一次库；
// 新登记的节点最多晚这么久才按自己的桶计认证失败（不影响认证本身）。
const knownRunnerNegativeTTL = 10 * time.Second

// defaultIssueBackoff 签发遇到暂时性错误时的等待：共三次尝试。
var defaultIssueBackoff = []time.Duration{300 * time.Millisecond, time.Second}

// attachCredential 为已置为执行中的执行类运行换取临时凭据并填进任务；成功返回 true。
//
// 这一步在领取事务之外：事务里不做网络调用。凭据的到期时刻已经随「置为执行中」写进运行行（数据库时钟），
// 所以无论这里在哪一步出事，节点失联后栈的围栏期都覆盖得到。换不到凭据时任务还没有离开引擎，
// 把运行直接置为失败（未改动云上资源），不退回长期密钥，也不留给节点去跑一个注定鉴权失败的执行。
// 落账用不随请求取消的 ctx：节点断开连接不应让这条运行悬在「执行中」直到租约到期。
func (uc *RunnerUsecase) attachCredential(ctx context.Context, r *Runner, res *ClaimResult) bool {
	req := res.Credential
	res.Credential = &CredentialRequest{Config: req.Config, DurationSeconds: req.DurationSeconds, SessionName: req.SessionName}
	masker := secretmask.New(req.KeyID, req.Secret)
	cred, err := uc.issue(ctx, *req)
	if err == nil {
		// 签发可能花了好几秒（含重试）：下发前复核这条运行还归本节点（没有被撤销、清扫或别处落账）。丢了就不下发，
		// 签出的凭据到期自灭；运行本身已由别处处置，这里不再改它。
		if cur, perr := uc.progress.Peek(ctx, res.RunID); perr != nil ||
			cur.Status != provisioncontract.RunRunning || !holdsLease(cur, r.ID, res.Task.LeaseToken) {
			uc.log.WarnContext(ctx, "run lease lost while issuing the temporary credential, task not handed out",
				"run_id", res.RunID, "runner_id", r.ID, "status", cur.Status, "error", perr)
			return false
		}
		names, _ := provisioncontract.STSEnvNames(req.Config.Kind)
		if res.Task.Env == nil {
			res.Task.Env = map[string]string{}
		}
		res.Task.Env[names.KeyID], res.Task.Env[names.Secret], res.Task.Env[names.Token] = cred.KeyID, cred.Secret, cred.Token
		return true
	}
	detail := masker.Mask(err.Error())
	uc.log.ErrorContext(ctx, "temporary credential not issued, run marked failed", "run_id", res.RunID, "runner_id", r.ID,
		"sts_kind", req.Config.Kind, "rejected", errors.Is(err, ErrCredentialRejected), "error", detail)
	settleCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), settleTimeout) // 后台收尾：不随请求取消
	defer cancel()
	reason := column(reasonSTSFailed+"："+detail, provisioncontract.MaxErrorLen)
	ferr := uc.progress.Finish(settleCtx, res.RunID, func(cur RunState) (*FinishMutation, error) {
		if cur.Status != provisioncontract.RunRunning || !holdsLease(cur, r.ID, res.Task.LeaseToken) {
			return nil, nil // 已被别处落账（撤销、清扫）：不覆盖
		}
		return &FinishMutation{Status: provisioncontract.RunFailed, Outcome: provisioncontract.OutcomeError, Error: reason}, nil
	})
	if ferr != nil {
		// 落账也失败：运行留在「执行中」，没有节点在跑它，租约到期后由清扫判为结果未知。
		uc.log.ErrorContext(settleCtx, "mark run failed after credential failure", "run_id", res.RunID, "error", ferr)
	}
	return false
}

// issue 调签发接口：云明确拒绝的不重试，暂时性错误按 issueBackoff 重试，总时限 issueTimeout。
func (uc *RunnerUsecase) issue(ctx context.Context, req CredentialRequest) (TempCredential, error) {
	if uc.issuer == nil {
		return TempCredential{}, errors.New("this engine instance has no temporary credential issuer configured")
	}
	ctx, cancel := context.WithTimeout(ctx, issueTimeout)
	defer cancel()
	var last error
	for attempt := 0; ; attempt++ {
		cred, err := uc.issuer.Issue(ctx, req)
		if err == nil {
			if verr := validTempCredential(cred); verr != nil {
				return TempCredential{}, verr
			}
			return cred, nil
		}
		last = err
		if errors.Is(err, ErrCredentialRejected) || attempt >= len(uc.issueBackoff) {
			return TempCredential{}, last
		}
		select {
		case <-ctx.Done():
			return TempCredential{}, fmt.Errorf("%w (gave up: %w)", last, ctx.Err())
		case <-time.After(uc.issueBackoff[attempt]):
		}
	}
}

// maxTempCredentialLen 临时凭据单个字段的长度上限（会话令牌通常一两千字节）。
const maxTempCredentialLen = 8192

// validTempCredential 云的应答一律当作不可信：三个字段都要有，长度在限内，不含控制字符（它们会进环境变量）。
func validTempCredential(c TempCredential) error {
	for _, v := range []string{c.KeyID, c.Secret, c.Token} {
		if v == "" || len(v) > maxTempCredentialLen || strings.ContainsFunc(v, func(r rune) bool { return r < 0x20 || r == 0x7f }) {
			return fmt.Errorf("%w: the response does not carry a usable credential", ErrCredentialRejected)
		}
	}
	return nil
}
