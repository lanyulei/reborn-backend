package biz

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"

	"github.com/lanyulei/reborn/backend/kit/idgen"
	"github.com/lanyulei/reborn/backend/kit/provisioncontract"
	"github.com/lanyulei/reborn/backend/provision/internal/pkg/tfstate"
)

const (
	// adoptBatch 一轮至多处理多少份已批准采纳的未采纳状态（处理满即连续执行）。
	adoptBatch = 20
	// adoptMaxFailures 一轮里采纳出错（不是「判定为采纳失败」，而是落库本身出错）这么多份即收手：多半是系统性故障。
	adoptMaxFailures = 3
	// MaxPendingPerRun 一次运行至多留多少份内容不同的未采纳状态。正常情况只有一两份（执行器留下的最终状态、
	// 转发口记下的最后一次失败写入）；不设上限的话，出错或被攻陷的节点可以在接收期内无限上传。
	MaxPendingPerRun = 5
	// maxPendingReasonLen provision_pending_state.reason 的列宽。
	maxPendingReasonLen = 255
)

// 未采纳状态入库时记下的原因。
const (
	pendingReasonUploaded    = "节点在状态写入失败或租约失效后取回的最终状态，未经状态后端核对"
	pendingReasonUnparsable  = "节点取回的最终状态无法解析："
	adoptFailUnreadable      = "内容读不出来：解密失败或摘要不符"
	adoptFailUnparsable      = "状态文件无法解析"
	adoptFailCurrentMissing  = "栈的当前状态版本读不到，无法核对序号"
	adoptFailLineage         = "谱系标识与栈登记的不一致：这不是这个栈的状态"
	adoptFailSerial          = "状态文件内的序号不大于栈当前的状态版本：它比当前状态旧"
	stateRejectKind          = "this kind of run must not write state"
	stateRejectLineage       = "lineage does not match the stack"
	stateRejectSerial        = "serial is not greater than the current state version"
	stateRejectEmpty         = "empty state"
	stateRejectTooLarge      = "state exceeds the size limit"
	errCurrentVersionMissing = "current state version is missing"
)

// StateRef 状态后端请求携带的三个头：运行、领取令牌、围栏令牌。
type StateRef struct {
	RunID      string
	LeaseToken string
	Fence      int64
}

// StateUsecase 状态后端：读、写、未采纳状态的入库与采纳。无跨请求状态，可多实例并发。
//
// 三条不变式（设计 7.1）：
//  1. 读不到绝不当空：只有栈的状态序号为零才应答「没有状态」；版本缺失、解密失败、摘要不符一律是错误。
//     执行器把「没有状态」理解为全新的栈，会计划把全部资源再建一遍。
//  2. 身份不变、序号只增：谱系标识在第一次写入时登记，之后必须一致；文件内的序号必须大于上一版本。
//  3. 资源集合可由计划解释（provisioncontract.CheckStateDelta）。
type StateUsecase struct {
	states  StateRepo
	plans   PlanRepo
	pending PendingRepo
	cipher  Cipher
	obs     Observer
	log     *slog.Logger
}

// NewStateUsecase new a StateUsecase.
func NewStateUsecase(states StateRepo, plans PlanRepo, pending PendingRepo, cipher Cipher, obs Observer, logger *slog.Logger) *StateUsecase {
	return &StateUsecase{states: states, plans: plans, pending: pending, cipher: cipher, obs: obs, log: logger}
}

// validateRef 校验三个头的形态。
func validateRef(ref StateRef) error {
	if err := validateLease(ref.RunID, ref.LeaseToken); err != nil {
		return err
	}
	if ref.Fence <= 0 {
		return fmt.Errorf("%w: fence token", ErrInvalidRequest)
	}
	return nil
}

// holdsStateLock 报告请求方此刻是否有权读写这个栈的状态：运行在执行中、领取令牌与节点相符，
// 且栈锁在这次运行手里、围栏令牌是当前值、锁的租约未过期。
func holdsStateLock(sc *StateContext, runnerID string, ref StateRef) bool {
	return sc.RunStatus == provisioncontract.RunRunning &&
		leaseMatches(sc.LeaseToken, sc.RunnerID, runnerID, ref.LeaseToken) &&
		sc.LockRunID == ref.RunID && sc.LockToken == ref.Fence && sc.LockLive
}

// snapshot 读运行与栈的现状并核对锁；不持锁返回 ErrLeaseLost。
func (uc *StateUsecase) snapshot(ctx context.Context, r *Runner, ref StateRef) (*StateContext, error) {
	if err := validateRef(ref); err != nil {
		return nil, err
	}
	sc, err := uc.states.Snapshot(ctx, ref.RunID)
	if errors.Is(err, ErrNotFound) {
		return nil, ErrLeaseLost
	}
	if err != nil {
		return nil, fmt.Errorf("read state context: %w", err)
	}
	if !holdsStateLock(sc, r.ID, ref) {
		return nil, ErrLeaseLost
	}
	return sc, nil
}

// Read 读栈的当前状态。empty 为真 = 栈从未写过状态（只有状态序号为零时）；其余任何读不出来的情形都是错误。
func (uc *StateUsecase) Read(ctx context.Context, r *Runner, ref StateRef) (raw []byte, empty bool, err error) {
	defer func() {
		result := resultOf(err)
		if err == nil && empty {
			result = ResultEmpty
		}
		uc.obs.ObserveCall(ctx, OpStateRead, result)
	}()
	sc, err := uc.snapshot(ctx, r, ref)
	if err != nil {
		return nil, false, err
	}
	if sc.StateSerial == 0 {
		return nil, true, nil
	}
	raw, err = uc.readVersion(ctx, sc.StackID, sc.StateSerial)
	if err != nil {
		return nil, false, err
	}
	return raw, false, nil
}

// readVersion 取出并解开栈的一个状态版本；读不到、解不开、摘要不符都是错误。
func (uc *StateUsecase) readVersion(ctx context.Context, stackID string, serial int64) ([]byte, error) {
	blob, err := uc.states.Version(ctx, stackID, serial)
	if err != nil {
		return nil, fmt.Errorf("read state version %d of stack %s: %w", serial, stackID, err)
	}
	raw, err := openBlob(uc.cipher, blob.Content, blob.SHA256, provisioncontract.MaxStateBytes)
	if err != nil {
		return nil, fmt.Errorf("open state version %d of stack %s: %w", serial, stackID, err)
	}
	return raw, nil
}

// Write 写入一份新状态。依次核对：持锁（否则 ErrLeaseLost）→ 运行类型允许写状态 → 能解析 → 谱系 →
// 与当前版本同内容（幂等，直接成功）→ 序号只增 → 资源集合的变化可由计划解释；任何一项不符返回 ErrStateRejected。
// 通过后在事务里锁栈行复核锁与序号并追加版本（StateRepo.Commit）；与另一次写入撞上返回 ErrStateConflict（可重试）。
func (uc *StateUsecase) Write(ctx context.Context, r *Runner, ref StateRef, raw []byte) (err error) {
	defer func() {
		uc.obs.ObserveCall(ctx, OpStateWrite, resultOf(err))
		if errors.Is(err, ErrStateRejected) {
			uc.obs.AddRuns(ctx, EventStateRejected, 1)
			uc.log.WarnContext(ctx, "state write rejected", "run_id", ref.RunID, "runner_id", r.ID, "reason", err.Error())
		}
	}()
	sc, err := uc.snapshot(ctx, r, ref)
	if err != nil {
		return err
	}
	if !provisioncontract.RunWritesState(sc.Kind) {
		return fmt.Errorf("%w: %s", ErrStateRejected, stateRejectKind)
	}
	st, sum, err := parseState(raw)
	if err != nil {
		return err
	}
	same, err := checkStateIdentity(sc, st, sum)
	if err != nil || same {
		return err
	}
	base, err := uc.baseAddresses(ctx, sc)
	if err != nil {
		return err
	}
	cs, err := uc.runChangeSet(ctx, sc)
	if err != nil {
		return err
	}
	if err := provisioncontract.CheckStateDelta(sc.Kind, base, st.Addresses(), cs); err != nil {
		return fmt.Errorf("%w: %s", ErrStateRejected, cleanText(err.Error()))
	}
	v, err := newVersion(uc.cipher, st, raw, sum)
	if err != nil {
		return err
	}
	if err := uc.states.Commit(ctx, StateCommit{
		StackID: sc.StackID, RunID: ref.RunID, Fence: ref.Fence, ExpectSerial: sc.StateSerial, Version: *v,
	}); err != nil {
		if errors.Is(err, ErrLeaseLost) || errors.Is(err, ErrStateConflict) {
			return err
		}
		return fmt.Errorf("commit state version: %w", err)
	}
	uc.obs.AddRuns(ctx, EventStateWritten, 1)
	uc.log.InfoContext(ctx, "state version written", "run_id", ref.RunID, "stack_id", sc.StackID,
		"serial", sc.StateSerial+1, "executor_serial", st.Serial, "resources", len(st.Instances))
	return nil
}

// parseState 解析状态文件并算出摘要；空、超限、无法解析返回 ErrStateRejected。
func parseState(raw []byte) (*tfstate.State, string, error) {
	switch {
	case len(raw) == 0:
		return nil, "", fmt.Errorf("%w: %s", ErrStateRejected, stateRejectEmpty)
	case len(raw) > provisioncontract.MaxStateBytes:
		return nil, "", fmt.Errorf("%w: %s", ErrStateRejected, stateRejectTooLarge)
	}
	st, err := tfstate.Parse(raw)
	if err != nil {
		return nil, "", fmt.Errorf("%w: %s", ErrStateRejected, err.Error())
	}
	return st, sha256Hex(raw), nil
}

// checkStateIdentity 核对第二条不变式（身份不变、序号只增）。same 为真 = 内容与当前版本完全相同，
// 是重复写入，不再追加版本。栈已有状态而当前版本读不到时返回普通错误（不是拒绝）：无从核对，按引擎故障处理。
func checkStateIdentity(sc *StateContext, st *tfstate.State, sum string) (same bool, err error) {
	if sc.Lineage != "" && st.Lineage != sc.Lineage {
		return false, fmt.Errorf("%w: %s", ErrStateRejected, stateRejectLineage)
	}
	if sc.StateSerial == 0 {
		return false, nil
	}
	if sc.Current == nil {
		return false, errors.New(errCurrentVersionMissing)
	}
	if strings.TrimSpace(sc.Current.SHA256) == sum {
		return true, nil
	}
	if st.Serial <= sc.Current.ExecutorSerial {
		return false, fmt.Errorf("%w: %s", ErrStateRejected, stateRejectSerial)
	}
	return false, nil
}

// baseAddresses 运行开始时状态里的资源地址：序号为 run.base_serial 的那个状态版本（零 = 没有资源）。
// 基线版本读不出来是错误而不是「没有资源」——否则任何资源都成了「凭空出现」或可以随意消失。
func (uc *StateUsecase) baseAddresses(ctx context.Context, sc *StateContext) ([]string, error) {
	if sc.BaseSerial == 0 {
		return nil, nil
	}
	raw, err := uc.readVersion(ctx, sc.StackID, sc.BaseSerial)
	if err != nil {
		return nil, err
	}
	st, err := tfstate.Parse(raw)
	if err != nil {
		return nil, fmt.Errorf("parse base state version %d of stack %s: %w", sc.BaseSerial, sc.StackID, err)
	}
	return st.Addresses(), nil
}

// runChangeSet 执行类运行所执行的计划的变更集；状态跟随实际没有计划，返回 nil。
func (uc *StateUsecase) runChangeSet(ctx context.Context, sc *StateContext) (*provisioncontract.ChangeSet, error) {
	if sc.Kind != provisioncontract.RunApply {
		return nil, nil
	}
	if sc.PlanID == "" {
		return nil, errors.New("apply run has no plan")
	}
	raw, err := uc.plans.ChangeSet(ctx, sc.PlanID)
	if err != nil {
		return nil, fmt.Errorf("read change set of plan %s: %w", sc.PlanID, err)
	}
	var cs provisioncontract.ChangeSet
	if err := decodeJSON(raw, &cs); err != nil {
		return nil, fmt.Errorf("decode change set of plan %s: %w", sc.PlanID, err)
	}
	return &cs, nil
}

// newVersion 把解析过的状态整理成要落库的版本：压缩加密内容、输出值（敏感的不带值）、资源清单。
func newVersion(c Cipher, st *tfstate.State, raw []byte, sum string) (*NewVersion, error) {
	id, err := idgen.NewID()
	if err != nil {
		return nil, fmt.Errorf("generate state version id: %w", err)
	}
	blob, err := sealBlob(c, raw)
	if err != nil {
		return nil, fmt.Errorf("seal state: %w", err)
	}
	outputs := make(map[string]provisioncontract.StateOutput, len(st.Outputs))
	for name, o := range st.Outputs {
		out := provisioncontract.StateOutput{Sensitive: o.Sensitive}
		// 含 NUL 的值落不进 jsonb：不存值（引用它的上层栈会被判为引用已变化，而不是让整份状态写不进去）。
		if !o.Sensitive && !hasNULEscape(o.Value) {
			out.Value = o.Value
		}
		outputs[cleanText(name)] = out
	}
	outJSON, err := json.Marshal(outputs)
	if err != nil {
		return nil, fmt.Errorf("encode state outputs: %w", err)
	}
	v := &NewVersion{
		ID: id, ExecutorSerial: st.Serial, Lineage: st.Lineage, SHA256: sum, Size: blob.Size,
		Outputs: outJSON, Content: blob.Content, Resources: make([]StateResource, len(st.Instances)),
	}
	for i := range st.Instances {
		in := &st.Instances[i]
		v.Resources[i] = StateResource{Address: in.Address, Type: in.Type, Provider: in.Provider, ExternalID: in.ExternalID, DependsOn: in.DependsOn}
	}
	return v, nil
}

// SavePending 入库一份未采纳状态：状态写入失败或被拒、租约已失效之后，节点从工作目录取回的最终状态不能丢。
// 只要运行存在、领取令牌与节点相符且仍在接收期内就收下，不看运行状态与栈锁；解析不了的也收下并记明原因，
// 由人审核。同一运行重复上传同一内容是空操作。
func (uc *StateUsecase) SavePending(ctx context.Context, r *Runner, ref StateRef, raw []byte) (err error) {
	defer func() { uc.obs.ObserveCall(ctx, OpPendingState, resultOf(err)) }()
	if err := validateLease(ref.RunID, ref.LeaseToken); err != nil {
		return err
	}
	if len(raw) == 0 || len(raw) > provisioncontract.MaxStateBytes {
		return fmt.Errorf("%w: state must be 1..%d bytes", ErrInvalidRequest, provisioncontract.MaxStateBytes)
	}
	run, err := uc.pending.PendingRun(ctx, ref.RunID)
	if errors.Is(err, ErrNotFound) {
		return ErrLeaseLost
	}
	if err != nil {
		return fmt.Errorf("read run: %w", err)
	}
	if !leaseMatches(run.LeaseToken, run.RunnerID, r.ID, ref.LeaseToken) || !run.Open {
		return ErrLeaseLost
	}
	id, err := idgen.NewID()
	if err != nil {
		return fmt.Errorf("generate pending state id: %w", err)
	}
	blob, err := sealBlob(uc.cipher, raw)
	if err != nil {
		return fmt.Errorf("seal pending state: %w", err)
	}
	p := PendingState{
		ID: id, StackID: run.StackID, RunID: ref.RunID, Reason: pendingReasonUploaded,
		SHA256: blob.SHA256, Size: blob.Size, Content: blob.Content,
	}
	if st, perr := tfstate.Parse(raw); perr != nil {
		p.Reason = column(pendingReasonUnparsable+perr.Error(), maxPendingReasonLen)
	} else {
		p.Lineage, p.ExecutorSerial, p.ResourceCount = st.Lineage, st.Serial, int32(min(len(st.Instances), 1<<30))
	}
	if err := uc.pending.SavePending(ctx, p, MaxPendingPerRun); err != nil {
		return fmt.Errorf("save pending state: %w", err)
	}
	uc.obs.AddRuns(ctx, EventPendingSaved, 1)
	uc.log.WarnContext(ctx, "pending state saved for review", "run_id", ref.RunID, "stack_id", run.StackID, "runner_id", r.ID, "size", blob.Size)
	return nil
}

// AdoptApproved 把人已批准采纳的未采纳状态写入为新的状态版本，返回处理的份数。每份一个事务
// （PendingRepo.AdoptNext）：栈此刻没有锁也没有在途运行才处理；谱系或序号对不上的标为采纳失败并记明原因。
// 不做资源集合核对——它本来就是「计划解释不了」才走到人工审核的。多实例并发安全：SKIP LOCKED 取行，栈行锁串行化写入。
func (uc *StateUsecase) AdoptApproved(ctx context.Context) (int, error) {
	var skip []string
	n, failures := 0, 0
	for range adoptBatch {
		var decided *AdoptDecision
		id, found, err := uc.pending.AdoptNext(ctx, skip, func(a Adoption) (AdoptDecision, error) {
			d, err := uc.decideAdoption(a)
			if err == nil {
				decided = &d
			}
			return d, err
		})
		if err != nil {
			// 没选到行就出错（查询本身失败），或一轮里接连出错：收手，下一轮再来。否则只跳过这一份——
			// 一份必然写不进去的未采纳状态不能把后面所有栈的采纳都堵住。
			if failures++; id == "" || failures >= adoptMaxFailures {
				return n, fmt.Errorf("adopt pending state: %w", err)
			}
			uc.log.ErrorContext(ctx, "adopting a pending state failed, skipping it this round", "pending_state_id", id, "error", err)
			skip = append(skip, id)
			continue
		}
		if !found {
			break
		}
		skip = append(skip, id) // 本轮不再看它（含栈刚好又被占用、这次没处理的）
		if decided == nil {
			continue
		}
		n++
		if decided.Fail != "" {
			uc.obs.AddRuns(ctx, EventPendingFailed, 1)
			uc.log.WarnContext(ctx, "pending state adoption failed", "pending_state_id", id, "reason", decided.Fail)
			continue
		}
		uc.obs.AddRuns(ctx, EventPendingAdopted, 1)
		uc.log.InfoContext(ctx, "pending state adopted", "pending_state_id", id, "new_version", decided.Version != nil)
	}
	return n, nil
}

// decideAdoption 采纳判定（纯计算）：内容解得开、能解析、谱系与栈一致（栈尚未登记谱系时接受）、
// 文件内的序号大于当前版本。与当前版本同内容的只标为已采纳，不再追加版本。
func (uc *StateUsecase) decideAdoption(a Adoption) (AdoptDecision, error) {
	raw, err := openBlob(uc.cipher, a.Content, a.SHA256, provisioncontract.MaxStateBytes)
	if err != nil {
		return AdoptDecision{Fail: adoptFailUnreadable}, nil
	}
	st, err := tfstate.Parse(raw)
	if err != nil {
		return AdoptDecision{Fail: adoptFailUnparsable}, nil
	}
	sum := strings.TrimSpace(a.SHA256)
	same, err := checkStateIdentity(&StateContext{StateSerial: a.StateSerial, Lineage: a.Lineage, Current: a.Current}, st, sum)
	switch {
	case err == nil && same:
		return AdoptDecision{}, nil
	case err == nil:
	case !errors.Is(err, ErrStateRejected):
		return AdoptDecision{Fail: adoptFailCurrentMissing}, nil
	case a.Lineage != "" && st.Lineage != a.Lineage:
		return AdoptDecision{Fail: adoptFailLineage}, nil
	default:
		return AdoptDecision{Fail: adoptFailSerial}, nil
	}
	v, err := newVersion(uc.cipher, st, raw, sum)
	if err != nil {
		return AdoptDecision{}, err
	}
	return AdoptDecision{Version: v}, nil
}
