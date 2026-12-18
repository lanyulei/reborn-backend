package biz

import (
	"context"
	"encoding/json"
	"maps"
	"slices"
	"time"

	"github.com/lanyulei/reborn/backend/kit/paging"
	pc "github.com/lanyulei/reborn/backend/kit/provisioncontract"
	"github.com/lanyulei/reborn/backend/kit/txrun"
	"github.com/lanyulei/reborn/backend/kit/workq"
)

// ---------------------------------------------------------------------------
// 漂移项：一处带外变更。三个来源——只读核对读到的差异、云操作审计日志里受管资源上的外部写操作、孤儿资源。
//
// 与栈状态的关系：
//   - 属性差异（attribute）跟着核对结果走：每次核对读到的差异整组覆盖栈上待处理的属性差异项，读不到的置为已消失；
//   - 外部写操作与确认的孤儿资源（下称「确认项」）必须由人处理：只要还有待处理的确认项，栈就保持「漂移待处理」，
//     即使核对没有读到差异（provider 不一定跟踪被改的那个属性）；
//   - 疑似项只提示，不锁定栈。
// ---------------------------------------------------------------------------

// Drift 一条漂移项。
type Drift struct {
	ID, StackID, StackName          string
	Kind, Source, Certainty, Status string
	// Fingerprint 栈内的去重键（一个栈上同一个键至多一条待处理）。
	Fingerprint                               string
	Address, ResourceType, ExternalID, Action string
	// Attributes 被改动的顶层属性名（属性差异且 Action = update）。
	Attributes []string
	// Detail 补充信息（外部写操作与孤儿资源是审计事件的摘要）；JSON 对象。
	Detail    json.RawMessage
	RunID     string
	SeenCount int32
	FirstTime time.Time
	LastTime  time.Time
	// Resolution 处理方式（pc.Resolve*）；未处理或自行消失为空。
	Resolution, ResolutionID, ResolveUser, ResolveNote string
	ResolveTime                                        *time.Time
	// AdoptValues 属性差异项：采纳时要写回的变量取值（变量名 → JSON 值）；AdoptBlocker 为什么写不回去
	// （空 = 能写回，或只需更新状态）。见 adopt.go。
	AdoptValues  map[string]json.RawMessage
	AdoptBlocker string
	// ProjectID 所属栈归属的交付项目：数据范围判定用。
	ProjectID string
}

// Blocking 这条漂移项是否使栈保持「漂移待处理」：待处理的确认项，且不是核对读到的属性差异（那由核对结果决定）。
func (d *Drift) Blocking() bool {
	return d.Status == pc.DriftOpen && d.Certainty == pc.CertaintyConfirmed && d.Kind != pc.DriftAttribute
}

// DriftFilter 漂移项列表的筛选条件。
type DriftFilter struct {
	StackID, Status, Kind string
	Visibility
	Page, PageSize int64
}

// DriftSeen 一次发现：写成（或并进）栈上一条待处理的漂移项。
type DriftSeen struct {
	Kind, Source, Certainty                                string
	Fingerprint, Address, ResourceType, ExternalID, Action string
	Attributes                                             []string
	Detail                                                 json.RawMessage
	// AdoptValues / AdoptBlocker 属性差异项采纳时的写回取值与写不回去的原因（adopt.go）。
	AdoptValues  map[string]json.RawMessage
	AdoptBlocker string
}

// DriftSelect 选中栈上的哪些待处理漂移项。各条件取交集；全部为空 = 栈上全部待处理的漂移项。
type DriftSelect struct {
	// Kinds 只选这些种类；Sources 只选这些发现来源。
	Kinds, Sources []string
	// IDs 只选这些漂移项。
	IDs []string
	// ExceptFingerprints 去重键在这里面的不选（核对读到了的那些）。
	ExceptFingerprints []string
	// WithWrites 另外选中外部写操作项里，云上标识与栈上待处理的属性差异项相同的那些：采纳 / 回滚处理的是同一处改动。
	WithWrites bool
}

// DriftClose 把漂移项置为哪个结束状态。
type DriftClose struct {
	// Status pc.DriftResolved / DriftWaived / DriftClosed / DriftCleared。
	Status string
	// Resolution 处理方式；自行消失为空。
	Resolution, ResolutionID, User, Note string
}

// DriftCounts 栈上待处理漂移项的计数。
type DriftCounts struct {
	// Attribute 核对读到的属性差异；Blocking 确认的外部写操作与孤儿资源；Suspected 疑似项。
	Attribute, Blocking, Suspected int32
}

// DriftRepo 漂移项仓储。
type DriftRepo interface {
	List(ctx context.Context, f DriftFilter) ([]*Drift, int64, error)
	// ByIDs 栈上的这些漂移项（不存在的不在结果里）。
	ByIDs(ctx context.Context, stackID string, ids []string) ([]*Drift, error)
	// OpenIDs 栈上待处理的某一种漂移项的标识，至多 limit 个（旧的在前）。
	OpenIDs(ctx context.Context, stackID, kind string, limit int) ([]string, error)
	// Upsert 整批写入发现：栈上已有同一个去重键的待处理项时并进去（发现次数加一、刷新内容与最近发现时间），
	// 否则新建。调用方已持有栈行锁。runID 可空。返回新建的条数。
	Upsert(ctx context.Context, tx txrun.Tx, stackID, runID string, items []DriftSeen) (int64, error)
	// Close 把选中的待处理漂移项置为结束状态；返回生效的条数。
	Close(ctx context.Context, tx txrun.Tx, stackID string, sel DriftSelect, c DriftClose) (int64, error)
	// Counts 栈上待处理漂移项的计数。
	Counts(ctx context.Context, stackID string) (DriftCounts, error)
}

// Resolution 一份漂移处理申请。
type Resolution struct {
	ID, StackID, StackName string
	Kind, Status           string
	// DriftIDs 申请处理的漂移项；Waivers 豁免申请要登记的豁免。
	DriftIDs               []string
	Waivers                []pc.Waiver
	Reason, FailReason     string
	RequestUser            string
	ReviewUser, ReviewNote string
	ReviewTime             *time.Time
	// RunID 执行这次处理的运行；PlanID 回滚引出的计划。
	RunID, PlanID string
	// Variables 采纳申请批准后随状态同步成功一起写回的变量取值；RevisionID 写回生成的新修订（没有写回为空）。
	Variables  map[string]json.RawMessage
	RevisionID string
	CreateTime time.Time
	DoneTime   *time.Time
	ProjectID  string
}

// ResolutionFilter 处理申请列表的筛选条件。
type ResolutionFilter struct {
	StackID, Status string
	Visibility
	Page, PageSize int64
}

// ResolutionPatch 处理申请的一次条件迁移。
type ResolutionPatch struct {
	Status, FailReason string
	// Review 为真时写入审批列（ReviewUser / ReviewNote / 审批时间）。
	Review                 bool
	ReviewUser, ReviewNote string
	// RunID / PlanID / RevisionID 非空时写入；Variables 非 nil 时写入。
	RunID, PlanID, RevisionID string
	Variables                 map[string]json.RawMessage
}

// ResolutionRepo 漂移处理申请仓储。
type ResolutionRepo interface {
	List(ctx context.Context, f ResolutionFilter) ([]*Resolution, int64, error)
	Get(ctx context.Context, id string) (*Resolution, error)
	// Insert 以 r.Status 建单。栈上已有未了结的申请（部分唯一索引）返回 ErrDriftState。
	Insert(ctx context.Context, tx txrun.Tx, r *Resolution) error
	// Transition 条件更新：仅当当前状态在 from 里才迁移；迁移到结束状态时写 done_time。返回是否生效。
	Transition(ctx context.Context, tx txrun.Tx, id string, from []string, p ResolutionPatch) (bool, error)
	// Open 栈上未了结的那份申请（至多一份）；没有返回 nil。
	Open(ctx context.Context, stackID string) (*Resolution, error)
	// FailOpen 声明恢复：全部未了结的申请置为失败。
	FailOpen(ctx context.Context, tx txrun.Tx, reason string) (int64, error)
}

// StackWaiver 栈上登记的一条豁免：某个资源的某个顶层属性允许带外修改。
type StackWaiver struct {
	Address, Attribute       string
	ResolutionID, CreateUser string
	CreateTime               time.Time
}

// WaiverRepo 豁免仓储（执行引擎只读）。
type WaiverRepo interface {
	// List 栈上的全部豁免（按地址、属性升序）。
	List(ctx context.Context, stackID string) ([]StackWaiver, error)
	// Add 登记豁免；已存在的保持原样（不改它的登记来源）。
	Add(ctx context.Context, tx txrun.Tx, stackID string, ws []pc.Waiver, resolutionID, user string) error
	// Delete 删除一条豁免；返回是否存在。
	Delete(ctx context.Context, tx txrun.Tx, stackID, address, attribute string) (bool, error)
	// DeleteByResolution 删除某份申请登记的豁免（它带来的豁免让配置无法加载、或核对没能完成时回滚）。
	DeleteByResolution(ctx context.Context, tx txrun.Tx, resolutionID string) (int64, error)
}

// ---------------------------------------------------------------------------
// 查询
// ---------------------------------------------------------------------------

// DriftUsecase 漂移项、处理申请与豁免的查询，以及三种处理的申请与审批（见 resolution.go）。
type DriftUsecase struct {
	k *Kernel
}

// NewDriftUsecase new a DriftUsecase.
func NewDriftUsecase(k *Kernel) *DriftUsecase { return &DriftUsecase{k: k} }

// List 分页查询漂移项（只列用户可见的栈的）。
func (uc *DriftUsecase) List(ctx context.Context, userID string, f DriftFilter) ([]*Drift, int64, error) {
	f.Page, f.PageSize = paging.Normalize(f.Page, f.PageSize)
	sc, err := uc.k.scopeOf(ctx, userID)
	if err != nil {
		return nil, 0, err
	}
	f.Visibility = sc.visibility()
	return uc.k.Drifts.List(ctx, f)
}

// Counts 栈上待处理漂移项的计数。
func (uc *DriftUsecase) Counts(ctx context.Context, userID, stackID string) (DriftCounts, error) {
	if _, err := uc.k.stackRead(ctx, userID, stackID); err != nil {
		return DriftCounts{}, err
	}
	return uc.k.Drifts.Counts(ctx, stackID)
}

// ListResolutions 分页查询处理申请（只列用户可见的栈的）。
func (uc *DriftUsecase) ListResolutions(ctx context.Context, userID string, f ResolutionFilter) ([]*Resolution, int64, error) {
	f.Page, f.PageSize = paging.Normalize(f.Page, f.PageSize)
	sc, err := uc.k.scopeOf(ctx, userID)
	if err != nil {
		return nil, 0, err
	}
	f.Visibility = sc.visibility()
	return uc.k.Resolutions.List(ctx, f)
}

// ListWaivers 栈上登记的豁免。
func (uc *DriftUsecase) ListWaivers(ctx context.Context, userID, stackID string) ([]StackWaiver, error) {
	if _, err := uc.k.stackRead(ctx, userID, stackID); err != nil {
		return nil, err
	}
	return uc.k.Waivers.List(ctx, stackID)
}

// ---------------------------------------------------------------------------
// 运行落账时对漂移项与处理申请的处理
// ---------------------------------------------------------------------------

// maxDriftItems 一次核对至多登记多少条属性差异项：差异多到这个程度时逐条处理已无意义，其余的仍在运行详情里看得到。
const maxDriftItems = 500

// driftItems 把核对读到的差异（中性变更集）转成属性差异项，并算出各项采纳时能不能把实际值写回变量（adopt.go）。
// 至多 maxDriftItems 条。
func driftItems(cs *pc.ChangeSet, d *adoptDefs) []DriftSeen {
	if cs.Empty() {
		return nil
	}
	n := min(len(cs.Resources), maxDriftItems)
	out := make([]DriftSeen, 0, n)
	for i := range cs.Resources[:n] {
		rc := &cs.Resources[i]
		item := DriftSeen{
			Kind: pc.DriftAttribute, Source: pc.DriftFromCheck, Certainty: pc.CertaintyConfirmed,
			Fingerprint: attrFingerprint(rc.Address), Address: rc.Address, ResourceType: rc.Type,
			ExternalID: rc.ExternalID, Action: rc.Action,
		}
		if rc.Action == pc.ActionUpdate {
			item.Attributes = pc.ChangedAttributes(rc.Before, rc.After)
		}
		item.AdoptValues, item.AdoptBlocker = adoptPlan(rc, item.Attributes, d)
		out = append(out, item)
	}
	return out
}

// 漂移项去重键的前缀（provision_drift.fingerprint）。
const (
	fpAttribute = "attr:"
	fpWrite     = "write:"
	fpOrphan    = "orphan:"
)

func attrFingerprint(address string) string { return fpAttribute + address }

// observeDrift 用一次核对的结果覆盖栈上待处理的属性差异项：读到的写入（或并进已有的），没读到的置为已消失。
// drift 为空 = 这次核对没有差异。run 是读到差异的那次运行（其修订的变量定义决定采纳时能不能写回）。调用方已持有栈行锁。
func (k *Kernel) observeDrift(ctx context.Context, tx txrun.Tx, s *Stack, run *Run, drift *pc.ChangeSet) error {
	defs, err := k.adoptDefsFor(ctx, s, run, drift)
	if err != nil {
		return err
	}
	items := driftItems(drift, defs)
	sel := DriftSelect{Kinds: []string{pc.DriftAttribute}}
	if len(items) > 0 {
		if _, err := k.Drifts.Upsert(ctx, tx, s.ID, run.ID, items); err != nil {
			return err
		}
		if len(drift.Resources) > len(items) {
			// 差异多到没有全部登记：不知道没登记的那些里有没有旧的项，这一轮不清。
			return nil
		}
		sel.ExceptFingerprints = make([]string, len(items))
		for i := range items {
			sel.ExceptFingerprints[i] = items[i].Fingerprint
		}
	}
	_, err = k.Drifts.Close(ctx, tx, s.ID, sel, DriftClose{Status: pc.DriftCleared})
	return err
}

// resolveDrift 采纳 / 回滚完成：栈上待处理的属性差异项，以及指向同一个云上资源的外部写操作项，置为已处理。
func (k *Kernel) resolveDrift(ctx context.Context, tx txrun.Tx, s *Stack, how string, r *Resolution) error {
	c := DriftClose{Status: pc.DriftResolved, Resolution: how}
	if r != nil {
		c.ResolutionID, c.User, c.Note = r.ID, r.ReviewUser, r.Reason
		if c.User == "" {
			c.User = r.RequestUser
		}
	}
	_, err := k.Drifts.Close(ctx, tx, s.ID, DriftSelect{Kinds: []string{pc.DriftAttribute}, WithWrites: true}, c)
	return err
}

// endResolution 把一份执行中的处理申请迁移到结束状态并留痕。已不在执行中（被并发取消、声明恢复）时是空操作。
func (k *Kernel) endResolution(ctx context.Context, tx txrun.Tx, s *Stack, r *Resolution, status, failReason string) error {
	failReason = workq.Truncate(failReason, maxNoteBytes)
	ok, err := k.Resolutions.Transition(ctx, tx, r.ID, []string{pc.ResolutionRunning},
		ResolutionPatch{Status: status, FailReason: failReason})
	if err != nil || !ok {
		return err
	}
	action := actDone
	if status != pc.ResolutionDone {
		action = actFail
	}
	return k.record(ctx, tx, resolutionEntry(s, r, action, map[string]any{"status": status, "reason": failReason, "source": "system"}))
}

// settleDriftInput 落账一次运行时，漂移一侧要用到的事实。
type settleDriftInput struct {
	Run *Run
	// Created 计划类运行这次建出的计划（没有建为 nil）；Applied 执行类运行所执行的计划。
	Created, Applied *Plan
	// ApplyPlanStatus 执行类运行落账后计划的新状态；VoidReason 作废原因。
	ApplyPlanStatus, VoidReason string
}

// settleDrift 一次运行落账时对漂移项与处理申请的处理（与落账同一事务，栈行已加锁）：
//   - 核对 / 计划 / 执行前核对读到的差异覆盖栈上的属性差异项；
//   - 状态同步成功 = 采纳完成，回滚计划执行成功 = 回滚完成：属性差异项置为已处理；
//   - 这次运行所属的处理申请随运行的结果结束（回滚的申请在计划建出后继续等计划结束）；
//   - 采纳申请带了要写回的变量时，状态同步成功即以同步所用的修订为底生成新修订，返回它的标识（调用方把栈的
//     当前修订指过去）；写不成记成申请失败，状态已跟随实际。
func (k *Kernel) settleDrift(ctx context.Context, tx txrun.Tx, s *Stack, in settleDriftInput) (adopted string, err error) {
	run := in.Run
	reso, err := k.Resolutions.Open(ctx, s.ID)
	if err != nil {
		return "", err
	}
	// 只认「正由这次运行（或这次运行所执行的计划）执行」的那份申请。
	if reso != nil && (reso.Status != pc.ResolutionRunning ||
		(reso.RunID != run.ID && (in.Applied == nil || reso.PlanID != in.Applied.ID))) {
		reso = nil
	}
	ok := run.Status == pc.RunSucceeded
	end := func(status, reason string) error {
		if reso == nil {
			return nil
		}
		return k.endResolution(ctx, tx, s, reso, status, reason)
	}
	switch run.Kind {
	case pc.RunCheck:
		dropped := ""
		if run.Result != nil {
			dropped = run.Result.WaiversDropped
		}
		if reso != nil && reso.Kind == pc.ResolveWaive {
			if err := k.settleWaive(ctx, tx, s, reso, ok, dropped, run); err != nil {
				return "", err
			}
		} else if dropped != "" {
			if err := k.record(ctx, tx, waiversDroppedEntry(s, run, dropped)); err != nil {
				return "", err
			}
		}
		if ok {
			return "", k.observeDrift(ctx, tx, s, run, run.Drift)
		}
		return "", end(pc.ResolutionFailed, runFailReason(run))
	case pc.RunPlan:
		return "", k.settlePlanDrift(ctx, tx, s, in, reso)
	case pc.RunSync:
		if !ok {
			return "", end(pc.ResolutionFailed, runFailReason(run))
		}
		if err := k.resolveDrift(ctx, tx, s, pc.ResolveAdopt, reso); err != nil {
			return "", err
		}
		return k.settleAdopt(ctx, tx, s, run, reso)
	case pc.RunApply:
		if run.Outcome == pc.OutcomeDrifted && !run.Drift.Empty() {
			// 执行前核对读到了（与计划不同的）差异：登记下来。
			if err := k.observeDrift(ctx, tx, s, run, run.Drift); err != nil {
				return "", err
			}
		}
		if in.Applied == nil || !in.Applied.Revert {
			return "", nil
		}
		if !ok {
			reason := in.VoidReason
			if reason == "" {
				reason = runFailReason(run)
			}
			return "", end(pc.ResolutionFailed, "回滚计划没有执行成功："+reason)
		}
		if err := k.resolveDrift(ctx, tx, s, pc.ResolveRevert, reso); err != nil {
			return "", err
		}
		return "", end(pc.ResolutionDone, "")
	}
	return "", nil
}

// settleAdopt 状态同步成功：申请带了要写回的变量就生成新修订并记在申请上；取值已不合模板版本的定义时申请记为失败
// （状态已跟随实际）。返回新修订的标识（没有写回为空）。
func (k *Kernel) settleAdopt(ctx context.Context, tx txrun.Tx, s *Stack, run *Run, reso *Resolution) (string, error) {
	if reso == nil || reso.Kind != pc.ResolveAdopt {
		return "", nil
	}
	rev, written, skipped, err := k.adoptRevision(ctx, tx, s, run, reso)
	switch {
	case kerrIs(err, ErrVariablesInvalid) || kerrIs(err, ErrReferenceInvalid) || kerrIs(err, ErrInvalid):
		return "", k.endResolution(ctx, tx, s, reso, pc.ResolutionFailed, "状态已跟随实际，但实际值写不回变量："+kerrReason(err)+"；请手动保存一份修订")
	case err != nil:
		return "", err
	}
	revID := ""
	if rev != nil {
		revID = rev.ID
	}
	// 申请上记的写回取值改成实际写回的（批准之后配置变过的，有的变量不写回，见 adoptOverlay）。
	ok, err := k.Resolutions.Transition(ctx, tx, reso.ID, []string{pc.ResolutionRunning},
		ResolutionPatch{Status: pc.ResolutionDone, RevisionID: revID, Variables: written})
	if err != nil || !ok {
		return "", err
	}
	return revID, k.record(ctx, tx, resolutionEntry(s, reso, actDone, map[string]any{
		"status": pc.ResolutionDone, "revision_id": revID, "variables": slices.Sorted(maps.Keys(written)),
		"skipped_variables": skipped, "source": "system",
	}))
}

// settlePlanDrift 计划类运行落账：登记读到的差异；回滚申请在计划建出并进入待审批后继续等计划结束，否则结束。
func (k *Kernel) settlePlanDrift(ctx context.Context, tx txrun.Tx, s *Stack, in settleDriftInput, reso *Resolution) error {
	run := in.Run
	if run.Status == pc.RunSucceeded && (run.Outcome == pc.OutcomeDrifted || (run.Revert && !run.Drift.Empty())) {
		if err := k.observeDrift(ctx, tx, s, run, run.Drift); err != nil {
			return err
		}
	}
	if reso == nil || reso.Kind != pc.ResolveRevert {
		return nil
	}
	reason := ""
	switch {
	case run.Status != pc.RunSucceeded:
		reason = "生成回滚计划的运行没有成功：" + runFailReason(run)
	case run.Outcome == pc.OutcomeDrifted:
		reason = "生成回滚计划期间云上又发生了变化，请重新申请"
	case in.Created == nil || in.Created.Status == pc.PlanNoChanges:
		reason = "回滚计划没有任何变更：这些差异不是按声明执行能改回去的（多为只读属性），请改用采纳或豁免"
		if run.Drift.Empty() {
			reason = "生成回滚计划时已经读不到差异"
			if err := k.Stacks.RequestCheck(ctx, tx, s.ID, checkCauseDrift); err != nil {
				return err
			}
		}
	case in.Created.Status == pc.PlanBlocked:
		reason = "回滚计划被计划守卫拦截，详见该计划"
	case in.Created.Status != pc.PlanPending:
		reason = "回滚计划没有进入审批：" + in.Created.VoidReason
	}
	if reason != "" {
		return k.endResolution(ctx, tx, s, reso, pc.ResolutionFailed, reason)
	}
	// 计划进入待审批：记下计划，申请继续等它结束（closePlan / 执行落账处对齐）。
	_, err := k.Resolutions.Transition(ctx, tx, reso.ID, []string{pc.ResolutionRunning},
		ResolutionPatch{Status: pc.ResolutionRunning, PlanID: in.Created.ID})
	return err
}

// settleWaive 豁免申请的核对结束：豁免生效则把申请指定的漂移项置为已豁免；豁免让配置无法加载、或核对没能完成，
// 回滚这份申请登记的豁免（栈保持原状，可重新申请）。
func (k *Kernel) settleWaive(ctx context.Context, tx txrun.Tx, s *Stack, r *Resolution, ok bool, dropped string, run *Run) error {
	if ok && dropped == "" {
		if _, err := k.Drifts.Close(ctx, tx, s.ID, DriftSelect{IDs: r.DriftIDs}, DriftClose{
			Status: pc.DriftWaived, Resolution: pc.ResolveWaive, ResolutionID: r.ID, User: r.ReviewUser, Note: r.Reason,
		}); err != nil {
			return err
		}
		return k.endResolution(ctx, tx, s, r, pc.ResolutionDone, "")
	}
	if _, err := k.Waivers.DeleteByResolution(ctx, tx, r.ID); err != nil {
		return err
	}
	reason := "登记豁免后的核对没有成功：" + runFailReason(run)
	if dropped != "" {
		reason = "豁免让配置无法加载，已撤回：" + dropped
	}
	return k.endResolution(ctx, tx, s, r, pc.ResolutionFailed, reason)
}

// closePlanResolution 回滚计划结束（拒绝、撤回、作废、过期）时，把等着它的处理申请一并结束。
func (k *Kernel) closePlanResolution(ctx context.Context, tx txrun.Tx, s *Stack, p *Plan, planStatus, reason string) error {
	if !p.Revert {
		return nil
	}
	reso, err := k.Resolutions.Open(ctx, s.ID)
	if err != nil || reso == nil || reso.PlanID != p.ID || reso.Status != pc.ResolutionRunning {
		return err
	}
	why := "回滚计划" + planEndText[planStatus]
	if reason != "" {
		why += "：" + reason
	}
	return k.endResolution(ctx, tx, s, reso, pc.ResolutionFailed, why)
}

// planEndText 计划结束状态的中文名（处理申请的失败原因里用）。
var planEndText = map[string]string{
	pc.PlanRejected: "被拒绝", pc.PlanVoid: "已作废", pc.PlanExpired: "已过期", pc.PlanFailed: "执行失败",
}

// runFailReason 运行没有成功的原因（给处理申请的失败原因用）。
func runFailReason(run *Run) string {
	switch {
	case run.Error != "":
		return run.Error
	case run.Status == pc.RunCanceled:
		return "运行在排队期间被撤销"
	case run.Status == pc.RunUnknown:
		return "执行节点失联，结果未知"
	case run.Outcome != "":
		return "结果 " + run.Outcome
	}
	return "运行 " + run.Status
}

// holdDrifted 栈上还有待处理的确认项（外部写操作、孤儿资源）时，落账不把栈放回「已同步 / 部分完成」：
// 核对读不到差异不等于那处带外改动已经有人看过。返回落账后栈应有的状态（空 = 不改）。
func (k *Kernel) holdDrifted(ctx context.Context, s *Stack, next string) (string, error) {
	final := next
	if final == "" {
		final = s.Status
	}
	if final != pc.StackSynced && final != pc.StackPartial {
		return next, nil
	}
	c, err := k.Drifts.Counts(ctx, s.ID)
	if err != nil {
		return "", err
	}
	if c.Blocking == 0 {
		return next, nil
	}
	if s.Status == pc.StackDrifted {
		return "", nil
	}
	return pc.StackDrifted, nil
}
