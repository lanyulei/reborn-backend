// Package biztest 提供 biz 仓储接口的内存实现，供引擎的用例与 HTTP 处理器单元测试使用（不依赖数据库）。
// 语义与 internal/data 的 SQL 实现保持一致：领取顺序与预筛、按账号的名额、栈锁与围栏令牌、事务式的
// 「锁行 → 判定 → 落库」、状态序号的条件更新、失联清扫只进不退。只用于测试。
package biztest

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"sort"
	"sync"
	"time"

	"github.com/lanyulei/reborn/backend/kit/provisioncontract"
	"github.com/lanyulei/reborn/backend/kit/secretbox"
	"github.com/lanyulei/reborn/backend/provision/internal/biz"
)

// RunnerRow 内存里的一个执行节点。
type RunnerRow struct {
	biz.Runner
	Deleted   bool
	Heartbeat biz.Heartbeat
	Seen      int
}

// AccountRow 内存里的一个云账号（Running 由 Store 统计，不取这里的值）。
type AccountRow struct {
	ID string
	biz.Account
}

// StackRow 内存里的一个栈。
type StackRow struct {
	ID            string
	Production    bool
	Region        string
	Deleted       bool
	ActiveRunID   string
	LockRunID     string
	LockToken     int64
	LockUntil     time.Time
	FenceUntil    time.Time
	StateSerial   int64
	Lineage       string
	ResourceCount int
}

// RunRow 内存里的一条运行。
type RunRow struct {
	biz.QueuedRun
	// System 定时发起（没有发起人）：排在人发起的之后。
	System        bool
	Status        string
	Outcome       string
	Applied       bool
	Error         string
	Result        []byte
	ChangeSet     []byte
	Digest        string
	Drift         []byte
	StopRequested bool
	RunnerID      string
	LeaseToken    string
	LeaseUntil    time.Time
	FenceToken    int64
	Deadline      time.Time
	// CredExpire 这次运行拿到的临时凭据最迟何时失效；零值 = 没有签发。
	CredExpire   time.Time
	Started      time.Time
	Finished     time.Time
	LogSeq       int64
	LogBytes     int64
	LogTruncated bool
	EventSeq     int64
	Logs         map[int64]string
	Events       []provisioncontract.ProgressEvent
	seq          int
}

// VersionRow 内存里的一个状态版本。
type VersionRow struct {
	Serial int64
	RunID  string
	biz.NewVersion
}

// RestoreRow 内存里的一份状态版本恢复申请。
type RestoreRow struct {
	ID, StackID  string
	Serial       int64
	SHA256       string
	Status       string
	FailReason   string
	ResultSerial int64
}

// PendingRow 内存里的一份未采纳状态。
type PendingRow struct {
	biz.PendingState
	Status string
	Seq    int
}

// Store 内存仓储；实现 biz 的全部仓储接口。并发安全：状态在锁内读写，测试取状态也走加锁的方法。
// 时间用可拨动的假时钟（Advance），对应 SQL 实现里的数据库 now()。Err 是测试在两次请求之间设置的故障开关。
type Store struct {
	mu sync.Mutex
	// adoptErrID / adoptErr 采纳这一份未采纳状态时返回的错误（FailAdopt）。
	adoptErrID string
	adoptErr   error

	now     time.Time
	seq     int
	waivers map[string][]provisioncontract.Waiver
	// stateOps 栈上待处理的状态操作（与 data/dispatch.go 的 loadPendingOps 一致）。
	stateOps  map[string][]provisioncontract.StateOp
	control   biz.Control
	runners   map[string]*RunnerRow
	accounts  map[string]*AccountRow
	stacks    map[string]*StackRow
	runs      map[string]*RunRow
	revisions map[string]*biz.Revision
	templates map[string]*biz.TemplateVersion
	plans     map[string]*PlanRow
	planFiles map[string]*biz.Blob // 按生成它的计划类运行
	versions  map[string]map[int64]*VersionRow
	resources map[string][]biz.StateResource
	pending   []*PendingRow
	restores  []*RestoreRow
	err       error
	// brokenRun 读它的材料时报错（模拟某一条运行的数据读不出来）。
	brokenRun string
}

// PlanRow 内存里的一个计划。
type PlanRow struct {
	biz.PlanMaterial
	// RunID 生成它的计划类运行；ChangeSet 变更集 JSON。
	RunID     string
	ChangeSet []byte
}

var (
	_ biz.RunnerRepo   = (*Store)(nil)
	_ biz.DispatchRepo = (*Store)(nil)
	_ biz.ProgressRepo = (*Store)(nil)
	_ biz.StateRepo    = (*Store)(nil)
	_ biz.PlanRepo     = (*Store)(nil)
	_ biz.PendingRepo  = (*Store)(nil)
	_ biz.SweepRepo    = (*Store)(nil)
	_ biz.PurgeRepo    = (*Store)(nil)
)

// NewStore new a Store；假时钟从一个固定时刻起步。
func NewStore() *Store {
	return &Store{
		now:       time.Date(2026, 12, 15, 8, 0, 0, 0, time.UTC),
		runners:   map[string]*RunnerRow{},
		accounts:  map[string]*AccountRow{},
		stacks:    map[string]*StackRow{},
		runs:      map[string]*RunRow{},
		revisions: map[string]*biz.Revision{},
		templates: map[string]*biz.TemplateVersion{},
		plans:     map[string]*PlanRow{},
		planFiles: map[string]*biz.Blob{},
		versions:  map[string]map[int64]*VersionRow{},
		resources: map[string][]biz.StateResource{},
	}
}

// Advance 把假时钟拨快 d。
func (s *Store) Advance(d time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.now = s.now.Add(d)
}

// Now 假时钟的当前时刻。
func (s *Store) Now() time.Time {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.now
}

// FailAdopt 让某一份未采纳状态的采纳（或某一份恢复申请的恢复）落库出错（err 为 nil 即清除）：模拟一份必然写不进去的内容。
func (s *Store) FailAdopt(id string, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.adoptErrID, s.adoptErr = id, err
}

// SetErr 设置（或清除）故障开关：非 nil 时所有仓储方法直接返回它。
func (s *Store) SetErr(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.err = err
}

// BreakRun 让读取这条运行的组装材料时报错。
func (s *Store) BreakRun(id string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.brokenRun = id
}

// SetControl 设置全局控制。
// Control 当前的全局控制（副本）。
func (s *Store) Control() biz.Control {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.control
}

func (s *Store) SetControl(c biz.Control) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.control = c
}

// AddRunner 登记一个节点。
func (s *Store) AddRunner(r RunnerRow) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.runners[r.ID] = &r
}

// AddAccount 登记一个云账号。
func (s *Store) AddAccount(a AccountRow) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.accounts[a.ID] = &a
}

// AddStack 登记一个栈。
func (s *Store) AddStack(st StackRow) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.stacks[st.ID] = &st
}

// AddRevision 登记一个修订。
func (s *Store) AddRevision(id string, r biz.Revision) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.revisions[id] = &r
}

// AddTemplate 登记一个模板版本。
func (s *Store) AddTemplate(id string, t biz.TemplateVersion) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.templates[id] = &t
}

// SetWaivers 登记栈上的豁免（原样交给派发；不规范化，便于测试不合法的豁免）。
// SetStateOps 登记栈上待处理的状态操作（计划类运行领取时带上）。
func (s *Store) SetStateOps(stackID string, ops []provisioncontract.StateOp) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stateOps == nil {
		s.stateOps = map[string][]provisioncontract.StateOp{}
	}
	s.stateOps[stackID] = ops
}

func (s *Store) SetWaivers(stackID string, ws []provisioncontract.Waiver) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.waivers == nil {
		s.waivers = map[string][]provisioncontract.Waiver{}
	}
	s.waivers[stackID] = ws
}

// AddPlan 登记一个计划；file 非 nil 时挂为生成它的运行的计划文件。
func (s *Store) AddPlan(p PlanRow, file *biz.Blob) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.plans[p.ID] = &p
	if file != nil {
		s.planFiles[p.RunID] = file
	}
}

// AddRun 建一条运行（缺省排队中）；按调用顺序排队。
func (s *Store) AddRun(r RunRow) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.seq++
	r.seq = s.seq
	if r.Status == "" {
		r.Status = provisioncontract.RunQueued
	}
	if r.Logs == nil {
		r.Logs = map[int64]string{}
	}
	s.runs[r.ID] = &r
}

// UpdateRun 在锁内改一条运行（模拟 core 的写入：请求停止、撤销……）。
func (s *Store) UpdateRun(id string, fn func(r *RunRow)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	fn(s.runs[id])
}

// UpdateStack 在锁内改一个栈。
func (s *Store) UpdateStack(id string, fn func(st *StackRow)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	fn(s.stacks[id])
}

// Run 运行的副本；不存在返回零值。
func (s *Store) Run(id string) RunRow {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.runs[id]
	if !ok {
		return RunRow{}
	}
	out := *r
	out.Logs = make(map[int64]string, len(r.Logs))
	for k, v := range r.Logs {
		out.Logs[k] = v
	}
	out.Events = slices.Clone(r.Events)
	return out
}

// Stack 栈的副本。
func (s *Store) Stack(id string) StackRow {
	s.mu.Lock()
	defer s.mu.Unlock()
	if st, ok := s.stacks[id]; ok {
		return *st
	}
	return StackRow{}
}

// RunnerRow 节点的副本。
func (s *Store) RunnerRow(id string) RunnerRow {
	s.mu.Lock()
	defer s.mu.Unlock()
	if r, ok := s.runners[id]; ok {
		return *r
	}
	return RunnerRow{}
}

// PlanFile 某条计划类运行的计划文件；没有返回 nil。
func (s *Store) PlanFile(runID string) *biz.Blob {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.planFiles[runID]
}

// VersionRow 栈的某个状态版本；没有返回 nil。
func (s *Store) VersionRow(stackID string, serial int64) *VersionRow {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.versions[stackID][serial]
}

// DropVersion 删掉一个状态版本的行（模拟数据缺失）。
func (s *Store) DropVersion(stackID string, serial int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.versions[stackID], serial)
}

// CorruptVersion 改坏一个状态版本的内容或摘要。
func (s *Store) CorruptVersion(stackID string, serial int64, fn func(v *VersionRow)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	fn(s.versions[stackID][serial])
}

// Resources 栈的资源清单的副本。
func (s *Store) Resources(stackID string) []biz.StateResource {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.resources[stackID])
}

// PendingRows 全部未采纳状态的副本。
func (s *Store) PendingRows() []PendingRow {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]PendingRow, len(s.pending))
	for i, p := range s.pending {
		out[i] = *p
	}
	return out
}

// SetPendingStatus 改一份未采纳状态的处理状态（模拟人在 core 里批准采纳）。
func (s *Store) SetPendingStatus(id, status string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, p := range s.pending {
		if p.ID == id {
			p.Status = status
		}
	}
}

// ---------------------------------------------------------------------------
// biz.RunnerRepo
// ---------------------------------------------------------------------------

// Find implements biz.RunnerRepo.
func (s *Store) Find(_ context.Context, id string) (*biz.Runner, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return nil, s.err
	}
	r, ok := s.runners[id]
	if !ok || r.Deleted {
		return nil, biz.ErrNotFound
	}
	out := r.Runner
	return &out, nil
}

// Heartbeat implements biz.RunnerRepo.
func (s *Store) Heartbeat(_ context.Context, id string, hb biz.Heartbeat) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return false, s.err
	}
	r, ok := s.runners[id]
	if !ok || r.Deleted {
		return false, biz.ErrNotFound
	}
	r.Heartbeat, r.Draining, r.Contract = hb, hb.Draining, hb.Contract
	r.Seen++
	return r.Enabled, nil
}

// ---------------------------------------------------------------------------
// biz.DispatchRepo
// ---------------------------------------------------------------------------

// running 该账号执行中的运行数。
func (s *Store) running(accountID string) int32 {
	var n int32
	for _, r := range s.runs {
		if r.AccountID == accountID && r.Status == provisioncontract.RunRunning {
			n++
		}
	}
	return n
}

// candidate 组出一条运行的候选视图。
func (s *Store) candidate(r *RunRow) *biz.Candidate {
	c := &biz.Candidate{Run: r.QueuedRun, Control: s.control}
	if a, ok := s.accounts[r.AccountID]; ok {
		c.Account = a.Account
	}
	c.Account.Running = s.running(r.AccountID)
	if st, ok := s.stacks[r.StackID]; ok {
		c.Stack = &biz.StackGate{
			Production: st.Production, Region: st.Region, Deleted: st.Deleted, ActiveRunID: st.ActiveRunID, LockRunID: st.LockRunID,
			StateSerial: st.StateSerial, Fenced: st.FenceUntil.After(s.now),
		}
	}
	return c
}

// ClaimNext implements biz.DispatchRepo。与 SQL 实现一致：选行时已按「此刻能否派发」预筛（用同一个 Admit 的跳过结论），
// 人发起的在前，再按提交顺序。
func (s *Store) ClaimNext(_ context.Context, in biz.ClaimInput, d *biz.Dispatcher) (biz.ClaimResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return biz.ClaimResult{}, s.err
	}
	queued := make([]*RunRow, 0, len(s.runs))
	for _, r := range s.runs {
		// 与 SQL 实现一致：只选这个节点做得了的运行（契约版本不低于运行要求的；没写的按 2）。
		contract := r.Contract
		if contract == 0 {
			contract = provisioncontract.ContractVersion2
		}
		if r.Status == provisioncontract.RunQueued && !slices.Contains(in.Skip, r.ID) && contract <= in.Contract {
			queued = append(queued, r)
		}
	}
	sort.Slice(queued, func(i, j int) bool {
		if queued[i].System != queued[j].System {
			return !queued[i].System
		}
		return queued[i].seq < queued[j].seq
	})
	for _, r := range queued {
		c := s.candidate(r)
		adm := d.Admit(c)
		if adm.Skip != "" {
			continue // 预筛：此刻不能派发的不占队首
		}
		res := biz.ClaimResult{RunID: r.ID}
		if r.ID == s.brokenRun {
			return res, errBroken
		}
		fail := adm.Fail
		var built *biz.Assignment
		if fail == nil {
			built, fail = d.Build(c, s.materials(r), in.LeaseToken)
		}
		if fail != nil {
			r.Status, r.Outcome, r.Error, r.Finished = provisioncontract.RunFailed, fail.Outcome, fail.Reason, s.now
			res.Verdict, res.Reason = biz.ClaimFailed, fail.Reason
			return res, nil
		}
		// 模板校验运行不属于栈：不锁栈，围栏令牌为 0。
		var fence int64
		if provisioncontract.RunNeedsStack(r.Kind) {
			st := s.stacks[r.StackID]
			st.LockRunID, st.LockUntil = r.ID, s.now.Add(in.Lease)
			st.LockToken++
			fence = st.LockToken
		}
		r.Status, r.RunnerID, r.LeaseToken, r.FenceToken = provisioncontract.RunRunning, in.RunnerID, in.LeaseToken, fence
		r.LeaseUntil, r.Started = s.now.Add(in.Lease), s.now
		r.Deadline = s.now.Add(time.Duration(r.TimeoutS)*time.Second + in.StopGrace)
		if built.Credential != nil {
			r.CredExpire = s.now.Add(time.Duration(built.Credential.DurationSeconds+provisioncontract.STSExpiryMarginSeconds) * time.Second)
		}
		built.Task.FenceToken = fence
		res.Verdict, res.Task, res.Credential = biz.ClaimDispatched, built.Task, built.Credential
		return res, nil
	}
	return biz.ClaimResult{}, nil
}

// errBroken BreakRun 注入的读取故障。
var errBroken = context.DeadlineExceeded

// materials 读一条运行的组装材料。
func (s *Store) materials(r *RunRow) *biz.Materials {
	if !provisioncontract.RunNeedsStack(r.Kind) {
		// 模板校验：只有模板版本。
		return &biz.Materials{Template: s.templates[r.TemplateVersionID]}
	}
	m := &biz.Materials{
		Revision: s.revisions[r.RevisionID], Sources: map[string]*biz.SourceState{}, Waivers: s.waivers[r.StackID],
		StateOps: s.stateOps[r.StackID],
	}
	if m.Revision != nil {
		m.Template = s.templates[m.Revision.TemplateVersionID]
		var refs []provisioncontract.ReferenceSnapshot
		if json.Unmarshal(m.Revision.Refs, &refs) == nil {
			for _, ref := range refs {
				st, ok := s.stacks[ref.SourceStackID]
				if !ok || st.Deleted {
					continue
				}
				src := &biz.SourceState{StateSerial: st.StateSerial, FrozenSerial: ref.StateSerial}
				if v := s.versions[st.ID][st.StateSerial]; v != nil {
					src.Outputs = v.Outputs
				}
				// 与 data/dispatch.go 的 loadSources 一致：按修订记下的序号取固化时的那一版。
				if fv := s.versions[st.ID][ref.StateSerial]; fv != nil {
					src.FrozenOutputs = fv.Outputs
				}
				m.Sources[st.ID] = src
			}
		}
	}
	if p, ok := s.plans[r.PlanID]; ok && r.Kind == provisioncontract.RunApply {
		pm := p.PlanMaterial
		pm.File = s.planFiles[p.RunID]
		m.Plan = &pm
		m.StateOps = nil // 执行类运行用的是计划生成时的快照，不是栈上此刻的清单
		// 与 data/dispatch.go 的 loadMaterials 一致：解不开的标在计划材料上，由 Build 置为失败。
		if ops, ok := provisioncontract.DecodeStateOps(pm.StateOps); ok {
			m.StateOps = ops
		} else {
			pm.Corrupt = true
		}
	}
	return m
}

// ---------------------------------------------------------------------------
// biz.ProgressRepo
// ---------------------------------------------------------------------------

func runState(r *RunRow) biz.RunState {
	return biz.RunState{
		Status: r.Status, Kind: r.Kind, Outcome: r.Outcome, RunnerID: r.RunnerID, LeaseToken: r.LeaseToken,
		LogSeq: r.LogSeq, LogBytes: r.LogBytes, LogTruncated: r.LogTruncated, EventSeq: r.EventSeq, StopRequested: r.StopRequested,
	}
}

// Peek implements biz.ProgressRepo.
func (s *Store) Peek(_ context.Context, runID string) (biz.RunState, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return biz.RunState{}, s.err
	}
	r, ok := s.runs[runID]
	if !ok {
		return biz.RunState{}, biz.ErrNotFound
	}
	return runState(r), nil
}

// Report implements biz.ProgressRepo.
func (s *Store) Report(_ context.Context, runID string, decide func(cur biz.RunState) (*biz.ReportMutation, error)) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return s.err
	}
	r, ok := s.runs[runID]
	if !ok {
		return biz.ErrNotFound
	}
	m, err := decide(runState(r))
	if err != nil {
		return err
	}
	for _, c := range m.Chunks {
		if _, dup := r.Logs[c.Seq]; !dup {
			r.Logs[c.Seq] = c.Content
		}
	}
	r.Events = append(r.Events, m.Events...)
	r.LogSeq, r.LogBytes, r.LogTruncated, r.EventSeq = m.LogSeq, m.LogBytes, m.LogTruncated, m.EventSeq
	r.LeaseUntil = s.now.Add(m.Lease)
	if st := s.stacks[r.StackID]; st != nil && st.LockRunID == runID {
		st.LockUntil = s.now.Add(m.Lease)
	}
	return nil
}

// Finish implements biz.ProgressRepo.
func (s *Store) Finish(_ context.Context, runID string, decide func(cur biz.RunState) (*biz.FinishMutation, error)) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return s.err
	}
	r, ok := s.runs[runID]
	if !ok {
		return biz.ErrNotFound
	}
	m, err := decide(runState(r))
	if err != nil || m == nil {
		return err
	}
	r.Status, r.Outcome, r.Applied, r.Error = m.Status, m.Outcome, m.Applied, m.Error
	r.Result, r.Drift, r.ChangeSet, r.Digest = m.Result, m.Drift, m.ChangeSet, m.ChangeSetDigest
	r.Finished = s.now
	if m.PlanFile != nil {
		s.planFiles[runID] = m.PlanFile
	}
	s.release(r)
	return nil
}

// release 释放这条运行持有的栈锁。
func (s *Store) release(r *RunRow) {
	if st := s.stacks[r.StackID]; st != nil && st.LockRunID == r.ID {
		st.LockRunID, st.LockUntil = "", time.Time{}
	}
}

// ---------------------------------------------------------------------------
// biz.StateRepo / biz.PlanRepo
// ---------------------------------------------------------------------------

// current 栈当前状态版本的元数据。
func (s *Store) current(st *StackRow) *biz.VersionMeta {
	if v := s.versions[st.ID][st.StateSerial]; v != nil {
		return &biz.VersionMeta{ExecutorSerial: v.ExecutorSerial, SHA256: v.SHA256}
	}
	return nil
}

// Snapshot implements biz.StateRepo.
func (s *Store) Snapshot(_ context.Context, runID string) (*biz.StateContext, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return nil, s.err
	}
	r, ok := s.runs[runID]
	if !ok {
		return nil, biz.ErrNotFound
	}
	st := s.stacks[r.StackID]
	return &biz.StateContext{
		RunStatus: r.Status, Kind: r.Kind, RunnerID: r.RunnerID, LeaseToken: r.LeaseToken, BaseSerial: r.BaseSerial, PlanID: r.PlanID,
		StackID: st.ID, LockRunID: st.LockRunID, LockToken: st.LockToken, LockLive: st.LockUntil.After(s.now),
		StateSerial: st.StateSerial, Lineage: st.Lineage, Current: s.current(st),
	}, nil
}

// Version implements biz.StateRepo.
func (s *Store) Version(_ context.Context, stackID string, serial int64) (*biz.Blob, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return nil, s.err
	}
	v := s.versions[stackID][serial]
	if v == nil {
		return nil, biz.ErrNotFound
	}
	return &biz.Blob{SHA256: v.SHA256, Size: v.Size, Content: v.Content}, nil
}

// Commit implements biz.StateRepo.
func (s *Store) Commit(_ context.Context, c biz.StateCommit) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return s.err
	}
	st := s.stacks[c.StackID]
	if st == nil || st.LockRunID != c.RunID || st.LockToken != c.Fence || !st.LockUntil.After(s.now) {
		return biz.ErrLeaseLost
	}
	if st.StateSerial != c.ExpectSerial {
		return biz.ErrStateConflict
	}
	s.writeVersion(st, c.RunID, &c.Version)
	return nil
}

// writeVersion 追加一个状态版本并让栈指向它。
func (s *Store) writeVersion(st *StackRow, runID string, v *biz.NewVersion) {
	if s.versions[st.ID] == nil {
		s.versions[st.ID] = map[int64]*VersionRow{}
	}
	st.StateSerial++
	st.Lineage, st.ResourceCount = v.Lineage, len(v.Resources)
	s.versions[st.ID][st.StateSerial] = &VersionRow{Serial: st.StateSerial, RunID: runID, NewVersion: *v}
	s.resources[st.ID] = slices.Clone(v.Resources)
}

// ChangeSet implements biz.PlanRepo.
func (s *Store) ChangeSet(_ context.Context, planID string) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return nil, s.err
	}
	p, ok := s.plans[planID]
	if !ok {
		return nil, biz.ErrNotFound
	}
	return p.ChangeSet, nil
}

// ---------------------------------------------------------------------------
// biz.PendingRepo
// ---------------------------------------------------------------------------

// PendingRun implements biz.PendingRepo.
func (s *Store) PendingRun(_ context.Context, runID string) (*biz.PendingRun, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return nil, s.err
	}
	r, ok := s.runs[runID]
	if !ok {
		return nil, biz.ErrNotFound
	}
	closes := r.Started.Add(24 * time.Hour)
	if d := r.Deadline.Add(time.Hour); d.After(closes) {
		closes = d
	}
	return &biz.PendingRun{
		StackID: r.StackID, RunnerID: r.RunnerID, LeaseToken: r.LeaseToken,
		Open: !r.Started.IsZero() && s.now.Before(closes),
	}, nil
}

// SavePending implements biz.PendingRepo.
func (s *Store) SavePending(_ context.Context, p biz.PendingState, limit int) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return s.err
	}
	count := 0
	for _, row := range s.pending {
		if row.RunID == p.RunID && row.SHA256 == p.SHA256 {
			return nil
		}
		if row.RunID == p.RunID {
			count++
		}
	}
	if count >= limit {
		return fmt.Errorf("%w: this run already has %d pending states", biz.ErrStateRejected, limit)
	}
	s.seq++
	s.pending = append(s.pending, &PendingRow{PendingState: p, Status: provisioncontract.PendingStateOpen, Seq: s.seq})
	return nil
}

// AdoptNext implements biz.PendingRepo.
func (s *Store) AdoptNext(_ context.Context, skip []string, decide func(a biz.Adoption) (biz.AdoptDecision, error)) (string, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return "", false, s.err
	}
	for _, p := range s.pending {
		st := s.stacks[p.StackID]
		if p.Status != provisioncontract.PendingStateApproved || slices.Contains(skip, p.ID) ||
			st == nil || st.Deleted || st.LockRunID != "" || st.ActiveRunID != "" {
			continue
		}
		if s.adoptErr != nil && s.adoptErrID == p.ID {
			// 与真实仓储同口径：选中之后落库出错，id 原样带回。
			return p.ID, false, s.adoptErr
		}
		d, err := decide(biz.Adoption{
			ID: p.ID, StackID: p.StackID, SHA256: p.SHA256, Content: p.Content,
			StateSerial: st.StateSerial, Lineage: st.Lineage, Current: s.current(st),
		})
		if err != nil {
			return p.ID, false, err
		}
		switch {
		case d.Version != nil:
			s.writeVersion(st, "", d.Version)
			p.Status = provisioncontract.PendingStateAdopted
		case d.Fail != "":
			p.Status, p.Reason = provisioncontract.PendingStateFailed, d.Fail
		default:
			p.Status = provisioncontract.PendingStateAdopted
		}
		return p.ID, true, nil
	}
	return "", false, nil
}

// AddRestore 加一份状态版本恢复申请（模拟 core 建单 / 批准）。
func (s *Store) AddRestore(r RestoreRow) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.restores = append(s.restores, &r)
}

// RestoreRows 全部恢复申请的副本。
func (s *Store) RestoreRows() []RestoreRow {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]RestoreRow, len(s.restores))
	for i, r := range s.restores {
		out[i] = *r
	}
	return out
}

// RestoreNext implements biz.RestoreRepo.
func (s *Store) RestoreNext(_ context.Context, skip []string, decide func(r biz.Restoration) (biz.RestoreDecision, error)) (string, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return "", false, s.err
	}
	for _, q := range s.restores {
		st := s.stacks[q.StackID]
		if q.Status != provisioncontract.StateRestoreApproved || slices.Contains(skip, q.ID) ||
			st == nil || st.Deleted || st.LockRunID != "" || st.ActiveRunID != "" {
			continue
		}
		if s.adoptErr != nil && s.adoptErrID == q.ID {
			return q.ID, false, s.adoptErr
		}
		j := biz.Restoration{
			ID: q.ID, StackID: q.StackID, Serial: q.Serial, SHA256: q.SHA256,
			StateSerial: st.StateSerial, Lineage: st.Lineage, Current: s.current(st),
		}
		if v := s.versions[st.ID][q.Serial]; v != nil {
			j.Source = &biz.Blob{SHA256: v.SHA256, Size: v.Size, Content: v.Content}
		}
		d, err := decide(j)
		if err != nil {
			return q.ID, false, err
		}
		q.Status, q.ResultSerial = provisioncontract.StateRestoreRestored, st.StateSerial
		switch {
		case d.Version != nil:
			s.writeVersion(st, "", d.Version)
			q.ResultSerial = st.StateSerial
		case d.Fail != "":
			q.Status, q.FailReason, q.ResultSerial = provisioncontract.StateRestoreFailed, d.Fail, 0
		}
		return q.ID, true, nil
	}
	return "", false, nil
}

// ---------------------------------------------------------------------------
// biz.SweepRepo / biz.PurgeRepo
// ---------------------------------------------------------------------------

// ExpireLeases implements biz.SweepRepo.
func (s *Store) ExpireLeases(_ context.Context, reason string, limit int) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return 0, s.err
	}
	n := 0
	for _, r := range s.runs {
		if n >= limit {
			break
		}
		if r.Status != provisioncontract.RunRunning || !r.LeaseUntil.Before(s.now) {
			continue
		}
		r.Status, r.Error, r.Finished = provisioncontract.RunUnknown, reason, s.now
		if st := s.stacks[r.StackID]; st != nil && st.LockRunID == r.ID {
			st.LockRunID, st.LockUntil = "", time.Time{}
			if provisioncontract.RunWritesState(r.Kind) {
				until := r.Deadline
				if r.CredExpire.After(until) {
					until = r.CredExpire
				}
				if s.now.After(until) {
					until = s.now
				}
				if until.After(st.FenceUntil) {
					st.FenceUntil = until
				}
			}
		}
		n++
	}
	return n, nil
}

// PurgeLogs implements biz.PurgeRepo.
func (s *Store) PurgeLogs(_ context.Context, retention time.Duration, limit int) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return 0, s.err
	}
	n := 0
	for _, r := range s.runs {
		if r.Finished.IsZero() || !r.Finished.Before(s.now.Add(-retention)) {
			continue
		}
		for seq := range r.Logs {
			if n >= limit {
				return n, nil
			}
			delete(r.Logs, seq)
			n++
		}
	}
	return n, nil
}

// PurgeEvents implements biz.PurgeRepo.
func (s *Store) PurgeEvents(_ context.Context, retention time.Duration, limit int) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return 0, s.err
	}
	n := 0
	for _, r := range s.runs {
		if r.Finished.IsZero() || !r.Finished.Before(s.now.Add(-retention)) {
			continue
		}
		for len(r.Events) > 0 && n < limit {
			r.Events = r.Events[1:]
			n++
		}
	}
	return n, nil
}

// PurgePlanFiles implements biz.PurgeRepo（内存实现不记计划的更新时间：只删已不占「当前计划」位的计划的文件）。
func (s *Store) PurgePlanFiles(_ context.Context, _ time.Duration, limit int) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return 0, s.err
	}
	n := 0
	for _, p := range s.plans {
		if n >= limit {
			break
		}
		if _, ok := s.planFiles[p.RunID]; ok && !provisioncontract.PlanOpen(p.Status) && p.Status != provisioncontract.PlanBlocked {
			delete(s.planFiles, p.RunID)
			n++
		}
	}
	return n, nil
}

// ---------------------------------------------------------------------------
// 其它测试替身
// ---------------------------------------------------------------------------

// Cipher 测试用的加解密器：真实的 kit/secretbox，固定的测试主密钥。
type Cipher struct {
	box *secretbox.Box
}

// NewCipher new a Cipher.
func NewCipher() *Cipher {
	box, err := secretbox.New("provision-engine-unit-test-master-key")
	if err != nil {
		panic(err) // 测试装配：固定的合法密钥不会失败
	}
	return &Cipher{box: box}
}

// Seal implements biz.Cipher.
func (c *Cipher) Seal(plaintext string) ([]byte, error) { return c.box.Seal(plaintext) }

// Open implements biz.Cipher.
func (c *Cipher) Open(ciphertext []byte) (string, error) { return c.box.Open(ciphertext) }

// Observer 记录指标调用的测试替身（并发安全）。
type Observer struct {
	mu    sync.Mutex
	calls map[string]int
	runs  map[string]int
}

var _ biz.Observer = (*Observer)(nil)

// NewObserver new an Observer.
func NewObserver() *Observer {
	return &Observer{calls: map[string]int{}, runs: map[string]int{}}
}

// ObserveCall implements biz.Observer.
func (o *Observer) ObserveCall(_ context.Context, op, result string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.calls[op+"/"+result]++
}

// AddRuns implements biz.Observer.
func (o *Observer) AddRuns(_ context.Context, event string, n int) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.runs[event] += n
}

// Calls 某个「调用名/结果」被记录的次数。
func (o *Observer) Calls(key string) int {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.calls[key]
}

// Runs 某个运行事件的累计条数。
func (o *Observer) Runs(event string) int {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.runs[event]
}
