package testfake

import (
	"context"
	"fmt"
	"slices"
	"sort"
	"sync"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/job"
)

// ---------------------------------------------------------------------------
// 脚本库 / 高危规则 / 全局策略
// ---------------------------------------------------------------------------

type jobScriptView struct{ s *JobStore }

// Scripts 脚本库仓储视图。
func (s *JobStore) Scripts() biz.ScriptRepo { return jobScriptView{s} }

func (v jobScriptView) List(_ context.Context, f biz.ScriptFilter, page, pageSize int64) ([]*biz.Script, int64, error) {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	var items []*biz.Script
	for _, sc := range v.s.scripts {
		if jobContains(f.Keyword, sc.Name, sc.Description) && (f.Interpreter == "" || f.Interpreter == sc.Interpreter) {
			c := *sc
			c.Content = ""
			items = append(items, &c)
		}
	}
	sort.Slice(items, func(i, j int) bool { return items[i].ID > items[j].ID })
	out, total := jobPage(items, page, pageSize)
	return out, total, nil
}

func (v jobScriptView) Get(_ context.Context, id string) (*biz.Script, error) {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	sc := v.s.scripts[id]
	if sc == nil {
		return nil, biz.ErrScriptNotFound
	}
	c := *sc
	return &c, nil
}

func (v jobScriptView) Write(_ context.Context, op biz.WriteOp, sc *biz.Script, expectVersion int32, actor string) error {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	cur := v.s.scripts[sc.ID]
	if op != biz.OpCreate && cur == nil {
		return biz.ErrScriptNotFound
	}
	if op == biz.OpDelete {
		delete(v.s.scripts, sc.ID)
		return nil
	}
	for _, other := range v.s.scripts {
		if other.Name == sc.Name && other.ID != sc.ID {
			return biz.ErrScriptNameExists
		}
	}
	row := *sc
	row.Size, row.UpdateTime, row.UpdateUser, row.Version, row.CreateTime = int32(len(sc.Content)), v.s.now(), actor, 1, v.s.now() //nolint:gosec // 测试数据
	if op == biz.OpUpdate {
		if cur.Version != expectVersion {
			return biz.ErrVersionConflict
		}
		row.Version, row.CreateTime = expectVersion+1, cur.CreateTime
	}
	v.s.scripts[sc.ID] = &row
	return nil
}

type jobRiskRuleView struct{ s *JobStore }

// RiskRules 高危命令规则仓储视图。
func (s *JobStore) RiskRules() biz.RiskRuleRepo { return jobRiskRuleView{s} }

func (v jobRiskRuleView) List(context.Context) ([]*biz.RiskRule, error) {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	items := make([]*biz.RiskRule, 0, len(v.s.rules))
	for _, r := range v.s.rules {
		c := *r
		items = append(items, &c)
	}
	sort.Slice(items, func(i, j int) bool {
		if items[i].Action != items[j].Action {
			return items[i].Action < items[j].Action
		}
		return items[i].Name < items[j].Name
	})
	return items, nil
}

func (v jobRiskRuleView) Get(_ context.Context, id string) (*biz.RiskRule, error) {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	r := v.s.rules[id]
	if r == nil {
		return nil, biz.ErrRiskRuleNotFound
	}
	c := *r
	return &c, nil
}

func (v jobRiskRuleView) Write(_ context.Context, op biz.WriteOp, r *biz.RiskRule, expectVersion int32, actor string) error {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	cur := v.s.rules[r.ID]
	if op != biz.OpCreate && cur == nil {
		return biz.ErrRiskRuleNotFound
	}
	if op == biz.OpDelete {
		delete(v.s.rules, r.ID)
		return nil
	}
	for _, other := range v.s.rules {
		if other.Name == r.Name && other.ID != r.ID {
			return biz.ErrRiskRuleNameExists
		}
	}
	row := *r
	row.UpdateTime, row.UpdateUser, row.Version = v.s.now(), actor, 1
	if op == biz.OpUpdate {
		if cur.Version != expectVersion {
			return biz.ErrVersionConflict
		}
		row.Version = expectVersion + 1
	}
	v.s.rules[r.ID] = &row
	return nil
}

type jobPolicyView struct{ s *JobStore }

// Policies 全局策略仓储视图。
func (s *JobStore) Policies() biz.PolicyRepo { return jobPolicyView{s} }

func (v jobPolicyView) Get(context.Context) (*biz.Policy, error) {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	p := v.s.policy
	p.ProtectedEnvs = slices.Clone(p.ProtectedEnvs)
	return &p, nil
}

func (v jobPolicyView) Update(_ context.Context, p *biz.Policy, actor string) error {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	if p.Version != v.s.policy.Version {
		return biz.ErrVersionConflict
	}
	v.s.policy = biz.Policy{
		ProtectedEnvs: slices.Clone(p.ProtectedEnvs), ApprovalWorkflowKey: p.ApprovalWorkflowKey, AdhocApproval: p.AdhocApproval,
		MaxHosts: p.MaxHosts, Version: p.Version + 1, UpdateTime: v.s.now(), UpdateUser: actor,
	}
	return nil
}

// JobRuns 「执行作业」权限的测试替身：Denied 里的用户没有权限；Admins 里的是超级管理员，UserRoles 是各用户
// 启用的角色 ID（凭据使用范围的判定用）。
type JobRuns struct {
	Denied, OwnOnly, Admins map[string]bool
	UserRoles               map[string][]string
}

// CanRun implements biz.RunPermission.
func (r JobRuns) CanRun(_ context.Context, userID string) (bool, error) {
	return !r.Denied[userID], nil
}

// CanViewAll implements biz.RunPermission（OwnOnly 里的用户只能看自己的执行）。
func (r JobRuns) CanViewAll(_ context.Context, userID string) (bool, error) {
	return !r.OwnOnly[userID], nil
}

// Roles implements biz.RunPermission.
func (r JobRuns) Roles(_ context.Context, userID string) (bool, []string, error) {
	if r.Admins[userID] {
		return true, nil, nil
	}
	return false, r.UserRoles[userID], nil
}

// JobSources 触发来源名称的测试替身（恒为空）。
type JobSources struct{}

// SourceNames implements biz.TriggerNames.
func (JobSources) SourceNames(context.Context, []string, []string) (map[string]string, error) {
	return map[string]string{}, nil
}

// JobApprovals 审批流程的测试替身：记录发起的审批，由测试调用 Resolve 模拟流程结束。
type JobApprovals struct {
	mu sync.Mutex
	// Keys 可发起的流程标识 → 名称。
	Keys map[string]string
	// AutoApprove 发起即通过（模拟流程节点全部自动通过）。
	AutoApprove bool
	Started     []biz.ApprovalStart
	Cancelled   []string
	// Approvers 流程实例 ID → 处理人。
	Approvers map[string][]string
}

// Involved implements biz.Approvals.
func (a *JobApprovals) Involved(_ context.Context, instanceID, userID string) (bool, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	return slices.Contains(a.Approvers[instanceID], userID), nil
}

// Startable implements biz.Approvals.
func (a *JobApprovals) Startable(_ context.Context, key string) (string, bool, bool, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	name, ok := a.Keys[key]
	return name, ok, ok, nil
}

// StartTx implements biz.Approvals.
func (a *JobApprovals) StartTx(_ context.Context, _ biz.Tx, p biz.ApprovalStart) (biz.ApprovalOutcome, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if _, ok := a.Keys[p.DefinitionKey]; !ok {
		return biz.ApprovalOutcome{}, biz.ErrApprovalUnavailable
	}
	a.Started = append(a.Started, p)
	return biz.ApprovalOutcome{InstanceID: "018f3e1a-0e0e-7000-8000-" + fmt.Sprintf("%012d", len(a.Started)), Finished: a.AutoApprove, Approved: a.AutoApprove}, nil
}

// Cancel implements biz.Approvals.
func (a *JobApprovals) Cancel(_ context.Context, instanceID, _ string) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.Cancelled = append(a.Cancelled, instanceID)
	return nil
}

// Last 最近一次发起的审批。
func (a *JobApprovals) Last() (biz.ApprovalStart, bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if len(a.Started) == 0 {
		return biz.ApprovalStart{}, false
	}
	return a.Started[len(a.Started)-1], true
}

// JobFiles 文件服务的测试替身：按「用户 ID/文件 ID」存放内容。
type JobFiles struct {
	mu    sync.Mutex
	files map[string]biz.UploadedFile
}

// Put 预置一个文件。
func (f *JobFiles) Put(userID, fileID, name string, data []byte) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.files == nil {
		f.files = map[string]biz.UploadedFile{}
	}
	f.files[userID+"/"+fileID] = biz.UploadedFile{Name: name, Data: data}
}

// Read implements biz.Files.
func (f *JobFiles) Read(_ context.Context, userID, fileID string) (*biz.UploadedFile, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	file, ok := f.files[userID+"/"+fileID]
	if !ok {
		return nil, biz.ErrAdhocInvalid
	}
	return &file, nil
}
