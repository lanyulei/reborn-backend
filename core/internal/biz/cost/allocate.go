package biz

import (
	"context"
	"log/slog"
	"math"
	"strings"

	"github.com/lanyulei/reborn/backend/kit/deps"
	"github.com/lanyulei/reborn/backend/kit/idgen"
	"github.com/lanyulei/reborn/backend/kit/txrun"
)

const (
	// allocPage 重算归属一页的资源数。
	allocPage = 1000
	// previewScan 预览至多扫描的资源数；previewSamples 返回的示例数。
	previewScan    = 50_000
	previewSamples = 10
)

// AllocDeps 分摊用例的依赖。
type AllocDeps struct {
	Alloc AllocRepo
	Depts Depts
	CIs   CILookup
	Txs   txrun.Manager
	Log   *slog.Logger
}

// AllocUsecase 分摊规则的管理与归属重算。
//
// 归属是资源上的属性（部门 + 命中的规则），汇总表按它聚合；共享规则命中的资源部门为空、规则非空，汇总时按规则的
// 占比拆给多个部门（占比的解析在 data 层，见 share.go）。规则每次增删改都把规则集版本 +1；后台循环发现
// 「版本 ≠ 已应用版本」就把全部资源按新规则重算一遍，再重建受影响账号的汇总。入库时也按当时的规则打归属
// （见 Ingestor），所以平时不需要重算。CMDB 里资源的环境 / 负责人 / 标签变了不触发重算：下一次例行拉取
// （最近几天有费用的资源）会重新关联并重算它的归属。
type AllocUsecase struct{ d AllocDeps }

// NewAllocUsecase new an AllocUsecase.
func NewAllocUsecase(d AllocDeps) (*AllocUsecase, error) {
	if err := deps.Require("cost allocation usecase", map[string]any{
		"Alloc": d.Alloc, "Depts": d.Depts, "CIs": d.CIs, "Txs": d.Txs, "Log": d.Log,
	}); err != nil {
		return nil, err
	}
	return &AllocUsecase{d: d}, nil
}

// List 全部规则（按生效顺序）与规则集的应用进度。
func (uc *AllocUsecase) List(ctx context.Context) ([]*AllocRule, AllocState, error) {
	rules, err := uc.d.Alloc.ListRules(ctx)
	if err != nil {
		return nil, AllocState{}, err
	}
	if err := uc.fillDeptNames(ctx, rules...); err != nil {
		return nil, AllocState{}, err
	}
	state, err := uc.d.Alloc.State(ctx)
	return rules, state, err
}

func (uc *AllocUsecase) fillDeptNames(ctx context.Context, rules ...*AllocRule) error {
	ids := make([]string, 0, len(rules))
	for _, r := range rules {
		if r.DeptID != "" {
			ids = append(ids, r.DeptID)
		}
		for _, sh := range r.Shares {
			ids = append(ids, sh.DeptID)
		}
	}
	names, err := uc.d.Depts.Names(ctx, ids)
	if err != nil {
		return err
	}
	for _, r := range rules {
		r.DeptName = names[r.DeptID]
		for i := range r.Shares {
			r.Shares[i].DeptName = names[r.Shares[i].DeptID]
		}
	}
	return nil
}

// normalize 整理并校验规则内容；目标部门（或共享的各部门）必须存在。
func (uc *AllocUsecase) normalize(ctx context.Context, r *AllocRule) error {
	r.Name = strings.TrimSpace(r.Name)
	if r.Name == "" {
		return Detail(ErrInvalidArgument, "name is required")
	}
	if err := validateConditions(r.Conditions); err != nil {
		return err
	}
	if err := validateShares(r.ShareMode, r.Shares); err != nil {
		return err
	}
	if r.ShareMode != ShareSingle {
		if r.DeptID != "" {
			return Detail(ErrInvalidArgument, "a shared rule has no single target department")
		}
		ids := make([]string, len(r.Shares))
		for i, sh := range r.Shares {
			ids[i] = sh.DeptID
		}
		names, err := uc.d.Depts.Names(ctx, ids)
		if err != nil {
			return err
		}
		for i := range r.Shares {
			name, ok := names[r.Shares[i].DeptID]
			if !ok {
				return Detail(ErrInvalidArgument, "share %d: the department does not exist", i+1)
			}
			r.Shares[i].DeptName = name
		}
		return nil
	}
	names, err := uc.d.Depts.Names(ctx, []string{r.DeptID})
	if err != nil {
		return err
	}
	name, ok := names[r.DeptID]
	if !ok {
		return Detail(ErrInvalidArgument, "the target department does not exist")
	}
	r.DeptName = name
	return nil
}

// Create 新建规则。
func (uc *AllocUsecase) Create(ctx context.Context, userID string, r *AllocRule) (*AllocRule, error) {
	if err := uc.normalize(ctx, r); err != nil {
		return nil, err
	}
	var err error
	if r.ID, err = idgen.NewID(); err != nil {
		return nil, err
	}
	if err := uc.d.Alloc.CreateRule(ctx, r, userID, MaxAllocRules); err != nil {
		return nil, err
	}
	recordChange(ctx, uc.d.Txs, auditObjectRule, r.ID, r.Name, auditCreate, nil, ruleSnapshot(r))
	return uc.get(ctx, r.ID)
}

// Update 修改规则（乐观锁）。
func (uc *AllocUsecase) Update(ctx context.Context, userID string, r *AllocRule) (*AllocRule, error) {
	before, err := uc.get(ctx, r.ID)
	if err != nil {
		return nil, err
	}
	if err := uc.normalize(ctx, r); err != nil {
		return nil, err
	}
	if err := uc.d.Alloc.UpdateRule(ctx, r, userID); err != nil {
		return nil, err
	}
	recordChange(ctx, uc.d.Txs, auditObjectRule, r.ID, r.Name, auditUpdate, ruleSnapshot(before), ruleSnapshot(r))
	return uc.get(ctx, r.ID)
}

// Delete 删除规则；归在它名下的资源在下一次重算时改归别的规则或变成未分摊。
func (uc *AllocUsecase) Delete(ctx context.Context, userID, id string) error {
	before, err := uc.get(ctx, id)
	if err != nil {
		return err
	}
	if err := uc.d.Alloc.DeleteRule(ctx, id, userID); err != nil {
		return err
	}
	recordChange(ctx, uc.d.Txs, auditObjectRule, id, before.Name, auditDelete, ruleSnapshot(before), nil)
	return nil
}

func (uc *AllocUsecase) get(ctx context.Context, id string) (*AllocRule, error) {
	r, err := uc.d.Alloc.GetRule(ctx, id)
	if err != nil {
		return nil, err
	}
	return r, uc.fillDeptNames(ctx, r)
}

// ruleSnapshot 规则的变更记录快照。
func ruleSnapshot(r *AllocRule) map[string]any {
	conds := make([]any, 0, len(r.Conditions))
	for _, c := range r.Conditions {
		m := map[string]any{"field": c.Field, "op": c.Op}
		if c.Key != "" {
			m["key"] = c.Key
		}
		if len(c.Values) > 0 {
			vals := make([]any, len(c.Values))
			for i, v := range c.Values {
				vals[i] = v
			}
			m["values"] = vals
		}
		conds = append(conds, m)
	}
	out := map[string]any{
		"name": r.Name, "priority": r.Priority, "enabled": r.Enabled, "conditions": conds,
		"dept": r.DeptName, "dept_id": r.DeptID, "description": r.Description,
	}
	if r.ShareMode != ShareSingle {
		shares := make([]any, 0, len(r.Shares))
		for _, sh := range r.Shares {
			shares = append(shares, map[string]any{"dept": sh.DeptName, "dept_id": sh.DeptID, "weight": sh.Weight})
		}
		out["share_mode"], out["shares"] = r.ShareMode, shares
	}
	return out
}

// Preview 预览一组条件能命中多少已有资源。
type Preview struct {
	Matched   int64
	Scanned   int64
	Truncated bool
	Samples   []string
}

// usesCI 报告条件里有没有用到 CMDB 属性（没有就不必去查 CMDB）。
func usesCI(conds []Condition) bool {
	for _, c := range conds {
		switch c.Field {
		case FieldCIEnv, FieldCIOwner, FieldCITag, FieldCIModel:
			return true
		}
	}
	return false
}

// Preview 用一组条件去试已有的资源（不看别的规则、不看优先级），至多扫 previewScan 个。
func (uc *AllocUsecase) Preview(ctx context.Context, conds []Condition) (*Preview, error) {
	if err := validateConditions(conds); err != nil {
		return nil, err
	}
	rs := NewRuleSet(0, []*AllocRule{{ID: "preview", Enabled: true, Conditions: conds}})
	withCI := usesCI(conds)
	out := &Preview{}
	after := ""
	for out.Scanned < previewScan {
		page, err := uc.d.Alloc.ResourcesAfter(ctx, math.MaxInt64, after, allocPage)
		if err != nil {
			return nil, err
		}
		if len(page) == 0 {
			return out, nil
		}
		if withCI {
			if err := attachCIs(ctx, uc.d.CIs, dimsOf(page)); err != nil {
				return nil, err
			}
		}
		for _, r := range page {
			out.Scanned++
			if rs.Match(AllocSubject{AccountID: r.AccountID, ResourceDim: &r.ResourceDim}) == nil {
				continue
			}
			out.Matched++
			if len(out.Samples) < previewSamples {
				out.Samples = append(out.Samples, resourceLabel(&r.ResourceDim))
			}
		}
		after = page[len(page)-1].ID
		if len(page) < allocPage {
			return out, nil
		}
	}
	out.Truncated = true
	return out, nil
}

func dimsOf(page []*StoredResource) []*ResourceDim {
	dims := make([]*ResourceDim, len(page))
	for i, r := range page {
		dims[i] = &r.ResourceDim
	}
	return dims
}

// resourceLabel 给人看的资源称呼。
func resourceLabel(d *ResourceDim) string {
	switch {
	case d.ResourceName != "" && d.ResourceID != "":
		return d.ResourceName + " (" + d.ResourceID + ")"
	case d.ResourceID != "":
		return d.ResourceID
	case d.ResourceName != "":
		return d.ResourceName
	}
	return d.ServiceCode + " / " + d.Region
}

// Reallocate 规则集有变化时把全部资源按新规则重算归属，再重建受影响账号的汇总。返回重算的资源数。
//
// 多实例：会话级建议锁保证同一时刻只有一个实例在重算；抢不到直接返回。中途崩溃不丢东西——归属按页提交，
// 「汇总待重建」的标记与归属同事务写入，下一轮先把剩下的资源算完、再把标记着的账号重建。
func (uc *AllocUsecase) Reallocate(ctx context.Context) (int, error) {
	state, err := uc.d.Alloc.State(ctx)
	if err != nil {
		return 0, err
	}
	dirty, err := uc.d.Alloc.DirtyAccounts(ctx)
	if err != nil {
		return 0, err
	}
	if state.Version == state.AppliedVersion && len(dirty) == 0 {
		return 0, nil
	}
	unlock, ok, err := uc.d.Alloc.TryLock(ctx)
	if err != nil || !ok {
		return 0, err
	}
	defer unlock()

	version, rules, err := uc.d.Alloc.Snapshot(ctx)
	if err != nil {
		return 0, err
	}
	rs := NewRuleSet(version, rules)
	total, changed, after := 0, 0, ""
	for {
		if err := ctx.Err(); err != nil {
			return total, err
		}
		page, err := uc.d.Alloc.ResourcesAfter(ctx, version, after, allocPage)
		if err != nil {
			return total, err
		}
		if len(page) == 0 {
			break
		}
		dims := dimsOf(page)
		if err := attachCIs(ctx, uc.d.CIs, dims); err != nil {
			return total, err
		}
		rows := make([]ResourceAlloc, len(page))
		for i, r := range page {
			rows[i] = ResourceAlloc{ID: r.ID}
			if r.CI != nil {
				rows[i].CIID = r.CI.ID
			}
			if hit := rs.Match(AllocSubject{AccountID: r.AccountID, ResourceDim: dims[i]}); hit != nil {
				rows[i].DeptID, rows[i].RuleID = hit.DeptID, hit.ID
			}
		}
		n, err := uc.d.Alloc.ApplyAllocations(ctx, version, rows)
		if err != nil {
			return total, err
		}
		total, changed, after = total+len(page), changed+n, page[len(page)-1].ID
	}
	if dirty, err = uc.d.Alloc.DirtyAccounts(ctx); err != nil {
		return total, err
	}
	for _, id := range dirty {
		if err := ctx.Err(); err != nil {
			return total, err
		}
		if err := uc.d.Alloc.RebuildDaily(ctx, id); err != nil {
			return total, err
		}
	}
	if err := uc.d.Alloc.MarkApplied(ctx, version); err != nil {
		return total, err
	}
	uc.d.Log.InfoContext(ctx, "cost allocation rules applied", "version", version, "resources", total, "changed", changed, "accounts_rebuilt", len(dirty))
	return total, nil
}
