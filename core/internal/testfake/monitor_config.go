package testfake

import (
	"cmp"
	"context"
	"slices"
	"strings"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/monitor"
	mc "github.com/lanyulei/reborn/backend/kit/monitorcontract"
)

// ---- 分组与角色授权 ----

type monitorGroupView struct{ s *MonitorStore }

// Groups 返回分组仓储视图。
func (s *MonitorStore) Groups() biz.GroupRepo { return monitorGroupView{s} }

func (v monitorGroupView) ListAll(context.Context) ([]*biz.RuleGroup, error) {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	v.s.treeReads++
	out := make([]*biz.RuleGroup, 0, len(v.s.groups))
	for _, g := range v.s.groups {
		cp := *g
		out = append(out, &cp)
	}
	slices.SortFunc(out, func(a, b *biz.RuleGroup) int {
		return cmp.Or(cmp.Compare(len(a.Path), len(b.Path)), cmp.Compare(a.Sort, b.Sort), cmp.Compare(a.Name, b.Name), cmp.Compare(a.ID, b.ID))
	})
	return out, nil
}

// RuleCounts implements biz.GroupRepo.
func (v monitorGroupView) RuleCounts(context.Context) (map[string]int32, error) {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	v.s.countReads++
	out := map[string]int32{}
	for _, r := range v.s.rules {
		out[r.Spec.GroupID]++
	}
	return out, nil
}

func (v monitorGroupView) nameTaken(parentID, name, exceptID string) bool {
	for _, g := range v.s.groups {
		if g.ParentID == parentID && g.Name == name && g.ID != exceptID {
			return true
		}
	}
	return false
}

func (v monitorGroupView) Create(_ context.Context, g *biz.RuleGroup, _ string) error {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	if len(v.s.groups) >= biz.MaxGroups {
		return biz.GroupInvalid("at most %d rule groups", biz.MaxGroups)
	}
	path := "/"
	if g.ParentID != "" {
		p, ok := v.s.groups[g.ParentID]
		if !ok {
			return biz.ErrGroupNotFound
		}
		if strings.Count(p.Path, "/")-1 >= biz.MaxGroupDepth {
			return biz.GroupInvalid("rule groups can be nested at most %d levels", biz.MaxGroupDepth)
		}
		path = p.Path
	}
	if v.nameTaken(g.ParentID, g.Name, "") {
		return biz.ErrGroupNameExists
	}
	cp := *g
	cp.Path, cp.CreateTime, cp.UpdateTime = path+g.ID+"/", v.s.now(), v.s.now()
	g.Path = cp.Path
	v.s.groups[g.ID] = &cp
	v.s.cfg[mc.CfgRuleGroup]++
	return nil
}

func (v monitorGroupView) Update(_ context.Context, g *biz.RuleGroup, _ string) error {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	cur, ok := v.s.groups[g.ID]
	if !ok {
		return biz.ErrGroupNotFound
	}
	if v.nameTaken(cur.ParentID, g.Name, g.ID) {
		return biz.ErrGroupNameExists
	}
	cur.Name, cur.Description, cur.Sort, cur.UpdateTime = g.Name, g.Description, g.Sort, v.s.now()
	v.s.cfg[mc.CfgRuleGroup]++
	return nil
}

func (v monitorGroupView) Delete(_ context.Context, id, _ string) error {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	if _, ok := v.s.groups[id]; !ok {
		return biz.ErrGroupNotFound
	}
	for _, g := range v.s.groups {
		if g.ParentID == id {
			return biz.ErrGroupInUse
		}
	}
	for _, r := range v.s.rules {
		if r.Spec.GroupID == id {
			return biz.ErrGroupInUse
		}
	}
	mutes, subs := 0, 0
	for _, m := range v.s.mutes {
		if m.Spec.GroupID == id {
			mutes++
		}
	}
	for _, sub := range v.s.subs {
		if slices.Contains(sub.Spec.GroupIDs, id) {
			subs++
		}
	}
	if mutes > 0 || subs > 0 {
		return biz.GroupReferenced(mutes, subs)
	}
	delete(v.s.groups, id)
	v.s.scopes = slices.DeleteFunc(v.s.scopes, func(rs *biz.RoleScope) bool { return rs.GroupID == id })
	v.s.cfg[mc.CfgRuleGroup]++
	return nil
}

type monitorRoleScopeView struct{ s *MonitorStore }

// RoleScopes 返回角色授权仓储视图。
func (s *MonitorStore) RoleScopes() biz.RoleScopeRepo { return monitorRoleScopeView{s} }

func (v monitorRoleScopeView) filter(keep func(*biz.RoleScope) bool) []*biz.RoleScope {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	var out []*biz.RoleScope
	for _, rs := range v.s.scopes {
		if keep(rs) {
			cp := *rs
			out = append(out, &cp)
		}
	}
	return out
}

func (v monitorRoleScopeView) ListByRoles(_ context.Context, roleIDs []string) ([]*biz.RoleScope, error) {
	return v.filter(func(rs *biz.RoleScope) bool { return slices.Contains(roleIDs, rs.RoleID) }), nil
}

func (v monitorRoleScopeView) ListByGroups(_ context.Context, groupIDs []string) ([]*biz.RoleScope, error) {
	return v.filter(func(rs *biz.RoleScope) bool { return slices.Contains(groupIDs, rs.GroupID) }), nil
}

func (v monitorRoleScopeView) Replace(_ context.Context, groupID string, items []*biz.RoleScope, actor string) error {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	if _, ok := v.s.groups[groupID]; !ok {
		return biz.ErrGroupNotFound
	}
	v.s.scopes = slices.DeleteFunc(v.s.scopes, func(rs *biz.RoleScope) bool { return rs.GroupID == groupID })
	for _, it := range items {
		v.s.scopes = append(v.s.scopes, &biz.RoleScope{RoleID: it.RoleID, GroupID: groupID, Level: it.Level, UpdateUser: actor, UpdateTime: v.s.now()})
	}
	return nil
}

// ---- 数据源 ----

type monitorDatasourceView struct{ s *MonitorStore }

// Datasources 返回数据源仓储视图。
func (s *MonitorStore) Datasources() biz.DatasourceRepo { return monitorDatasourceView{s} }

func (v monitorDatasourceView) view(d *biz.Datasource) *biz.Datasource {
	cp := *d
	cp.HasSecret = len(v.s.secrets[d.ID]) > 0
	for _, r := range v.s.rules {
		if slices.Contains(r.Spec.DatasourceIDs, d.ID) {
			cp.RuleCount++
		}
	}
	return &cp
}

func (v monitorDatasourceView) all() []*biz.Datasource {
	out := make([]*biz.Datasource, 0, len(v.s.sources))
	for _, d := range v.s.sources {
		out = append(out, v.view(d))
	}
	slices.SortFunc(out, func(a, b *biz.Datasource) int { return cmp.Or(cmp.Compare(a.Name, b.Name), cmp.Compare(a.ID, b.ID)) })
	return out
}

func (v monitorDatasourceView) List(_ context.Context, f biz.DatasourceFilter, page, pageSize int64) ([]*biz.Datasource, int64, error) {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	items := slices.DeleteFunc(v.all(), func(d *biz.Datasource) bool {
		return (f.Keyword != "" && !strings.Contains(d.Name+d.URL+d.Description, f.Keyword)) ||
			(f.Enabled != nil && d.Enabled != *f.Enabled) || (f.HealthStatus != nil && d.HealthStatus != *f.HealthStatus)
	})
	out, total := pageOf(items, page, pageSize)
	return out, total, nil
}

func (v monitorDatasourceView) Get(_ context.Context, id string) (*biz.Datasource, error) {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	d, ok := v.s.sources[id]
	if !ok {
		return nil, biz.ErrDatasourceNotFound
	}
	return v.view(d), nil
}

func (v monitorDatasourceView) ListOptions(_ context.Context, enabledOnly bool) ([]*biz.Datasource, error) {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	return slices.DeleteFunc(v.all(), func(d *biz.Datasource) bool { return enabledOnly && !d.Enabled }), nil
}

func (v monitorDatasourceView) Briefs(_ context.Context, ids []string) (map[string]biz.DatasourceBrief, error) {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	out := map[string]biz.DatasourceBrief{}
	for _, id := range ids {
		if d, ok := v.s.sources[id]; ok {
			out[id] = biz.DatasourceBrief{Name: d.Name, Enabled: d.Enabled}
		}
	}
	return out, nil
}

// WriteTargets implements biz.DatasourceRepo：数据源的名称、启用状态与是否配置了 Remote Write 地址（口径同 data 层）。
func (v monitorDatasourceView) WriteTargets(_ context.Context, ids []string) (map[string]biz.DatasourceWriteTarget, error) {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	out := map[string]biz.DatasourceWriteTarget{}
	for _, id := range ids {
		if d, ok := v.s.sources[id]; ok {
			out[id] = biz.DatasourceWriteTarget{Name: d.Name, Enabled: d.Enabled, HasWriteURL: d.RemoteWriteURL != ""}
		}
	}
	return out, nil
}

func (v monitorDatasourceView) GetSecret(_ context.Context, id string) ([]byte, error) {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	if _, ok := v.s.sources[id]; !ok {
		return nil, biz.ErrDatasourceNotFound
	}
	return v.s.secrets[id], nil
}

func (v monitorDatasourceView) put(d *biz.Datasource, actor string) {
	if d.IsDefault {
		for _, o := range v.s.sources {
			if o.ID != d.ID && o.IsDefault {
				o.IsDefault = false
				o.Version++
			}
		}
	}
	cp := *d
	cp.UpdateUser, cp.UpdateTime = actor, v.s.now()
	v.s.sources[d.ID] = &cp
	v.s.cfg[mc.CfgDatasource]++
}

func (v monitorDatasourceView) nameTaken(name, exceptID string) bool {
	for _, d := range v.s.sources {
		if d.Name == name && d.ID != exceptID {
			return true
		}
	}
	return false
}

func (v monitorDatasourceView) Create(_ context.Context, d *biz.Datasource, sealed []byte, actor string) error {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	if v.nameTaken(d.Name, "") {
		return biz.ErrDatasourceNameExists
	}
	d.Version, d.CreateTime = 1, v.s.now()
	v.put(d, actor)
	if len(sealed) > 0 {
		v.s.secrets[d.ID] = sealed
	}
	return nil
}

// EnsureSelfMonitor 与 data 层同语义：固定主键已存在（含软删）返回 false，名称被占用也按已存在处理。
func (v monitorDatasourceView) EnsureSelfMonitor(_ context.Context, d *biz.Datasource) (bool, error) {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	if _, ok := v.s.sources[d.ID]; ok {
		return false, nil
	}
	if v.nameTaken(d.Name, "") {
		return false, nil
	}
	d.Version, d.CreateTime = 1, v.s.now()
	v.put(d, "")
	return true, nil
}

func (v monitorDatasourceView) Update(_ context.Context, d *biz.Datasource, secret biz.SecretChange, expectVersion int32, actor string) error {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	cur, ok := v.s.sources[d.ID]
	if !ok {
		return biz.ErrDatasourceNotFound
	}
	if cur.Version != expectVersion {
		return biz.ErrVersionConflict
	}
	if v.nameTaken(d.Name, d.ID) {
		return biz.ErrDatasourceNameExists
	}
	d.Version, d.CreateTime = cur.Version+1, cur.CreateTime
	d.HealthStatus, d.HealthError, d.HealthTime = cur.HealthStatus, cur.HealthError, cur.HealthTime
	v.put(d, actor)
	if secret.Set {
		delete(v.s.secrets, d.ID)
		if len(secret.Sealed) > 0 {
			v.s.secrets[d.ID] = secret.Sealed
		}
	}
	return nil
}

func (v monitorDatasourceView) Delete(_ context.Context, id, _ string) error {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	if _, ok := v.s.sources[id]; !ok {
		return biz.ErrDatasourceNotFound
	}
	var names []string
	for _, r := range v.s.rules {
		if slices.Contains(r.Spec.DatasourceIDs, id) {
			names = append(names, r.Spec.Name)
		}
	}
	if len(names) > 0 {
		slices.Sort(names)
		return biz.DatasourceInUse(names, len(names))
	}
	delete(v.s.sources, id)
	delete(v.s.secrets, id)
	v.s.cfg[mc.CfgDatasource]++
	return nil
}

// ---- 规则 ----

type monitorRuleView struct{ s *MonitorStore }

// Rules 返回规则仓储视图。
func (s *MonitorStore) Rules() biz.RuleRepo { return monitorRuleView{s} }

func (v monitorRuleView) sorted(keep func(*biz.Rule) bool) []*biz.Rule {
	var out []*biz.Rule
	for _, r := range v.s.rules {
		if keep(r) {
			out = append(out, cloneRule(r))
		}
	}
	slices.SortFunc(out, func(a, b *biz.Rule) int {
		return cmp.Or(cmp.Compare(a.Spec.GroupID, b.Spec.GroupID), cmp.Compare(a.Spec.Name, b.Spec.Name), cmp.Compare(a.ID, b.ID))
	})
	return out
}

func (v monitorRuleView) List(_ context.Context, f biz.RuleFilter, page, pageSize int64) ([]*biz.Rule, int64, error) {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	items := v.sorted(func(r *biz.Rule) bool {
		s := &r.Spec
		if !inGroups(f.Groups, s.GroupID) || (f.Enabled != nil && s.Enabled != *f.Enabled) ||
			(f.EscalationID != "" && s.EscalationID != f.EscalationID) {
			return false
		}
		if f.Keyword != "" && !strings.Contains(s.Name+s.Description+s.Queries[0].Expr, f.Keyword) {
			return false
		}
		if f.Severity != nil && !slices.ContainsFunc(s.Queries, func(q mc.Query) bool { return q.Severity == *f.Severity }) {
			return false
		}
		if f.DatasourceID != "" && s.DatasourceScope != mc.DatasourceScopeAll && !slices.Contains(s.DatasourceIDs, f.DatasourceID) {
			return false
		}
		for k, val := range f.Labels {
			if s.Labels[k] != val {
				return false
			}
		}
		return true
	})
	out, total := pageOf(items, page, pageSize)
	return out, total, nil
}

func (v monitorRuleView) Get(_ context.Context, id string) (*biz.Rule, error) {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	r, ok := v.s.rules[id]
	if !ok {
		return nil, biz.ErrRuleNotFound
	}
	return cloneRule(r), nil
}

func (v monitorRuleView) ListByIDs(_ context.Context, ids []string) ([]*biz.Rule, error) {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	return v.sorted(func(r *biz.Rule) bool { return slices.Contains(ids, r.ID) }), nil
}

func (v monitorRuleView) Names(_ context.Context, ids []string) (map[string]string, error) {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	out := map[string]string{}
	for _, id := range ids {
		if r, ok := v.s.rules[id]; ok {
			out[id] = r.Spec.Name
		}
	}
	return out, nil
}

func (v monitorRuleView) FindByNames(_ context.Context, groupID string, names []string) (map[string]string, error) {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	out := map[string]string{}
	for _, r := range v.s.rules {
		if r.Spec.GroupID == groupID && slices.Contains(names, r.Spec.Name) {
			out[r.Spec.Name] = r.ID
		}
	}
	return out, nil
}

func (v monitorRuleView) ListByGroups(_ context.Context, groups biz.GroupFilter, limit int) ([]*biz.Rule, error) {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	items := v.sorted(func(r *biz.Rule) bool { return inGroups(groups, r.Spec.GroupID) })
	return items[:min(len(items), limit)], nil
}

func (v monitorRuleView) nameTaken(groupID, name, exceptID string) bool {
	for _, r := range v.s.rules {
		if r.Spec.GroupID == groupID && r.Spec.Name == name && r.ID != exceptID {
			return true
		}
	}
	return false
}

func (v monitorRuleView) checkRefs(spec *biz.RuleSpec) error {
	if _, ok := v.s.groups[spec.GroupID]; !ok {
		return biz.ErrGroupNotFound
	}
	for _, id := range spec.DatasourceIDs {
		if _, ok := v.s.sources[id]; !ok {
			return biz.ErrRuleDatasourceMissing
		}
	}
	return nil
}

func (v monitorRuleView) snapshot(r *biz.Rule, change biz.RuleChange) {
	spec := cloneRule(r).Spec
	v.s.versions[r.ID] = append(v.s.versions[r.ID], &biz.RuleVersion{
		RuleID: r.ID, Version: r.Version, Action: change.Action, Summary: change.Summary, OperatorID: change.Operator,
		CreateTime: v.s.now(), Spec: &spec,
	})
}

func (v monitorRuleView) Create(_ context.Context, r *biz.Rule, change biz.RuleChange) error {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	if err := v.checkRefs(&r.Spec); err != nil {
		return err
	}
	if v.nameTaken(r.Spec.GroupID, r.Spec.Name, "") {
		return biz.ErrRuleNameExists
	}
	now := v.s.now()
	r.Version, r.SpecTime, r.CreateTime, r.UpdateTime = 1, now, now, now
	v.s.rules[r.ID] = cloneRule(r)
	v.snapshot(r, change)
	return nil
}

func (v monitorRuleView) Update(_ context.Context, r *biz.Rule, expectVersion int32, change biz.RuleChange) error {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	cur, ok := v.s.rules[r.ID]
	if !ok {
		return biz.ErrRuleNotFound
	}
	if cur.Version != expectVersion {
		return biz.ErrVersionConflict
	}
	if err := v.checkRefs(&r.Spec); err != nil {
		return err
	}
	if v.nameTaken(r.Spec.GroupID, r.Spec.Name, r.ID) {
		return biz.ErrRuleNameExists
	}
	r.Version, r.UpdateTime, r.CreateTime, r.SpecTime = cur.Version+1, v.s.now(), cur.CreateTime, cur.SpecTime
	if change.BumpSpecTime {
		r.SpecTime = v.s.now()
	}
	v.s.rules[r.ID] = cloneRule(r)
	v.snapshot(r, change)
	return nil
}

func (v monitorRuleView) Delete(_ context.Context, r *biz.Rule, change biz.RuleChange) error {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	cur, ok := v.s.rules[r.ID]
	if !ok {
		return biz.ErrRuleNotFound
	}
	if cur.Version != r.Version {
		return biz.ErrVersionConflict
	}
	cur.Version++
	v.snapshot(cur, change)
	delete(v.s.rules, r.ID)
	v.s.deleted[r.ID] = true
	return nil
}

type monitorVersionView struct{ s *MonitorStore }

// Versions 返回规则版本仓储视图。
func (s *MonitorStore) Versions() biz.RuleVersionReader { return monitorVersionView{s} }

func (v monitorVersionView) List(_ context.Context, ruleID string, page, pageSize int64) ([]*biz.RuleVersion, int64, error) {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	var items []*biz.RuleVersion
	for _, ver := range slices.Backward(v.s.versions[ruleID]) {
		cp := *ver
		cp.Spec = nil
		items = append(items, &cp)
	}
	out, total := pageOf(items, page, pageSize)
	return out, total, nil
}

func (v monitorVersionView) Get(_ context.Context, ruleID string, version int32) (*biz.RuleVersion, error) {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	for _, ver := range v.s.versions[ruleID] {
		if ver.Version == version {
			cp := *ver
			spec := *ver.Spec
			cp.Spec = &spec
			return &cp, nil
		}
	}
	return nil, biz.ErrRuleVersionNotFound
}

type monitorEvalView struct{ s *MonitorStore }

// Evals 返回评估状态仓储视图。
func (s *MonitorStore) Evals() biz.EvalReader { return monitorEvalView{s} }

func (v monitorEvalView) ListTasks(_ context.Context, ruleIDs []string) (map[string][]*biz.EvalTask, error) {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	out := map[string][]*biz.EvalTask{}
	for _, id := range ruleIDs {
		for _, t := range v.s.tasks[id] {
			cp := *t
			out[id] = append(out[id], &cp)
		}
	}
	return out, nil
}

func (v monitorEvalView) ListRecords(_ context.Context, f biz.EvalRecordFilter, page, pageSize int64) ([]*biz.EvalRecord, int64, error) {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	var items []*biz.EvalRecord
	for _, r := range v.s.records {
		if r.RuleID == f.RuleID && (f.DatasourceID == "" || r.DatasourceID == f.DatasourceID) && (f.Status == nil || r.Status == *f.Status) {
			items = append(items, r)
		}
	}
	out, total := pageOf(items, page, pageSize)
	return out, total, nil
}
