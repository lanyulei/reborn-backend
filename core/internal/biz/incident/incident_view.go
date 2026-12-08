package biz

import (
	"context"

	"github.com/lanyulei/reborn/backend/kit/paging"
)

// ---------------------------------------------------------------------------
// 权限与视图
// ---------------------------------------------------------------------------

// access 当前用户对一条故障的角色。
type access struct {
	admin     bool
	commander bool
	responder bool
	watcher   bool
}

func (a access) canManage() bool { return a.admin || a.commander }
func (a access) canHandle() bool { return a.canManage() || a.responder }

func (uc *IncidentUsecase) accessOf(ctx context.Context, userID string, inc *Incident, members []*Member) (access, error) {
	admin, err := uc.d.Admins.IsAdmin(ctx, userID)
	if err != nil {
		return access{}, err
	}
	return roleOf(admin, userID, inc, members), nil
}

// roleOf 由超管标记与故障的指挥 / 成员得出角色（不读库）。
func roleOf(admin bool, userID string, inc *Incident, members []*Member) access {
	a := access{admin: admin, commander: inc.CommanderID != "" && inc.CommanderID == userID}
	for _, m := range members {
		if m.UserID != userID {
			continue
		}
		switch m.Role {
		case RoleResponder:
			a.responder = true
		case RoleWatcher:
			a.watcher = true
		}
	}
	return a
}

// View 故障及其展示信息。
type View struct {
	*Incident
	BusinessName     string
	CommanderName    string
	RuleName         string
	SourceRefName    string
	MergedIntoNumber string
	Responders       []Named
	Watchers         []Named
	AffectedCIs      []Named
	ActiveAlerts     int32
	CanManage        bool
	CanHandle        bool
}

// nameSet 批量名称解析（用户 / 业务 / 资源 / 规则 / 故障编号），一次视图组装只各查一次。
type nameSet struct {
	users, businesses, cis, rules, incidents []string
	names                                    map[string]string
	// viewer 以谁的身份读资源名（CMDB 按他的数据范围过滤）；系统自己的处理（通知文案）用 SystemActor。
	viewer string
}

func (n *nameSet) user(ids ...string)     { n.users = append(n.users, ids...) }
func (n *nameSet) business(ids ...string) { n.businesses = append(n.businesses, ids...) }
func (n *nameSet) ci(ids ...string)       { n.cis = append(n.cis, ids...) }
func (n *nameSet) rule(ids ...string)     { n.rules = append(n.rules, ids...) }
func (n *nameSet) incident(ids ...string) { n.incidents = append(n.incidents, ids...) }
func (n *nameSet) get(kind, id string) string {
	if id == "" {
		return ""
	}
	return n.names[kind+":"+id]
}

// Named 的便捷构造。
func (n *nameSet) named(kind string, ids []string) []Named {
	out := make([]Named, 0, len(ids))
	for _, id := range ids {
		out = append(out, Named{ID: id, Name: n.get(kind, id)})
	}
	return out
}

// resolve 把收集到的 ID 解析成名称。
func (uc *IncidentUsecase) resolve(ctx context.Context, n *nameSet) error {
	n.names = map[string]string{}
	if ids := uniq(n.users); len(ids) > 0 {
		names, err := uc.d.Dir.UserNames(ctx, ids)
		if err != nil {
			return err
		}
		for id, name := range names {
			n.names["user:"+id] = name
		}
	}
	if ids := uniq(n.businesses); len(ids) > 0 {
		items, err := uc.d.Businesses.ListByIDs(ctx, ids)
		if err != nil {
			return err
		}
		for _, b := range items {
			n.names["business:"+b.ID] = b.Name
		}
	}
	if ids := uniq(n.cis); len(ids) > 0 {
		cards, err := uc.x.CMDB.Cards(ctx, n.viewer, ids)
		if err != nil {
			return err
		}
		for _, c := range cards {
			n.names["ci:"+c.ID] = c.Name
		}
	}
	if ids := uniq(n.rules); len(ids) > 0 {
		rules, err := uc.d.Rules.ListByIDs(ctx, ids)
		if err != nil {
			return err
		}
		for _, r := range rules {
			n.names["rule:"+r.ID] = r.Spec.Name
		}
	}
	if ids := uniq(n.incidents); len(ids) > 0 {
		items, err := uc.d.Incidents.ListByIDs(ctx, ids)
		if err != nil {
			return err
		}
		for _, it := range items {
			n.names["incident:"+it.ID] = it.Number
		}
	}
	return nil
}

// views 组装多条故障的视图（含成员、名称、当前用户的角色）。
func (uc *IncidentUsecase) views(ctx context.Context, userID string, items []*Incident, withActive bool) ([]*View, error) {
	if len(items) == 0 {
		return []*View{}, nil
	}
	ids := make([]string, 0, len(items))
	for _, it := range items {
		ids = append(ids, it.ID)
	}
	members, err := uc.d.Members.ListMany(ctx, ids)
	if err != nil {
		return nil, err
	}
	admin := false
	if userID != SystemActor { // 系统视角（AI 摘要）：不是用户，没有「超管」可查
		if admin, err = uc.d.Admins.IsAdmin(ctx, userID); err != nil {
			return nil, err
		}
	}
	ns := &nameSet{viewer: userID}
	for _, it := range items {
		ns.user(it.CommanderID)
		ns.business(it.BusinessID)
		ns.ci(it.AffectedCIIDs...)
		ns.rule(it.RuleID)
		ns.incident(it.MergedInto)
		for _, m := range members[it.ID] {
			ns.user(m.UserID)
		}
	}
	if err := uc.resolve(ctx, ns); err != nil {
		return nil, err
	}
	out := make([]*View, 0, len(items))
	for _, it := range items {
		v := &View{
			Incident: it, BusinessName: ns.get("business", it.BusinessID), CommanderName: ns.get("user", it.CommanderID),
			RuleName: ns.get("rule", it.RuleID), MergedIntoNumber: ns.get("incident", it.MergedInto),
			AffectedCIs: ns.named("ci", it.AffectedCIIDs), CanManage: admin || (it.CommanderID != "" && it.CommanderID == userID),
		}
		if it.Source == SourceRule {
			v.SourceRefName = ns.get("rule", it.SourceRef)
		}
		for _, m := range members[it.ID] {
			named := Named{ID: m.UserID, Name: ns.get("user", m.UserID)}
			switch m.Role {
			case RoleResponder:
				v.Responders = append(v.Responders, named)
				if m.UserID == userID {
					v.CanHandle = true
				}
			case RoleWatcher:
				v.Watchers = append(v.Watchers, named)
			}
		}
		v.CanHandle = v.CanHandle || v.CanManage
		out = append(out, v)
	}
	if withActive {
		for _, v := range out {
			n, err := uc.activeAlerts(ctx, v.ID)
			if err != nil {
				return nil, err
			}
			v.ActiveAlerts = n
		}
	}
	return out, nil
}

// activeAlerts 关联告警中仍在告警中的数量（经监控域读当前状态；关联数很大时只看前 500 条）。
func (uc *IncidentUsecase) activeAlerts(ctx context.Context, incidentID string) (int32, error) {
	links, err := uc.d.Links.ListAll(ctx, incidentID, 500)
	if err != nil || len(links) == 0 {
		return 0, err
	}
	ids := make([]string, 0, len(links))
	for _, l := range links {
		ids = append(ids, l.AlertID)
	}
	n, err := uc.x.Alerts.CountFiring(ctx, ids)
	if err != nil {
		return 0, err
	}
	return i32(n), nil
}

// Get 故障详情。
func (uc *IncidentUsecase) Get(ctx context.Context, userID, id string) (*View, error) {
	inc, err := uc.d.Incidents.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	views, err := uc.views(ctx, userID, []*Incident{inc}, true)
	if err != nil {
		return nil, err
	}
	return views[0], nil
}

// List 分页查询。
func (uc *IncidentUsecase) List(ctx context.Context, userID string, filter IncidentFilter, page, pageSize int64) ([]*View, int64, error) {
	page, pageSize = paging.Normalize(page, pageSize)
	if filter.OpenStart != nil && filter.OpenEnd != nil && !filter.OpenStart.Before(*filter.OpenEnd) {
		return nil, 0, ErrTimeRangeInvalid
	}
	filter.Keyword = cleanText(filter.Keyword)
	items, total, err := uc.d.Incidents.List(ctx, filter, page, pageSize)
	if err != nil {
		return nil, 0, err
	}
	views, err := uc.views(ctx, userID, items, false)
	return views, total, err
}

// ---------------------------------------------------------------------------
