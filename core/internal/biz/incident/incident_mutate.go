package biz

import (
	"context"
	"encoding/json"
	"slices"
	"time"

	"github.com/lanyulei/reborn/backend/kit/idgen"
	"github.com/lanyulei/reborn/backend/kit/txrun"
)

// 写路径：事务内 行锁 → 修改 → 写回 + 时间线 + 通知 + 出站箱
// ---------------------------------------------------------------------------

// mutation 一次写事务里累积的副作用。
type mutation struct {
	uc      *IncidentUsecase
	tx      Tx
	inc     *Incident
	members []*Member
	now     time.Time
	// actor 操作者（系统动作为空）。
	actorType int32
	actorID   string
	events    []*Event
	notices   []notice
	hooks     []hookEvent
	actions   []*Action
	names     map[string]string
	business  string
	alerts    int
	saved     bool
	// admin 操作者是不是超级管理员（用户动作在事务开始前查好，见 mutate）。
	admin bool
	// locked 本事务另外加了行锁的故障（mutateWith 的 also），按 ID 索引。
	locked map[string]*Incident
}

// hookEvent 待入出站箱的领域事件。
type hookEvent struct {
	eventType string
	detail    any
}

func (m *mutation) event(typ string, detail EventDetail) *Event {
	ev := &Event{IncidentID: m.inc.ID, Type: typ, ActorType: m.actorType, ActorID: m.actorID, Detail: detail}
	if m.actorType == ActorSystem {
		ev.ActorID = ""
	}
	m.events = append(m.events, ev)
	return ev
}

// access 操作者对本故障的角色（行锁下的指挥 / 成员 + 事务前查好的超管）。
func (m *mutation) access() access { return roleOf(m.admin, m.actorID, m.inc, m.members) }

func (m *mutation) notify(n notice) { m.notices = append(m.notices, n) }

func (m *mutation) hook(eventType string, detail any) {
	m.hooks = append(m.hooks, hookEvent{eventType: eventType, detail: detail})
}

func (m *mutation) action(kind int32, refID string, payload any) {
	raw, _ := json.Marshal(payload)
	if payload == nil {
		raw = []byte("{}")
	}
	m.actions = append(m.actions, &Action{IncidentID: m.inc.ID, Kind: kind, RefID: refID, Payload: raw})
}

// touch 记一次人工活动（公告 / 备注），无进展提醒据此判定。
func (m *mutation) touch() { m.inc.LastActivity = m.now }

// commit 写回全部副作用。ctx 须携带本事务的句柄（见 mutate）：名称解析、关联数、Webhook 订阅都在本事务的连接上读。
func (m *mutation) commit(ctx context.Context) error {
	m.inc.UpdateUser = m.actorID
	if !m.saved {
		if err := m.uc.d.Writer.SaveTx(ctx, m.tx, m.inc); err != nil {
			return err
		}
	}
	for _, ev := range m.events {
		id, err := idgen.NewID()
		if err != nil {
			return err
		}
		ev.ID = id
		if err := m.uc.d.Events.AppendTx(ctx, m.tx, ev); err != nil {
			return err
		}
	}
	if len(m.notices) > 0 {
		if m.names == nil {
			ns := &nameSet{viewer: SystemActor} // 通知文案里的资源名：平台自己的处理
			ns.user(m.inc.CommanderID, m.actorID)
			ns.ci(m.inc.AffectedCIIDs...)
			ns.business(m.inc.BusinessID)
			for _, n := range m.notices {
				ns.user(n.users...)
			}
			if err := m.uc.resolve(ctx, ns); err != nil {
				return err
			}
			m.names = ns.names
			m.business = ns.get("business", m.inc.BusinessID)
		}
		if m.alerts == 0 {
			n, err := m.uc.d.Links.Count(ctx, m.inc.ID)
			if err != nil {
				return err
			}
			m.alerts = n
		}
		for _, n := range m.notices {
			base := m.uc.basePayload(m.inc, m.names, m.business, m.alerts)
			base.ActorName = m.names["user:"+m.actorID]
			if m.actorType == ActorSystem {
				base.ActorName = "系统"
			}
			if err := m.uc.emitTx(ctx, m.tx, m.inc, n, base); err != nil {
				return err
			}
		}
	}
	if len(m.hooks) > 0 {
		if err := m.uc.enqueueHooks(ctx, m.tx, m.inc, m.hooks); err != nil {
			return err
		}
	}
	if m.uc.x.Agents != nil {
		for _, ev := range m.events {
			if ev.Type == EventOpened {
				if err := m.uc.x.Agents.OnIncidentOpened(ctx, m.tx, m.inc); err != nil {
					return err
				}
				break
			}
		}
	}
	for _, a := range m.actions {
		id, err := idgen.NewID()
		if err != nil {
			return err
		}
		a.ID = id
		if err := m.uc.d.Actions.EnqueueTx(ctx, m.tx, a); err != nil {
			return err
		}
	}
	return nil
}

// mutate 对一条故障执行一次写事务：行锁读取 → fn → 写回副作用。fn 返回错误即整体回滚。
//
// fn 与 commit 拿到的 ctx 携带本事务的句柄（txrun.NewContext）：事务里的读取一律经它走本事务的连接（本域仓储与
// 认 ctx 句柄的跨域只读仓储），不再向连接池要第二条——并发写事务各占一条连接又各等一条时，连接池会被互相等待
// 耗尽。所以 fn 里只能用传入的 ctx，且不得并发使用它（一条连接同一时刻只能跑一条语句）；要读别的域且对方不认
// 句柄的（监控告警、作业模板、流程定义、带数据范围的 CMDB 读取等），放到 mutate 之前读。
func (uc *IncidentUsecase) mutate(ctx context.Context, id string, actorType int32, actorID string, fn func(ctx context.Context, m *mutation) error) (*Incident, error) {
	return uc.mutateWith(ctx, id, nil, actorType, actorID, fn)
}

// mutateWith 同 mutate，另外把 also 里的故障一并加行锁（放在 m.locked 里，不写回——对它们的写入由 fn 自己做）。
// 全部故障按 ID 升序加锁，与 Merge 同一顺序，多条故障的写事务之间不会互相等成环。
func (uc *IncidentUsecase) mutateWith(ctx context.Context, id string, also []string, actorType int32, actorID string, fn func(ctx context.Context, m *mutation) error) (*Incident, error) {
	// 超管判定在事务之前做（它读的是 system 域的用户 / 角色，不认事务句柄），结果与故障行无关。
	admin := false
	if actorType == ActorUser && actorID != "" {
		var err error
		if admin, err = uc.d.Admins.IsAdmin(ctx, actorID); err != nil {
			return nil, err
		}
	}
	var out *Incident
	err := uc.d.Txm.WithinTx(ctx, func(tx Tx) error {
		ctx := txrun.NewContext(ctx, tx)
		ids := uniq(append([]string{id}, also...))
		slices.Sort(ids)
		locked := make(map[string]*Incident, len(ids))
		for _, lid := range ids {
			l, err := uc.d.Writer.LockTx(ctx, tx, lid)
			if err != nil {
				return err
			}
			locked[lid] = l
		}
		inc := locked[id]
		delete(locked, id)
		members, err := uc.d.Members.List(ctx, inc.ID)
		if err != nil {
			return err
		}
		m := &mutation{uc: uc, tx: tx, inc: inc, members: members, now: uc.now(), actorType: actorType, actorID: actorID, admin: admin, locked: locked}
		if err := fn(ctx, m); err != nil {
			return err
		}
		if err := m.commit(ctx); err != nil {
			return err
		}
		out = inc
		return nil
	})
	return out, err
}

// userMutate 以用户身份修改并返回视图。
func (uc *IncidentUsecase) userMutate(ctx context.Context, userID, id string, fn func(ctx context.Context, m *mutation, a access) error) (*View, error) {
	inc, err := uc.mutate(ctx, id, ActorUser, userID, func(ctx context.Context, m *mutation) error {
		return fn(ctx, m, m.access())
	})
	if err != nil {
		return nil, err
	}
	views, err := uc.views(ctx, userID, []*Incident{inc}, false)
	if err != nil {
		return nil, err
	}
	return views[0], nil
}

// ---------------------------------------------------------------------------
