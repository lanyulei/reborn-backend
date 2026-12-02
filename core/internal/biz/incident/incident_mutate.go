package biz

import (
	"context"
	"encoding/json"
	"time"

	"github.com/lanyulei/reborn/backend/core/internal/pkg/txrun"
	"github.com/lanyulei/reborn/backend/kit/idgen"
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
	// agentRef 本次写入要交给运维 Agent 域入队的任务引用（nil = 不入队）。
	agentRef *AgentTaskRef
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

func (m *mutation) notify(n notice) { m.notices = append(m.notices, n) }

func (m *mutation) hook(eventType string, detail any) {
	m.hooks = append(m.hooks, hookEvent{eventType: eventType, detail: detail})
}

// agent 标记本次写入要为该故障入队一次运维 Agent 诊断任务（提交时经 Deps.Agent 同事务写入；未装配 Agent 域即忽略）。
func (m *mutation) agent(reason string) {
	inc := m.inc
	m.agentRef = &AgentTaskRef{IncidentID: inc.ID, Number: inc.Number, Title: inc.Title, Severity: inc.Severity, BusinessID: inc.BusinessID, RuleID: inc.RuleID, Reason: reason, Kind: "diagnose"}
}

// agentPostmortem 标记本次写入要入队一次「经验沉淀」任务（复盘完成，每个版本一次）；是否有可用的 Profile 由 Agent 域决定。
func (m *mutation) agentPostmortem(version int32) {
	inc := m.inc
	m.agentRef = &AgentTaskRef{IncidentID: inc.ID, Number: inc.Number, Title: inc.Title, Severity: inc.Severity, BusinessID: inc.BusinessID, RuleID: inc.RuleID, Reason: "postmortem", Kind: "postmortem", Version: version}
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

// commit 写回全部副作用。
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
			ns := &nameSet{}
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
			payload := m.uc.basePayload(m.inc, m.names, m.business, m.alerts)
			payload["actor_name"] = m.names["user:"+m.actorID]
			switch m.actorType {
			case ActorSystem:
				payload["actor_name"] = "系统"
			case ActorAgent:
				payload["actor_name"] = "Agent · " + m.names["user:"+m.actorID]
			}
			if err := m.uc.emitTx(ctx, m.tx, m.inc, n, payload); err != nil {
				return err
			}
		}
	}
	if len(m.hooks) > 0 {
		if err := m.uc.enqueueHooks(ctx, m.tx, m.inc, m.hooks); err != nil {
			return err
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
	if m.agentRef != nil && m.uc.d.Agent != nil && !m.inc.IsDrill {
		if err := m.uc.d.Agent.Enqueue(ctx, m.tx, *m.agentRef); err != nil {
			return err
		}
	}
	return nil
}

// mutate 对一条故障执行一次写事务：行锁读取 → fn → 写回副作用。fn 返回错误即整体回滚。
func (uc *IncidentUsecase) mutate(ctx context.Context, id string, actorType int32, actorID string, fn func(m *mutation) error) (*Incident, error) {
	var out *Incident
	err := uc.d.Txm.WithinTx(ctx, func(tx Tx) error {
		inc, err := uc.d.Writer.LockTx(ctx, tx, id)
		if err != nil {
			return err
		}
		// 成员在本事务的连接上读（MemberRepo.List 认 ctx 里的事务句柄）：每次写都要读它，走连接池的话每个
		// 写事务固定再占一条连接，并发写多时互相等待。此刻本事务还没有写入，读到的与走连接池相同。
		members, err := uc.d.Members.List(txrun.NewContext(ctx, tx), inc.ID)
		if err != nil {
			return err
		}
		m := &mutation{uc: uc, tx: tx, inc: inc, members: members, now: uc.now(), actorType: actorType, actorID: actorID}
		if err := fn(m); err != nil {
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
func (uc *IncidentUsecase) userMutate(ctx context.Context, userID, id string, fn func(m *mutation, a access) error) (*View, error) {
	inc, err := uc.mutate(ctx, id, ActorUser, userID, func(m *mutation) error {
		a, err := uc.accessOf(ctx, userID, m.inc, m.members)
		if err != nil {
			return err
		}
		return fn(m, a)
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
