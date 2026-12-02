package biz

import (
	"context"
	"time"
)

// Agent 租约与发现
// ---------------------------------------------------------------------------

// AcquireAgentLease 取得 Agent 租约。
func (uc *IncidentUsecase) AcquireAgentLease(ctx context.Context, userID, id string, ttl time.Duration) (*View, error) {
	if ttl <= 0 {
		ttl = agentLeaseDefault
	}
	ttl = min(ttl, agentLeaseMax)
	// 租约是给运维 Agent 的机器账号用的：别的账号占着它，Agent 就接不了这个故障（最长一个租约周期），
	// 而持有这个接口权限的不只有机器账号（超级管理员恒有）。
	if uc.d.Accounts != nil {
		machine, err := uc.d.Accounts.IsMachine(ctx, userID)
		if err != nil {
			return nil, err
		}
		if !machine {
			return nil, detail(ErrForbidden, "only an agent's machine account can hold the agent lease")
		}
	}
	return uc.userMutate(ctx, userID, id, func(m *mutation, _ access) error {
		inc := m.inc
		if !IsActive(inc.Status) {
			return ErrStateInvalid
		}
		if inc.AgentOwner != "" && inc.AgentOwner != userID && inc.AgentLeaseUntil != nil && inc.AgentLeaseUntil.After(m.now) {
			return ErrAgentBusy
		}
		renew := inc.AgentOwner == userID
		inc.AgentOwner = userID
		inc.AgentLeaseUntil = ptr(m.now.Add(ttl))
		if !renew {
			m.event(EventAgentLease, EventDetail{UserID: userID, Text: "开始 Agent 任务"})
			m.hook("agent_lease", map[string]any{"owner": userID, "until": inc.AgentLeaseUntil})
		}
		return nil
	})
}

// MemberAccess 调用者在该故障里的身份（跨域窄接口：运维 Agent 域据此判定运行详情的可见范围与评价权）。
// 故障不存在返回 ErrNotFound。
func (uc *IncidentUsecase) MemberAccess(ctx context.Context, userID, id string) (admin, commander, responder bool, err error) {
	inc, err := uc.d.Incidents.Get(ctx, id)
	if err != nil {
		return false, false, false, err
	}
	members, err := uc.d.Members.List(ctx, inc.ID)
	if err != nil {
		return false, false, false, err
	}
	a, err := uc.accessOf(ctx, userID, inc, members)
	if err != nil {
		return false, false, false, err
	}
	return a.admin, a.commander, a.responder, nil
}

// Snapshot 不经权限判定地读一条故障（跨域窄接口：运维 Agent 域领取任务前做状态检查）；不存在返回 ErrNotFound。
func (uc *IncidentUsecase) Snapshot(ctx context.Context, id string) (*Incident, error) {
	return uc.d.Incidents.Get(ctx, id)
}

// ReleaseAgentLease 释放租约（持有者或指挥）。
func (uc *IncidentUsecase) ReleaseAgentLease(ctx context.Context, userID, id string) (*View, error) {
	return uc.userMutate(ctx, userID, id, func(m *mutation, a access) error {
		inc := m.inc
		if inc.AgentOwner == "" {
			return nil
		}
		if inc.AgentOwner != userID && !a.canManage() {
			return ErrForbidden
		}
		text := "结束 Agent 任务"
		if inc.AgentOwner != userID {
			text = "指挥停止了 Agent 任务"
		}
		m.event(EventAgentLease, EventDetail{UserID: inc.AgentOwner, Text: text})
		inc.AgentOwner, inc.AgentLeaseUntil = "", nil
		return nil
	})
}

// AddFinding Agent 写入一条发现（须持有有效租约；条数受设置上限）。
func (uc *IncidentUsecase) AddFinding(ctx context.Context, userID, id string, f Finding) (*Event, error) {
	f.Title = cleanText(f.Title)
	if f.Title == "" {
		return nil, invalid("finding title is required")
	}
	f.Conclusion, f.NextStep = cleanText(f.Conclusion), cleanText(f.NextStep)
	settings, err := uc.settings.Get(ctx)
	if err != nil {
		return nil, err
	}
	var out *Event
	_, err = uc.mutate(ctx, id, ActorAgent, userID, func(m *mutation) error {
		inc := m.inc
		if inc.AgentOwner != userID || inc.AgentLeaseUntil == nil || !inc.AgentLeaseUntil.After(m.now) {
			return detail(ErrForbidden, "a valid agent lease is required")
		}
		if inc.AgentFindings >= settings.AgentMaxFindings {
			return detail(ErrRateLimited, "agent findings exceed %d", settings.AgentMaxFindings)
		}
		inc.AgentFindings++
		out = m.event(EventFinding, EventDetail{Finding: &f})
		m.hook("finding", f)
		// 运维 Agent 的发现：同一次运行只发一条通知（去重键 = 运行 ID），不按工具调用逐条发。
		if f.RunID != "" {
			n := notice{action: NotifyAgent, dedup: f.RunID, extra: map[string]any{
				"finding_title": f.Title, "confidence": f.Confidence, "text": truncate(f.Conclusion, 2000), "next_step": truncate(f.NextStep, 1000),
			}}
			if settings.Personal(NotifyAgent) {
				n.users = uc.roleUsers(m)
			}
			m.notify(n)
		}
		return nil
	})
	return out, err
}
