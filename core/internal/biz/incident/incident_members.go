package biz

import (
	"context"
	"fmt"
	"slices"

	"github.com/lanyulei/reborn/backend/core/internal/biz/notify/events"
	"github.com/lanyulei/reborn/backend/kit/txrun"
)

// 合并、角色、成员
// ---------------------------------------------------------------------------

// Merge 把 id 合并到 targetID。
func (uc *IncidentUsecase) Merge(ctx context.Context, userID, id, targetID, note string) (*View, error) {
	if id == targetID {
		return nil, invalid("cannot merge an incident into itself")
	}
	settings, err := uc.settings.Get(ctx)
	if err != nil {
		return nil, err
	}
	note = cleanText(note)
	// 超管判定在事务之前做（同 mutate）。
	admin, err := uc.d.Admins.IsAdmin(ctx, userID)
	if err != nil {
		return nil, err
	}
	// 两条故障按 ID 顺序加锁，避免互相合并时死锁。
	var merged *Incident
	err = uc.d.Txm.WithinTx(ctx, func(tx Tx) error {
		// 同 mutate：事务里的读取都走本事务的连接。
		ctx := txrun.NewContext(ctx, tx)
		first, second := id, targetID
		if second < first {
			first, second = second, first
		}
		a, err := uc.d.Writer.LockTx(ctx, tx, first)
		if err != nil {
			return err
		}
		b, err := uc.d.Writer.LockTx(ctx, tx, second)
		if err != nil {
			return err
		}
		src, dst := a, b
		if src.ID != id {
			src, dst = b, a
		}
		srcMembers, err := uc.d.Members.List(ctx, src.ID)
		if err != nil {
			return err
		}
		dstMembers, err := uc.d.Members.List(ctx, dst.ID)
		if err != nil {
			return err
		}
		if !roleOf(admin, userID, src, srcMembers).canManage() {
			return ErrForbidden
		}
		if !IsActive(src.Status) && src.Status != StatusResolved {
			return ErrStateInvalid
		}
		if !IsActive(dst.Status) {
			return detail(ErrStateInvalid, "target incident is not active")
		}
		now := uc.now()
		ms := &mutation{uc: uc, tx: tx, inc: src, members: srcMembers, now: now, actorType: ActorUser, actorID: userID}
		md := &mutation{uc: uc, tx: tx, inc: dst, members: dstMembers, now: now, actorType: ActorUser, actorID: userID}
		moved, err := uc.d.Links.MoveAllTx(ctx, tx, src.ID, dst.ID)
		if err != nil {
			return err
		}
		if err := uc.d.Links.ReleaseAllTx(ctx, tx, src.ID); err != nil {
			return err
		}
		// 角色并入目标：源指挥与处理人成为目标处理人，关注人成为关注人。
		has := map[string]int32{dst.CommanderID: RoleCommander}
		for _, mb := range dstMembers {
			has[mb.UserID] = mb.Role
		}
		join := func(userID string, role int32) error {
			if userID == "" || has[userID] != 0 || len(dstMembers)+len(has) > maxMembers {
				return nil
			}
			has[userID] = role
			md.event(EventMemberAdd, EventDetail{UserID: userID, To: role, Text: "合并自 " + src.Number})
			return uc.d.Members.SetTx(ctx, tx, &Member{IncidentID: dst.ID, UserID: userID, Role: role}, userID)
		}
		if err := join(src.CommanderID, RoleResponder); err != nil {
			return err
		}
		for _, mb := range srcMembers {
			if err := join(mb.UserID, mb.Role); err != nil {
				return err
			}
		}
		for _, ci := range src.AffectedCIIDs {
			if !slices.Contains(dst.AffectedCIIDs, ci) && len(dst.AffectedCIIDs) < maxAffectedCIs {
				dst.AffectedCIIDs = append(dst.AffectedCIIDs, ci)
			}
		}
		if src.OccurTime.Before(dst.OccurTime) {
			dst.OccurTime = src.OccurTime
		}
		src.Status, src.MergedInto = StatusMerged, dst.ID
		// 已合并的故障不再有复盘：不清掉的话巡检会按旧的到期日照样提醒，而复盘接口对它已返回状态错误。
		src.ReviewStatus, src.ReviewDue, src.ReviewRemind = ReviewNone, nil, 0
		if err := uc.cancelPendingProposals(ctx, ms, "故障已合并到 "+dst.Number); err != nil {
			return err
		}
		ms.event(EventMerged, EventDetail{IncidentID: dst.ID, IncidentNumber: dst.Number, AlertCount: i32(moved), Text: note})
		md.event(EventMergedFrom, EventDetail{IncidentID: src.ID, IncidentNumber: src.Number, AlertCount: i32(moved), Text: note})
		n := notice{body: &events.IncidentMerged{TargetNumber: dst.Number, Text: note}, dedup: dst.ID}
		if settings.Personal(NotifyMerged) {
			n.users = uc.roleUsers(ms)
		}
		ms.notify(n)
		ms.hook("merged", map[string]any{"target_id": dst.ID, "target_number": dst.Number})
		if err := ms.commit(ctx); err != nil {
			return err
		}
		if err := md.commit(ctx); err != nil {
			return err
		}
		merged = src
		return nil
	})
	if err != nil {
		return nil, err
	}
	views, err := uc.views(ctx, userID, []*Incident{merged}, false)
	if err != nil {
		return nil, err
	}
	return views[0], nil
}

// AssignCommander 指派 / 转交指挥（指挥、管理员；无指挥时处理人也可指派）。
func (uc *IncidentUsecase) AssignCommander(ctx context.Context, userID, id, toUser, note string) (*View, error) {
	active, err := uc.d.Dir.ActiveUserIDs(ctx, []string{toUser})
	if err != nil {
		return nil, err
	}
	if len(active) != 1 {
		return nil, invalid("the user is not active")
	}
	settings, err := uc.settings.Get(ctx)
	if err != nil {
		return nil, err
	}
	return uc.userMutate(ctx, userID, id, func(ctx context.Context, m *mutation, a access) error {
		if !a.canManage() && (m.inc.CommanderID != "" || !a.canHandle()) {
			return ErrForbidden
		}
		if !IsActive(m.inc.Status) && m.inc.Status != StatusResolved {
			return ErrStateInvalid
		}
		if m.inc.CommanderID == toUser {
			return nil
		}
		from := m.inc.CommanderID
		m.inc.CommanderID = toUser
		// 新指挥若是成员则移出成员列表（角色唯一）。
		for _, mb := range m.members {
			if mb.UserID == toUser {
				if err := uc.d.Members.RemoveTx(ctx, m.tx, m.inc.ID, toUser); err != nil {
					return err
				}
			}
		}
		m.event(EventCommander, EventDetail{UserID: toUser, Text: cleanText(note)})
		// Webhook 订阅里的 commander 事件此前只在可订阅列表中，从未发出。
		m.hook("commander", map[string]any{"commander_id": toUser, "from": from})
		if from != "" {
			m.event(EventMemberRemove, EventDetail{UserID: from, From: RoleCommander, Text: "转交指挥"})
		}
		if settings.Personal(NotifyAssigned) {
			m.notify(notice{
				body: &events.IncidentAssigned{RoleLabel: "指挥"}, dedup: toUser + fmt.Sprint(m.inc.Version+1),
				users: []string{toUser}, noGroups: true,
			})
		}
		return nil
	})
}

// UpdateMembers 添加 / 移除处理人或关注人。有读权限的人可把自己加为关注人、移除自己；其余需处理人以上。
func (uc *IncidentUsecase) UpdateMembers(ctx context.Context, userID, id string, role int32, add, remove []string) (*View, error) {
	if role != RoleResponder && role != RoleWatcher {
		return nil, invalid("role must be 2 or 3")
	}
	add, remove = uniq(add), uniq(remove)
	if len(add) > 0 {
		active, err := uc.d.Dir.ActiveUserIDs(ctx, add)
		if err != nil {
			return nil, err
		}
		add = active
	}
	settings, err := uc.settings.Get(ctx)
	if err != nil {
		return nil, err
	}
	return uc.userMutate(ctx, userID, id, func(ctx context.Context, m *mutation, a access) error {
		selfOnly := len(add)+len(remove) == 1 && (len(add) == 1 && add[0] == userID && role == RoleWatcher || len(remove) == 1 && remove[0] == userID)
		if !a.canHandle() && !selfOnly {
			return ErrForbidden
		}
		if m.inc.Status == StatusMerged || m.inc.Status == StatusClosed {
			return ErrStateInvalid
		}
		current := map[string]int32{}
		for _, mb := range m.members {
			current[mb.UserID] = mb.Role
		}
		for _, u := range remove {
			if _, ok := current[u]; !ok {
				continue
			}
			if err := uc.d.Members.RemoveTx(ctx, m.tx, m.inc.ID, u); err != nil {
				return err
			}
			m.event(EventMemberRemove, EventDetail{UserID: u, From: current[u]})
			delete(current, u)
		}
		var assigned []string
		for _, u := range add {
			if u == m.inc.CommanderID || current[u] == role {
				continue
			}
			if len(current) >= maxMembers {
				return invalid("too many members")
			}
			if err := uc.d.Members.SetTx(ctx, m.tx, &Member{IncidentID: m.inc.ID, UserID: u, Role: role}, userID); err != nil {
				return err
			}
			current[u] = role
			m.event(EventMemberAdd, EventDetail{UserID: u, To: role})
			if role == RoleResponder && u != userID {
				assigned = append(assigned, u)
			}
		}
		if len(assigned) > 0 && settings.Personal(NotifyAssigned) {
			m.notify(notice{body: &events.IncidentAssigned{RoleLabel: "处理人"}, dedup: fmt.Sprint(m.inc.Version + 1), users: assigned, noGroups: true})
		}
		return nil
	})
}

// ---------------------------------------------------------------------------
