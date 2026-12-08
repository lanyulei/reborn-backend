package biz

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/lanyulei/reborn/backend/core/internal/biz/notify/events"
	"github.com/lanyulei/reborn/backend/kit/idgen"
	"github.com/lanyulei/reborn/backend/kit/txrun"
)

// 开故障
// ---------------------------------------------------------------------------

// CreateInput 开故障入参（手动 / 规则 / 开放接口 / 候选转正共用）。
type CreateInput struct {
	Title         string
	Severity      int32
	BusinessID    string
	Summary       string
	AlertIDs      []string
	AffectedCIIDs []string
	CommanderID   string
	ResponderIDs  []string
	Groups        []string
	OccurTime     *time.Time
	IsDrill       bool
	// 来源。
	Source      int32
	SourceRef   string
	ExternalKey string
	RuleID      string
	Correlation string
	// LinkMethod 关联告警的方式；AlertRefs 已读取的告警（规则路径给出，避免重读）。
	LinkMethod int32
	AlertRefs  []*AlertRef
	// response 规则 / 业务的响应配置（指挥与处理人解析）。
	response responseSpec
	// 自动动作。
	AISummary bool
	Playbook  *playbookTrigger
}

// playbookTrigger 规则配置的自动处置。
type playbookTrigger struct {
	PlaybookID string
	Mode       int32
}

// number 生成编号 INC-YYYYMMDD-NNN。
func (uc *IncidentUsecase) number(ctx context.Context, tx Tx, now time.Time) (string, error) {
	n, err := uc.d.Writer.NextNumberTx(ctx, tx, now)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("INC-%s-%03d", now.Format("20060102"), n), nil
}

// Create 手动开故障（用户身份）。
func (uc *IncidentUsecase) Create(ctx context.Context, userID string, in CreateInput) (*View, error) {
	in.Source, in.LinkMethod = SourceManual, LinkManual
	if in.Title = cleanText(in.Title); in.Title == "" {
		return nil, invalid("title is required")
	}
	if !ValidSeverity(in.Severity) {
		return nil, invalid("severity must be 1-4")
	}
	in.response = responseSpec{commanderUserID: in.CommanderID, responderUserIDs: in.ResponderIDs}
	// 手动填的受影响资源须在调用者的资源数据范围内（告警带进来的不在此列）。
	in.AffectedCIIDs = uniq(in.AffectedCIIDs)
	if err := uc.checkAffected(ctx, userID, in.AffectedCIIDs); err != nil {
		return nil, err
	}
	// 手动选的告警须在调用者的监控数据范围内。
	if len(in.AlertIDs) > 0 {
		refs, err := uc.readableAlerts(ctx, userID, in.AlertIDs)
		if err != nil {
			return nil, err
		}
		in.AlertRefs = refs
	}
	inc, err := uc.open(ctx, ActorUser, userID, in)
	if err != nil {
		return nil, err
	}
	views, err := uc.views(ctx, userID, []*Incident{inc}, false)
	if err != nil {
		return nil, err
	}
	return views[0], nil
}

// readableAlerts 读取并校验调用者可见的告警。
func (uc *IncidentUsecase) readableAlerts(ctx context.Context, userID string, ids []string) ([]*AlertRef, error) {
	refs, err := uc.x.Alerts.ListByIDs(ctx, uniq(ids))
	if err != nil {
		return nil, err
	}
	if len(refs) != len(uniq(ids)) {
		return nil, ErrAlertNotFound
	}
	reader := uc.alertReader(userID)
	for _, a := range refs {
		ok, err := reader.canRead(ctx, a)
		if err != nil {
			return nil, err
		}
		if !ok {
			return nil, ErrAlertNotFound
		}
	}
	return refs, nil
}

// open 开故障的公共路径：解析角色 → 编号 → 落库 → 关联告警 → 时间线 → 通知 → 自动动作。
func (uc *IncidentUsecase) open(ctx context.Context, actorType int32, actorID string, in CreateInput) (*Incident, error) {
	settings, err := uc.settings.Get(ctx)
	if err != nil {
		return nil, err
	}
	now := uc.now()
	var business *Business
	if in.BusinessID != "" {
		if business, err = uc.d.Businesses.Get(ctx, in.BusinessID); err != nil {
			return nil, err
		}
		in.response.businessSchedule = business.ScheduleID
		if len(in.Groups) == 0 {
			in.Groups = business.Groups
		}
	}
	in.response.fallbackSchedule = settings.FallbackScheduleID
	// 受影响资源：显式给出的 + 告警关联的。
	cis := slices.Clone(in.AffectedCIIDs)
	occur := now
	if in.OccurTime != nil {
		occur = *in.OccurTime
	}
	for _, a := range in.AlertRefs {
		if a.CIID != "" {
			cis = append(cis, a.CIID)
		}
		if in.OccurTime == nil && a.FirstFireTime.Before(occur) {
			occur = a.FirstFireTime
		}
	}
	cis = uniq(cis)
	if len(cis) > maxAffectedCIs {
		cis = cis[:maxAffectedCIs]
	}
	if in.response.responderCIOwner && len(cis) > 0 {
		cards, err := uc.x.CMDB.Cards(ctx, SystemActor, cis) // 找资源负责人当响应人：平台自己的处理，不向谁披露
		if err != nil {
			return nil, err
		}
		for _, c := range cards {
			if idgen.IsUUID(c.OwnerID) {
				in.response.affectedCIOwnerIDs = append(in.response.affectedCIOwnerIDs, c.OwnerID)
			}
		}
	}
	roles, err := uc.resolveRoles(ctx, in.response, now)
	if err != nil {
		return nil, err
	}
	id, err := idgen.NewID()
	if err != nil {
		return nil, err
	}
	inc := &Incident{
		ID: id, Title: truncate(in.Title, 255), Severity: in.Severity, Status: StatusOpen, Source: in.Source, SourceRef: in.SourceRef,
		ExternalKey: in.ExternalKey, BusinessID: in.BusinessID, RuleID: in.RuleID, CorrelationKey: in.Correlation, Summary: cleanText(in.Summary),
		CommanderID: roles.commanderID, AffectedCIIDs: cis, Groups: uniq(in.Groups), IsDrill: in.IsDrill, OccurTime: occur, OpenTime: now,
		LastActivity: now, AutoApprove: true, CreateUser: actorID, Version: 1,
	}
	if actorType == ActorSystem {
		inc.CreateUser = ""
	}
	err = uc.d.Txm.WithinTx(ctx, func(tx Tx) error {
		// 同 mutate：事务里的读取（commit 的名称解析、Webhook 订阅等）都走本事务的连接，不再向连接池要第二条。
		ctx := txrun.NewContext(ctx, tx)
		number, err := uc.number(ctx, tx, now)
		if err != nil {
			return err
		}
		inc.Number = number
		if err := uc.d.Writer.CreateTx(ctx, tx, inc); err != nil {
			return err
		}
		m := &mutation{uc: uc, tx: tx, inc: inc, now: now, actorType: actorType, actorID: actorID, saved: true}
		for _, r := range roles.responders {
			if err := uc.d.Members.SetTx(ctx, tx, &Member{IncidentID: inc.ID, UserID: r, Role: RoleResponder}, actorID); err != nil {
				return err
			}
		}
		m.event(EventOpened, EventDetail{Text: strings.Join(roles.notes, "；"), Severity: inc.Severity, AlertCount: i32(len(in.AlertRefs))})
		if inc.CommanderID != "" {
			m.event(EventCommander, EventDetail{UserID: inc.CommanderID, Text: "开启时解析"})
		}
		for _, r := range roles.responders {
			m.event(EventMemberAdd, EventDetail{UserID: r, To: RoleResponder})
		}
		attached := 0
		for _, a := range in.AlertRefs {
			ok, err := uc.attachOne(ctx, m, a, in.LinkMethod, actorID)
			if err != nil {
				return err
			}
			if ok {
				attached++
			}
		}
		if attached > 0 {
			ids := make([]string, 0, attached)
			for _, a := range in.AlertRefs {
				ids = append(ids, a.ID)
			}
			m.event(EventAlertAttach, EventDetail{AlertIDs: ids[:min(len(ids), 50)], AlertCount: i32(attached), To: in.LinkMethod})
		}
		m.alerts = attached
		// 通知：群 + 指挥与处理人；无指挥时额外提醒兜底升级（第一次巡检接管）。
		users := slices.Concat([]string{inc.CommanderID}, roles.responders)
		n := notice{body: &events.IncidentOpened{}, dedup: "1"}
		if settings.Personal(NotifyOpened) {
			n.users = uniq(users)
		}
		m.notify(n)
		m.hook("opened", map[string]any{"alert_count": attached})
		if in.AISummary && uc.x.AI != nil && uc.x.AI.Available() {
			m.action(ActionAISummary, "", nil)
		}
		// 触发规则的自动处置：与开故障同事务入动作发件箱，由动作 worker 在事务之外提出建议（见 autoPropose）
		// ——组装建议要读别的域，不能放在本事务里；入箱与开单同提交，失败由 worker 退避重试，不会丢。
		if in.Playbook != nil && in.Playbook.PlaybookID != "" && in.Playbook.Mode >= PlaybookPropose {
			m.action(ActionAutoPropose, in.Playbook.PlaybookID, map[string]any{"mode": in.Playbook.Mode})
		}
		return m.commit(ctx)
	})
	if err != nil {
		return nil, err
	}
	// 告警侧时间线（独立语句，失败不影响故障）。
	for _, a := range in.AlertRefs {
		uc.noteAlert(ctx, a.ID, actorID, inc)
	}
	return inc, nil
}

// noteAlert 在告警时间线记一条「已关联故障」；失败只记日志。
func (uc *IncidentUsecase) noteAlert(ctx context.Context, alertID, operator string, inc *Incident) {
	if err := uc.x.Alerts.Note(ctx, alertID, operator, "已关联故障 "+inc.Number+" "+inc.Title); err != nil {
		uc.d.Logger.WarnContext(ctx, "incident: note alert timeline", "alert_id", alertID, "incident", inc.ID, "error", err)
	}
}

// attachOne 在事务内关联一条告警（已在本故障内返回 false；属于别的活跃故障返回 ErrAlertLinked）。
func (uc *IncidentUsecase) attachOne(ctx context.Context, m *mutation, a *AlertRef, method int32, actor string) (bool, error) {
	link := &AlertLink{IncidentID: m.inc.ID, AlertID: a.ID, Method: method, RuleName: a.RuleName, Severity: a.Severity, CIID: a.CIID, AttachUser: actor}
	if !a.FirstFireTime.IsZero() {
		t := a.FirstFireTime
		link.FirstFireTime = &t
	}
	ok, err := uc.d.Links.AttachTx(ctx, m.tx, link)
	if err != nil || !ok {
		return false, err
	}
	if a.CIID != "" && !slices.Contains(m.inc.AffectedCIIDs, a.CIID) && len(m.inc.AffectedCIIDs) < maxAffectedCIs {
		m.inc.AffectedCIIDs = append(m.inc.AffectedCIIDs, a.CIID)
	}
	if !a.FirstFireTime.IsZero() && a.FirstFireTime.Before(m.inc.OccurTime) {
		m.inc.OccurTime = a.FirstFireTime
	}
	return true, nil
}

// ---------------------------------------------------------------------------
