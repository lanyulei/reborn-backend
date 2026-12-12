package biz

import (
	"context"

	"github.com/google/wire"

	mc "github.com/lanyulei/reborn/backend/kit/monitorcontract"
)

// AlertP2ProviderSet 告警事件第二、三期（事件操作、时间线、展示名）的 biz providers。
var AlertP2ProviderSet = wire.NewSet(
	NewAlertDecorator, wire.Bind(new(AlertViewDecorator), new(*AlertDecorator)),
	wire.Struct(new(AlertDetailDeps), "*"), NewAlertDetailUsecase, wire.Struct(new(AlertActionDeps), "*"), NewAlertActionUsecase, wire.Struct(new(PhoneAckDeps), "*"), NewPhoneAckUsecase, wire.Struct(new(AlertDeps), "*"), NewAlertUsecase,
)

// AlertDecorator 批量补齐事件视图里第二、三期的展示名（implements AlertViewDecorator）：每类名称
// 一次查询，不逐行查。
type AlertDecorator struct {
	dir      Directory
	inhibits InhibitRepo
	cis      CIIndexRepo
	ops      AlertOpsRepo
}

// NewAlertDecorator new an AlertDecorator.
func NewAlertDecorator(dir Directory, inhibits InhibitRepo, cis CIIndexRepo, ops AlertOpsRepo) *AlertDecorator {
	return &AlertDecorator{dir: dir, inhibits: inhibits, cis: cis, ops: ops}
}

// Decorate implements AlertViewDecorator.
func (d *AlertDecorator) Decorate(ctx context.Context, views []*AlertView) error {
	var users, inhibitIDs, sources, ciIDs, ticketed, firing []string
	for _, v := range views {
		users = append(users, v.AckUser, v.ClosedBy)
		// 收件人视图不带抑制规则（recipientView 已清掉 ID）；源告警的规则名与资源名保留。
		inhibitIDs = append(inhibitIDs, v.InhibitID)
		sources = append(sources, v.InhibitAlertID)
		ciIDs = append(ciIDs, v.CIID)
		if v.TicketID != "" {
			ticketed = append(ticketed, v.ID)
		}
		if v.Status == mc.AlertFiring {
			firing = append(firing, v.ID)
		}
		if v.AckTime != nil {
			v.AckDurationS = max(int64(v.AckTime.Sub(v.FirstFireTime).Seconds()), 0)
		}
	}
	var (
		userNames, inhibitNames, sourceNames = map[string]string{}, map[string]string{}, map[string]string{}
		cis                                  = map[string]*CIEntry{}
		links                                = map[string]TicketLink{}
		closing                              = map[string]bool{}
		err                                  error
	)
	if users = uniq(users); len(users) > 0 {
		if userNames, err = d.dir.UserNames(ctx, users); err != nil {
			return err
		}
	}
	if inhibitIDs = uniq(inhibitIDs); len(inhibitIDs) > 0 {
		if inhibitNames, err = d.inhibits.InhibitNames(ctx, inhibitIDs); err != nil {
			return err
		}
	}
	if sources = uniq(sources); len(sources) > 0 {
		if sourceNames, err = d.ops.RuleNames(ctx, sources); err != nil {
			return err
		}
	}
	if ciIDs = uniq(ciIDs); len(ciIDs) > 0 {
		if cis, err = d.cis.Briefs(ctx, ciIDs); err != nil {
			return err
		}
	}
	if len(ticketed) > 0 {
		if links, err = d.ops.TicketLinks(ctx, ticketed); err != nil {
			return err
		}
	}
	if len(firing) > 0 {
		if closing, err = d.ops.PendingClose(ctx, firing); err != nil {
			return err
		}
	}
	for _, v := range views {
		v.AckUserName, v.ClosedByName = userNames[v.AckUser], userNames[v.ClosedBy]
		v.InhibitName, v.InhibitAlertName = inhibitNames[v.InhibitID], sourceNames[v.InhibitAlertID]
		if ci := cis[v.CIID]; ci != nil {
			v.CIName = ci.Name
		}
		v.TicketNumber, v.Closing = links[v.ID].Number, closing[v.ID]
	}
	return nil
}
