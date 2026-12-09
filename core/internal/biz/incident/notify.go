package biz

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"time"

	biznotify "github.com/lanyulei/reborn/backend/core/internal/biz/notify"
	"github.com/lanyulei/reborn/backend/core/internal/biz/notify/events"
)

// 通知事件：biz_id=default（与迁移 0080 预置的路由、模板，以及 oncall / monitor / ticket 一致——路由按业务命名空间
// 匹配，写进别的命名空间就没有路由可走），event_type = incident.<s1|s2|s3|s4>.<动作>（等级编入第二段，订阅 / 路由可按等级匹配）。
// 事件名与载荷 struct 定义在 biz/notify/events（IncidentEventType / Incident*）。
const (
	notifyBizID = biznotify.DefaultBizID
	// maxEventRecipients 单个通知事件的显式收件上限（notify 入参约束），超出拆成多个事件。
	maxEventRecipients = 20
	// maxTitleBytes 通知标题字节上限（notify varchar(255)）。
	maxTitleBytes = 255
	// payloadBudget 内容体字节预算（notify 上限 32 KiB）。
	payloadBudget = 30 * 1024
	// payloadTimeLayout 正文时间格式。
	payloadTimeLayout = "2006-01-02 15:04:05 -07:00"
)

// 动作段（个人通知偏好 Settings.Personal 按它配置）。
const (
	NotifyOpened          = events.IncidentActionOpened
	NotifyEscalated       = events.IncidentActionEscalated
	NotifyStale           = events.IncidentActionStale
	NotifySeverityChanged = events.IncidentActionSeverityChanged
	NotifyStatusChanged   = events.IncidentActionStatusChanged
	NotifyUpdate          = events.IncidentActionUpdate
	NotifyAssigned        = events.IncidentActionAssigned
	NotifyProposal        = events.IncidentActionProposal
	NotifyReviewDue       = events.IncidentActionReviewDue
	NotifyMerged          = events.IncidentActionMerged
	NotifyStorm           = events.IncidentActionStorm
	NotifyEngine          = events.IncidentActionEngine
)

// notice 一条待写出的通知。
type notice struct {
	// body 载荷：动作对应的 events.Incident* struct，只填该动作自己的字段；公共字段由 emitTx 填充。
	body events.IncidentPayload
	// dedup 去重键后缀（同一故障同一动作的不同次数靠它区分）。
	dedup string
	title string
	// users 个人收件人（用户 ID）；groups 为 nil 时取故障的通知群。
	users  []string
	groups []string
	// noGroups 不发给群（纯个人提醒）。
	noGroups bool
}

// action 动作段。
func (n notice) action() string { return n.body.NotifyAction() }

// basePayload 故障通知内容体的公共字段（Action / ActorName 由调用方填）。
func (uc *IncidentUsecase) basePayload(inc *Incident, names map[string]string, businessName string, alertCount int) events.IncidentBase {
	cis := make([]string, 0, len(inc.AffectedCIIDs))
	for _, id := range inc.AffectedCIIDs[:min(len(inc.AffectedCIIDs), 10)] {
		if n := names["ci:"+id]; n != "" {
			cis = append(cis, n)
		}
	}
	affected := strings.Join(cis, "、")
	if len(inc.AffectedCIIDs) > len(cis) {
		affected += fmt.Sprintf("（共 %d 个）", len(inc.AffectedCIIDs))
	}
	if affected == "" {
		affected = "—"
	}
	commander := names["user:"+inc.CommanderID]
	if commander == "" {
		commander = "未指定"
	}
	if businessName == "" {
		businessName = "—"
	}
	return events.IncidentBase{
		IncidentID: inc.ID, Number: inc.Number, Title: inc.Title, Severity: inc.Severity, SeverityLabel: SeverityLabel(inc.Severity),
		Status: inc.Status, StatusLabel: StatusLabel(inc.Status), BusinessName: businessName, CommanderName: commander,
		OccurTime: inc.OccurTime.Format(payloadTimeLayout), AffectedCIs: affected, AlertCount: alertCount,
		URL: uc.d.Site.IncidentURL(inc.ID), Drill: inc.IsDrill, ReviewDue: formatOptTime(inc.ReviewDue),
	}
}

func formatOptTime(t *time.Time) string {
	if t == nil {
		return ""
	}
	return t.Format(payloadTimeLayout)
}

// notifyTitle 通知标题（字节上限内）。
func notifyTitle(inc *Incident, prefix string) string {
	title := prefix + inc.Number + " " + inc.Title
	if inc.IsDrill {
		title = "[演练] " + title
	}
	return truncateBytes(title, maxTitleBytes)
}

// fitPayload 保证内容体编码后不超过预算：超出时截短说明文字（text；没有说明文字的动作交由通知域按上限拒收）。
func fitPayload(p events.IncidentPayload) error {
	raw, err := json.Marshal(p)
	if err != nil || len(raw) <= payloadBudget {
		return err
	}
	var text *string
	switch v := p.(type) {
	case *events.IncidentStale:
		text = &v.Text
	case *events.IncidentSeverityChanged:
		text = &v.Text
	case *events.IncidentStatusChanged:
		text = &v.Text
	case *events.IncidentUpdate:
		text = &v.Text
	case *events.IncidentProposal:
		text = &v.Text
	case *events.IncidentMerged:
		text = &v.Text
	}
	if text != nil {
		over := len(raw) - payloadBudget
		*text = truncateBytes(*text, max(len(*text)-over-16, 0))
	}
	return nil
}

// emitTx 在事务内写通知事件。每 maxEventRecipients 个收件人一条；没有任何收件人时不带收件人写一条
// （交由通知路由的固定收件人与订阅者）。写入失败即返回（事务整体回滚：通知与业务不脱节）。
func (uc *IncidentUsecase) emitTx(ctx context.Context, tx Tx, inc *Incident, n notice, base events.IncidentBase) error {
	payload := n.body
	b := payload.Base()
	*b = base
	b.Action = n.action()
	if err := fitPayload(payload); err != nil {
		return fmt.Errorf("encode incident notify payload: %w", err)
	}
	groups := n.groups
	if groups == nil && !n.noGroups {
		groups = inc.Groups
	}
	recipients := uniq(slices.Concat(groups, n.users))
	chunks := [][]string{nil}
	if len(recipients) > 0 {
		chunks = slices.Collect(slices.Chunk(recipients, maxEventRecipients))
	}
	title := n.title
	if title == "" {
		title = notifyTitle(inc, "【"+SeverityLabel(inc.Severity)+" 故障】")
	}
	for i, chunk := range chunks {
		ev := biznotify.Notice{
			BizID: notifyBizID, Severity: NotifySeverity(inc.Severity), Title: title,
			Payload: payload, GroupKey: "incident:" + inc.ID, Recipients: chunk,
			DedupKey: truncateBytes(fmt.Sprintf("incident:%s:%s:%s:%d", inc.ID, n.action(), n.dedup, i), 128),
		}
		if _, err := uc.d.Notify.NotifyEvent(ctx, tx, ev); err != nil {
			return fmt.Errorf("write incident notify event: %w", err)
		}
	}
	return nil
}
