package biz

import (
	"context"
	"strings"

	biznotify "github.com/lanyulei/reborn/backend/core/internal/biz/notify"
	bizprovision "github.com/lanyulei/reborn/backend/core/internal/biz/provision"
	bizsystem "github.com/lanyulei/reborn/backend/core/internal/biz/system"
	"github.com/lanyulei/reborn/backend/core/internal/conf"
	"github.com/lanyulei/reborn/backend/kit/txrun"

	kerrors "github.com/go-kratos/kratos/v3/errors"
)

// provisionNotifier 资源编排域的通知写入适配器：计划作废、运行失败、栈需要核对 / 出现漂移，经 notify 域的
// NotificationWriter 与状态机写入同一事务落库。
type provisionNotifier struct {
	events biznotify.NotificationWriter
}

// NewProvisionNotifier 构造资源编排通知的写入适配器。
func NewProvisionNotifier(events biznotify.NotificationWriter) bizprovision.Notifier {
	return provisionNotifier{events: events}
}

// NotifyTx implements bizprovision.Notifier。通知内容被通知域拒绝（4xx）只影响这一条通知，不让它回滚落账 / 派发 / 过期
// 的事务而反复重试。
func (n provisionNotifier) NotifyTx(ctx context.Context, tx txrun.Tx, notice bizprovision.Notice) error {
	_, err := n.events.NotifyEvent(ctx, tx, biznotify.Notice{
		BizID: biznotify.DefaultBizID, Severity: notice.Severity,
		Title: notice.Title, Payload: notice.Payload, DedupKey: notice.DedupKey, Recipients: notice.Recipients,
	})
	if e := kerrors.FromError(err); err != nil && e != nil && e.Code >= 400 && e.Code < 500 {
		return nil
	}
	return err
}

// NewProvisionSiteURL 通知里链接的站点地址：与监控告警、持续交付共用 monitor.site_url。
func NewProvisionSiteURL(c *conf.Monitor) bizprovision.SiteURL {
	return bizprovision.SiteURL(strings.TrimRight(strings.TrimSpace(c.GetSiteUrl()), "/"))
}

// provisionApprovers 以 system 域的 OperationHolders 满足资源编排域的 Approvers 端口（一行转发）。
type provisionApprovers struct {
	holders *bizsystem.OperationHolders
}

// NewProvisionApprovers 构造资源编排「待审批通知」的收件人解析端口。
func NewProvisionApprovers(holders *bizsystem.OperationHolders) bizprovision.Approvers {
	return provisionApprovers{holders: holders}
}

// Holders implements bizprovision.Approvers.
func (a provisionApprovers) Holders(ctx context.Context, perms []string, limit int) ([]string, error) {
	return a.holders.UserIDs(ctx, perms, limit)
}
