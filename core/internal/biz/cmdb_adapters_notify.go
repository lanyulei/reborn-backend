package biz

import (
	"context"
	"fmt"

	bizcmdb "github.com/lanyulei/reborn/backend/core/internal/biz/cmdb"
	biznotify "github.com/lanyulei/reborn/backend/core/internal/biz/notify"
	"github.com/lanyulei/reborn/backend/core/internal/biz/notify/events"
	"github.com/lanyulei/reborn/backend/kit/txrun"
)

// cmdbRetireNotifier 资源退役通知：cmdb 域退役提交后，经通知域的 NotificationWriter 在一个独立事务里写
// cmdb.ci.retired 事件（与同步服务自动退役时发的同名事件同一载荷，模板共用）。单向依赖 cmdb → notify。
type cmdbRetireNotifier struct {
	writer biznotify.NotificationWriter
	txs    txrun.Manager
}

// NewCmdbRetireNotifier 构造资源退役通知器。
func NewCmdbRetireNotifier(writer biznotify.NotificationWriter, txs txrun.Manager) bizcmdb.RetireNotifier {
	return &cmdbRetireNotifier{writer: writer, txs: txs}
}

// NotifyRetired implements bizcmdb.RetireNotifier：一个事务写全部通知；有负责人的发给负责人，没有的交路由。
func (n *cmdbRetireNotifier) NotifyRetired(ctx context.Context, notices []bizcmdb.RetiredNotice) error {
	return n.txs.WithinTx(ctx, func(tx txrun.Tx) error {
		for _, r := range notices {
			if r.CI == nil {
				continue
			}
			how := "已被人工退役"
			payload := events.CmdbCIRetired{
				CIID: r.CI.ID, CIName: r.CI.Name, ModelCode: r.CI.ModelCode, Env: r.CI.Env, Owner: r.CI.Owner,
				Cascaded: r.Cascaded, Operator: r.Operator,
			}
			if r.Cascaded && r.Root != nil {
				how = fmt.Sprintf("随上游资源 %s 级联退役", r.Root.Name)
				payload.RootCIID, payload.RootCIName = r.Root.ID, r.Root.Name
			}
			notice := biznotify.Notice{
				Severity: 2, Title: fmt.Sprintf("资源 %s %s", r.CI.Name, how), Payload: payload,
				DedupKey: events.CmdbCIRetiredEvent + ":" + r.CI.ID,
			}
			if r.CI.Owner != "" {
				notice.Recipients = []string{r.CI.Owner}
			}
			if _, err := n.writer.NotifyEvent(ctx, tx, notice); err != nil {
				return err
			}
		}
		return nil
	})
}
