package data

import (
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	"github.com/lanyulei/reborn/backend/kit/notifycontract"
)

// StatusFacts 通知域向系统状态页自报的布尔事实（组合根 internal/data/statusfacts 汇总）。
type StatusFacts struct {
	Facts []basedata.StatusFact
}

// recentDispatchWindow 「发出去过没有」只看最近这么多条发送任务：按 idx_notify_dispatch_time 倒序取，代价有上限
// （发送任务表按月分区、没有按状态的全量索引，对它做不设上限的 EXISTS 在全是失败的大表上会扫全表）。
const recentDispatchWindow = 1000

// NewStatusFacts 引导清单里属于通知域的两项：
//   - 至少有一个启用的通知渠道；
//   - 最近的发送任务里至少有一条发送成功（测试发送也算：它同样产生发送任务）。
func NewStatusFacts() StatusFacts {
	return StatusFacts{Facts: []basedata.StatusFact{
		{
			Key: "notify_channel_enabled",
			SQL: `SELECT EXISTS (SELECT 1 FROM notify_channel WHERE enabled AND delete_time IS NULL)`,
		},
		{
			Key: "notify_delivered",
			SQL: `SELECT EXISTS (SELECT 1 FROM (
			        SELECT status FROM notify_dispatch ORDER BY create_time DESC, id DESC LIMIT $1::int
			      ) recent WHERE status = $2::smallint)`,
			Args: []any{recentDispatchWindow, notifycontract.DispatchSent},
		},
	}}
}
