package data

import (
	"log/slog"

	"github.com/lanyulei/reborn/backend/kit/kitconf"
)

// 对账改了同步资源的属性时，在同一条语句里往 cmdb_event_outbox 写一条 reborn.core.cmdb.ci.synced
// （见 reconcile.go 的 stmtUpdate）。本服务不连事件总线：发件箱由 core 的 relay 代发（core 已有总线连接与
// 发布权限，数据面不必再多一个总线账号与连接），保留期维护也在 core。平台没有接入总线（bus.url 为空）时不写。
const outboxTable = "cmdb_event_outbox"

// Publishing 是否往发件箱写资源变更事件（平台接入了事件总线）。
type Publishing bool

// NewPublishing 按共享基线里的总线地址判断：为空即平台没有接入总线，不写发件箱。
func NewPublishing(c *kitconf.Bus, logger *slog.Logger) Publishing {
	if c.GetUrl() == "" {
		logger.Info("event bus not configured: resource change events are not written")
		return false
	}
	return true
}
