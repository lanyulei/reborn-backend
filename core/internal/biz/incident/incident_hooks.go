package biz

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/lanyulei/reborn/backend/kit/idgen"
)

// ---------------------------------------------------------------------------
// Webhook 出站
// ---------------------------------------------------------------------------

// enqueueHooks 把领域事件按订阅写入出站箱（与业务写同事务）。
func (uc *IncidentUsecase) enqueueHooks(ctx context.Context, tx Tx, inc *Incident, hooks []hookEvent) error {
	webhooks, err := uc.hooks.enabled(ctx)
	if err != nil {
		return err
	}
	if len(webhooks) == 0 {
		return nil
	}
	var items []*OutboxItem
	for _, h := range hooks {
		body, err := json.Marshal(map[string]any{
			"event": h.eventType, "time": uc.now().UTC().Format(time.RFC3339), "incident": map[string]any{
				"id": inc.ID, "number": inc.Number, "title": inc.Title, "severity": inc.Severity, "status": inc.Status,
				"business_id": inc.BusinessID, "commander_id": inc.CommanderID, "affected_ci_ids": inc.AffectedCIIDs,
				"occur_time": inc.OccurTime, "is_drill": inc.IsDrill, "url": uc.d.Site.IncidentURL(inc.ID),
			}, "detail": h.detail,
		})
		if err != nil {
			return fmt.Errorf("encode webhook payload: %w", err)
		}
		for _, w := range webhooks {
			if len(w.Events) > 0 && !slices.Contains(w.Events, h.eventType) {
				continue
			}
			id, err := idgen.NewID()
			if err != nil {
				return err
			}
			items = append(items, &OutboxItem{ID: id, WebhookID: w.ID, IncidentID: inc.ID, EventType: h.eventType, Payload: body})
		}
	}
	if len(items) == 0 {
		return nil
	}
	return uc.d.Outbox.EnqueueTx(ctx, tx, items)
}

// errNoOp 内部控制流：无需写回。
var errNoOp = errors.New("incident: no-op")

// FileAccess 故障附件的访问判定（file 域 AccessChecker）：持有「查询故障详情」接口权限即可读（故障全局可见）。
type FileAccess struct {
	incidents IncidentReader
	perms     Permissions
}

// NewFileAccess new a FileAccess.
// 只依赖仓储与权限判定（不经 Deps）：Deps 持有 file 域用例，而 file 域的检查器表又装配本类型，经 Deps 会成环。
func NewFileAccess(incidents IncidentReader, perms Permissions) *FileAccess {
	return &FileAccess{incidents: incidents, perms: perms}
}

// CanReadFile implements file 域的 AccessChecker。
func (a *FileAccess) CanReadFile(ctx context.Context, userID, bizID, _ string) (bool, error) {
	if _, err := a.incidents.Get(ctx, bizID); err != nil {
		if isNotFound(err) {
			return false, nil
		}
		return false, err
	}
	return a.perms.CanReadIncidents(ctx, userID)
}
