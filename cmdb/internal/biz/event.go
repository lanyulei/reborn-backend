package biz

import (
	"context"
	"fmt"
	"time"
)

// 同步相关通知事件类型（notify 路由按模式 cmdb.sync.* / cmdb.ci.* 订阅）。
const (
	EventSyncFailed      = "cmdb.sync.failed"
	EventSyncDisappeared = "cmdb.sync.disappeared"
	EventSyncStale       = "cmdb.sync.stale"
	EventSyncChanged     = "cmdb.sync.changed"
	// EventCIStale 单个资源陈旧提醒（显式收件 = 资源负责人；scheduler.stale_notify_cycles > 0 时才发）。
	EventCIStale = "cmdb.ci.stale"
	// EventCIRetired 资源被同步自动退役（消失超过宽限期，含级联）；显式收件 = 资源负责人。
	EventCIRetired = "cmdb.ci.retired"
)

// 事件严重级（与 notify 域一致：1 info / 2 warning / 3 critical / 4 fatal）。
const (
	SeverityInfo     int32 = 1
	SeverityWarning  int32 = 2
	SeverityCritical int32 = 3
)

// SyncEvent 待发出的通知事件；DedupKey 非空时在 DedupTTL 内只发一次。Recipients 显式收件（用户 ID），
// 空 = 交路由决定。
type SyncEvent struct {
	Type       string
	Severity   int32
	Title      string
	Payload    map[string]any
	DedupKey   string
	DedupTTL   time.Duration
	Recipients []string
}

// Notifier 通知事件写入（data 层以 kit/notifycontract 直插 notify_event）；失败只记日志，
// 不影响同步结果。
type Notifier interface {
	Notify(ctx context.Context, event SyncEvent) error
}

// failedEvent 同步失败事件：同一采集源在一个周期内只通知一次。
func failedEvent(src *Source, runID, reason string) SyncEvent {
	return SyncEvent{
		Type: EventSyncFailed, Severity: SeverityCritical,
		Title:    fmt.Sprintf("采集源 %s 同步失败", src.Name),
		Payload:  map[string]any{"source_id": src.ID, "source_name": src.Name, "provider": src.Provider, "run_id": runID, "error": reason},
		DedupKey: EventSyncFailed + ":" + src.ID, DedupTTL: time.Duration(src.IntervalSeconds) * time.Second,
	}
}

// changedEvent 资源新增 / 更新事件（info）。
func changedEvent(src *Source, runID string, c Counts) SyncEvent {
	return SyncEvent{
		Type: EventSyncChanged, Severity: SeverityInfo,
		Title: fmt.Sprintf("采集源 %s：新增 %d 个资源，更新 %d 个", src.Name, c.Created, c.Updated),
		Payload: map[string]any{
			"source_id": src.ID, "source_name": src.Name, "provider": src.Provider, "run_id": runID,
			"created": c.Created, "updated": c.Updated, "discovered": c.Discovered,
		},
	}
}

// disappearedEvent 资源消失 / 退役事件：每次运行有变化即通知。
func disappearedEvent(src *Source, runID string, c Counts) SyncEvent {
	return SyncEvent{
		Type: EventSyncDisappeared, Severity: SeverityWarning,
		Title: fmt.Sprintf("采集源 %s：%d 个资源消失，%d 个已退役", src.Name, c.Disappeared, c.Retired),
		Payload: map[string]any{
			"source_id": src.ID, "source_name": src.Name, "provider": src.Provider, "run_id": runID,
			"disappeared": c.Disappeared, "retired": c.Retired, "discovered": c.Discovered,
		},
	}
}

// staleEvent 陈旧资源事件：每小时最多一次。
func staleEvent(count int) SyncEvent {
	return SyncEvent{
		Type: EventSyncStale, Severity: SeverityWarning,
		Title:    fmt.Sprintf("%d 个同步资源超过周期未更新，已标记为陈旧", count),
		Payload:  map[string]any{"count": count},
		DedupKey: EventSyncStale, DedupTTL: time.Hour,
	}
}

// ciStaleEvent 单个资源的陈旧提醒：发给负责人；同一资源每 cycles 个周期至多一次（去重门闩，有效期按
// 采集源周期 × cycles，不短于一小时）——资源被同步到后 stale 会被清掉，之后再次陈旧又从头计。
func ciStaleEvent(ci StaleCI, cycles int32, now time.Time) SyncEvent {
	reason := "采集源连续多个周期没有同步到它"
	switch {
	case ci.SourceDeleted:
		reason = "采集源已被删除"
	case !ci.SourceEnabled:
		reason = "采集源已停用"
	case ci.SourceLastStatus == "failed":
		reason = "采集源最近一次同步失败"
	}
	ttl := max(time.Duration(ci.IntervalSeconds)*time.Second*time.Duration(cycles), time.Hour)
	return SyncEvent{
		Type: EventCIStale, Severity: SeverityWarning,
		Title: fmt.Sprintf("资源 %s 已陈旧：%s", ci.Name, reason),
		Payload: map[string]any{
			"ci_id": ci.ID, "ci_name": ci.Name, "model_code": ci.ModelCode, "env": ci.Env, "owner": ci.Owner,
			"source_id": ci.SourceID, "source_name": ci.SourceName, "source_deleted": ci.SourceDeleted,
			"source_enabled": ci.SourceEnabled, "source_last_status": ci.SourceLastStatus,
			"last_synced_at": ci.LastSyncedAt.UTC().Format(time.RFC3339),
			"stale_hours":    int64(now.Sub(ci.LastSyncedAt).Hours()), "reason": reason,
		},
		DedupKey: EventCIStale + ":" + ci.ID, DedupTTL: ttl, Recipients: []string{ci.Owner},
	}
}

// RetiredCI 被同步自动退役的一个资源（对账返回；用于逐资源提醒负责人）。
type RetiredCI struct {
	ID        string
	Name      string
	ModelCode string
	Env       string
	Owner     string
	// Cascaded 是被级联退役的（不是自己消失）。
	Cascaded bool
}

// ciRetiredEvent 资源被同步自动退役：发给负责人，不去重（退役是一次性的）。
func ciRetiredEvent(src *Source, runID string, ci RetiredCI) SyncEvent {
	how := "在采集源里消失超过宽限期"
	if ci.Cascaded {
		how = "随上游资源级联退役"
	}
	return SyncEvent{
		Type: EventCIRetired, Severity: SeverityWarning,
		Title: fmt.Sprintf("资源 %s 已被同步自动退役（%s）", ci.Name, how),
		Payload: map[string]any{
			"ci_id": ci.ID, "ci_name": ci.Name, "model_code": ci.ModelCode, "env": ci.Env, "owner": ci.Owner,
			"source_id": src.ID, "source_name": src.Name, "provider": src.Provider, "run_id": runID, "cascaded": ci.Cascaded,
		},
		Recipients: []string{ci.Owner},
	}
}
