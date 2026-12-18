package biz

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"time"

	v1 "github.com/lanyulei/reborn/backend/cmdb/api/webhook/v1"
	"github.com/lanyulei/reborn/backend/kit/cmdbcontract"
	"github.com/lanyulei/reborn/backend/kit/idgen"
	"github.com/lanyulei/reborn/backend/kit/secretbox"
	"github.com/lanyulei/reborn/backend/kit/throttle"

	"github.com/go-kratos/kratos/v3/errors"
)

// 回调接入哨兵错误（reason 来自 api/webhook/v1）。
var (
	ErrWebhookUnauthorized   = errors.Unauthorized(v1.ErrorReason_WEBHOOK_UNAUTHORIZED.String(), "invalid webhook token")
	ErrWebhookSourceNotFound = errors.NotFound(v1.ErrorReason_WEBHOOK_SOURCE_NOT_FOUND.String(), "sync source not found or webhook disabled")
	ErrWebhookRateLimited    = errors.New(429, v1.ErrorReason_WEBHOOK_RATE_LIMITED.String(), "webhook triggered too frequently")
	ErrWebhookPushInvalid    = errors.BadRequest(v1.ErrorReason_WEBHOOK_PUSH_INVALID.String(), "invalid snapshot")
	ErrWebhookPushBacklog    = errors.New(429, v1.ErrorReason_WEBHOOK_PUSH_BACKLOG.String(), "too many pending merge snapshots for this source")
	ErrWebhookNotPushSource  = errors.BadRequest(v1.ErrorReason_WEBHOOK_NOT_PUSH_SOURCE.String(), "source does not accept pushed snapshots")
)

// WebhookTarget 采集源回调视图。
type WebhookTarget struct {
	ID        string
	Provider  string
	Config    []byte
	Enabled   bool
	TokenHash []byte
}

// PushSnapshot 推送型采集源的一份快照。
type PushSnapshot struct {
	ID            string
	SourceID      string
	ResourceCount int32
	// Mode cmdbcontract.PushModeFull / PushModeMerge。
	Mode         string
	Payload      []byte
	ReceivedTime time.Time
	// AuthoritativeModels 全量快照的权威范围（cmdbcontract.PushAuthoritativeColumn）；空 = 不声明。只有控制面写入的
	// 快照会带，外部推送入口存下的快照恒为空。
	AuthoritativeModels []string
}

// PushBatch 一次同步要消费的快照：最多一份全量（排最前）加其后到达的增量，按接收顺序。Partial 为真表示没有全量
// （只有增量）：这次同步只更新列出的资源，不做消失判定。
type PushBatch struct {
	Snapshots []*PushSnapshot
	Partial   bool
}

// PushRepo 推送快照仓储（数据面写入、执行器消费）。
type PushRepo interface {
	// Store 存一份快照。全量：丢弃该源尚未消费的旧快照（不论模式）再插入；增量：直接追加，该源未消费的增量已达
	// cmdbcontract.PushMaxPendingMerges 时返回 ErrWebhookPushBacklog。
	Store(ctx context.Context, sourceID string, payload []byte, count int32, mode string) (string, error)
	// Take 取出该源尚未消费的快照并标记已消费：有全量时从最新的全量起（更早的作废）带上其后的增量；只有增量时
	// 全部增量（Partial）。没有未消费的则重放最近一份已消费的全量（手动重跑），从没推过全量返回 ErrPushNothing。
	Take(ctx context.Context, sourceID string) (*PushBatch, error)
	// Purge 清理已消费、早于 olderThan 的快照（每个源保留最近一份）。
	Purge(ctx context.Context, olderThan time.Duration) (int, error)
}

// ErrPushNothing 推送型采集源还没有收到过快照。
var ErrPushNothing = errors.New(400, "WEBHOOK_PUSH_NOTHING", "no snapshot has been pushed to this source yet")

// WebhookRepo 回调接入仓储。
type WebhookRepo interface {
	// GetWebhook 取采集源（未删除）的启用状态与令牌哈希；不存在返回 ErrWebhookSourceNotFound。
	GetWebhook(ctx context.Context, sourceID string) (*WebhookTarget, error)
	// TouchWebhook 限流门闩：距上次回调 ≥ minInterval 时记录本次并返回 true（单语句条件更新）。
	TouchWebhook(ctx context.Context, sourceID string, minInterval time.Duration) (bool, error)
	// EnqueueTask 插入回调触发任务；已有未完成任务时返回该任务 ID 与 queued=false。
	EnqueueTask(ctx context.Context, sourceID, trigger string) (taskID string, queued bool, err error)
}

// WebhookUsecase 回调触发：鉴权（常量时间比较）→ 限流 → 入队。推送型采集源的快照也经这里（Push）。
type WebhookUsecase struct {
	repo WebhookRepo
	// pushes 推送快照仓储；nil = 不接受推送。
	pushes PushRepo
	// known 「采集源存在且启用了回调」的正向缓存（kit/throttle.Known），给监听层的认证失败窗口按源分桶用。
	known *throttle.Known
}

// NewWebhookUsecase new a WebhookUsecase.
func NewWebhookUsecase(repo WebhookRepo, pushes PushRepo) *WebhookUsecase {
	return &WebhookUsecase{repo: repo, pushes: pushes, known: throttle.NewKnown(throttle.KnownOptions{})}
}

// authenticate 取采集源并核对令牌：源不存在 / 未启用 / 没有令牌 404，令牌不匹配 401。
func (uc *WebhookUsecase) authenticate(ctx context.Context, sourceID, token string) (*WebhookTarget, error) {
	target, err := uc.repo.GetWebhook(ctx, sourceID)
	if err != nil {
		return nil, err
	}
	if !target.Enabled || len(target.TokenHash) == 0 {
		return nil, ErrWebhookSourceNotFound
	}
	if token == "" || !secretbox.TokenMatches(target.TokenHash, token) {
		return nil, ErrWebhookUnauthorized
	}
	return target, nil
}

// Push 接收推送型采集源的一份快照：鉴权 → 只认 push 提供方 → 全量限流（PushMinInterval；增量不限，改按未消费积压上限）
// → 逐条校验（类型在登记范围内、形状合法）→ 存快照 → 入队。已有未完成任务时快照照存（queued=false），调度器看到
// 未消费的快照会再入队。mode 空 = 全量。
func (uc *WebhookUsecase) Push(ctx context.Context, sourceID, token, mode string, resources []cmdbcontract.PluginResource) (taskID string, queued bool, err error) {
	switch mode {
	case "":
		mode = cmdbcontract.PushModeFull
	case cmdbcontract.PushModeFull, cmdbcontract.PushModeMerge:
	default:
		return "", false, errors.New(400, v1.ErrorReason_WEBHOOK_PUSH_INVALID.String(), fmt.Sprintf("unknown snapshot mode %q", mode))
	}
	target, err := uc.authenticate(ctx, sourceID, token)
	if err != nil {
		return "", false, err
	}
	if target.Provider != cmdbcontract.ProviderPush || uc.pushes == nil {
		return "", false, ErrWebhookNotPushSource
	}
	if mode == cmdbcontract.PushModeFull {
		ok, err := uc.repo.TouchWebhook(ctx, sourceID, cmdbcontract.PushMinInterval)
		if err != nil {
			return "", false, err
		}
		if !ok {
			return "", false, ErrWebhookRateLimited
		}
	} else if len(resources) == 0 {
		return "", false, errors.New(400, v1.ErrorReason_WEBHOOK_PUSH_INVALID.String(), "a merge snapshot must list at least one resource")
	}
	if len(resources) > cmdbcontract.PushMaxResources {
		return "", false, errors.New(400, v1.ErrorReason_WEBHOOK_PUSH_INVALID.String(), fmt.Sprintf("snapshot has %d resources (limit %d)", len(resources), cmdbcontract.PushMaxResources))
	}
	models := cmdbcontract.SourceModels(target.Provider, target.Config)
	seen := make(map[string]struct{}, len(resources))
	for i := range resources {
		r := &resources[i]
		if !slices.Contains(models, r.ModelCode) {
			return "", false, errors.New(400, v1.ErrorReason_WEBHOOK_PUSH_INVALID.String(), fmt.Sprintf("resource %q has model %q, which this source is not registered for", r.ExternalID, r.ModelCode))
		}
		if err := r.Validate(); err != nil {
			return "", false, errors.New(400, v1.ErrorReason_WEBHOOK_PUSH_INVALID.String(), err.Error())
		}
		key := r.ModelCode + "\x00" + r.ExternalID
		if _, dup := seen[key]; dup {
			return "", false, errors.New(400, v1.ErrorReason_WEBHOOK_PUSH_INVALID.String(), fmt.Sprintf("resource %q of model %s appears twice", r.ExternalID, r.ModelCode))
		}
		seen[key] = struct{}{}
	}
	if resources == nil {
		resources = []cmdbcontract.PluginResource{}
	}
	payload, err := json.Marshal(resources)
	if err != nil {
		return "", false, fmt.Errorf("marshal snapshot: %w", err)
	}
	if _, err := uc.pushes.Store(ctx, sourceID, payload, int32(len(resources)), mode); err != nil {
		return "", false, err
	}
	return uc.repo.EnqueueTask(ctx, sourceID, cmdbcontract.TriggerPush)
}

// Known 这个采集源是否存在且启用了回调（会对错误令牌应答 401 的那种源）。监听层的认证失败窗口用它决定一个
// 请求路径里的源 ID 能否单独计数：真实的源按（来源地址, 源）计，伪造的源 ID 落在来源地址的共用桶里。
// 结论缓存一分钟（只缓存存在的）；查库出错按不存在处理（退回按地址计，不放宽）。
func (uc *WebhookUsecase) Known(ctx context.Context, sourceID string) bool {
	if !idgen.IsUUID(sourceID) {
		return false
	}
	return uc.known.Check(sourceID, func() bool {
		target, err := uc.repo.GetWebhook(ctx, sourceID)
		return err == nil && target.Enabled && len(target.TokenHash) > 0
	})
}

// Trigger 处理一次回调。统一在"源不存在 / 未启用 / 已停用"时返回 404，令牌不匹配 401。
func (uc *WebhookUsecase) Trigger(ctx context.Context, sourceID, token string) (string, bool, error) {
	if _, err := uc.authenticate(ctx, sourceID, token); err != nil {
		return "", false, err
	}
	ok, err := uc.repo.TouchWebhook(ctx, sourceID, cmdbcontract.WebhookMinInterval)
	if err != nil {
		return "", false, err
	}
	if !ok {
		return "", false, ErrWebhookRateLimited
	}
	return uc.repo.EnqueueTask(ctx, sourceID, cmdbcontract.TriggerWebhook)
}
