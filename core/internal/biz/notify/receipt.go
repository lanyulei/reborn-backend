package biz

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/lanyulei/reborn/backend/kit/notifycontract"
)

// 回执种类、通话结果与动作（与管道共享的取值，kit/notifycontract）。
const (
	ReceiptKindStatus   = notifycontract.ReceiptKindStatus
	ReceiptKindKeypress = notifycontract.ReceiptKindKeypress
	ReceiptActionAck    = notifycontract.ReceiptActionAck
)

// Receipt 一条供应商回执（notify_receipt 一行：管道写，core 读并回写动作的处理结果）。
type Receipt struct {
	ID          string
	DispatchID  string
	EventID     string
	ChannelID   string
	BizID       string
	UserID      string
	Recipient   string
	Kind        int32
	Result      int32
	Code        string
	Detail      string
	DurationS   int32
	Digit       string
	Action      string
	HandledTime *time.Time
	HandleNote  string
	CreateTime  time.Time
}

// ReceiptRepo 回执的动作消费与事件撤回仓储（data 层实现）。
type ReceiptRepo interface {
	// ListPendingActions 某业务命名空间下待处理的动作回执（action 匹配、handled_time 为空），按到达时间升序。
	ListPendingActions(ctx context.Context, bizID, action string, limit int) ([]*Receipt, error)
	// MarkHandled 回写处理结果（仅当还未处理；已被别的实例处理过返回 false）。
	MarkHandled(ctx context.Context, id, note string) (bool, error)
	// RecallEvents 登记事件撤回（已登记的不重复）。
	RecallEvents(ctx context.Context, eventIDs []string, reason string) error
}

// 撤回原因。
const (
	RecallAcked    = "acked"
	RecallResolved = "resolved"
)

// maxRecallEvents 一次撤回的事件数上限（一条告警的通知事件通常是个位数到几十条）。
const maxRecallEvents = 1000

// ReceiptUsecase 回执的动作消费与事件撤回。业务域（监控）经它：
//   - 领取「按键认领」这类需要业务方执行的动作，执行后回写结果；
//   - 在业务对象不再需要通知时（告警已认领 / 已恢复）撤回对应的通知事件——还没发出的短信与电话随之跳过，
//     没接到的电话不再重拨。已经发出的不受影响；邮件、群消息等其它渠道不看撤回。
type ReceiptUsecase struct {
	repo ReceiptRepo
}

// NewReceiptUsecase new a ReceiptUsecase.
func NewReceiptUsecase(repo ReceiptRepo) *ReceiptUsecase { return &ReceiptUsecase{repo: repo} }

// PendingActions 待处理的动作回执。
func (uc *ReceiptUsecase) PendingActions(ctx context.Context, bizID, action string, limit int) ([]*Receipt, error) {
	if limit <= 0 || limit > 200 {
		limit = 200
	}
	return uc.repo.ListPendingActions(ctx, bizID, action, limit)
}

// MarkHandled 回写处理结果；note 超长截断。
func (uc *ReceiptUsecase) MarkHandled(ctx context.Context, id, note string) (bool, error) {
	if r := []rune(note); len(r) > 255 {
		note = string(r[:255])
	}
	return uc.repo.MarkHandled(ctx, id, note)
}

// RecallEvents 撤回一批通知事件。
func (uc *ReceiptUsecase) RecallEvents(ctx context.Context, eventIDs []string, reason string) error {
	ids := make([]string, 0, len(eventIDs))
	seen := make(map[string]struct{}, len(eventIDs))
	for _, id := range eventIDs {
		id = strings.ToLower(strings.TrimSpace(id))
		if id == "" {
			continue
		}
		if _, dup := seen[id]; dup {
			continue
		}
		seen[id] = struct{}{}
		ids = append(ids, id)
	}
	if len(ids) == 0 {
		return nil
	}
	if len(ids) > maxRecallEvents {
		return fmt.Errorf("recall %d events exceeds %d", len(ids), maxRecallEvents)
	}
	return uc.repo.RecallEvents(ctx, ids, reason)
}
