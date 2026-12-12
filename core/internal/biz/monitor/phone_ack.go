package biz

import (
	"context"
	"errors"
	"log/slog"
	"time"

	biznotify "github.com/lanyulei/reborn/backend/core/internal/biz/notify"
	mc "github.com/lanyulei/reborn/backend/kit/monitorcontract"
)

// 电话按键认领与通知撤回。
//
// 语音通知里接听后按下认领键，通知管道把这次按键记成一条「待处理的认领回执」（带着被叫号码对应的平台用户）。
// 这里的后台循环领取监控域的回执，以该用户的身份认领对应的告警事件——走的是与页面上点「认领」同一条路径
// （同样的状态判断、同样写时间线），只是范围判定换成「他是不是这条事件的通知接收方」：电话是打给他的，
// 他理应能认领，哪怕他没有这个分组的查看权限。
//
// 反过来，告警一旦被认领或恢复，还没打出去的电话、还没发出的短信就不该再发，没接到的电话也不该再重拨：
// 认领 / 恢复时把这条告警发出过的通知事件登记为「已撤回」，管道在外呼前检查。

// NotifyReceipts 通知域的回执端口（biznotify.ReceiptUsecase 实现）。
type NotifyReceipts interface {
	PendingActions(ctx context.Context, bizID, action string, limit int) ([]*biznotify.Receipt, error)
	MarkHandled(ctx context.Context, id, note string) (bool, error)
	RecallEvents(ctx context.Context, eventIDs []string, reason string) error
}

const (
	phoneAckBatch = 50
	// phoneAckLookback 回执能对回的通知记录的最长年龄；也是撤回时回看的范围（更早的通知早已发完）。
	phoneAckLookback = 3 * 24 * time.Hour
	// phoneAckMaxAge 回执超过这个年龄不再执行认领（供应商迟到很久的回调：按键时的情形早已过去）。
	phoneAckMaxAge = time.Hour
)

// 回执的处理结果说明（落在 notify_receipt.handle_note，投递明细里可见）。
const (
	phoneAckDone       = "已认领"
	phoneAckAlready    = "事件已被认领"
	phoneAckNotFiring  = "事件已恢复或已关闭，无需认领"
	phoneAckNoUser     = "号码不是平台用户的手机号，未认领"
	phoneAckNotFound   = "找不到对应的告警事件，未认领"
	phoneAckNotAllowed = "按键人不是这条事件的通知接收方，未认领"
	phoneAckExpired    = "回执到达过晚，未认领"
)

// PhoneAckDeps 电话认领用例的依赖。
type PhoneAckDeps struct {
	Receipts NotifyReceipts
	Actions  *AlertActionUsecase
	Alerts   *AlertUsecase
	Logger   *slog.Logger
}

// PhoneAckUsecase 领取并执行电话按键认领。
type PhoneAckUsecase struct {
	receipts NotifyReceipts
	actions  *AlertActionUsecase
	alerts   *AlertUsecase
	log      *slog.Logger
	now      func() time.Time
}

// NewPhoneAckUsecase new a PhoneAckUsecase.
func NewPhoneAckUsecase(d PhoneAckDeps) *PhoneAckUsecase {
	return &PhoneAckUsecase{receipts: d.Receipts, actions: d.Actions, alerts: d.Alerts, log: d.Logger, now: time.Now}
}

// Run 处理一批待认领的回执，返回处理条数。多实例同时跑也安全：认领是条件更新（重复认领是无操作），
// 回写处理结果是「还未处理才写」。单条失败（数据库抖动）留到下一轮，不影响其余。
func (uc *PhoneAckUsecase) Run(ctx context.Context) (int, error) {
	pending, err := uc.receipts.PendingActions(ctx, mc.NotifyBizID, biznotify.ReceiptActionAck, phoneAckBatch)
	if err != nil {
		return 0, err
	}
	done := 0
	var first error
	for _, r := range pending {
		note, err := uc.handle(ctx, r)
		if err != nil {
			uc.log.WarnContext(ctx, "phone acknowledgement failed, will retry", "receipt_id", r.ID, "error", err)
			if first == nil {
				first = err
			}
			continue
		}
		if _, err := uc.receipts.MarkHandled(ctx, r.ID, note); err != nil {
			if first == nil {
				first = err
			}
			continue
		}
		done++
	}
	return done, first
}

// handle 执行一条认领回执，返回处理结果说明；返回 error 表示瞬时失败（下一轮重试）。
func (uc *PhoneAckUsecase) handle(ctx context.Context, r *biznotify.Receipt) (string, error) {
	now := uc.now()
	if now.Sub(r.CreateTime) > phoneAckMaxAge {
		return phoneAckExpired, nil
	}
	if r.UserID == "" {
		return phoneAckNoUser, nil
	}
	alertID, err := uc.alerts.logs.AlertOfNotifyEvent(ctx, r.EventID, now.Add(-phoneAckLookback))
	if err != nil {
		return "", err
	}
	if alertID == "" {
		return phoneAckNotFound, nil
	}
	err = uc.actions.AckAsRecipient(ctx, r.UserID, alertID)
	switch {
	case err == nil:
		uc.log.InfoContext(ctx, "alert acknowledged by phone keypress", "alert_id", alertID, "user_id", r.UserID)
		return phoneAckDone, nil
	case errors.Is(err, ErrAlertNotFiring):
		return phoneAckNotFiring, nil
	case errors.Is(err, ErrAlertAlreadyAcked):
		return phoneAckAlready, nil
	case errors.Is(err, ErrForbidden), errors.Is(err, ErrAlertNotFound):
		return phoneAckNotAllowed, nil
	}
	return "", err
}

// AckAsRecipient 以通知接收方的身份认领：要求用户是这条事件的通知接收方且账号可用（不看分组范围——
// 通知是发给他的）。其余与 Ack 相同。
func (uc *AlertActionUsecase) AckAsRecipient(ctx context.Context, userID, id string) error {
	a, err := uc.alerts.alerts.Get(ctx, id)
	if err != nil {
		return err
	}
	ok, err := uc.alerts.isActiveRecipient(ctx, id, userID)
	if err != nil {
		return err
	}
	if !ok {
		return ErrForbidden
	}
	return uc.ack(ctx, a, userID)
}

// recallNotifications 把这条告警发出过的通知事件登记为已撤回（还没发出的短信 / 电话随之跳过，没接到的不再重拨）。
// 尽力而为：失败只记日志——最坏是多打一通电话，不能因此让认领失败。
func (uc *AlertActionUsecase) recallNotifications(ctx context.Context, alertID, reason string) {
	if uc.receipts == nil {
		return
	}
	// 认领已经提交，撤回不随请求取消而中断。
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	ids, err := uc.alerts.logs.NotifyEventIDs(ctx, alertID, time.Now().Add(-phoneAckLookback))
	if err == nil && len(ids) > 0 {
		err = uc.receipts.RecallEvents(ctx, ids, reason)
	}
	if err != nil && uc.log != nil {
		uc.log.WarnContext(ctx, "recall pending notifications failed", "alert_id", alertID, "reason", reason, "error", err)
	}
}
