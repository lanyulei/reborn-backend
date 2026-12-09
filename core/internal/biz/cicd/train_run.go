package biz

import (
	"context"
	"fmt"
	"slices"
	"strings"

	notifyevents "github.com/lanyulei/reborn/backend/core/internal/biz/notify/events"
	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
	"github.com/lanyulei/reborn/backend/kit/workq"
)

// 发布单的执行循环（worker cicd-train，2 秒一轮）：领取执行中的发布单 → 为当前批创建缺失的发布（以发起人身份，发布单已审批
// 故发布不再单独审批）→ 同步条目状态 → 本批有失败先取消同批其余进行中的发布 → 本批全部终态后：有失败 → 发布单失败；
// 还有下一批 → 批间暂停或直接进入下一批；
// 没有了 → 成功。每轮一张发布单一个事务（行锁 SKIP LOCKED，多实例安全）；发布本身的创建走 ReleaseUsecase 自己的事务，
// 以幂等键 train:<发布单>:<应用> 防重。

// trainBatch 一轮至多推进的发布单数。
const trainBatch = 20

// Run 推进执行中的发布单（后台循环）。
func (uc *TrainUsecase) Run(ctx context.Context) (int, error) {
	// seen 本轮已推进过的发布单：推进一步之后发布单多半仍是执行中（在等本批发布结束），不排除的话同一张单
	// 会在一轮里被反复领取到批量上限。
	var seen []string
	return workq.Drain(ctx, uc.d.Txs.WithinTx, workq.DrainOptions{Name: "cicd release train", Batch: trainBatch, MaxConsecutiveFailures: 3},
		workq.RowHandler[Train, Tx]{
			Claim: func(ctx context.Context, tx Tx, exclude []string) (*Train, error) {
				t, err := uc.d.Repo.ClaimRunningTx(ctx, tx, append(slices.Clone(exclude), seen...))
				if t != nil {
					seen = append(seen, t.ID)
				}
				return t, err
			},
			ID:      func(t *Train) string { return t.ID },
			Process: uc.advance,
		})
}

// advance 推进一张执行中的发布单一步（事务内，发布单行已锁）。
func (uc *TrainUsecase) advance(ctx context.Context, tx Tx, t *Train) error {
	items, err := uc.d.Repo.ItemsTx(ctx, tx, t.ID)
	if err != nil {
		return err
	}
	if len(items) == 0 {
		return uc.finishTrain(ctx, tx, t, cc.TrainFailed, "发布单没有任何应用")
	}
	t.Items = items
	uc.Fill(ctx, []*Train{t})
	batches := batchNumbers(items)
	cur := t.CurrentBatch
	if cur == 0 || !containsInt32(batches, cur) {
		cur = batches[0]
		if err := uc.d.Repo.SetBatchTx(ctx, tx, t.ID, cur); err != nil {
			return err
		}
		t.CurrentBatch = cur
	}
	allTerminal, failed, cancelled := true, "", ""
	var last *Release
	var active []*Release
	for _, it := range items {
		if it.Batch != cur {
			continue
		}
		rel, err := uc.ensureRelease(ctx, tx, t, it)
		if err != nil {
			return err
		}
		if rel == nil {
			// 创建被业务规则拒绝：条目已记失败。
			failed = firstNonEmpty(failed, it.AppName+"："+it.Error)
			continue
		}
		last = rel
		if rel.Status != it.Status || rel.Error != it.Error {
			if err := uc.d.Repo.SetItemTx(ctx, tx, t.ID, it.AppID, rel.ID, rel.Status, rel.Error); err != nil {
				return err
			}
			it.Status, it.Error = rel.Status, rel.Error
		}
		switch {
		case cc.ReleaseActive(rel.Status):
			allTerminal = false
			active = append(active, rel)
		case rel.Status == cc.ReleaseCancelled:
			cancelled = firstNonEmpty(cancelled, fmt.Sprintf("%s：%s%s", it.AppName, releaseStatusText(rel.Status), prefixColon(rel.Error)))
		case rel.Status != cc.ReleaseSucceeded:
			failed = firstNonEmpty(failed, fmt.Sprintf("%s：%s%s", it.AppName, releaseStatusText(rel.Status), prefixColon(rel.Error)))
		}
	}
	if failed != "" && !allTerminal {
		// 本批有失败：尽力取消同批仍在进行的发布（以发起人身份），发布单保持执行中，等它们都到终态再记失败——
		// 否则这些发布的最终状态进不了条目，回滚会漏掉、取消会被拒。
		for _, rel := range active {
			if err := uc.d.Releases.Cancel(ctx, t.Actor, rel.ID); err != nil && !errorsIs(err, ErrReleaseFinished) {
				uc.d.Log.WarnContext(ctx, "cicd: cancel sibling release in failed train batch failed", "train_id", t.ID, "release_id", rel.ID, "error", err)
			}
		}
		return nil
	}
	if !allTerminal {
		return nil
	}
	if failed = firstNonEmpty(failed, cancelled); failed != "" {
		return uc.finishTrain(ctx, tx, t, cc.TrainFailed, truncateRunes(fmt.Sprintf("第 %d 批失败：%s", cur, failed), 1024))
	}
	next := nextBatch(items, cur)
	if next == 0 {
		return uc.finishTrain(ctx, tx, t, cc.TrainSucceeded, "")
	}
	if t.PauseBetween {
		if err := uc.d.Repo.SetStatusTx(ctx, tx, t.ID, cc.TrainPaused, ""); err != nil {
			return err
		}
		return uc.notifyTrainBatch(ctx, tx, t, last, indexOfInt32(batches, cur)+1, len(batches))
	}
	return uc.d.Repo.SetBatchTx(ctx, tx, t.ID, next)
}

// ensureRelease 条目已有发布则读取；没有则以发起人身份创建（幂等）。被业务规则拒绝 → 条目记失败并返回 (nil, nil)。
func (uc *TrainUsecase) ensureRelease(ctx context.Context, tx Tx, t *Train, it *TrainItem) (*Release, error) {
	if it.ReleaseID != "" {
		return uc.d.Releases.GetByID(ctx, it.ReleaseID)
	}
	rel, err := uc.d.Releases.Create(ctx, ReleaseRequest{
		AppID: it.AppID, EnvID: t.EnvID, VersionID: it.VersionID, Kind: cc.ReleaseDeploy, Trigger: cc.TriggerManual, Actor: t.Actor,
		RequestID: requestID("train", t.ID, it.AppID), TrainID: t.ID, Batch: it.Batch,
	})
	if err != nil {
		if Rejected(err) {
			it.Status, it.Error = cc.ReleaseFailed, truncateRunes(Message(err), 1024)
			return nil, uc.d.Repo.SetItemTx(ctx, tx, t.ID, it.AppID, "", it.Status, it.Error)
		}
		return nil, err
	}
	it.ReleaseID = rel.ID
	return rel, nil
}

// finishTrain 置终态并通知发起人。
func (uc *TrainUsecase) finishTrain(ctx context.Context, tx Tx, t *Train, status int32, errMsg string) error {
	if err := uc.d.Repo.SetStatusTx(ctx, tx, t.ID, status, errMsg); err != nil {
		return err
	}
	return uc.notifyTrain(ctx, tx, t, status, errMsg)
}

// notifyTrain 发布单待审批 / 结束的通知（收件人 = 发起人；Notifier 未装配时跳过）。
func (uc *TrainUsecase) notifyTrain(ctx context.Context, tx Tx, t *Train, status int32, errMsg string) error {
	if uc.d.Notifier == nil {
		return nil
	}
	body := notifyevents.CicdTrain{
		TrainID: t.ID, Title: t.Title, EnvName: t.EnvName, AppCount: int32(len(t.Items)), Status: status, StatusText: trainStatusText(status), //nolint:gosec // ≤ maxTrainItems
		Error: errMsg, ActorName: t.ActorName, TicketNumber: t.TicketNumber, URL: strings.TrimRight(string(uc.d.Site), "/") + "/cicd/release-train/" + t.ID,
	}
	var payload notifyevents.Payload
	title := fmt.Sprintf("发布单%s：%s → %s", trainStatusText(status), t.Title, t.EnvName)
	severity := int32(1)
	if status == cc.TrainPendingApproval {
		payload = notifyevents.CicdTrainPendingApproval{CicdTrain: body}
	} else {
		payload = notifyevents.CicdTrainFinished{CicdTrain: body}
		if status == cc.TrainFailed {
			severity = 2
		}
	}
	return uc.d.Notifier.NotifyTx(ctx, tx, Notice{
		Severity:   severity,
		Title:      truncateBytes(truncateRunes(title, 80), noticeTitleMaxBytes),
		Payload:    payload,
		DedupKey:   fmt.Sprintf("cicd:train:%s:%d", strings.ReplaceAll(t.ID, "-", ""), status),
		Recipients: []string{t.Actor},
	})
}

// notifyTrainBatch 一批完成、批间暂停：以本批最后一个发布的内容发 cicd.batch.waiting（链接指向发布单）。
func (uc *TrainUsecase) notifyTrainBatch(ctx context.Context, tx Tx, t *Train, last *Release, done, total int) error {
	if uc.d.Notifier == nil || last == nil {
		return nil
	}
	uc.d.Releases.Fill(ctx, []*Release{last})
	title := fmt.Sprintf("发布单等待确认：%s → %s（第 %d/%d 批已完成）", t.Title, t.EnvName, done, total)
	return uc.d.Notifier.NotifyTx(ctx, tx, Notice{
		Severity: 1,
		Title:    truncateBytes(truncateRunes(title, 80), noticeTitleMaxBytes),
		Payload: notifyevents.CicdBatchWaiting{
			CicdRelease: notifyevents.CicdRelease{
				ReleaseID: last.ID, AppName: last.AppName, EnvName: last.EnvName, VersionName: last.VersionName, Image: last.Image, KindText: "发布单「" + t.Title + "」",
				Status: last.Status, StatusText: releaseStatusText(last.Status), ActorName: t.ActorName, TicketNumber: t.TicketNumber,
				URL: strings.TrimRight(string(uc.d.Site), "/") + "/cicd/release-train/" + t.ID,
			},
			Batch: int32(done), BatchTotal: int32(total), //nolint:gosec // ≤ maxTrainItems
		},
		DedupKey:   fmt.Sprintf("cicd:train:%s:batch:%d", strings.ReplaceAll(t.ID, "-", ""), done),
		Recipients: []string{t.Actor},
	})
}

func prefixColon(s string) string {
	if s == "" {
		return ""
	}
	return "：" + s
}

func containsInt32(list []int32, v int32) bool { return indexOfInt32(list, v) >= 0 }

func indexOfInt32(list []int32, v int32) int {
	for i, x := range list {
		if x == v {
			return i
		}
	}
	return -1
}
