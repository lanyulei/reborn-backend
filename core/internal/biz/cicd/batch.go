package biz

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	notifyevents "github.com/lanyulei/reborn/backend/core/internal/biz/notify/events"
	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
)

// 多目标分批 + 批间暂停：deployTarget 按 ReleaseConfig.BatchSize 把目标切成批；BatchPause 为真时每批完成后作业转入
// 等待外部（external_ref = batch:<下一批号>；data 层 WaitTx 对 batch: 引用把 next_time 停在远未来哨兵，平台循环永远领不到，
// 不会超时自动放行），通知发起人，由 ResumeCicdRelease 把 next_time 置为 now 放行。

// batchPauseBackoff 批间等待传给 WaitTx 的退避；对 batch: 引用 WaitTx 忽略它而停放作业，这里只是接口形参的占位。
const batchPauseBackoff = 24 * time.Hour

// batchOf 目标序号（从 0 起）所在的批号（从 1 起）；size ≤ 0 = 全部一批。
func batchOf(idx int, size int32) int {
	if size <= 0 {
		return 1
	}
	return idx/int(size) + 1
}

// batchTotal 目标总数按 size 切出的批数。
func batchTotal(targets int, size int32) int {
	if targets <= 0 {
		return 0
	}
	if size <= 0 {
		return 1
	}
	return (targets + int(size) - 1) / int(size)
}

// batchStartsAt 报告目标 idx 是否是新一批（第 2 批起）的第一个目标——即前一批刚刚完成、这里要考虑暂停。
func batchStartsAt(idx int, size int32) bool {
	return size > 0 && idx > 0 && idx%int(size) == 0
}

// batchRef 批间等待的外部引用。
func batchRef(batch int) string { return cc.BatchExternalRefPrefix + strconv.Itoa(batch) }

// parseBatchRef 解析 batch:<n>；不是批间等待返回 (0, false)。
func parseBatchRef(ref string) (int, bool) {
	if !strings.HasPrefix(ref, cc.BatchExternalRefPrefix) {
		return 0, false
	}
	n, err := strconv.Atoi(strings.TrimPrefix(ref, cc.BatchExternalRefPrefix))
	if err != nil || n <= 0 {
		return 0, false
	}
	return n, true
}

// BatchRepo 分批发布的等待查询（data 层由 releaseRepo 实现）。
type BatchRepo interface {
	// WaitingByRelease 这些发布中部署作业正在批间等待的：发布 ID → 等待开始的批号。
	WaitingByRelease(ctx context.Context, releaseIDs []string) (map[string]int32, error)
	// WaitingReleases 某人发起的、正在批间等待的发布（工作台）。
	WaitingReleases(ctx context.Context, actor string, limit int) ([]*Release, error)
}

// notifyBatchWaiting 一批完成、等待确认时通知发起人（短事务；Notifier 未装配时跳过）。
func (uc *PlatformUsecase) notifyBatchWaiting(ctx context.Context, rel *Release, done, total int) {
	if uc.d.Notifier == nil {
		return
	}
	uc.d.Releases.Fill(ctx, []*Release{rel})
	title := fmt.Sprintf("分批发布等待确认：%s → %s（第 %d/%d 批已完成）", rel.AppName, rel.EnvName, done, total)
	err := uc.d.Txs.WithinTx(ctx, func(tx Tx) error {
		return uc.d.Notifier.NotifyTx(ctx, tx, Notice{
			Severity: 1,
			Title:    truncateBytes(truncateRunes(title, 80), noticeTitleMaxBytes),
			Payload: notifyevents.CicdBatchWaiting{
				CicdRelease: notifyevents.CicdRelease{
					ReleaseID: rel.ID, AppName: rel.AppName, EnvName: rel.EnvName, VersionName: rel.VersionName, Image: rel.Image, KindText: kindText(rel.Kind),
					Status: rel.Status, StatusText: releaseStatusText(rel.Status), ActorName: rel.ActorName, TicketNumber: rel.TicketNumber,
					URL: strings.TrimRight(string(uc.d.Site), "/") + "/cicd/release/" + rel.ID,
				},
				Batch: int32(done), BatchTotal: int32(total), //nolint:gosec // ≤ 10 批
			},
			DedupKey:   fmt.Sprintf("cicd:batch:%s:%d", strings.ReplaceAll(rel.ID, "-", ""), done),
			Recipients: []string{rel.Actor},
		})
	})
	if err != nil {
		uc.d.Log.WarnContext(ctx, "cicd: notify batch waiting failed", "release_id", rel.ID, "batch", done, "error", err)
	}
}

// Resume 放行分批发布的批间等待：把等待中的部署作业的 next_time 置为 now。发起人本人，或具备发布到该环境档位的人。
// 发布已结束返回 ErrReleaseFinished；没有正在等待的批（含重复放行：作业已被领取执行）返回 ErrReleaseFinished（409）。
func (uc *ReleaseUsecase) Resume(ctx context.Context, userID, id string) error {
	rel, err := uc.d.Repo.Get(ctx, id)
	if err != nil {
		return err
	}
	env, err := uc.d.Envs.Get(ctx, rel.EnvID)
	if err != nil {
		return err
	}
	if rel.Actor != userID {
		if err := uc.requireLevel(ctx, userID, env); err != nil {
			return err
		}
	}
	if !cc.ReleaseActive(rel.Status) {
		return ErrReleaseFinished
	}
	if rel.RunID == "" {
		return detail(ErrReleaseFinished, "the release is not waiting for a batch confirmation")
	}
	jobs, err := uc.d.RunRepo.Jobs(ctx, rel.RunID)
	if err != nil {
		return err
	}
	for _, j := range jobs {
		if j.Kind != cc.JobKindPlatform || j.Status != cc.JobWaitingExternal {
			continue
		}
		if _, ok := parseBatchRef(j.ExternalRef); !ok {
			continue
		}
		resumed := false
		if err := uc.d.Txs.WithinTx(ctx, func(tx Tx) error {
			var err error
			// 只放行读到的那一批：重放（双击 / 重试）时作业已被领取或已在等下一批，匹配不到就报已放行。
			resumed, err = uc.d.PlatformJobs.ResumeTx(ctx, tx, j.ID, j.ExternalRef)
			return err
		}); err != nil {
			return err
		}
		if resumed {
			return nil
		}
	}
	return detail(ErrReleaseFinished, "the release is not waiting for a batch confirmation (already resumed or finished)")
}

// fillBatchWaiting 给执行中的发布填 BatchWaiting（Batches 未装配时跳过）。
func (uc *ReleaseUsecase) fillBatchWaiting(ctx context.Context, items []*Release) {
	if uc.d.Batches == nil {
		return
	}
	var ids []string
	for _, r := range items {
		if r.Status == cc.ReleaseRunning {
			ids = append(ids, r.ID)
		}
	}
	if len(ids) == 0 {
		return
	}
	waiting, err := uc.d.Batches.WaitingByRelease(ctx, ids)
	if err != nil {
		return
	}
	for _, r := range items {
		if _, ok := waiting[r.ID]; ok {
			r.BatchWaiting = true
		}
	}
}
