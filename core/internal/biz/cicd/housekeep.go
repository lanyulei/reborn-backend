package biz

import (
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"time"

	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
)

// 清理与准入循环的参数。
const (
	// archiveAge 运行结束多久后归档日志；archiveBatch 一轮归档的作业数。
	archiveAge   = 24 * time.Hour
	archiveBatch = 20
	// purgeBatch 一轮删除的运行 / 投递数。
	purgeBatch = 200
	// deliveryRetention webhook 投递记录的保留期。
	deliveryRetention = 7 * 24 * time.Hour
	// timeoutBatch 一轮处理的超时运行数。
	timeoutBatch = 50
)

// HousekeepUsecase 后台维护：配额准入（放行暂缓的运行）、运行超时、日志归档、记录清理。
type HousekeepUsecase struct {
	txs        TxManager
	runs       RunRepo
	logs       LogRepo
	archive    ArchiveStore
	deliveries DeliveryRepo
	log        *slog.Logger
}

// NewHousekeepUsecase new a HousekeepUsecase.
func NewHousekeepUsecase(txs TxManager, runs RunRepo, logs LogRepo, archive ArchiveStore, deliveries DeliveryRepo, logger *slog.Logger) *HousekeepUsecase {
	if logger == nil {
		logger = slog.Default()
	}
	return &HousekeepUsecase{txs: txs, runs: runs, logs: logs, archive: archive, deliveries: deliveries, log: logger}
}

// Admit 配额准入：每个有暂缓运行的项目，按「配额 − 活跃数」放行最早的几条。返回放行条数。
func (uc *HousekeepUsecase) Admit(ctx context.Context) (int, error) {
	projects, err := uc.runs.HeldProjects(ctx)
	if err != nil {
		return 0, err
	}
	released := 0
	for projectID, quota := range projects {
		// 计数与放行同一事务：ActiveCount 锁住项目行，放行提交前并发建单读不到「还有余量」。
		if err := uc.txs.WithinTx(ctx, func(tx Tx) error {
			active, err := uc.runs.ActiveCount(ctx, tx, projectID)
			if err != nil {
				return err
			}
			room := int(quota) - active
			if room <= 0 {
				return nil
			}
			n, err := uc.runs.ReleaseHeldTx(ctx, tx, projectID, room)
			if err != nil {
				return err
			}
			released += n
			return nil
		}); err != nil {
			return released, err
		}
	}
	return released, nil
}

// Timeouts 把超过时长上限的运行登记取消（执行中的作业由节点在下一次上报得知）。
func (uc *HousekeepUsecase) Timeouts(ctx context.Context) (int, error) {
	return uc.runs.ExpireTimeouts(ctx, timeoutBatch)
}

// Archive 把已结束一段时间的作业日志压缩写入对象存储并删除热表行。返回归档的作业数。
func (uc *HousekeepUsecase) Archive(ctx context.Context) (int, error) {
	jobs, err := uc.logs.ArchiveCandidates(ctx, archiveAge, archiveBatch)
	if err != nil {
		return 0, err
	}
	n := 0
	for _, j := range jobs {
		var b strings.Builder
		var segments []ArchiveSegment
		after := int64(0)
		for {
			chunks, err := uc.logs.Read(ctx, j.ID, after, 4<<20)
			if err != nil {
				return n, err
			}
			if len(chunks) == 0 {
				break
			}
			for _, c := range chunks {
				b.WriteString(c.Content)
				if k := len(segments); k > 0 && segments[k-1].Step == c.Step {
					segments[k-1].Bytes += len(c.Content)
				} else {
					segments = append(segments, ArchiveSegment{Step: c.Step, Bytes: len(c.Content)})
				}
				after = c.Seq
			}
		}
		if err := uc.archive.Put(ctx, ArchiveKey(j), []byte(b.String())); err != nil {
			uc.log.WarnContext(ctx, "cicd: archive log failed", "job_id", j.ID, "error", err)
			return n, err
		}
		// 步骤边界另存一份索引：归档正文保持纯文本可直接下载，按步骤查看时据索引切分。
		if idx, err := json.Marshal(segments); err == nil {
			if err := uc.archive.Put(ctx, ArchiveIndexKey(j), idx); err != nil {
				uc.log.WarnContext(ctx, "cicd: archive log index failed", "job_id", j.ID, "error", err)
				return n, err
			}
		}
		if err := uc.logs.MarkArchived(ctx, j.ID); err != nil {
			return n, err
		}
		n++
	}
	return n, nil
}

// Purge 按保留期删除过期的运行与投递记录。返回删除条数。
func (uc *HousekeepUsecase) Purge(ctx context.Context) (int, error) {
	n, err := uc.runs.Purge(ctx, purgeBatch)
	if err != nil {
		return 0, err
	}
	m, err := uc.deliveries.Purge(ctx, deliveryRetention, purgeBatch)
	if err != nil {
		return n, err
	}
	return n + m, nil
}

var _ = cc.RunQueued
