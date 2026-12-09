package biz

import (
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"sync"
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
	// purgeSkipFor 归档对象删不掉的运行隔多久再试（期间不再选它，免得占满批量挡住后面的运行）；purgeSkipMax 跳过集合的上限。
	purgeSkipFor = 6 * time.Hour
	purgeSkipMax = 5000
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
	// purgeSkip 归档对象删不掉的运行 → 跳过到何时（进程内；重启后至多白试一轮）。
	purgeMu   sync.Mutex
	purgeSkip map[string]time.Time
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
// 每个作业在行锁内完成（见 LogRepo.ArchiveLocked）：多实例同时归档时一个作业只由一个实例处理。
func (uc *HousekeepUsecase) Archive(ctx context.Context) (int, error) {
	jobs, err := uc.logs.ArchiveCandidates(ctx, archiveAge, archiveBatch)
	if err != nil {
		return 0, err
	}
	n := 0
	for _, j := range jobs {
		done, err := uc.logs.ArchiveLocked(ctx, j.ID, func(ctx context.Context) error { return uc.archiveJob(ctx, j) })
		if err != nil {
			return n, err
		}
		if done {
			n++
		}
	}
	return n, nil
}

// archiveJob 读出一个作业的全部日志，写入归档正文与步骤索引。
func (uc *HousekeepUsecase) archiveJob(ctx context.Context, j *Job) error {
	var b strings.Builder
	var segments []ArchiveSegment
	after := int64(0)
	for {
		chunks, err := uc.logs.Read(ctx, j.ID, after, 4<<20)
		if err != nil {
			return err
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
		return err
	}
	// 步骤边界另存一份索引：归档正文保持纯文本可直接下载，按步骤查看时据索引切分。
	if idx, err := json.Marshal(segments); err == nil {
		if err := uc.archive.Put(ctx, ArchiveIndexKey(j), idx); err != nil {
			uc.log.WarnContext(ctx, "cicd: archive log index failed", "job_id", j.ID, "error", err)
			return err
		}
	}
	return nil
}

// Purge 按保留期删除过期的运行与投递记录。返回删除条数。
// 运行的归档日志对象（正文 + 步骤索引）先删、行后删：对象删不掉的运行不删行（行在才知道有哪些对象），
// purgeSkipFor 之后再试，期间不占批量；不影响其它运行与投递记录的清理。
func (uc *HousekeepUsecase) Purge(ctx context.Context) (int, error) {
	cands, err := uc.runs.PurgeCandidates(ctx, purgeBatch, uc.purgeSkipped())
	if err != nil {
		return 0, err
	}
	ids := make([]string, 0, len(cands))
	for _, c := range cands {
		if uc.dropArchive(ctx, c) {
			ids = append(ids, c.RunID)
		} else {
			uc.skipPurge(c.RunID)
		}
	}
	n := 0
	if len(ids) > 0 {
		if n, err = uc.runs.PurgeRuns(ctx, ids); err != nil {
			return 0, err
		}
	}
	m, err := uc.deliveries.Purge(ctx, deliveryRetention, purgeBatch)
	if err != nil {
		return n, err
	}
	return n + m, nil
}

// purgeSkipped 仍在跳过期内的运行 ID（顺带清掉到期的）。
func (uc *HousekeepUsecase) purgeSkipped() []string {
	uc.purgeMu.Lock()
	defer uc.purgeMu.Unlock()
	now := time.Now()
	out := make([]string, 0, len(uc.purgeSkip))
	for id, until := range uc.purgeSkip {
		if now.After(until) {
			delete(uc.purgeSkip, id)
			continue
		}
		out = append(out, id)
	}
	return out
}

// skipPurge 记下一条归档对象删不掉的运行；集合已满时不记（它下一轮照常被选中重试）。
func (uc *HousekeepUsecase) skipPurge(runID string) {
	uc.purgeMu.Lock()
	defer uc.purgeMu.Unlock()
	if uc.purgeSkip == nil {
		uc.purgeSkip = map[string]time.Time{}
	}
	if len(uc.purgeSkip) < purgeSkipMax {
		uc.purgeSkip[runID] = time.Now().Add(purgeSkipFor)
	}
}

// dropArchive 删除一条运行的归档日志对象；全部删掉（或本来就没有）返回真。
func (uc *HousekeepUsecase) dropArchive(ctx context.Context, c PurgeCandidate) bool {
	for _, jobID := range c.ArchivedJobs {
		j := &Job{ID: jobID, RunID: c.RunID, ProjectID: c.ProjectID}
		for _, key := range []string{ArchiveKey(j), ArchiveIndexKey(j)} {
			if err := uc.archive.Delete(ctx, key); err != nil {
				uc.log.WarnContext(ctx, "cicd: delete archived log failed, run kept for the next purge", "run_id", c.RunID, "key", key, "error", err)
				return false
			}
		}
	}
	return true
}

var _ = cc.RunQueued
