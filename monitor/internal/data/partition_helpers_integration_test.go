//go:build integration

package data

import (
	"context"
	"time"
)

// 判定记录分区的集成测试助手（与迁移 0069 一致：monitor_eval_record_YYYY_MM_DD，DEFAULT 分区 monitor_eval_record_default）。
const evalRecordDefault = "monitor_eval_record_default"

func partitionName(day time.Time) string { return evalRecordPartitions.Name(day) }

// ensurePartition 确保某一天的分区存在（做法见 kit/dbx.Partitioner）。
func (r *maintenanceRepo) ensurePartition(ctx context.Context, day time.Time) error {
	return evalRecordPartitions.Ensure(ctx, r.data.Pool, day)
}
