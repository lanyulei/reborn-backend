//go:build integration

package data

import (
	"context"
	"regexp"
	"time"
)

// 审计分区的集成测试助手（与迁移 0072 一致：k8s_audit_YYYY_MM，DEFAULT 分区 k8s_audit_default）。
const auditDefault = "k8s_audit_default"

// partitionPattern 只认本服务命名的月分区。
var partitionPattern = regexp.MustCompile(`^k8s_audit_(\d{4})_(\d{2})$`)

func partitionName(month time.Time) string { return auditPartitions.Name(month) }

// ensurePartition 确保某个月的分区存在（做法见 kit/dbx.Partitioner）。
func (r *maintenanceRepo) ensurePartition(ctx context.Context, month time.Time) error {
	return auditPartitions.Ensure(ctx, r.data.Pool, month)
}
