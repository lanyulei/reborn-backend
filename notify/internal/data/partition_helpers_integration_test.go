//go:build integration

package data

import "time"

// partitionName 月分区名（集成测试用）。
func partitionName(table string, month time.Time) string { return partitioner(table).Name(month) }
