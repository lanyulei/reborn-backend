package biz

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"
)

const (
	// linePartitionsAhead 预建的未来明细分区数（当月之外）。
	linePartitionsAhead = 2
	// MinLineRetention 明细保留期的下限：至少留三个月，自动补缺（最近 62 天）与月度对账（上月）才查得到明细。
	MinLineRetention = 93 * 24 * time.Hour
)

// LineRetention 账单明细（cost_line）的保留期：0 = 永久保留。来自 core 配置 cost.line_retention，由组合根装配。
type LineRetention time.Duration

// NewLineRetention 校验保留期：负值、或非 0 但小于 MinLineRetention 是配置错误。
func NewLineRetention(d time.Duration) (LineRetention, error) {
	if d < 0 || (d > 0 && d < MinLineRetention) {
		return 0, fmt.Errorf("cost.line_retention = %s: must be 0s (keep forever) or at least %s", d, MinLineRetention)
	}
	return LineRetention(d), nil
}

// MaintainDeps MaintainUsecase 的依赖。
type MaintainDeps struct {
	Bills     BillRepo
	Retention LineRetention
	Log       *slog.Logger
}

// MaintainUsecase 账单明细表的分区维护：预建当月与未来的分区，按保留期整月删除过期明细。
//
// 明细按计费日按月分区（迁移 0170）。报表只查按天汇总（cost_daily），删明细不影响看板、预算、异常检测的历史数据，
// 只有资源成本页 / 导出 / 按资源下钻查不到被删月份；被删月份的按天汇总不会再重建（重算归属只重建还有明细的日子）。
// 已锁定的账期不豁免：锁定保护的是归属快照与金额不被重拉覆盖，和明细留多久是两回事。
type MaintainUsecase struct{ d MaintainDeps }

// NewMaintainUsecase new a MaintainUsecase.
func NewMaintainUsecase(d MaintainDeps) (*MaintainUsecase, error) {
	if d.Bills == nil || d.Log == nil {
		return nil, errors.New("cost: MaintainUsecase needs Bills and Log")
	}
	return &MaintainUsecase{d: d}, nil
}

// Maintain 一轮维护（worker 的 cost 分组每小时调用，选主）：先预建分区，再按保留期删分区。预建失败本轮不删
// （先保证写入有分区可落）。返回删掉的分区数。
func (uc *MaintainUsecase) Maintain(ctx context.Context) (int, error) {
	if err := uc.d.Bills.EnsureLinePartitions(ctx, linePartitionsAhead); err != nil {
		return 0, err
	}
	if uc.d.Retention <= 0 {
		return 0, nil
	}
	cutoff := time.Now().Add(-time.Duration(uc.d.Retention))
	n, err := uc.d.Bills.DropLinesBefore(ctx, cutoff)
	if n > 0 {
		uc.d.Log.InfoContext(ctx, "expired cost line partitions dropped", "partitions", n, "retention", time.Duration(uc.d.Retention).String())
	}
	return n, err
}
