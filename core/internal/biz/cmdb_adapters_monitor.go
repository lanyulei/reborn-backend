package biz

import (
	"context"
	"time"

	bizcmdb "github.com/lanyulei/reborn/backend/core/internal/biz/cmdb"
	bizmonitor "github.com/lanyulei/reborn/backend/core/internal/biz/monitor"
	mc "github.com/lanyulei/reborn/backend/kit/monitorcontract"
)

// cmdbUnregistered 登记完整性核对：CMDB 的数据质量页从监控域取「在监控里出现、CMDB 里没有登记」的对象
// （单向依赖 cmdb → monitor 的只读查询；监控域不知道这个用途）。
type cmdbUnregistered struct {
	uc *bizmonitor.CIUnmatchedUsecase
}

// unregisteredScan 一次核对最多扫的告警条数（窗口期内未关联资源的告警，按最近告警时间倒序）。
const unregisteredScan = 5000

// NewCmdbUnregisteredSource 构造 CMDB 登记完整性核对的来源。
func NewCmdbUnregisteredSource(uc *bizmonitor.CIUnmatchedUsecase) bizcmdb.UnregisteredSource {
	return cmdbUnregistered{uc: uc}
}

// Unregistered implements bizcmdb.UnregisteredSource。
func (s cmdbUnregistered) Unregistered(ctx context.Context, since time.Time, limit int) ([]*bizcmdb.Unregistered, error) {
	items, err := s.uc.List(ctx, since, unregisteredScan, limit)
	if err != nil {
		return nil, err
	}
	out := make([]*bizcmdb.Unregistered, 0, len(items))
	for _, it := range items {
		out = append(out, &bizcmdb.Unregistered{
			Label: it.Label, Value: it.Value, ByName: it.By == mc.CIMatchByName, Attr: it.Attr,
			Alerts: it.Alerts, RuleNames: it.RuleNames, FirstTime: it.FirstTime, LastTime: it.LastTime,
		})
	}
	return out, nil
}
