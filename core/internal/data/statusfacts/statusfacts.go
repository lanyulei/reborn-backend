// Package statusfacts 是系统状态页布尔事实的组合根：收集各域的自报（data.StatusFact），交给
// data.NewStatusFactsRepo 一次往返取回。data 根包不能 import 各域（会成环），所以汇总放在这个只被 cmd/server
// 与测试引用的叶子包里（与积压指标的 internal/data/backlogs 同一结构）。新加一项引导检查时在拥有那张表的域的
// StatusFacts 里加一条，并在 biz/system 的状态用例里登记它的键。
package statusfacts

import (
	"github.com/lanyulei/reborn/backend/core/internal/data"
	datacmdb "github.com/lanyulei/reborn/backend/core/internal/data/cmdb"
	datak8s "github.com/lanyulei/reborn/backend/core/internal/data/k8s"
	dataknowledge "github.com/lanyulei/reborn/backend/core/internal/data/knowledge"
	datamonitor "github.com/lanyulei/reborn/backend/core/internal/data/monitor"
	datanotify "github.com/lanyulei/reborn/backend/core/internal/data/notify"
	dataoncall "github.com/lanyulei/reborn/backend/core/internal/data/oncall"
	datasystem "github.com/lanyulei/reborn/backend/core/internal/data/system"

	"github.com/google/wire"
)

// Deps 各域的自报（wire.Struct 填充）。
type Deps struct {
	System    datasystem.StatusFacts
	Notify    datanotify.StatusFacts
	Monitor   datamonitor.StatusFacts
	K8s       datak8s.StatusFacts
	Cmdb      datacmdb.StatusFacts
	Oncall    dataoncall.StatusFacts
	Knowledge dataknowledge.StatusFacts
}

// Collect 汇总全部事实。
func Collect(d Deps) []data.StatusFact {
	var out []data.StatusFact
	for _, group := range [][]data.StatusFact{
		d.System.Facts, d.Notify.Facts, d.Monitor.Facts, d.K8s.Facts, d.Cmdb.Facts, d.Oncall.Facts, d.Knowledge.Facts,
	} {
		out = append(out, group...)
	}
	return out
}

// ProviderSet 状态事实的装配：各域的 NewStatusFacts、汇总、数据源。
var ProviderSet = wire.NewSet(
	datasystem.NewStatusFacts, datanotify.NewStatusFacts, datamonitor.NewStatusFacts, datak8s.NewStatusFacts,
	datacmdb.NewStatusFacts, dataoncall.NewStatusFacts, dataknowledge.NewStatusFacts,
	wire.Struct(new(Deps), "*"), Collect, data.NewStatusFactsRepo,
)
