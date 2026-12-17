// Package statusfacts 是系统状态页布尔事实的组合根：收集各域的自报（data.StatusFact），交给
// data.NewStatusFactsRepo 一次往返取回。data 根包不能 import 各域（会成环），所以汇总放在这个只被 cmd/server
// 与测试引用的叶子包里（与积压指标的 internal/data/backlogs 同一结构）。新加一项事实时在拥有那张表的域的
// StatusFacts 里加一条，并在 biz/system 的状态用例里登记它的键。
package statusfacts

import (
	"github.com/lanyulei/reborn/backend/core/internal/data"
	datacicd "github.com/lanyulei/reborn/backend/core/internal/data/cicd"
	datajob "github.com/lanyulei/reborn/backend/core/internal/data/job"
	datak8s "github.com/lanyulei/reborn/backend/core/internal/data/k8s"
	dataknowledge "github.com/lanyulei/reborn/backend/core/internal/data/knowledge"
	datamonitor "github.com/lanyulei/reborn/backend/core/internal/data/monitor"
	dataprovision "github.com/lanyulei/reborn/backend/core/internal/data/provision"

	"github.com/google/wire"
)

// Deps 各域的自报（wire.Struct 填充）。
type Deps struct {
	Monitor   datamonitor.StatusFacts
	K8s       datak8s.StatusFacts
	Knowledge dataknowledge.StatusFacts
	Job       datajob.StatusFacts
	Cicd      datacicd.StatusFacts
	Provision dataprovision.StatusFacts
}

// Collect 汇总全部事实。
func Collect(d Deps) []data.StatusFact {
	var out []data.StatusFact
	for _, group := range [][]data.StatusFact{
		d.Monitor.Facts, d.K8s.Facts, d.Knowledge.Facts, d.Job.Facts, d.Cicd.Facts, d.Provision.Facts,
	} {
		out = append(out, group...)
	}
	return out
}

// ProviderSet 状态事实的装配：各域的 NewStatusFacts、汇总、数据源。
var ProviderSet = wire.NewSet(
	datamonitor.NewStatusFacts, datak8s.NewStatusFacts,
	dataknowledge.NewStatusFacts, datajob.NewStatusFacts, datacicd.NewStatusFacts, dataprovision.NewStatusFacts,
	wire.Struct(new(Deps), "*"), Collect, data.NewStatusFactsRepo,
)
