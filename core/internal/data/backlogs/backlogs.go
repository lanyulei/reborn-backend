// Package backlogs 是积压指标的组合根：收集各域出队循环的积压自报（data.BacklogSource），交给
// data.NewBacklogStatsRepo 拼成一条 UNION ALL。data 根包不能 import 各域（会成环），所以汇总放在这个只被
// cmd/server 与测试引用的叶子包里。新加一个出队循环时在所属域的 Backlogs 里加一条即可，这里不用动。
package backlogs

import (
	"github.com/lanyulei/reborn/backend/core/internal/data"
	dataagent "github.com/lanyulei/reborn/backend/core/internal/data/agent"
	datacicd "github.com/lanyulei/reborn/backend/core/internal/data/cicd"
	datacost "github.com/lanyulei/reborn/backend/core/internal/data/cost"
	dataincident "github.com/lanyulei/reborn/backend/core/internal/data/incident"
	datajob "github.com/lanyulei/reborn/backend/core/internal/data/job"
	datak8s "github.com/lanyulei/reborn/backend/core/internal/data/k8s"
	dataknowledge "github.com/lanyulei/reborn/backend/core/internal/data/knowledge"
	datamonitor "github.com/lanyulei/reborn/backend/core/internal/data/monitor"
	dataoncall "github.com/lanyulei/reborn/backend/core/internal/data/oncall"
	dataprovision "github.com/lanyulei/reborn/backend/core/internal/data/provision"
	dataticket "github.com/lanyulei/reborn/backend/core/internal/data/ticket"

	"github.com/google/wire"
)

// Deps 各域的积压自报（wire.Struct 填充）。
type Deps struct {
	Ticket    dataticket.Backlogs
	Incident  dataincident.Backlogs
	Monitor   datamonitor.Backlogs
	Knowledge dataknowledge.Backlogs
	Job       datajob.Backlogs
	K8s       datak8s.Backlogs
	Oncall    dataoncall.Backlogs
	Agent     dataagent.Backlogs
	Cicd      datacicd.Backlogs
	Cost      datacost.Backlogs
	Provision dataprovision.Backlogs
}

// Collect 汇总全部队列（含 data 根包自己的事件总线发件箱）。
func Collect(d Deps) []data.BacklogSource {
	var out []data.BacklogSource
	for _, group := range [][]data.BacklogSource{
		d.Ticket.Sources, d.Incident.Sources, d.Monitor.Sources, d.Knowledge.Sources, d.Job.Sources, d.K8s.Sources, d.Oncall.Sources, d.Agent.Sources, d.Cicd.Sources, d.Cost.Sources, d.Provision.Sources,
	} {
		out = append(out, group...)
	}
	return append(out, data.CoreOutboxBacklog, data.CmdbOutboxBacklog)
}

// ProviderSet 积压指标的装配：各域的 NewBacklogs、汇总、数据源。
var ProviderSet = wire.NewSet(
	dataticket.NewBacklogs, dataincident.NewBacklogs, datamonitor.NewBacklogs, dataknowledge.NewBacklogs,
	datajob.NewBacklogs, datak8s.NewBacklogs, dataoncall.NewBacklogs, dataagent.NewBacklogs, datacicd.NewBacklogs, datacost.NewBacklogs, dataprovision.NewBacklogs,
	wire.Struct(new(Deps), "*"), Collect, data.NewBacklogStatsRepo,
)
