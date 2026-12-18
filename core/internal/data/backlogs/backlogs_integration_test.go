//go:build integration

package backlogs

import (
	"context"
	"slices"
	"testing"

	"github.com/lanyulei/reborn/backend/core/internal/conf"
	"github.com/lanyulei/reborn/backend/core/internal/data"
	datacost "github.com/lanyulei/reborn/backend/core/internal/data/cost"
	dataincident "github.com/lanyulei/reborn/backend/core/internal/data/incident"
	datajob "github.com/lanyulei/reborn/backend/core/internal/data/job"
	datak8s "github.com/lanyulei/reborn/backend/core/internal/data/k8s"
	dataknowledge "github.com/lanyulei/reborn/backend/core/internal/data/knowledge"
	datamonitor "github.com/lanyulei/reborn/backend/core/internal/data/monitor"
	dataoncall "github.com/lanyulei/reborn/backend/core/internal/data/oncall"
	dataprovision "github.com/lanyulei/reborn/backend/core/internal/data/provision"
	dataticket "github.com/lanyulei/reborn/backend/core/internal/data/ticket"
	"github.com/lanyulei/reborn/backend/kit/dbx/dbtest"
	"github.com/lanyulei/reborn/backend/kit/kitconf"
)

// expectedQueues 积压清单里必须有的队列（与 internal/worker 里的循环名一致）。新加出队循环时加进来。
var expectedQueues = []string{
	"ticket-action", "ticket-sla", "incident-action", "incident-webhook", "monitor-action", "monitor-action-ai", "monitor-notify",
	"monitor-engine-notify", "knowledge-ingest", "knowledge-index", "job-signal", "job-notify", "job-schedule", "k8s-change",
	"oncall-remind", "event-relay", "event-relay-cmdb", "cost-sync", "provision-settle", "provision-launch", "provision-expire",
	"provision-check", "provision-audit", "provision-inventory",
}

// newSources 按 wire 的装配方式收集全部队列的自报。
func newSources(d *data.Data) []data.BacklogSource {
	return Collect(Deps{
		Ticket:    dataticket.NewBacklogs(dataticket.NewTicketRepo(d)),
		Incident:  dataincident.NewBacklogs(dataincident.NewActionRepo(d), dataincident.NewOutboxRepo(d)),
		Monitor:   datamonitor.NewBacklogs(datamonitor.NewActionRepo(d), datamonitor.NewOutboxRepo(d), datamonitor.NewEngineEventRepo(d, false)),
		Knowledge: dataknowledge.NewBacklogs(dataknowledge.NewIngestRepo(d), dataknowledge.NewIndexRepo(d)),
		Job:       datajob.NewBacklogs(datajob.NewFireRepo(d), datajob.NewStatsRepo(d), datajob.NewScheduleRepo(d)),
		K8s:       datak8s.NewBacklogs(datak8s.NewChangeRepo(d)),
		Oncall:    dataoncall.NewBacklogs(dataoncall.NewStore(d)),
		Cost:      datacost.NewBacklogs(datacost.NewSyncRepo(d)),
		Provision: dataprovision.NewBacklogs(),
	})
}

// 积压查询对着真实的表结构跑得通，且清单里的每个队列都有一行；只读（不清表），可以与别的包并行跑在同一个库上。
func TestIntegration_LoopBacklogs(t *testing.T) {
	d, cleanup, err := data.NewData(&conf.Data{Database: &kitconf.Database{Source: dbtest.DSN(t)}})
	if err != nil {
		t.Fatalf("NewData() error = %v", err)
	}
	t.Cleanup(cleanup)
	ctx := context.Background()
	sources := newSources(d)
	repo, err := data.NewBacklogStatsRepo(d, sources)
	if err != nil {
		t.Fatalf("NewBacklogStatsRepo() error = %v", err)
	}
	counts, oldest, err := repo.LoopBacklogs(ctx)
	if err != nil {
		t.Fatalf("LoopBacklogs() error = %v", err)
	}
	for _, q := range expectedQueues {
		if _, ok := counts[q]; !ok {
			t.Errorf("queue %s missing from the result", q)
		}
	}
	for _, s := range sources {
		if !slices.Contains(expectedQueues, s.Queue()) {
			t.Errorf("queue %s is registered but not in the expected list of this test", s.Queue())
		}
	}
	for q, n := range counts {
		if n < 0 || oldest[q] < 0 {
			t.Fatalf("queue %s reported %d / %.0fs", q, n, oldest[q])
		}
		if n == 0 && oldest[q] != 0 {
			t.Fatalf("empty queue %s must report age 0, got %.0fs", q, oldest[q])
		}
	}
}
