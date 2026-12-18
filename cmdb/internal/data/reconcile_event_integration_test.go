//go:build integration

package data

import (
	"context"
	"testing"
	"time"

	"github.com/lanyulei/reborn/backend/cmdb/internal/biz"
	"github.com/lanyulei/reborn/backend/kit/cmdbcontract"
)

// 平台接入了事件总线时，对账只为「属性真的变了」的同步资源各写一条 cmdb.ci.synced（新建、无变化的不写）；
// 没接入时一条都不写。事件与属性写入是同一条语句。
func TestIntegration_ReconcilePublishesSyncedEvents(t *testing.T) {
	d := newIntegrationData(t)
	ctx := context.Background()
	if _, err := d.Pool.Exec(ctx, "DELETE FROM cmdb_event_outbox"); err != nil {
		t.Fatal(err)
	}
	sourceID := insertSource(t, d, 0, true, time.Now())
	source := cmdbcontract.SourceOf(sourceID)
	const model = "virtual_machine"
	vm := func(eid, name, ip string) *biz.Resource {
		return &biz.Resource{ModelCode: model, ExternalID: eid, Name: name, Attrs: map[string]any{"ip": ip, "vcpu": 2}}
	}
	round := func(publishing Publishing, rows ...*biz.Resource) biz.Counts {
		t.Helper()
		staging, runID := NewStagingRepo(d), mustID(t)
		if err := staging.Append(ctx, runID, rows); err != nil {
			t.Fatal(err)
		}
		c, _, err := NewReconcileRepo(d, publishing).ReconcileModel(ctx, ownerParams(t, d, runID, model, source))
		if err != nil {
			t.Fatal(err)
		}
		if err := staging.Clear(ctx, runID); err != nil {
			t.Fatal(err)
		}
		return c
	}
	events := func() int {
		t.Helper()
		var n int
		if err := d.Pool.QueryRow(ctx, "SELECT count(*) FROM cmdb_event_outbox").Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}

	if got := round(true, vm("ev-a", "ev-a", "10.9.0.1"), vm("ev-b", "ev-b", "10.9.0.2")); got.Created != 2 || events() != 0 {
		t.Fatalf("created resources must not publish: %+v, events = %d", got, events())
	}
	if got := round(true, vm("ev-a", "ev-a", "10.9.0.1"), vm("ev-b", "ev-b", "10.9.0.2")); got.Updated != 0 || events() != 0 {
		t.Fatalf("unchanged round must not publish: %+v, events = %d", got, events())
	}
	if got := round(false, vm("ev-a", "ev-a", "10.9.0.9"), vm("ev-b", "ev-b", "10.9.0.2")); got.Updated != 1 || events() != 0 {
		t.Fatalf("no event without the bus: %+v, events = %d", got, events())
	}
	if got := round(true, vm("ev-a", "ev-a", "10.9.0.9"), vm("ev-b", "ev-b", "10.9.0.8")); got.Updated != 1 || events() != 1 {
		t.Fatalf("one changed resource = one event: %+v, events = %d", got, events())
	}
	var producer, topic, key, ciID, externalID, src string
	var status int
	if err := d.Pool.QueryRow(ctx, `SELECT producer, topic, key, status, payload ->> 'ciId', payload ->> 'externalId', payload ->> 'sourceId'
		FROM cmdb_event_outbox`).Scan(&producer, &topic, &key, &status, &ciID, &externalID, &src); err != nil {
		t.Fatal(err)
	}
	ci := loadCI(t, d, model, source, "ev-b")
	if producer != "core" || topic != "cmdb.ci.synced" || status != 1 || key != ci.ID || ciID != ci.ID || externalID != "ev-b" || src != sourceID {
		t.Fatalf("event = %s %s key=%s status=%d ci=%s ext=%s src=%s (want ci %s, source %s)", producer, topic, key, status, ciID, externalID, src, ci.ID, sourceID)
	}
}
