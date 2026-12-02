//go:build integration

package data

import (
	"testing"
	"time"

	"github.com/lanyulei/reborn/backend/kit/monitorcontract"
	"github.com/lanyulei/reborn/backend/monitor/internal/promtest"
)

// 规则被移到别的分组（或改名）后，已有的活跃告警在下一次写告警行（内容变化或心跳，至多约一分钟）时跟过去：否则旧分组的人仍能操作它、
// 新分组的人看不到。已恢复的告警保持当时的分组与名称。
func TestRuleMoveFollowsActiveAlerts(t *testing.T) {
	e := newEnv(t)
	prom := promtest.New(t)
	e.datasource(prom.URL)
	ruleID := e.rule(ruleSpec{})
	g := e.engine("")
	g.materialize()
	prom.Set(upDown, promtest.S(0, "__name__", "up", "instance", "a"), promtest.S(0, "__name__", "up", "instance", "b"))
	g.evalDue()
	if n := len(e.alerts(ruleID)); n != 2 {
		t.Fatalf("setup: %d alerts, want 2", n)
	}
	group := func(where string) (string, string) {
		var id, name string
		if err := e.admin.QueryRow(t.Context(), "SELECT group_id::text, rule_name FROM monitor_alert WHERE rule_id = $1 AND "+where, ruleID).Scan(&id, &name); err != nil {
			t.Fatal(err)
		}
		return id, name
	}
	if id, _ := group(`labels->>'instance' = 'a'`); id != monitorcontract.RootGroupID {
		t.Fatalf("setup: alert group = %s", id)
	}
	// b 恢复（留下一条已恢复的告警），然后规则移组并改名。
	prom.Set(upDown, promtest.S(0, "__name__", "up", "instance", "a"))
	g.evalDue()
	if e.count("SELECT count(*) FROM monitor_alert WHERE rule_id = $1 AND status <> $2", ruleID, monitorcontract.AlertFiring) != 1 {
		t.Fatal("setup: instance b must have resolved")
	}
	child := e.id()
	e.exec("INSERT INTO monitor_rule_group (id, parent_id, path, name) VALUES ($1, $2, $3, 'moved-to')",
		child, monitorcontract.RootGroupID, "/"+monitorcontract.RootGroupID+"/"+child+"/")
	e.exec("UPDATE monitor_rule SET group_id = $2, name = 'renamed rule', version = version + 1 WHERE id = $1", ruleID, child)
	// 告警行内容没变时按心跳间隔写（至多一分钟一次）：越过一个心跳后的那一轮把分组与名称带过去。
	e.age(2 * time.Minute)
	g.evalDue()
	if id, name := group(`labels->>'instance' = 'a'`); id != child || name != "renamed rule" {
		t.Fatalf("active alert after the move: group = %s name = %q, want the new group and name", id, name)
	}
	if id, name := group(`labels->>'instance' = 'b'`); id != monitorcontract.RootGroupID || name == "renamed rule" {
		t.Fatalf("resolved alert after the move: group = %s name = %q, want it left as it was", id, name)
	}
}
