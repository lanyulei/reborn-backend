//go:build integration

package data

import (
	"strings"
	"testing"
	"time"

	"github.com/lanyulei/reborn/backend/kit/provisioncontract"
	"github.com/lanyulei/reborn/backend/provision/internal/biz"
)

// 审计仓储在引擎的数据库角色下跑一遍：目标清单、入库去重与归属校验、游标只进不退、失败退避、运行时间段、过期清理。
func TestIntegration_AuditRepo(t *testing.T) {
	e := newEnv(t)
	ctx := ctxb()
	e.exec(`TRUNCATE TABLE provision_audit_event, provision_audit_cursor`)
	repo := NewAuditRepo(e.d)
	stack := e.newStack(e.account)
	other := e.newAccount(1)
	foreign := e.newStack(other)

	// 没开审计的账号不在目标里。
	if ts, err := repo.Targets(ctx, 10); err != nil || len(ts) != 0 {
		t.Fatalf("targets before enabling: %+v %v", ts, err)
	}
	e.exec(`UPDATE provision_account SET audit_enabled = true, audit_identities = '[{"match":"name","value":"bot"}]' WHERE id = $1`, e.account)
	e.exec(`UPDATE provision_stack SET region = 'cn-hangzhou' WHERE id = $1`, stack)
	e.exec(`INSERT INTO provision_stack_resource (stack_id, address, type, provider, external_id) VALUES ($1, 'x.a', 'x', 'p', 'i-1'), ($2, 'x.a', 'x', 'p', 'i-foreign')`, stack, foreign)
	ts, err := repo.Targets(ctx, 10)
	if err != nil || len(ts) != 1 || ts[0].AccountID != e.account || ts[0].Region != "cn-hangzhou" || !ts[0].Cursor.IsZero() ||
		ts[0].Now.IsZero() || len(ts[0].ReadEnv) == 0 || !strings.Contains(string(ts[0].Identities), "bot") {
		t.Fatalf("targets: %+v %v", ts, err)
	}
	target := ts[0]

	// 受管资源只认本账号的栈。
	managed, err := repo.Managed(ctx, e.account, []string{"i-1", "i-foreign", "i-none"})
	if err != nil || len(managed) != 1 || managed["i-1"] != stack {
		t.Fatalf("managed: %+v %v", managed, err)
	}

	// 运行时间段：只有执行类运行，按时间窗取。
	run := e.applyTask(stack).RunID
	e.exec(`UPDATE provision_run SET start_time = now() - interval '10 minutes', finish_time = now() - interval '5 minutes' WHERE id = $1`, run)
	spans, err := repo.RunSpans(ctx, e.account, target.Now.Add(-8*time.Minute), target.Now)
	if err != nil || len(spans) != 1 || spans[0].ID != run || spans[0].End.IsZero() {
		t.Fatalf("spans: %+v %v", spans, err)
	}
	if spans, err = repo.RunSpans(ctx, e.account, target.Now.Add(-3*time.Hour), target.Now.Add(-2*time.Hour)); err != nil || len(spans) != 0 {
		t.Fatalf("spans far in the past: %+v %v", spans, err)
	}

	// 入库：重复的跳过；别的账号的栈 / 运行不会被挂上；游标推进。
	otherRun := e.queue(foreign, provisioncontract.RunCheck)
	rows := []biz.AuditRow{
		{
			Region: "cn-hangzhou", EventID: "e1", EventName: "ModifyInstanceAttribute", Service: "Ecs", EventTime: target.Now.Add(-4 * time.Minute),
			ResourceType: "ACS::ECS::Instance", ResourceID: "i-1", ActorKind: provisioncontract.ActorHuman, ActorID: "u1", ActorName: "alice",
			AccessKey: "TEST****0001", SourceIP: "203.0.113.7", StackID: stack,
		},
		{
			Region: "cn-hangzhou", EventID: "e2", EventName: "RunInstances", EventTime: target.Now.Add(-4 * time.Minute),
			ResourceID: "i-new", ActorKind: provisioncontract.ActorPlatform, RunID: run,
		},
		{
			Region: "cn-hangzhou", EventID: "e3", EventName: "RunInstances", EventTime: target.Now.Add(-4 * time.Minute),
			ResourceID: "i-x", ActorKind: provisioncontract.ActorPlatform, StackID: foreign, RunID: otherRun,
		},
	}
	cursor := target.Now.Add(-time.Minute)
	if n, err := repo.Save(ctx, target, rows, cursor, ""); err != nil || n != 3 {
		t.Fatalf("save: %d %v", n, err)
	}
	if n, err := repo.Save(ctx, target, rows, cursor.Add(-time.Hour), "note"); err != nil || n != 0 {
		t.Fatalf("save again: %d %v; want everything deduplicated", n, err)
	}
	if got := e.count(`SELECT count(*) FROM provision_audit_event WHERE account_id = $1`, e.account); got != 3 {
		t.Fatalf("stored events = %d", got)
	}
	if got := e.count(`SELECT count(*) FROM provision_audit_event WHERE event_id = 'e1' AND stack_id = $1 AND verdict = 'pending' AND detail = '{}'`, stack); got != 1 {
		t.Fatal("e1 not stored with its stack")
	}
	if got := e.count(`SELECT count(*) FROM provision_audit_event WHERE event_id = 'e2' AND run_id = $1 AND stack_id IS NULL`, run); got != 1 {
		t.Fatal("e2 not stored with its run")
	}
	if got := e.count(`SELECT count(*) FROM provision_audit_event WHERE event_id = 'e3' AND run_id IS NULL AND stack_id IS NULL`); got != 1 {
		t.Fatal("a stack / run of another account must not be attached")
	}
	// 游标只进不退；第二次的备注留下，累计入库数不重复算。
	if got := e.count(`SELECT count(*) FROM provision_audit_cursor WHERE account_id = $1 AND region = 'cn-hangzhou' AND cursor_time = $2
		AND fail_count = 0 AND last_error = 'note' AND lag_events = 3 AND last_pull_time IS NOT NULL`, e.account, cursor); got != 1 {
		t.Fatalf("cursor row: %s", e.text(`SELECT row_to_json(c)::text FROM provision_audit_cursor c`))
	}
	if ts, _ = repo.Targets(ctx, 10); len(ts) != 1 || !ts[0].Cursor.Equal(cursor) {
		t.Fatalf("targets after save: %+v", ts)
	}
	// 备注不被紧接着的一次无备注落账抹掉；保留期（24 小时，按写下备注的时刻算）过了之后的下一次落账才清空。
	if _, err := repo.Save(ctx, target, nil, cursor, ""); err != nil {
		t.Fatal(err)
	}
	if got := e.count(`SELECT count(*) FROM provision_audit_cursor WHERE account_id = $1 AND last_error = 'note' AND fail_count = 0`, e.account); got != 1 {
		t.Fatal("the note must survive the next clean pull")
	}
	e.exec(`UPDATE provision_audit_cursor SET update_time = now() - interval '25 hours'`)
	if _, err := repo.Save(ctx, target, nil, cursor, ""); err != nil {
		t.Fatal(err)
	}
	if got := e.count(`SELECT count(*) FROM provision_audit_cursor WHERE account_id = $1 AND last_error = '' AND update_time > now() - interval '1 minute'`, e.account); got != 1 {
		t.Fatal("an old note must be cleared by the next clean pull")
	}

	// 失败：计数加一、不动水位线；退避期内不再是目标，过了才是。
	if err := repo.Fail(ctx, target, "HTTP 403 NoPermission"); err != nil {
		t.Fatal(err)
	}
	if got := e.count(`SELECT count(*) FROM provision_audit_cursor WHERE account_id = $1 AND cursor_time = $2 AND fail_count = 1 AND last_error = 'HTTP 403 NoPermission'`, e.account, cursor); got != 1 {
		t.Fatal("failure not recorded on the cursor")
	}
	if ts, _ = repo.Targets(ctx, 10); len(ts) != 0 {
		t.Fatalf("a target that just failed must back off: %+v", ts)
	}
	e.exec(`UPDATE provision_audit_cursor SET last_pull_time = now() - interval '2 minutes'`)
	if ts, _ = repo.Targets(ctx, 10); len(ts) != 1 {
		t.Fatal("a failed target must come back after the backoff")
	}
	// 第一次就失败的目标：建一行游标，水位线取当时。
	fresh := biz.AuditTarget{AccountID: e.account, Region: "cn-beijing", Now: target.Now}
	if err := repo.Fail(ctx, fresh, "boom"); err != nil {
		t.Fatal(err)
	}
	if got := e.count(`SELECT count(*) FROM provision_audit_cursor WHERE region = 'cn-beijing' AND fail_count = 1`); got != 1 {
		t.Fatal("first failure must create the cursor row")
	}

	// 过期清理：只删已有结论的旧事件。
	e.exec(`UPDATE provision_audit_event SET create_time = now() - interval '2 hours'`)
	e.exec(`UPDATE provision_audit_event SET verdict = 'ignored' WHERE event_id IN ('e2', 'e3')`)
	if n, err := repo.PurgeAuditEvents(ctx, time.Hour, 1); err != nil || n != 1 {
		t.Fatalf("purge batch: %d %v", n, err)
	}
	if n, err := repo.PurgeAuditEvents(ctx, time.Hour, 100); err != nil || n != 1 {
		t.Fatalf("purge rest: %d %v", n, err)
	}
	if got := e.count(`SELECT count(*) FROM provision_audit_event WHERE event_id = 'e1'`); got != 1 {
		t.Fatal("pending events must survive the purge")
	}

	// 引擎不能改结论列（那是 core 的），也不能动豁免。
	for name, sql := range map[string]string{
		"set verdict":   `UPDATE provision_audit_event SET verdict = 'ignored'`,
		"insert waiver": `INSERT INTO provision_waiver (stack_id, address, attribute) SELECT id, 'x.a', 'tags' FROM provision_stack`,
		"insert drift":  `INSERT INTO provision_drift (id, stack_id, kind, source, fingerprint) SELECT gen_random_uuid(), id, 'attribute', 'check', 'x' FROM provision_stack`,
	} {
		if _, err := e.d.Pool.Exec(ctx, sql); err == nil || !strings.Contains(err.Error(), "permission denied") {
			t.Errorf("%s: err = %v, want permission denied", name, err)
		}
	}
}
