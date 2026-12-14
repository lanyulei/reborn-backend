//go:build integration

package data

import (
	"context"
	"testing"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cicd"
	"github.com/lanyulei/reborn/backend/core/internal/conf"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	"github.com/lanyulei/reborn/backend/kit/dbx/dbtest"
	"github.com/lanyulei/reborn/backend/kit/kitconf"
)

// 代码平台账号绑定的变更写进统一变更记录表（audit_event，module = cicd），与绑定同事务：对象是账号名，
// scope 是代码源，持有人进明细，操作人是发起绑定的用户。绑定被拒绝（登录名已被别人占用）时不留记录。
func TestIntegration_IdentityBindWritesAuditEvent(t *testing.T) {
	d, cleanup, err := basedata.NewData(&conf.Data{Database: &kitconf.Database{Source: dbtest.DSN(t)}})
	if err != nil {
		t.Fatalf("NewData() error = %v", err)
	}
	t.Cleanup(cleanup)
	ctx := context.Background()
	const (
		source = "018f3e1a-0f00-7000-8000-0000000000e1"
		alice  = "018f3e1a-0f00-7000-8000-0000000000a1"
		bob    = "018f3e1a-0f00-7000-8000-0000000000a2"
	)
	clear := func() {
		for _, stmt := range []string{
			"DELETE FROM cicd_identity WHERE source_id = $1",
			"DELETE FROM audit_event WHERE module = 'cicd' AND scope = $1",
		} {
			if _, err := d.Pool.Exec(context.Background(), stmt, source); err != nil {
				t.Errorf("cleanup: %v", err)
			}
		}
	}
	clear()
	t.Cleanup(clear)

	repo := NewIdentityRepo(d)
	if err := repo.Bind(ctx, source, "octocat", alice); err != nil {
		t.Fatalf("Bind: %v", err)
	}
	// 同一个登录名已被 alice 手动绑定：bob 的绑定被拒绝，事务回滚，不留记录。
	if err := repo.Bind(ctx, source, "octocat", bob); err == nil {
		t.Fatal("binding a login taken by another user must be rejected")
	}
	rows, err := d.Pool.Query(ctx,
		`SELECT object_type, object_id, object_name, action, detail ->> 'user_id', coalesce(operator_id::text, '')
		 FROM audit_event WHERE module = 'cicd' AND scope = $1 ORDER BY create_time, id`, source)
	if err != nil {
		t.Fatalf("query audit events: %v", err)
	}
	defer rows.Close()
	n := 0
	for rows.Next() {
		var objectType, objectID, objectName, action, holder, operatorID string
		if err := rows.Scan(&objectType, &objectID, &objectName, &action, &holder, &operatorID); err != nil {
			t.Fatalf("scan: %v", err)
		}
		n++
		if objectType != biz.AuditObjectIdentity || objectID != "octocat" || objectName != "octocat" ||
			action != biz.IdentityActionBind || holder != alice || operatorID != alice {
			t.Errorf("event = %s %s %s %s holder=%s operator=%s", objectType, objectID, objectName, action, holder, operatorID)
		}
		if !biz.AuditModule().Knows(objectType, action) {
			t.Errorf("object type %q / action %q not declared by the module", objectType, action)
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows: %v", err)
	}
	if n != 1 {
		t.Fatalf("audit events = %d, want exactly 1 (the rejected bind must not leave one)", n)
	}
}
