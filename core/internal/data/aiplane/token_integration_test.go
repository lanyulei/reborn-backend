//go:build integration

package data

import (
	"context"
	"testing"
	"time"

	bizaiplane "github.com/lanyulei/reborn/backend/core/internal/biz/aiplane"
	"github.com/lanyulei/reborn/backend/core/internal/conf"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	"github.com/lanyulei/reborn/backend/kit/dbx/dbtest"
	"github.com/lanyulei/reborn/backend/kit/idgen"
	"github.com/lanyulei/reborn/backend/kit/kitconf"
)

// 机器令牌签发记录：同一 request_id 只记一次；同一账号一分钟内超限不记；保留期清理。Profile 登记判定对不存在的账号为 false。
func TestIntegration_TokenAuditAndProfileAccounts(t *testing.T) {
	d, cleanup, err := basedata.NewData(&conf.Data{Database: &kitconf.Database{Source: dbtest.DSN(t)}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cleanup)
	ctx := context.Background()
	const bot = "018f3e1a-7b1c-7cc1-9d2a-3f5e7a9b0a77"
	t.Cleanup(func() {
		_, _ = d.Pool.Exec(context.Background(), "DELETE FROM system_machine_token WHERE user_id = $1::uuid", bot)
	})
	audit := NewTokenAudit(d)
	rec := func(req string) bizaiplane.MachineTokenRecord {
		id, _ := idgen.NewID()
		return bizaiplane.MachineTokenRecord{ID: id, UserID: bot, RequestID: req, Caller: "ai", ProfileID: "p1", TTL: time.Minute}
	}
	if ok, err := audit.Issue(ctx, rec("req-1"), 3); err != nil || !ok {
		t.Fatalf("first issue = %v, %v", ok, err)
	}
	if ok, err := audit.Issue(ctx, rec("req-1"), 3); err != nil || ok {
		t.Fatalf("replayed request id = %v, %v", ok, err)
	}
	for _, req := range []string{"req-2", "req-3"} {
		if ok, err := audit.Issue(ctx, rec(req), 3); err != nil || !ok {
			t.Fatalf("issue %s = %v, %v", req, ok, err)
		}
	}
	if ok, err := audit.Issue(ctx, rec("req-4"), 3); err != nil || ok {
		t.Fatalf("over the per-minute limit = %v, %v", ok, err)
	}
	if _, err := d.Pool.Exec(ctx, "UPDATE system_machine_token SET create_time = now() - interval '31 days' WHERE user_id = $1::uuid", bot); err != nil {
		t.Fatal(err)
	}
	if n, err := audit.Prune(ctx, bizaiplane.MachineTokenRetention, 100); err != nil || n != 3 {
		t.Fatalf("prune = %d, %v", n, err)
	}
	if ok, err := NewProfileAccounts(d).IsRegistered(ctx, bot); err != nil || ok {
		t.Fatalf("unregistered account = %v, %v", ok, err)
	}
}
