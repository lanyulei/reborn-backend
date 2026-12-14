//go:build integration

package data

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	biznotify "github.com/lanyulei/reborn/backend/core/internal/biz/notify"
	biz "github.com/lanyulei/reborn/backend/core/internal/biz/system"
	"github.com/lanyulei/reborn/backend/core/internal/conf"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	"github.com/lanyulei/reborn/backend/kit/operator"
	"github.com/lanyulei/reborn/backend/kit/txrun"

	"google.golang.org/protobuf/types/known/durationpb"
)

// notifyStub 通知直插桩：fail 非 nil 时在事务里报错（验证授权、变更记录与通知事件同事务）。
type notifyStub struct{ fail error }

func (n *notifyStub) NotifyEvent(context.Context, txrun.Tx, biznotify.Notice) (*biznotify.Event, error) {
	return &biznotify.Event{}, n.fail
}

type auditEventRow struct {
	objectType, objectID, objectName, action, detail, operatorID, operatorName, clientIP, requestID string
}

func systemAuditEvents(t *testing.T, d *basedata.Data, objectID string) []auditEventRow {
	t.Helper()
	rows, err := d.Pool.Query(context.Background(),
		`SELECT object_type, object_id, object_name, action, detail::text, coalesce(operator_id::text, ''), operator_name, client_ip, request_id
		 FROM audit_event WHERE module = 'system' AND object_id = $1 ORDER BY create_time, id`, objectID)
	if err != nil {
		t.Fatalf("query audit events: %v", err)
	}
	defer rows.Close()
	var out []auditEventRow
	for rows.Next() {
		var e auditEventRow
		if err := rows.Scan(&e.objectType, &e.objectID, &e.objectName, &e.action, &e.detail, &e.operatorID, &e.operatorName, &e.clientIP, &e.requestID); err != nil {
			t.Fatalf("scan audit event: %v", err)
		}
		out = append(out, e)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("audit events: %v", err)
	}
	return out
}

// 用户、角色、授权的变更在真实库上留下变更记录（audit_event，module = system）：操作人 / 来源 IP / 请求 ID 取自
// ctx；授权保存与记录同事务——事务里任何一步失败，授权与记录都不落。
func TestIntegration_SystemAuditTrail(t *testing.T) {
	d := newIntegrationData(t)
	const (
		operatorID = "018f3e1a-1200-7000-8000-0000000000a1"
		roleID     = "018f3e1a-1200-7000-8000-0000000000e1"
	)
	clear := func() {
		if _, err := d.Pool.Exec(context.Background(), "DELETE FROM audit_event WHERE module = 'system'"); err != nil {
			t.Errorf("clear system audit events: %v", err)
		}
	}
	clear()
	t.Cleanup(clear)
	ctx := operator.WithRequestID(operator.WithActor(operator.WithID(context.Background(), operatorID),
		operator.Actor{Name: "audit_it_root", IP: "10.3.2.1"}), "audit-it-req")

	userRepo, roleRepo, perms, txs := NewUserRepo(d), NewRoleRepo(d), NewPermissionRepo(d), basedata.NewTxManager(d)
	hasher, err := biz.NewPasswordHasher(&conf.Security{Password: &conf.Security_Password{MemoryKb: 19456, Iterations: 2, Parallelism: 1}})
	if err != nil {
		t.Fatalf("NewPasswordHasher: %v", err)
	}
	users := biz.NewUserUsecase(biz.UserDeps{
		Reader: userRepo, Writer: userRepo, Roles: NewUserRoleRepo(d), RoleReader: roleRepo, Hasher: hasher,
		Tokens: NewRefreshTokenRepo(d), Txs: txs,
	})
	authorizer, err := biz.NewAuthorizer(perms, &conf.Security{Authz: &conf.Security_Authz{PolicyTtl: durationpb.New(time.Minute)}},
		slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatalf("NewAuthorizer: %v", err)
	}
	roles := biz.NewRoleUsecase(roleRepo, roleRepo, authorizer, txs)

	// 用户：新建 → 停用 → 删除。
	created, err := users.Create(ctx, &biz.User{Username: "audit_it_alice", Password: "Passw0rd!audit", Nickname: "阿丽", Status: biz.StatusEnabled})
	if err != nil {
		t.Fatalf("Create user: %v", err)
	}
	if err := users.UpdateStatus(ctx, created.ID, biz.StatusDisabled); err != nil {
		t.Fatalf("UpdateStatus: %v", err)
	}
	if err := users.Delete(ctx, created.ID); err != nil {
		t.Fatalf("Delete user: %v", err)
	}
	events := systemAuditEvents(t, d, created.ID)
	if len(events) != 3 || events[0].action != biz.AuditActionCreate || events[1].action != biz.AuditActionDisable || events[2].action != biz.AuditActionDelete {
		t.Fatalf("user events = %+v", events)
	}
	for _, e := range events {
		if e.objectType != biz.AuditObjectUser || e.objectName != "audit_it_alice" || e.operatorID != operatorID ||
			e.operatorName != "audit_it_root" || e.clientIP != "10.3.2.1" || e.requestID != "audit-it-req" {
			t.Errorf("user event = %+v", e)
		}
	}

	// 角色与授权。
	if err := roleRepo.CreateRole(ctx, &biz.Role{ID: roleID, Name: "审计集成", Code: "audit-it-role", Status: biz.RoleStatusEnabled}); err != nil {
		t.Fatalf("CreateRole: %v", err)
	}
	name := "审计集成（改名）"
	if err := roles.Update(ctx, roleID, biz.RoleUpdate{Name: &name}); err != nil {
		t.Fatalf("Update role: %v", err)
	}
	listUsers := biz.OperationCode("/system.v1.UserService/ListUsers")
	notify := &notifyStub{}
	permUC := biz.NewPermissionUsecase(roleRepo, perms, authorizer, notify, txs)
	grants := biz.GrantSet{Menus: []string{"system.user"}, Apis: []string{listUsers}}
	if err := permUC.SetGrants(ctx, roleID, grants, operatorID); err != nil {
		t.Fatalf("SetGrants: %v", err)
	}
	// 原样再存一次：没有增减，不记。
	if err := permUC.SetGrants(ctx, roleID, grants, operatorID); err != nil {
		t.Fatalf("SetGrants (same): %v", err)
	}
	events = systemAuditEvents(t, d, roleID)
	if len(events) != 2 || events[0].action != biz.AuditActionUpdate || events[1].action != biz.AuditActionGrant ||
		events[0].objectName != "审计集成" || events[1].objectName != name {
		t.Fatalf("role events = %+v", events)
	}
	var added string
	if err := d.Pool.QueryRow(ctx,
		`SELECT detail #>> '{menus,added,0}' FROM audit_event WHERE module = 'system' AND object_id = $1 AND action = 'grant'`, roleID).Scan(&added); err != nil || added != "system.user" {
		t.Fatalf("grant detail menus.added[0] = %q, %v", added, err)
	}

	// 事务里后面的一步失败（通知事件写不进去）：授权不变，变更记录不落。
	notify.fail = errors.New("notify insert failed")
	if err := permUC.SetGrants(ctx, roleID, biz.GrantSet{}, operatorID); !errors.Is(err, notify.fail) {
		t.Fatalf("SetGrants (failing tx) = %v", err)
	}
	kept, err := perms.ListGrantsByRole(ctx, roleID)
	if err != nil || len(kept.Menus) != 1 || len(kept.Apis) != 1 {
		t.Fatalf("grants after failed save = %+v, %v; want unchanged", kept, err)
	}
	if events = systemAuditEvents(t, d, roleID); len(events) != 2 {
		t.Fatalf("failed save must not leave an audit event, events = %+v", events)
	}
}
