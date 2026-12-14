package biz

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	biznotify "github.com/lanyulei/reborn/backend/core/internal/biz/notify"
	"github.com/lanyulei/reborn/backend/kit/operator"
	"github.com/lanyulei/reborn/backend/kit/txrun"
)

// auditedEvent 一条被写进 audit_event 的记录（从 kit/auditevent 的 INSERT 实参还原）。
type auditedEvent struct {
	module, objectType, objectID, objectName, scope, action, summary string
	detail                                                           map[string]any
	operatorID                                                       any
	operatorName, clientIP, requestID                                string
}

// auditTxRecorder 事务编排桩：记下每条 audit_event 的 INSERT；fail 非 nil 时事务开启即失败（留痕写不进去）。
type auditTxRecorder struct {
	events []auditedEvent
	fail   error
}

func (r *auditTxRecorder) WithinTx(_ context.Context, fn func(tx txrun.Tx) error) error {
	if r.fail != nil {
		return r.fail
	}
	return fn(auditExecTx{r})
}

type auditExecTx struct{ r *auditTxRecorder }

func (t auditExecTx) Exec(_ context.Context, sql string, args ...any) (int64, error) {
	if !strings.Contains(sql, "INSERT INTO audit_event") {
		return 1, nil
	}
	e := auditedEvent{
		module: args[1].(string), objectType: args[2].(string), objectID: args[3].(string), objectName: args[4].(string),
		scope: args[5].(string), action: args[6].(string), summary: args[7].(string), operatorID: args[9],
		operatorName: args[10].(string), clientIP: args[11].(string), requestID: args[12].(string),
	}
	if err := json.Unmarshal([]byte(args[8].(string)), &e.detail); err != nil {
		return 0, err
	}
	t.r.events = append(t.r.events, e)
	return 1, nil
}

func (auditExecTx) QueryRow(context.Context, string, ...any) txrun.Row { return nil }

func (r *auditTxRecorder) only(t *testing.T) auditedEvent {
	t.Helper()
	if len(r.events) != 1 {
		t.Fatalf("audit events = %d, want 1: %+v", len(r.events), r.events)
	}
	e := r.events[0]
	r.events = nil
	if e.module != "system" {
		t.Fatalf("module = %q, want system", e.module)
	}
	if !auditModule.Knows(e.objectType, e.action) {
		t.Fatalf("object type %q / action %q not declared by the module", e.objectType, e.action)
	}
	return e
}

func (r *auditTxRecorder) none(t *testing.T) {
	t.Helper()
	if len(r.events) != 0 {
		t.Fatalf("audit events = %+v, want none", r.events)
	}
}

func section(t *testing.T, detail map[string]any, key string) map[string]any {
	t.Helper()
	m, ok := detail[key].(map[string]any)
	if !ok {
		t.Fatalf("detail[%q] = %#v, want an object (detail = %v)", key, detail[key], detail)
	}
	return m
}

func newAuditedUserUsecase(t *testing.T) (*UserUsecase, *userStoreStub, *auditTxRecorder) {
	t.Helper()
	stub, rec := newUserStoreStub(), &auditTxRecorder{}
	return NewUserUsecase(UserDeps{Reader: stub, Writer: stub, Roles: stub, RoleReader: stub, Hasher: testHasher(t), Tokens: stub, Txs: rec}), stub, rec
}

const auditTestOperator = "018f3e1a-0d00-7000-8000-0000000000a1"

func auditCtx() context.Context {
	ctx := operator.WithID(context.Background(), auditTestOperator)
	ctx = operator.WithActor(ctx, operator.Actor{Name: "root", IP: "10.1.2.3"})
	return operator.WithRequestID(ctx, "req-42")
}

func TestUserUsecase_AuditTrail(t *testing.T) {
	t.Parallel()
	uc, stub, rec := newAuditedUserUsecase(t)
	ctx := auditCtx()

	created, err := uc.Create(ctx, &User{Username: "alice", Password: "Passw0rd!x", Nickname: "阿丽", Status: StatusEnabled})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	e := rec.only(t)
	if e.objectType != AuditObjectUser || e.objectID != created.ID || e.objectName != "alice" || e.action != AuditActionCreate {
		t.Fatalf("create event = %+v", e)
	}
	if e.operatorID != auditTestOperator || e.operatorName != "root" || e.clientIP != "10.1.2.3" || e.requestID != "req-42" {
		t.Fatalf("actor not taken from ctx: %+v", e)
	}
	after := section(t, e.detail, "after")
	if after["username"] != "alice" || after["nickname"] != "阿丽" {
		t.Fatalf("create detail = %v", e.detail)
	}
	// 口令（明文与哈希）不得出现在变更记录里。
	if raw, _ := json.Marshal(e.detail); strings.Contains(string(raw), "Passw0rd") || strings.Contains(string(raw), "argon2") || strings.Contains(string(raw), "password") {
		t.Fatalf("password leaked into audit detail: %s", raw)
	}

	// 修改：只记变化的键；没有变化不记。
	nick, admin := "Alice", true
	if err := uc.Update(ctx, created.ID, UserUpdate{Nickname: &nick, IsAdmin: &admin}); err != nil {
		t.Fatalf("Update: %v", err)
	}
	e = rec.only(t)
	before, after := section(t, e.detail, "before"), section(t, e.detail, "after")
	if e.action != AuditActionUpdate || before["nickname"] != "阿丽" || after["nickname"] != "Alice" || before["is_admin"] != false || after["is_admin"] != true || len(after) != 2 {
		t.Fatalf("update event = %+v", e)
	}
	if err := uc.Update(ctx, created.ID, UserUpdate{Nickname: &nick}); err != nil {
		t.Fatalf("Update (no change): %v", err)
	}
	rec.none(t)
	// 头像不属于留痕字段：只改头像不记。
	avatar := "/uploads/a.png"
	if err := uc.Update(ctx, created.ID, UserUpdate{Avatar: &avatar}); err != nil {
		t.Fatalf("Update (avatar): %v", err)
	}
	rec.none(t)
	// 整组替换所属部门：记替换后的结果。
	if err := uc.Update(ctx, created.ID, UserUpdate{Depts: &UserDeptAssignment{}}); err != nil {
		t.Fatalf("Update (depts): %v", err)
	}
	if e = rec.only(t); e.action != AuditActionUpdate || e.detail["depts"] == nil {
		t.Fatalf("depts event = %+v", e)
	}

	// 停用 / 启用：状态没变不记。
	if err := uc.UpdateStatus(ctx, created.ID, StatusDisabled); err != nil {
		t.Fatalf("UpdateStatus: %v", err)
	}
	if e = rec.only(t); e.action != AuditActionDisable || e.objectName != "alice" || section(t, e.detail, "after")["status"] != float64(StatusDisabled) {
		t.Fatalf("disable event = %+v", e)
	}
	if err := uc.UpdateStatus(ctx, created.ID, StatusDisabled); err != nil {
		t.Fatalf("UpdateStatus (same): %v", err)
	}
	rec.none(t)
	if err := uc.UpdateStatus(ctx, created.ID, StatusEnabled); err != nil {
		t.Fatalf("UpdateStatus: %v", err)
	}
	if e = rec.only(t); e.action != AuditActionEnable {
		t.Fatalf("enable event = %+v", e)
	}

	// 重置密码：只记动作，没有明细。
	if err := uc.ResetPassword(ctx, created.ID, "N3wPassw0rd!"); err != nil {
		t.Fatalf("ResetPassword: %v", err)
	}
	if e = rec.only(t); e.action != AuditActionResetPassword || e.objectName != "alice" || len(e.detail) != 0 {
		t.Fatalf("reset password event = %+v", e)
	}
	if err := uc.ChangeMyPassword(ctx, created.ID, "N3wPassw0rd!", "An0therPassw0rd!"); err != nil {
		t.Fatalf("ChangeMyPassword: %v", err)
	}
	if e = rec.only(t); e.action != AuditActionChangePassword || len(e.detail) != 0 {
		t.Fatalf("change password event = %+v", e)
	}
	// 现密码不对：没有生效，不记。
	if err := uc.ChangeMyPassword(ctx, created.ID, "wrong-password", "Wh4tever!pass"); !errors.Is(err, ErrPasswordMismatch) {
		t.Fatalf("ChangeMyPassword (wrong) = %v", err)
	}
	rec.none(t)

	// 绑定角色：记前后的角色编码；集合没变不记。
	stub.roles["r1"] = &Role{ID: "r1", Name: "运维", Code: "ops"}
	stub.roles["r2"] = &Role{ID: "r2", Name: "只读", Code: "viewer"}
	if err := uc.BindRoles(ctx, created.ID, []string{"r2", "r1"}); err != nil {
		t.Fatalf("BindRoles: %v", err)
	}
	e = rec.only(t)
	if e.action != AuditActionBindRoles || !slices.Equal(toStrings(section(t, e.detail, "after")["roles"]), []string{"ops", "viewer"}) ||
		len(toStrings(section(t, e.detail, "before")["roles"])) != 0 {
		t.Fatalf("bind roles event = %+v", e)
	}
	if err := uc.BindRoles(ctx, created.ID, []string{"r1", "r2"}); err != nil {
		t.Fatalf("BindRoles (same set): %v", err)
	}
	rec.none(t)

	// 删除：名字在删除前取下来。
	if err := uc.Delete(ctx, created.ID); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if e = rec.only(t); e.action != AuditActionDelete || e.objectName != "alice" || e.objectID != created.ID {
		t.Fatalf("delete event = %+v", e)
	}
}

func toStrings(v any) []string {
	items, _ := v.([]any)
	out := make([]string, 0, len(items))
	for _, item := range items {
		out = append(out, item.(string))
	}
	return out
}

// 业务没有生效就不留记录；留痕写不进去不影响已经生效的业务。
func TestUserUsecase_AuditTrailFailureModes(t *testing.T) {
	t.Parallel()
	uc, stub, rec := newAuditedUserUsecase(t)
	ctx := auditCtx()
	if err := uc.Delete(ctx, "missing"); !errors.Is(err, ErrUserNotFound) {
		t.Fatalf("Delete(missing) = %v", err)
	}
	nick := "x"
	if err := uc.Update(ctx, "missing", UserUpdate{Nickname: &nick}); !errors.Is(err, ErrUserNotFound) {
		t.Fatalf("Update(missing) = %v", err)
	}
	if err := uc.UpdateStatus(ctx, "missing", StatusDisabled); !errors.Is(err, ErrUserNotFound) {
		t.Fatalf("UpdateStatus(missing) = %v", err)
	}
	stub.users["u1"] = &User{ID: "u1", Username: "dup"}
	if _, err := uc.Create(ctx, &User{Username: "dup", Password: "Passw0rd!x"}); !errors.Is(err, ErrUserExists) {
		t.Fatalf("Create(dup) = %v", err)
	}
	rec.none(t)

	rec.fail = errors.New("database is down")
	created, err := uc.Create(ctx, &User{Username: "bob", Password: "Passw0rd!x", Status: StatusEnabled})
	if err != nil || created == nil {
		t.Fatalf("Create must succeed when only the audit write fails: %v", err)
	}
	if err := uc.UpdateStatus(ctx, created.ID, StatusDisabled); err != nil {
		t.Fatalf("UpdateStatus must succeed when only the audit write fails: %v", err)
	}
	if stub.users[created.ID].Status != StatusDisabled || !slices.Contains(stub.revoked, created.ID) {
		t.Fatal("business change (disable + session revocation) must still take effect")
	}
}

func TestRoleUsecase_AuditTrail(t *testing.T) {
	t.Parallel()
	stub, rec := newUserStoreStub(), &auditTxRecorder{}
	uc := NewRoleUsecase(stub, stub, newTestAuthorizer(t, &policyStoreStub{}, time.Minute), rec)
	ctx := auditCtx()

	role, err := uc.Create(ctx, &Role{Name: "运维", Code: "ops", Status: RoleStatusEnabled, BizScope: []string{"core"}})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	e := rec.only(t)
	if e.objectType != AuditObjectRole || e.objectID != role.ID || e.objectName != "运维" || e.action != AuditActionCreate ||
		section(t, e.detail, "after")["code"] != "ops" {
		t.Fatalf("create event = %+v", e)
	}

	name, status := "运维组", RoleStatusDisabled
	if err := uc.Update(ctx, role.ID, RoleUpdate{Name: &name, Status: &status}); err != nil {
		t.Fatalf("Update: %v", err)
	}
	e = rec.only(t)
	before, after := section(t, e.detail, "before"), section(t, e.detail, "after")
	if e.action != AuditActionUpdate || e.objectName != "运维" || before["name"] != "运维" || after["name"] != "运维组" ||
		after["status"] != float64(RoleStatusDisabled) || len(after) != 2 {
		t.Fatalf("update event = %+v", e)
	}
	if err := uc.Update(ctx, role.ID, RoleUpdate{Name: &name}); err != nil {
		t.Fatalf("Update (no change): %v", err)
	}
	rec.none(t)
	if err := uc.Update(ctx, "missing", RoleUpdate{Name: &name}); !errors.Is(err, ErrRoleNotFound) {
		t.Fatalf("Update(missing) = %v", err)
	}
	rec.none(t)

	if err := uc.Delete(ctx, role.ID); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if e = rec.only(t); e.action != AuditActionDelete || e.objectName != "运维组" || section(t, e.detail, "before")["code"] != "ops" {
		t.Fatalf("delete event = %+v", e)
	}
	// 内置角色删不掉：不记。
	stub.roles["builtin"] = &Role{ID: "builtin", Name: "内置", Code: "builtin_x", Builtin: true}
	if err := uc.Delete(ctx, "builtin"); !errors.Is(err, ErrRoleBuiltin) {
		t.Fatalf("Delete(builtin) = %v", err)
	}
	rec.none(t)
}

// 授权保存的变更记录与授权同事务：有增减才记，明细按三类列出新增 / 收回的码；事务失败则授权与记录都不落。
func TestPermissionUsecase_AuditTrail(t *testing.T) {
	t.Parallel()
	stub, rec := newUserStoreStub(), &auditTxRecorder{}
	stub.roles["r1"] = &Role{ID: "r1", Name: "运维", Code: "ops"}
	admin := &adminPermStub{roles: map[string]string{"r1": "ops"}, grants: map[string]GrantSet{
		"r1": {Menus: []string{"system.user"}, Apis: []string{"a.b.c", "a.b.d"}},
	}}
	authorizer := newTestAuthorizer(t, admin, time.Minute)
	uc := NewPermissionUsecase(stub, admin, authorizer, biznotify.NewNotificationUsecase(&eventTxStub{}, nil), rec)
	ctx := auditCtx()

	// 操作人以入参为准（service 层传进来的触发者）。
	const actor = "018f3e1a-0d00-7000-8000-0000000000b2"
	if err := uc.SetGrants(ctx, "r1", GrantSet{Menus: []string{"system.user", "system.role"}, Apis: []string{"a.b.d", "a.b.e"}}, actor); err != nil {
		t.Fatalf("SetGrants: %v", err)
	}
	e := rec.only(t)
	if e.objectType != AuditObjectRole || e.objectID != "r1" || e.objectName != "运维" || e.action != AuditActionGrant || e.operatorID != actor {
		t.Fatalf("grant event = %+v", e)
	}
	menus, apis := section(t, e.detail, "menus"), section(t, e.detail, "apis")
	if !slices.Equal(toStrings(menus["added"]), []string{"system.role"}) || menus["removed_count"] != float64(0) ||
		!slices.Equal(toStrings(apis["added"]), []string{"a.b.e"}) || !slices.Equal(toStrings(apis["removed"]), []string{"a.b.c"}) {
		t.Fatalf("grant detail = %v", e.detail)
	}
	if _, ok := e.detail["elements"]; ok {
		t.Fatalf("unchanged kind must not appear: %v", e.detail)
	}

	// 原样保存：不记。
	if err := uc.SetGrants(ctx, "r1", GrantSet{Menus: []string{"system.role", "system.user"}, Apis: []string{"a.b.e", "a.b.d"}}, actor); err != nil {
		t.Fatalf("SetGrants (same): %v", err)
	}
	rec.none(t)

	// 事务失败：授权不落、记录不落、调用方拿到错误。
	replaced := len(admin.replaced)
	rec.fail = errors.New("database is down")
	if err := uc.SetGrants(ctx, "r1", GrantSet{Menus: []string{"system.user"}}, actor); err == nil {
		t.Fatal("SetGrants must fail when the transaction fails")
	}
	if len(admin.replaced) != replaced {
		t.Fatal("grants must not be replaced when the transaction fails")
	}
	rec.none(t)
}

func TestGrantAuditDetailCapsCodeLists(t *testing.T) {
	t.Parallel()
	many := make([]string, 0, maxGrantAuditCodes+50)
	for i := range maxGrantAuditCodes + 50 {
		many = append(many, fmt.Sprintf("op.%04d", i))
	}
	detail, changed := grantAuditDetail(GrantSet{}, GrantSet{Apis: many})
	if !changed {
		t.Fatal("want changed")
	}
	apis := detail["apis"].(map[string]any)
	if apis["added_count"] != len(many) || len(apis["added"].([]string)) != maxGrantAuditCodes {
		t.Fatalf("added_count = %v, listed = %d", apis["added_count"], len(apis["added"].([]string)))
	}
	if _, ok := apis["removed"]; ok {
		t.Fatal("empty side must be omitted")
	}
	if _, changed := grantAuditDetail(GrantSet{Apis: many}, GrantSet{Apis: many}); changed {
		t.Fatal("identical sets must not be reported as changed")
	}
}

func TestDiffSorted(t *testing.T) {
	t.Parallel()
	added, removed := diffSorted([]string{"a", "c", "d"}, []string{"b", "c", "e"})
	if !slices.Equal(added, []string{"b", "e"}) || !slices.Equal(removed, []string{"a", "d"}) {
		t.Fatalf("added = %v, removed = %v", added, removed)
	}
	if added, removed := diffSorted(nil, nil); added != nil || removed != nil {
		t.Fatalf("empty diff = %v, %v", added, removed)
	}
}
