package biz

import (
	"context"
	"maps"
	"slices"

	"github.com/lanyulei/reborn/backend/kit/auditevent"
	"github.com/lanyulei/reborn/backend/kit/txrun"
)

// 系统管理在统一变更记录（audit_event）里的对象类型与动作。
const (
	// AuditObjectUser 用户（对象标识是用户 ID，名称是登录名）。
	AuditObjectUser = "user"
	// AuditObjectRole 角色（对象标识是角色 ID，名称是角色名）。
	AuditObjectRole = "role"

	AuditActionCreate         = "create"
	AuditActionUpdate         = "update"
	AuditActionDelete         = "delete"
	AuditActionEnable         = "enable"
	AuditActionDisable        = "disable"
	AuditActionResetPassword  = "reset_password"
	AuditActionChangePassword = "change_password"
	AuditActionBindRoles      = "bind_roles"
	AuditActionGrant          = "grant"
)

// auditModule 系统管理的模块声明：用户、角色及其授权的变更。
var auditModule = auditevent.MustModule("system", "系统管理",
	[]auditevent.Object{
		{Type: AuditObjectUser, Name: "用户"},
		{Type: AuditObjectRole, Name: "角色"},
	},
	[]auditevent.Action{
		{Code: AuditActionCreate, Name: "新建"},
		{Code: AuditActionUpdate, Name: "修改"},
		{Code: AuditActionDelete, Name: "删除"},
		{Code: AuditActionEnable, Name: "启用"},
		{Code: AuditActionDisable, Name: "停用"},
		{Code: AuditActionResetPassword, Name: "重置密码"},
		{Code: AuditActionChangePassword, Name: "本人修改密码"},
		{Code: AuditActionBindRoles, Name: "绑定角色"},
		{Code: AuditActionGrant, Name: "修改授权"},
	})

// AuditModule 系统管理的变更记录模块声明（组合根据此登记进审计中心）。
func AuditModule() auditevent.Module { return auditModule }

// auditTrail 用户 / 角色用例的留痕入口。这两个用例的写仓储各自开事务，用例层拿不到事务句柄，所以是业务提交之后
// 旁路写（auditevent.RecordDetached：失败只记日志，不影响已经生效的业务）；授权保存有用例层事务，在事务里记
// （见 PermissionUsecase）。txs 为 nil 时不记（单元测试夹具）。
type auditTrail struct {
	txs txrun.Manager
}

func (t auditTrail) record(ctx context.Context, e auditevent.Entry) {
	if t.txs == nil {
		return
	}
	auditModule.RecordDetached(ctx, t.txs, e)
}

// userAuditMap 用户资料里进变更记录的字段（不含口令、头像）。
func userAuditMap(u *User) map[string]any {
	return map[string]any{
		"username": u.Username, "nickname": u.Nickname, "email": u.Email, "phone": u.Phone,
		"gender": u.Gender, "is_admin": u.IsAdmin, "status": u.Status,
	}
}

// applyUserUpdate 把部分更新套到改动前的快照上，得到改动后的快照（只含 userAuditMap 的字段）。
func applyUserUpdate(before map[string]any, upd UserUpdate) map[string]any {
	after := maps.Clone(before)
	if upd.Nickname != nil {
		after["nickname"] = *upd.Nickname
	}
	if upd.Email != nil {
		after["email"] = *upd.Email
	}
	if upd.Phone != nil {
		after["phone"] = *upd.Phone
	}
	if upd.Gender != nil {
		after["gender"] = *upd.Gender
	}
	if upd.IsAdmin != nil {
		after["is_admin"] = *upd.IsAdmin
	}
	if upd.Status != nil {
		after["status"] = *upd.Status
	}
	return after
}

// roleAuditMap 角色里进变更记录的字段。
func roleAuditMap(r *Role) map[string]any {
	return map[string]any{"name": r.Name, "code": r.Code, "status": r.Status, "biz_scope": slices.Clone(r.BizScope)}
}

// roleCodes 角色编码，升序。
func roleCodes(roles []*Role) []string {
	codes := make([]string, 0, len(roles))
	for _, r := range roles {
		codes = append(codes, r.Code)
	}
	slices.Sort(codes)
	return codes
}

// maxGrantAuditCodes 授权变更明细里每一类新增 / 收回的码至多列出这么多个；超过的只留数量。一次给新角色勾上
// 全部接口有上千个码，全量落进明细没有可读性。
const maxGrantAuditCodes = 200

// grantAuditDetail 授权变更的明细：三类资源各自新增 / 收回了哪些码；changed 为 false 表示没有任何变化。
// 两个入参都须是归一化（去重、升序）后的集合。
func grantAuditDetail(before, after GrantSet) (detail map[string]any, changed bool) {
	detail = map[string]any{}
	for _, kind := range []struct {
		name          string
		before, after []string
	}{
		{"menus", before.Menus, after.Menus},
		{"elements", before.Elements, after.Elements},
		{"apis", before.Apis, after.Apis},
	} {
		added, removed := diffSorted(kind.before, kind.after)
		if len(added) == 0 && len(removed) == 0 {
			continue
		}
		changed = true
		entry := map[string]any{"added_count": len(added), "removed_count": len(removed)}
		if len(added) > 0 {
			entry["added"] = added[:min(len(added), maxGrantAuditCodes)]
		}
		if len(removed) > 0 {
			entry["removed"] = removed[:min(len(removed), maxGrantAuditCodes)]
		}
		detail[kind.name] = entry
	}
	return detail, changed
}

// diffSorted 两个升序去重集合的差：after 里多出来的、before 里少掉的。
func diffSorted(before, after []string) (added, removed []string) {
	i, j := 0, 0
	for i < len(before) && j < len(after) {
		switch {
		case before[i] == after[j]:
			i++
			j++
		case before[i] < after[j]:
			removed = append(removed, before[i])
			i++
		default:
			added = append(added, after[j])
			j++
		}
	}
	removed = append(removed, before[i:]...)
	added = append(added, after[j:]...)
	return added, removed
}
