package biz

import "github.com/lanyulei/reborn/backend/kit/auditevent"

// AuditObjectIdentity 变更记录的对象类型：代码平台账号绑定（对象标识是账号名，scope 是代码源 ID）。
const AuditObjectIdentity = "identity"

// 代码平台账号绑定的动作。
const (
	// IdentityActionBind 手填绑定（未验证）。
	IdentityActionBind = "bind"
	// IdentityActionVerify 授权验证绑定。
	IdentityActionVerify = "verify"
	// IdentityActionTakeover 已验证的归属人顶替了别人未验证的绑定。
	IdentityActionTakeover = "takeover"
	// IdentityActionUnbind 本人解绑。
	IdentityActionUnbind = "unbind"
	// IdentityActionRelease 管理员解除。
	IdentityActionRelease = "release"
)

// auditModule 持续交付在统一变更记录（audit_event）里的模块声明。
var auditModule = auditevent.MustModule("cicd", "持续交付",
	[]auditevent.Object{{Type: AuditObjectIdentity, Name: "代码平台账号绑定"}},
	[]auditevent.Action{
		{Code: IdentityActionBind, Name: "手填绑定"},
		{Code: IdentityActionVerify, Name: "验证绑定"},
		{Code: IdentityActionTakeover, Name: "顶替未验证的绑定"},
		{Code: IdentityActionUnbind, Name: "本人解绑"},
		{Code: IdentityActionRelease, Name: "管理员解除"},
	})

// AuditModule 持续交付的变更记录模块声明（组合根据此登记进审计中心）。
func AuditModule() auditevent.Module { return auditModule }
