package biz

import (
	bizaudit "github.com/lanyulei/reborn/backend/core/internal/biz/audit"
	bizcicd "github.com/lanyulei/reborn/backend/core/internal/biz/cicd"
	bizcmdb "github.com/lanyulei/reborn/backend/core/internal/biz/cmdb"
	bizcost "github.com/lanyulei/reborn/backend/core/internal/biz/cost"
	bizoncall "github.com/lanyulei/reborn/backend/core/internal/biz/oncall"
	bizplugin "github.com/lanyulei/reborn/backend/core/internal/biz/plugin"
	bizprovision "github.com/lanyulei/reborn/backend/core/internal/biz/provision"
	bizsystem "github.com/lanyulei/reborn/backend/core/internal/biz/system"
	biztelemetry "github.com/lanyulei/reborn/backend/core/internal/biz/telemetry"
)

// NewAuditModules 接入统一变更记录（audit_event）的全部模块：审计中心「变更记录」页的模块筛选项、对象类型与
// 动作的显示名都取自这里。
//
// 一个新模块要接入变更记录：
//  1. 在自己的 biz 包里用 auditevent.MustModule 声明模块（模块码、名称、对象类型、动作），并导出
//     AuditModule() 取值函数；
//  2. 把它加进下面的清单；
//  3. 在改数据的地方记一条：Module.Record（与业务同事务）/ RecordDetached（提交后旁路）/ Statement（data 层
//     手里是驱动事务时取语句自己执行）。
//
// 不用建表、不用写查询接口和页面、不用加清理任务。TestAuditModulesCoverDeclarations 核对声明了模块的包都登记在这里。
func NewAuditModules() bizaudit.Modules {
	return bizaudit.Modules{
		bizsystem.AuditModule(),
		bizcmdb.AuditModule(),
		bizplugin.AuditModule(),
		bizoncall.AuditModule(),
		bizcicd.AuditModule(),
		bizcost.AuditModule(),
		biztelemetry.AuditModule(),
		bizprovision.AuditModule(),
	}
}
