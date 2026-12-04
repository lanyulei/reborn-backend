package biz

import "github.com/lanyulei/reborn/backend/core/internal/pkg/opcode"

// OperationCode 取操作（proto full method）的稳定权限码：来自 rpc 上的方法选项 `system.v1.perm`
// （注册表 internal/pkg/opcode）。授权存储与 authz 判定统一使用此值；它与 rpc 名字解耦，rpc 改名不影响
// 已授权数据。
//
// 未登记的名字（拼错、或不是 proto rpc 的入口）返回一个永远不会被授予的占位值（以 "!" 开头），判定一律
// 不通过（fail closed）；权限目录与适配器引用的名字由 service 层测试锁死，正常不会走到。
func OperationCode(name string) string {
	if code, ok := opcode.Code(name); ok {
		return code
	}
	return "!" + name
}
