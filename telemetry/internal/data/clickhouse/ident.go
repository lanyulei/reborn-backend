// Package clickhouse 是 ClickHouse 日志后端的适配器（biz.LogAdapter）：经 HTTP 接口查询，不引入驱动库。
//
// 安全边界（本包的全部 SQL 都由这几条保证）：
//   - 库名、表名、列名只有通过标识符校验才会进入语句，并一律用反引号引用（ident.go）；
//   - 一切取值——过滤条件的值、Map 的键、数据范围的值、原生片段里的字面量、游标位置——都走服务端参数绑定
//     （{name:Type} + param_name），不拼进语句（sqlgen.go 的 binder）；
//   - 原生查询只接受过滤条件片段：解析成 AST（parser.go）后重新生成（sqlgen.go），用户原文不进入语句；
//   - 数据范围以 AND (…) 加在最外层，用户条件整体包在括号里（sqlgen.go 的 conds）。
//
// 文件分工：ident 标识符；schema 表结构与字段解析；parser 原生片段的词法与语法；sqlgen 条件与语句生成、参数绑定；
// cursor 游标 / 行标识 / 上下文定位键；exec 出站调用、保护性设置与只读降级；chexception 异常文本归类；
// result 结果解析；adapter 六个接口方法；cache 有上界会过期的小缓存。
package clickhouse

import (
	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
)

// maxNameLen 库名 / 表名的长度上限。
const maxNameLen = 128

// validName 报告 s 能否作为库名 / 表名：^[A-Za-z_][A-Za-z0-9_]{0,127}$。比 ClickHouse 允许的窄（它允许反引号里放
// 任意字符），窄一点换来的是「引用后不可能逃出反引号」这件事不依赖转义。
func validName(s string) bool {
	if s == "" || len(s) > maxNameLen {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case c >= 'A' && c <= 'Z', c >= 'a' && c <= 'z', c == '_':
		case i > 0 && c >= '0' && c <= '9':
		default:
			return false
		}
	}
	return true
}

// validColumn 报告 s 能否作为列名：与契约里的字段名同一个字符集（字母、数字、_ . @ / -），因此不含反引号、
// 反斜杠、引号与空白。表里不合这个字符集的列对本适配器不可见（不查、不显示、不能引用）。
func validColumn(s string) bool { return tc.ValidFieldName(s) }

// quoteName 校验并引用库名 / 表名；不合法返回 ok=false。
func quoteName(s string) (string, bool) {
	if !validName(s) {
		return "", false
	}
	return "`" + s + "`", true
}

// quoteColumn 校验并引用列名；不合法返回 ok=false。
func quoteColumn(s string) (string, bool) {
	if !validColumn(s) {
		return "", false
	}
	return "`" + s + "`", true
}
