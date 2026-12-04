package dbx

import "regexp"

// identPattern SQL 标识符（可带一级 schema 前缀，每段可用双引号包住）：表名 / 列名只允许来自代码内常量，
// 拼进语句前先过这一道——拼接用户输入的路径根本不该存在，这里是最后一道护栏。
var identPattern = regexp.MustCompile(`^("?[A-Za-z_][A-Za-z0-9_]*"?)(\."?[A-Za-z_][A-Za-z0-9_]*"?)?$`)

// ValidIdent 报告 s 是否合法标识符。
func ValidIdent(s string) bool { return identPattern.MatchString(s) }

// mustIdent 不合法即 panic：标识符都是代码内常量，错了是编程错误，在构造期 / 首次使用时暴露。
func mustIdent(s string) string {
	if !ValidIdent(s) {
		panic("dbx: invalid SQL identifier " + quoteForPanic(s))
	}
	return s
}

func quoteForPanic(s string) string {
	if len(s) > 64 {
		s = s[:64] + "…"
	}
	return `"` + s + `"`
}
