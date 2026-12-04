// Package deps 是 kit/deps 的转发层：依赖结构体的必填校验已上提到 kit（各数据面的用例同样适用），
// 这里只保留同名入口让既有调用方不用一次改完。
//
// Deprecated: 新代码直接 import github.com/lanyulei/reborn/backend/kit/deps。
package deps

import "github.com/lanyulei/reborn/backend/kit/deps"

// Require 报告 fields 里哪些必填项没有给（见 kit/deps.Require）。
//
// Deprecated: 用 kit/deps.Require。
func Require(what string, fields map[string]any) error { return deps.Require(what, fields) }
