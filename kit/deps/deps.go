// Package deps 用例依赖结构体的必填校验。
//
// 参数超过几个的构造函数一律改收一个依赖结构体（见 core AGENTS.md 第 15 节）：加依赖只加字段，签名与各处调用不动，
// wire 用 wire.Struct 填充，测试只填用到的字段。代价是漏填不再被编译器发现——由这里在启动时补上：
// 必填项缺了直接报错，而不是等到用到那一步才空指针。只依赖标准库，任何层都可 import。
package deps

import (
	"fmt"
	"reflect"
	"slices"
	"strings"
)

// Require 报告 fields（字段名 → 取值）里哪些必填项没有给：nil、或类型化的 nil 指针 / 接口 / map / 切片 /
// 函数都算缺。what 是出错时的主语（如 "ticket usecase"）。
func Require(what string, fields map[string]any) error {
	var missing []string
	for name, v := range fields {
		if isNil(v) {
			missing = append(missing, name)
		}
	}
	if len(missing) == 0 {
		return nil
	}
	slices.Sort(missing)
	return fmt.Errorf("%s: missing required dependencies: %s", what, strings.Join(missing, ", "))
}

func isNil(v any) bool {
	if v == nil {
		return true
	}
	switch rv := reflect.ValueOf(v); rv.Kind() {
	case reflect.Pointer, reflect.Interface, reflect.Map, reflect.Slice, reflect.Func, reflect.Chan:
		return rv.IsNil()
	}
	return false
}
