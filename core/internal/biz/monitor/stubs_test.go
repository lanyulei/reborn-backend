package biz_test

// notImplemented 单测桩里没有实现的仓储方法：接口按聚合合并后，桩只覆盖用例用到的方法，其它方法被调用即 panic
// （而不是悄悄返回零值），提示测试要补实现。
func notImplemented(method string) {
	panic("test stub: " + method + " is not implemented")
}
