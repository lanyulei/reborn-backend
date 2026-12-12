// Package tracetest 是链路适配器真机集成测试的共用部分：把适配器装进真实的查询用例（复核、隐藏 span、筛服务
// 都走用例层的代码），对 /tmp/telemetry/seed_traces.py 灌入的数据跑同一套场景。只在构建标签 integration 下编译。
package tracetest
