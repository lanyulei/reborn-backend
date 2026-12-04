// Package sqlguard 只有一个守护测试：各服务 data 层的 SQL 不得把契约状态写成裸字面量（`status = 2`、
// `status IN (1, 4)`、`status IN ('pending', 'running')`、`kind IN (1, 2)`……），一律引用 kit/*contract 的常量或由它们
// 拼出的片段——两端（core 与数据面）各写一份数字时改了一边不改另一边，查不出来。
//
// 白名单只留确实不是契约状态的列（如 system_user.status 的「启用」、cmdb_model.status），每条写明理由。
package sqlguard
