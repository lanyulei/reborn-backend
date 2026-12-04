package jobcontract

// SQL 片段：状态集合的字面量，拼进语句（不作为绑定参数——部分索引谓词与执行计划要和写死数字时完全一样）。
// 两端（core 控制面、作业引擎）的 SQL 只引用这里，不再各写一份数字；与上面的状态常量一致由单测锁住。
const (
	// SQLActiveStatuses 未结束的执行（排队中 / 执行中 / 待审批），即 Active 为真的取值。
	SQLActiveStatuses = "1, 2, 9"
	// SQLFailedStatuses 统计口径里算「失败」的执行（失败 / 部分失败 / 超时 / 结果未知）。
	SQLFailedStatuses = "4, 5, 7, 8"
	// SQLHostOKStatuses 主机结果里算「成功」的取值（成功 / 成功且有变更）。
	SQLHostOKStatuses = "1, 2"
)
