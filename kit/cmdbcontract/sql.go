package cmdbcontract

// SQL 片段：状态集合的字面量，拼进语句（不作为绑定参数——活动任务唯一索引 `WHERE status IN ('pending', 'running')`
// 与迁移 0090 的部分索引谓词要和写死字面量时逐字一样）。数据面与 core 的 SQL 只引用这里；与状态常量一致由单测锁住。
const (
	// SQLTaskActive 活动中的同步任务（排队 / 执行中）：一个采集源同一时刻至多一个。
	SQLTaskActive = "'pending', 'running'"
	// SQLTaskFinished 已结束的同步任务。
	SQLTaskFinished = "'succeeded', 'failed'"
	// SQLRunFinished 已结束的运行记录。
	SQLRunFinished = "'succeeded', 'failed'"
	// SQLCIRetired 资源的退役状态。迁移 0201 的部分索引 idx_cmdb_ci_missing 谓词是 `status <> 'retired'`。
	SQLCIRetired = "'retired'"
)
