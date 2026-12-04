package notifycontract

// SQL 片段：状态集合的字面量，拼进语句（不作为绑定参数——idx_notify_dispatch_retry 的谓词 `status IN (1, 4)`
// 与执行计划要和写死数字时完全一样）。管道与 core 的 SQL 只引用这里；与状态常量一致由单测锁住。
const (
	// SQLDispatchClaimable 可被 sender 声明的任务状态：待发送、失败待重试。
	SQLDispatchClaimable = "1, 4"
)
