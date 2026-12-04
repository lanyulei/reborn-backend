package k8scontract

// SQL 片段：取值集合的字面量，拼进语句（不作为绑定参数，执行计划与写死数字时一样）。与常量一致由单测锁住。
const (
	// SQLChangeKindsExecutable 由数据面执行的变更类型（写操作、命名空间申请）；集群权限申请由 core 执行。
	SQLChangeKindsExecutable = "1, 2"
)
