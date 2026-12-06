package biz

import "context"

// 主机部署经 job 域：本文件定义 cicd 对作业域的窄接口（组合根 cicd_adapters_job.go 以 bizjob 的用例实现）。
// 全部以真人身份：环境编辑时以编辑人校验模板；发布时以发布人提交；platform/job 以运行触发人提交。

// HostJobTemplate job 域作业模板的最小信息。
type HostJobTemplate struct {
	ID      string
	Name    string
	Version int32
	Enabled bool
	// ParamCodes 模板声明的参数名（校验参数映射用）。
	ParamCodes []string
}

// HostJobSubmit 一次提交。
type HostJobSubmit struct {
	TemplateID string
	// Params 参数取值（已展开 ${} 变量）。
	Params map[string]string
	// CIIDs 只在这些主机上执行；空 = 模板全部目标。
	CIIDs []string
	// RequestID 幂等键（release:<id>:<目标序号> / run:<id>:<作业名>）。
	RequestID string
}

// HostJobExecution 一次执行的现状。
type HostJobExecution struct {
	ID     string
	Status int32
	// Finished 已到终态；Succeeded 全部主机成功；Message 失败说明；Infra 失败属于平台侧（节点失联 / 超时）。
	Finished  bool
	Succeeded bool
	Infra     bool
	Message   string
}

// HostJobs job 域作业模板 / 执行（组合根适配）。
type HostJobs interface {
	// Template 以 owner 身份读模板；不存在或不可见返回 (nil, nil)。
	Template(ctx context.Context, owner, id string) (*HostJobTemplate, error)
	// Submit 以 owner 身份提交（Trigger = jobcontract.TriggerCICD），返回执行 ID。业务拒绝为 4xx（Rejected）。
	Submit(ctx context.Context, owner string, in HostJobSubmit) (executionID string, err error)
	// Execution 执行现状。
	Execution(ctx context.Context, id string) (*HostJobExecution, error)
}
