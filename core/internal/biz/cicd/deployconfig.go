package biz

// 部署配置的类型（自 model.go 拆出：该文件已到行数上限）。

// WorkloadRef 目标工作负载（部署方式 1）。
type WorkloadRef struct {
	Kind      string `json:"kind"`
	Name      string `json:"name,omitempty"`
	Container string `json:"container,omitempty"`
}

// HelmDeploy Helm 部署参数（部署方式 3）。
type HelmDeploy struct {
	ChartPath    string `json:"chart_path,omitempty"`
	RepoID       string `json:"repo_id,omitempty"`
	Chart        string `json:"chart,omitempty"`
	ChartVersion string `json:"chart_version,omitempty"`
	ReleaseName  string `json:"release_name,omitempty"`
	Values       string `json:"values,omitempty"`
	ImageKey     string `json:"image_key,omitempty"`
}

// DeployConfig 部署配置（cicd_app_env.config / cicd_release.config 的一部分）。
type DeployConfig struct {
	Workload     *WorkloadRef `json:"workload,omitempty"`
	ManifestPath string       `json:"manifest_path,omitempty"`
	Helm         *HelmDeploy  `json:"helm,omitempty"`
	// Form 部署方式 4：表单生成标准清单（见 formdeploy.go）。
	Form *FormDeploy `json:"form,omitempty"`
	// GitOps 部署方式 6：提交到配置仓库（见 gitops.go）；wait_sync 时 Workload 为要观察的工作负载。
	GitOps *GitOpsDeploy `json:"gitops,omitempty"`
}
