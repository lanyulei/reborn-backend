package k8scontract

// 本文件：集群接入与资源目录的请求 / 响应（OpClusterTest / OpAPIResources / OpNamespaces）。

// ---- 集群 ----

// ClusterTestRequest 测试连接（未保存的直连配置）。ClusterID 非空且 Credential 为空时沿用已保存的凭据。
type ClusterTestRequest struct {
	ClusterID  string     `json:"clusterId,omitempty"`
	APIServer  string     `json:"apiServer"`
	ProxyURL   string     `json:"proxyUrl,omitempty"`
	CACert     string     `json:"caCert,omitempty"`
	Credential Credential `json:"credential"`
}

// ClusterTestResponse 测试结果。OK 为 false 时 Error 是集群或网络返回的原文；Checks 为接入自检明细。
type ClusterTestResponse struct {
	OK         bool        `json:"ok"`
	Version    string      `json:"version,omitempty"`
	DurationMS int64       `json:"durationMs"`
	Error      string      `json:"error,omitempty"`
	Checks     []SelfCheck `json:"checks,omitempty"`
}

// SelfCheck 接入自检的一项。
type SelfCheck struct {
	Name    string `json:"name"`
	OK      bool   `json:"ok"`
	Message string `json:"message,omitempty"`
}

// ClusterCheckRequest 校验已保存集群的连通性：走该集群的实际接入路径（直连或 Agent 隧道）。
type ClusterCheckRequest struct {
	ClusterID string `json:"clusterId"`
}

// ---- 资源目录 ----

// APIResourcesRequest 读取资源目录；Refresh 为 true 时跳过 5 分钟缓存。
type APIResourcesRequest struct {
	Refresh bool `json:"refresh,omitempty"`
}

// APIResource 一种资源类型。
type APIResource struct {
	Group      string   `json:"group"`
	Version    string   `json:"version"`
	Resource   string   `json:"resource"`
	Kind       string   `json:"kind"`
	Namespaced bool     `json:"namespaced"`
	Verbs      []string `json:"verbs"`
	ShortNames []string `json:"shortNames,omitempty"`
	// Cached 该资源走服务端缓存（支持搜索、排序、总数、变更订阅）。
	Cached bool `json:"cached"`
	// CRD 来自自定义资源定义。
	CRD bool `json:"crd"`
}

// APIResourcesResponse 资源目录。
type APIResourcesResponse struct {
	Items []APIResource `json:"items"`
}

// NamespacesResponse 当前用户可见的命名空间。
type NamespacesResponse struct {
	Items []string `json:"items"`
	// All 用户可以选择「全部命名空间」。
	All bool `json:"all"`
}
