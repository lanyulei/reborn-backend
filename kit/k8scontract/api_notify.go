package k8scontract

// 本文件：集群连通性通知的事件类型与内容体（k8s_notify_outbox）。

// ---- 通知 ----

// 通知事件类型（k8s_notify_outbox.event_type）。
const (
	NotifyClusterUnreachable = "k8s.cluster.unreachable"
	NotifyClusterRecovered   = "k8s.cluster.recovered"
)

// ClusterNotifyPayload 集群连通性通知的内容体（内置模板读取这些字段）。
type ClusterNotifyPayload struct {
	ClusterID   string `json:"cluster_id"`
	ClusterName string `json:"cluster_name"`
	DisplayName string `json:"display_name"`
	Env         string `json:"env"`
	Error       string `json:"error,omitempty"`
	// Time 已格式化的时间文本。
	Time string `json:"time"`
}
