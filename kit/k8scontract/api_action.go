package k8scontract

import "time"

// 本文件：快捷操作的请求 / 响应（OpScale / OpSetImage / OpPodResize / OpRevisions / OpRollback / OpPause / OpCronSuspend / OpNodeCordon / OpDrainPreview / OpSecretReveal）。

// ---- 快捷操作 ----

// ScaleRequest 伸缩（Deployment / StatefulSet / ReplicaSet）。
type ScaleRequest struct {
	Ref      Ref   `json:"ref"`
	Replicas int32 `json:"replicas"`
}

// SetImageRequest 更新某个容器的镜像。
type SetImageRequest struct {
	Ref       Ref    `json:"ref"`
	Container string `json:"container"`
	Image     string `json:"image"`
}

// ResizeRequest 原地调整运行中 Pod 的容器资源（Pod 的 resize 子资源，Kubernetes 1.33+；不重建 Pod）。
type ResizeRequest struct {
	Ref        Ref               `json:"ref"`
	Containers []ContainerResize `json:"containers"`
}

// ContainerResize 一个容器的目标资源；Requests / Limits 为空 = 不改。
type ContainerResize struct {
	Name     string          `json:"name"`
	Requests *ResizeQuantity `json:"requests,omitempty"`
	Limits   *ResizeQuantity `json:"limits,omitempty"`
}

// ResizeQuantity CPU 与内存的数量（如 500m、256Mi）。nil = 保持不变；不接受空串（不能借此删除已有的设置）。
type ResizeQuantity struct {
	CPU    *string `json:"cpu,omitempty"`
	Memory *string `json:"memory,omitempty"`
}

// Revision 工作负载的一个历史版本。
type Revision struct {
	Revision   int64     `json:"revision"`
	CreateTime time.Time `json:"createTime"`
	Images     []string  `json:"images"`
	Current    bool      `json:"current"`
	// ChangeCause kubernetes.io/change-cause 注解。
	ChangeCause string `json:"changeCause,omitempty"`
	// TemplateYAML 该版本的 Pod 模板。
	TemplateYAML string `json:"templateYaml"`
}

// RevisionsResponse 历史版本，新的在前。
type RevisionsResponse struct {
	Items []Revision `json:"items"`
}

// RollbackRequest 回滚到指定版本。
type RollbackRequest struct {
	Ref      Ref   `json:"ref"`
	Revision int64 `json:"revision"`
}

// PauseRequest 暂停 / 恢复发布（Deployment）。
type PauseRequest struct {
	Ref    Ref  `json:"ref"`
	Paused bool `json:"paused"`
}

// SuspendRequest 暂停 / 恢复 CronJob。
type SuspendRequest struct {
	Ref     Ref  `json:"ref"`
	Suspend bool `json:"suspend"`
}

// CordonRequest 停止 / 恢复调度。
type CordonRequest struct {
	Name          string `json:"name"`
	Unschedulable bool   `json:"unschedulable"`
}

// DrainRequest 排空节点。
type DrainRequest struct {
	Name string `json:"name"`
	// DeleteEmptyDir 允许驱逐使用 emptyDir 的 Pod（其数据会丢失）。
	DeleteEmptyDir bool `json:"deleteEmptyDir,omitempty"`
	// Force 允许驱逐没有控制器管理的 Pod（不会被重建）。
	Force bool `json:"force,omitempty"`
	// GracePeriodSeconds 优雅终止时间；<0 = 用 Pod 自己的设置。
	GracePeriodSeconds int64 `json:"gracePeriodSeconds,omitempty"`
}

// DrainPod 排空时涉及的一个 Pod。
type DrainPod struct {
	Namespace string `json:"namespace"`
	Name      string `json:"name"`
	// Action evict = 将被驱逐；skip = 跳过（DaemonSet、静态 Pod、已结束）；block = 阻止排空。
	Action string `json:"action"`
	Reason string `json:"reason,omitempty"`
}

// DrainPreviewResponse 排空预览。
type DrainPreviewResponse struct {
	Pods []DrainPod `json:"pods"`
	// Blocked 存在 Action = block 的 Pod，按当前选项无法排空。
	Blocked bool `json:"blocked"`
}

// DrainProgress 排空进度（StreamDrain 的 progress 事件）。
type DrainProgress struct {
	Namespace string `json:"namespace"`
	Name      string `json:"name"`
	// Status evicted / pending（受 PodDisruptionBudget 限制，重试中）/ failed。
	Status  string `json:"status"`
	Message string `json:"message,omitempty"`
	Done    int    `json:"done"`
	Total   int    `json:"total"`
}

// SecretRevealResponse Secret 的明文（已 base64 解码；非 UTF-8 的值以 base64 返回并在 Binary 中列出键）。
type SecretRevealResponse struct {
	Data   map[string]string `json:"data"`
	Binary []string          `json:"binary,omitempty"`
}
