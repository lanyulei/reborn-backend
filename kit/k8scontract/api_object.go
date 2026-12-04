package k8scontract

import "time"

// 本文件：单个对象读取、事件与变更（OpGet / OpEvents / OpPreview / OpApply / OpDelete / OpManifestPreview / OpManifestApply）。

// ---- 对象 ----

// ObjectResponse 单个对象（以用户身份直接读自集群）。Secret 的 data 已掩码。
type ObjectResponse struct {
	Kind            string `json:"kind"`
	UID             string `json:"uid"`
	ResourceVersion string `json:"resourceVersion"`
	// Object 去掉 managedFields 的对象。
	Object map[string]any `json:"object"`
	// YAML 同一对象的 YAML 文本（编辑用）。
	YAML string `json:"yaml"`
}

// Event 一条 K8s 事件。
type Event struct {
	Type      string    `json:"type"`
	Reason    string    `json:"reason"`
	Message   string    `json:"message"`
	Count     int32     `json:"count"`
	FirstTime time.Time `json:"firstTime"`
	LastTime  time.Time `json:"lastTime"`
	Source    string    `json:"source,omitempty"`
	// Object 事件关联的对象，形如 Pod/name。
	Object string `json:"object,omitempty"`
}

// EventsResponse 对象的关联事件，最近的在前，至多 200 条。
type EventsResponse struct {
	Items []Event `json:"items"`
}

// ---- 变更 ----

// ApplyRequest 创建或更新单个对象。Ref.Name 为空 = 创建（名称取自 YAML）。
// ResourceVersion 为预览时读到的版本，更新时用于乐观锁；为空则不校验。
type ApplyRequest struct {
	Ref             Ref    `json:"ref"`
	YAML            string `json:"yaml"`
	ResourceVersion string `json:"resourceVersion,omitempty"`
}

// PreviewResponse 预检结果（dryRun=All）：当前与变更后的 YAML，供前端做 Diff。
type PreviewResponse struct {
	Create          bool   `json:"create"`
	BeforeYAML      string `json:"beforeYaml"`
	AfterYAML       string `json:"afterYaml"`
	ResourceVersion string `json:"resourceVersion"`
	// Changed 变更后与当前是否有差异。
	Changed bool `json:"changed"`
}

// ApplyResponse 提交结果。
type ApplyResponse struct {
	Ref             Ref    `json:"ref"`
	Kind            string `json:"kind"`
	UID             string `json:"uid"`
	ResourceVersion string `json:"resourceVersion"`
}

// DeleteRequest 删除对象。UID 非空时作为前置条件，防止误删同名的重建对象。
type DeleteRequest struct {
	Ref Ref    `json:"ref"`
	UID string `json:"uid,omitempty"`
	// Propagation 级联策略：Foreground / Background / Orphan；空 = Background。
	Propagation string `json:"propagation,omitempty"`
}

// ManifestRequest 多文档 YAML。Namespace 为未写命名空间的对象提供缺省值。
type ManifestRequest struct {
	YAML      string `json:"yaml"`
	Namespace string `json:"namespace,omitempty"`
}

// MaxManifestDocs 多文档 YAML 的对象数上限。
const MaxManifestDocs = 50

// ManifestItem 多文档 YAML 中的一个对象的预检 / 提交结果。
type ManifestItem struct {
	Ref    Ref    `json:"ref"`
	Kind   string `json:"kind"`
	Create bool   `json:"create"`
	// Error 非空 = 该对象失败。
	Error      string `json:"error,omitempty"`
	BeforeYAML string `json:"beforeYaml,omitempty"`
	AfterYAML  string `json:"afterYaml,omitempty"`
	// Skipped 提交时因前面的对象失败而未执行。
	Skipped bool `json:"skipped,omitempty"`
}

// ManifestResponse 多文档 YAML 的结果。OK = 全部成功。
type ManifestResponse struct {
	OK    bool           `json:"ok"`
	Items []ManifestItem `json:"items"`
}
