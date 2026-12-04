package k8scontract

import "time"

// 本文件：资源列表的请求 / 响应与筛选键、列类型、统一状态常量（OpList）。

// ---- 列表 ----

// ListRequest 资源列表。Namespace 为空 = 全部命名空间（集群级资源恒为空）。
// Keyword / Filters / SortBy / Page 只对走缓存的资源有效；其余资源用 Limit(PageSize) / Continue 翻页。
type ListRequest struct {
	Group         string `json:"group"`
	Version       string `json:"version"`
	Resource      string `json:"resource"`
	Namespace     string `json:"namespace,omitempty"`
	Keyword       string `json:"keyword,omitempty"`
	LabelSelector string `json:"labelSelector,omitempty"`
	// Filters 字段筛选：键见 Filter*；值含义随键而定。
	Filters  map[string]string `json:"filters,omitempty"`
	SortBy   string            `json:"sortBy,omitempty"`
	SortDesc bool              `json:"sortDesc,omitempty"`
	Page     int               `json:"page,omitempty"`
	PageSize int               `json:"pageSize,omitempty"`
	Continue string            `json:"continue,omitempty"`
}

// 列表的字段筛选键（ListRequest.Filters）。
const (
	FilterState = "state" // 状态：State* 之一
	FilterNode  = "node"  // Pod：所在节点
	FilterOwner = "owner" // 所有者对象的 UID（如某个工作负载下的 Pod、某个 CronJob 的 Job）
)

// 列类型（Column.Type），前端据此渲染单元格。
const (
	ColText   = "text"   // 字符串
	ColNumber = "number" // 数字
	ColState  = "state"  // StateCell
	ColTime   = "time"   // RFC 3339 时间；前端显示为相对时间
	ColImages = "images" // []string
	ColLabels = "labels" // map[string]string
	ColList   = "list"   // []string
)

// 统一状态（Row.State 与 StateCell.State）。
const (
	StateOK       = "ok"       // 正常
	StatePending  = "pending"  // 进行中
	StateAbnormal = "abnormal" // 异常
	StateUnknown  = "unknown"  // 未知
	StateDone     = "done"     // 已结束（Job 完成、Pod Succeeded）
)

// Column 列定义。
type Column struct {
	Key      string `json:"key"`
	Title    string `json:"title"`
	Type     string `json:"type"`
	Sortable bool   `json:"sortable,omitempty"`
	// Priority 0 = 默认展示；>0 = 次要列，默认隐藏（同 kubectl -o wide）。
	Priority int `json:"priority,omitempty"`
}

// StateCell ColState 列的单元格。
type StateCell struct {
	State string `json:"state"`
	Text  string `json:"text"`
	// Reason 异常时的原因说明（可选）。
	Reason string `json:"reason,omitempty"`
}

// Row 列表的一行。
type Row struct {
	Namespace  string    `json:"namespace,omitempty"`
	Name       string    `json:"name"`
	UID        string    `json:"uid"`
	CreateTime time.Time `json:"createTime"`
	// State 行的整体状态（没有状态概念的资源为空）。
	State string `json:"state,omitempty"`
	// Cells 列键 → 值。
	Cells map[string]any `json:"cells"`
}

// Capabilities 该列表支持的能力。
type Capabilities struct {
	Cached  bool `json:"cached"`
	Keyword bool `json:"keyword"`
	Sort    bool `json:"sort"`
	Total   bool `json:"total"`
	Watch   bool `json:"watch"`
	// Filters 支持的字段筛选键。
	Filters []string `json:"filters,omitempty"`
}

// ListResponse 列表响应。未缓存的资源 Total 为 -1，用 Continue 翻页。
type ListResponse struct {
	Columns      []Column     `json:"columns"`
	Rows         []Row        `json:"rows"`
	Total        int64        `json:"total"`
	Continue     string       `json:"continue,omitempty"`
	Capabilities Capabilities `json:"capabilities"`
	// PartialNamespaces 请求全部命名空间但用户只有部分权限时，实际返回了数据的命名空间。
	PartialNamespaces []string `json:"partialNamespaces,omitempty"`
}
