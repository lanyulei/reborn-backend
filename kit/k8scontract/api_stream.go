package k8scontract

import "time"

// 本文件：SSE 流的请求与事件载荷（StreamWatch / StreamPodLog / StreamWorkloadLog / StreamDrain）及日志限制。

// ---- 流 ----

// StreamEnd 流正常结束时的最后一个事件。
type StreamEnd struct {
	// Reason max_duration（到达单连接时长上限，客户端应续接）/ completed / error。
	Reason  string `json:"reason"`
	Message string `json:"message,omitempty"`
}

// 流结束原因。
const (
	EndMaxDuration = "max_duration"
	EndCompleted   = "completed"
	EndError       = "error"
)

// WatchRequest 订阅某类资源的变更（仅走缓存的资源）。
type WatchRequest struct {
	Group     string `json:"group"`
	Version   string `json:"version"`
	Resource  string `json:"resource"`
	Namespace string `json:"namespace,omitempty"`
}

// WatchEvent 变更通知：不含对象内容，前端收到后重新请求当前页。
type WatchEvent struct {
	Count int `json:"count"`
}

// PodLogRequest Pod 实时日志。
type PodLogRequest struct {
	Namespace string `json:"namespace"`
	Pod       string `json:"pod"`
	Container string `json:"container,omitempty"`
	Previous  bool   `json:"previous,omitempty"`
	// TailLines 起始回看行数，缺省 DefaultTailLines，上限 MaxTailLines。
	TailLines    int64 `json:"tailLines,omitempty"`
	SinceSeconds int64 `json:"sinceSeconds,omitempty"`
	// Follow 是否持续跟随；false = 读完现有内容即结束（下载用）。
	Follow bool `json:"follow"`
	// Keyword 服务端关键字过滤（包含匹配）。
	Keyword string `json:"keyword,omitempty"`
	// Cursor 续接游标：上一次收到的最后一个 log 事件的 id。
	Cursor string `json:"cursor,omitempty"`
}

// WorkloadLogRequest 工作负载级日志：同时跟随其下的多个 Pod（至多 MaxWorkloadLogPods 个）。
type WorkloadLogRequest struct {
	Ref          Ref    `json:"ref"`
	Container    string `json:"container,omitempty"`
	TailLines    int64  `json:"tailLines,omitempty"`
	SinceSeconds int64  `json:"sinceSeconds,omitempty"`
	Keyword      string `json:"keyword,omitempty"`
	// Cursors Pod 名 → 续接游标。
	Cursors map[string]string `json:"cursors,omitempty"`
}

// 日志限制。
const (
	DefaultTailLines   = 500
	MaxTailLines       = 5000
	MaxLogLineBytes    = 16 << 10
	MaxWorkloadLogPods = 20
	MaxLogStreams      = 10 // 每用户并发日志流
	MaxExecSessions    = 5  // 每用户并发终端会话
)

// LogLine 一行日志。
type LogLine struct {
	// Pod / Container 工作负载级日志时标明来源。
	Pod       string    `json:"pod,omitempty"`
	Container string    `json:"container,omitempty"`
	Time      time.Time `json:"time"`
	Text      string    `json:"text"`
	// Truncated 该行超过 MaxLogLineBytes 被截断。
	Truncated bool `json:"truncated,omitempty"`
}

// LogPods 工作负载级日志实际跟随的 Pod（pods 事件）。
type LogPods struct {
	Pods []string `json:"pods"`
	// Omitted 因超过上限未跟随的 Pod 数。
	Omitted int `json:"omitted"`
}
