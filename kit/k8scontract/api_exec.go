package k8scontract

import "time"

// 本文件：终端（InternalExecPath WebSocket）的连接参数、帧格式、会话状态与限制。

// ---- 终端 ----

// 终端会话类型（k8s_exec_session.kind）。
const (
	ExecKindShell int32 = 1
	ExecKindDebug int32 = 2
)

// ExecParams 终端连接参数（k8s_exec_ticket.params；core 核销票据后传给数据面）。
type ExecParams struct {
	Namespace string `json:"namespace"`
	Pod       string `json:"pod"`
	Container string `json:"container,omitempty"`
	// SessionID 非空 = 接回已有会话（仅会话的发起用户可接回）。
	SessionID string `json:"sessionId,omitempty"`
	Kind      int32  `json:"kind,omitempty"`
	// DebugImage 调试容器（Kind = ExecKindDebug）使用的镜像；须在数据面配置的允许清单内，空 = 清单的第一个。
	DebugImage string `json:"debugImage,omitempty"`
	Cols       uint16 `json:"cols,omitempty"`
	Rows       uint16 `json:"rows,omitempty"`
}

// 终端帧：WebSocket 二进制帧，首字节为类型，其余为载荷。浏览器 ↔ core ↔ 数据面全程同一格式。
const (
	FrameInput  byte = 0 // 客户端 → 服务端：键盘输入
	FrameOutput byte = 1 // 服务端 → 客户端：终端输出
	FrameResize byte = 2 // 客户端 → 服务端：JSON ExecResize
	FrameStatus byte = 3 // 服务端 → 客户端：JSON ExecStatus
	FramePing   byte = 4 // 双向心跳，无载荷
)

// ExecResize 窗口大小。
type ExecResize struct {
	Cols uint16 `json:"cols"`
	Rows uint16 `json:"rows"`
}

// ExecStatus 会话状态通知。
type ExecStatus struct {
	// State ready（会话就绪，带 SessionID）/ resumed（已接回，随后回放缓冲）/ closed。
	State     string `json:"state"`
	SessionID string `json:"sessionId,omitempty"`
	// Reason 结束原因（ExecEnd*），仅 State = closed。
	Reason  string `json:"reason,omitempty"`
	Message string `json:"message,omitempty"`
}

// 终端会话状态与结束原因（k8s_exec_session.end_reason）。
const (
	ExecReady   = "ready"
	ExecResumed = "resumed"
	ExecClosed  = "closed"

	ExecEndClientClose   = "client_close"
	ExecEndIdleTimeout   = "idle_timeout"
	ExecEndMaxDuration   = "max_duration"
	ExecEndDetachTimeout = "detach_timeout"
	ExecEndContainerExit = "container_exit"
	ExecEndError         = "error"
	ExecEndShutdown      = "shutdown"
)

// 终端限制。
const (
	ExecDetachGrace  = 60 * time.Second // 断线后会话保留时长
	ExecIdleTimeout  = 15 * time.Minute
	ExecMaxDuration  = 8 * time.Hour
	ExecReplayBytes  = 256 << 10 // 断线期间输出的环形缓冲
	ExecTicketTTL    = 30 * time.Second
	ExecMaxFrameSize = 64 << 10
)
