package k8scontract

import "time"

// 本文件：终端（InternalExecPath WebSocket）的连接参数、帧格式、会话状态与限制。

// ---- 终端 ----

// 终端会话类型（k8s_exec_session.kind）。
const (
	ExecKindShell int32 = 1
	ExecKindDebug int32 = 2
	// ExecKindCluster 集群终端：平台在目标集群里临时起一个带 kubectl 的工具容器组并进入；里面的 kubectl 经
	// 平台的集群代理（限时 kubeconfig 同一条路径）以用户身份访问集群。
	ExecKindCluster int32 = 3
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
	// Shell 集群终端（Kind = ExecKindCluster）的启动参数。不进 JSON：它带着会话令牌，不落票据表、不进请求 URI，
	// core 在建连时生成并经 ShellSpecHeader 交给数据面。
	Shell *ClusterShell `json:"-"`
}

// ShellSpecHeader core → 数据面：集群终端的启动参数，base64url(JSON ClusterShell)。只在内部接口上使用。
const ShellSpecHeader = "X-Reborn-Shell-Spec"

// ClusterShell 集群终端的启动参数。
type ClusterShell struct {
	// Image 工具容器的镜像（须带 /bin/sh 与 kubectl，能以非 root、只读根文件系统运行）。
	Image string `json:"image"`
	// PullSecret 拉取镜像用的 Secret 名称（位于 ShellNamespace），可空。
	PullSecret string `json:"pullSecret,omitempty"`
	// Server 写进 kubeconfig 的平台集群代理地址（含集群路径）；CACert 平台证书的 CA（PEM），可空。
	Server string `json:"server"`
	CACert string `json:"caCert,omitempty"`
	// TokenID 会话令牌的 ID（记入会话记录，会话结束即失效）；Token 令牌明文。
	TokenID string `json:"tokenId"`
	Token   string `json:"token"`
	// ClusterName kubeconfig 里的集群名。
	ClusterName string `json:"clusterName"`
}

// 集群终端的工具容器组。
const (
	// ShellNamespace 工具容器组所在的命名空间（与集群内 Agent 同一个）。
	ShellNamespace = "reborn-system"
	// ShellComponentLabel / ShellComponentValue 工具容器组的标识标签。
	ShellComponentLabel = "app.kubernetes.io/component"
	ShellComponentValue = "cluster-shell"
	// ShellUserLabel 发起会话的用户 ID。
	ShellUserLabel = "reborn.io/user"
	// DefaultShellImage 未配置时的工具镜像。
	DefaultShellImage = "ghcr.io/lanyulei/reborn/k8s-shell:latest"
	// ShellTokenGrace 会话令牌比会话最长时长多出的有效期（会话结束即失效，这只是兜底的上限）。
	ShellTokenGrace = 10 * time.Minute
)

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
	// State ready（会话就绪，带 SessionID）/ resumed（已接回，随后回放缓冲）/ starting（集群终端的启动进度，
	// Reason 为阶段 ShellPhase*）/ closed。
	State     string `json:"state"`
	SessionID string `json:"sessionId,omitempty"`
	// Reason 结束原因（ExecEnd*），仅 State = closed。
	Reason  string `json:"reason,omitempty"`
	Message string `json:"message,omitempty"`
	// Code 出错结束时的错误码（Reason*），仅 State = closed 且 Reason = error。
	Code string `json:"code,omitempty"`
}

// 终端会话状态与结束原因（k8s_exec_session.end_reason）。
const (
	ExecReady   = "ready"
	ExecResumed = "resumed"
	ExecClosed  = "closed"
	// ExecStarting 集群终端启动中：工具容器组还没就绪，Reason 给出所处的阶段。
	ExecStarting = "starting"

	// 集群终端的启动阶段（ExecStatus.Reason，State = starting）。
	ShellPhaseCreating   = "creating"   // 正在创建工具容器组
	ShellPhasePulling    = "pulling"    // 正在拉取镜像
	ShellPhaseConnecting = "connecting" // 容器已运行，正在写入凭据并确认能连到平台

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
