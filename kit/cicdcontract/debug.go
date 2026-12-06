package cicdcontract

import (
	"crypto/rand"
	"encoding/base64"
	"time"

	"github.com/lanyulei/reborn/backend/kit/secretbox"
)

// 本文件：调试终端（§P2「调试终端」）。失败运行的触发者可在作业失败后 DebugRetention 内进入该作业的工作区容器排查。
//
// 链路：浏览器 ──WebSocket──▶ core（/api/v1/cicd/debug?ticket=，一次性票据）──WebSocket──▶ 引擎（InternalDebugPath，
// planeid 签名身份头）◀──WebSocket── 执行节点（RunnerPathDebugAttach，Bearer 接入令牌）。引擎只做两条腿的桥接与落账
// （cicd_debug_session），会话由执行节点在作业镜像里以 docker run 起一个交互 shell、挂上保留的工作区。
//
// 帧格式与 kit/k8scontract 的 Web 终端完全一致（二进制帧，首字节类型），前端复用同一终端组件：
// 0 输入 / 1 输出 / 2 窗口大小 JSON / 3 状态 JSON / 4 心跳。这里不 import k8scontract，常量按值对齐。

// 调试终端的路径。
const (
	// RunnerPathDebugAttach 执行节点接入一条调试会话（GET → WebSocket，?session=<会话 ID>，Bearer 接入令牌）。
	RunnerPathDebugAttach = "/runner/v1/debug/attach"
	// InternalDebugPath core 接入一条调试会话（GET → WebSocket，?session=<会话 ID>，planeid 签名身份头），挂在引擎的
	// 健康检查 / 指标监听（8080）上。
	InternalDebugPath = "/internal/v1/cicd/debug"
)

// 调试会话状态（cicd_debug_session.status）。
const (
	DebugPending  int32 = 1 // 已签发，等执行节点接入
	DebugAttached int32 = 2 // 执行节点已接入（engine_addr 已登记），等 core 接入
	DebugOpen     int32 = 3 // 两条腿都在，会话进行中
	DebugClosed   int32 = 4
)

// 终端帧（与 k8scontract.Frame* 同值）。
const (
	DebugFrameInput  byte = 0
	DebugFrameOutput byte = 1
	DebugFrameResize byte = 2
	DebugFrameStatus byte = 3
	DebugFramePing   byte = 4
)

// DebugResize 窗口大小（DebugFrameResize 的载荷）。
type DebugResize struct {
	Cols uint16 `json:"cols"`
	Rows uint16 `json:"rows"`
}

// DebugStatus 会话状态通知（DebugFrameStatus 的载荷；与 k8scontract.ExecStatus 同形）。
type DebugStatus struct {
	// State ready（shell 已起，带 SessionID）/ closed。
	State     string `json:"state"`
	SessionID string `json:"sessionId,omitempty"`
	// Reason 结束原因（DebugEnd*），仅 State = closed。
	Reason  string `json:"reason,omitempty"`
	Message string `json:"message,omitempty"`
}

// 会话状态字面量与结束原因（cicd_debug_session.end_reason；与 k8s 终端同一套，前端按同一张表显示文案）。
const (
	DebugReady       = "ready"
	DebugStateClosed = "closed"

	DebugEndClientClose   = "client_close"   // 浏览器断开
	DebugEndIdleTimeout   = "idle_timeout"   // 超过 DebugIdleTimeout 没有输入输出
	DebugEndMaxDuration   = "max_duration"   // 超过 DebugMaxDuration，或工作区保留期已到
	DebugEndDetachTimeout = "detach_timeout" // 执行节点接入后 core 在 DebugAttachWait 内没有接入，或反过来
	DebugEndContainerExit = "container_exit" // shell 退出
	DebugEndShutdown      = "shutdown"       // 引擎 / 节点停机
	DebugEndError         = "error"
	// DebugEndWorkspaceGone 工作区已不在（节点重启、保留期到后已清理）。
	DebugEndWorkspaceGone = "workspace_gone"
)

// 调试终端的限制。
const (
	// DebugRetention 失败作业的工作区在执行节点上保留的时长（cicd_run_job.debug_until = finish_time + DebugRetention）。
	DebugRetention = time.Hour
	// DebugTicketTTL 一次性票据有效期。
	DebugTicketTTL = 30 * time.Second
	// DebugAttachWait 一条腿接入后等另一条腿的上限：含执行节点一个心跳周期（缺省 10s）与起容器的时间。
	DebugAttachWait = 60 * time.Second
	// DebugPendingTTL 签发后迟迟没有节点接入的会话由引擎清扫为 closed。
	DebugPendingTTL   = 2 * time.Minute
	DebugIdleTimeout  = 15 * time.Minute
	DebugMaxDuration  = time.Hour
	DebugMaxFrameSize = 64 << 10
	// DebugRecordMax 单个会话录制的输出字节上限（cicd_debug_record），超过后只记 record_truncated。
	DebugRecordMax = 4 << 20
	// DebugRecordChunk 录制分块大小。
	DebugRecordChunk = 64 << 10
	// DebugTouchInterval 引擎桥接期间回写 touch_time 的周期；touch_time 落后超过 3 个周期的会话由清扫判为引擎实例已失联。
	DebugTouchInterval = 30 * time.Second
)

// DebugSessionRef 心跳应答里待接入的调试会话。
type DebugSessionRef struct {
	ID    string `json:"id"`
	JobID string `json:"job_id"`
}

// NewDebugTicket 生成一次性票据（调试终端），返回明文与应落库的摘要（sha256 原始 32 字节）。
func NewDebugTicket() (ticket string, hash []byte, err error) {
	buf := make([]byte, 32)
	if _, err := rand.Read(buf); err != nil {
		return "", nil, err
	}
	ticket = base64.RawURLEncoding.EncodeToString(buf)
	return ticket, secretbox.HashToken(ticket), nil
}

// HashDebugTicket 票据明文 → 落库摘要。
func HashDebugTicket(ticket string) []byte { return secretbox.HashToken(ticket) }
