package k8scontract

// ---------------------------------------------------------------------------
// core → 数据面的内部接口（仅内网；每个请求带身份头，见 identity.go）
//
//   POST InternalOpPath + <op>      请求体与响应体均为 JSON（下方的 *Request / *Response）
//   POST InternalStreamPath + <op>  请求体为 JSON，响应为 SSE（事件见各流的说明）
//   GET  InternalExecPath           WebSocket；查询参数 params = base64url(JSON ExecParams)
//
// 除 OpClusterTest / OpClusterCheck 外都要带 ClusterHeader。失败时响应体为 ErrorBody，HTTP 状态码 = ErrorBody.Code。
// JSON 字段一律小驼峰：core 把响应体原样透传给浏览器。
// ---------------------------------------------------------------------------
//
// 本包的接口定义按组拆分在以下文件（同一 package，仅为阅读方便）：
//   api.go          路径、操作名、流名、SSE 事件名、错误体与错误原因、Empty / Ref / ObjectRequest
//   api_cluster.go  集群接入与资源目录（OpClusterTest / OpClusterCheck / OpAPIResources / OpNamespaces）
//   api_list.go     资源列表（OpList）及筛选键、列类型、统一状态
//   api_object.go   单个对象读取、事件与变更（OpGet / OpEvents / OpPreview / OpApply / OpDelete / OpManifest*）
//   api_action.go   快捷操作（OpScale / OpRestart / OpSetImage / OpRevisions / OpRollback / OpPause / OpCron* / OpPod* / OpNode* / OpSecretReveal）
//   api_stream.go   SSE 流（StreamWatch / StreamPodLog / StreamWorkloadLog / StreamDrain）及日志限制
//   api_exec.go     终端（InternalExecPath）的参数、帧格式、会话状态与限制
//   api_notify.go   集群连通性通知
//   rollout.go      渐进式发布（Argo Rollouts：GVRRollout / OpRolloutStatus / OpRolloutAction）

// 内部接口路径。
const (
	InternalOpPath     = "/internal/v1/op/"
	InternalStreamPath = "/internal/v1/stream/"
	InternalExecPath   = "/internal/v1/exec"
)

// 操作名（InternalOpPath 之后的路径段）。
const (
	OpClusterTest     = "cluster-test"       // ClusterTestRequest → ClusterTestResponse
	OpClusterCheck    = "cluster-check"      // ClusterCheckRequest → ClusterTestResponse（已保存集群，走实际接入路径）
	OpAPIResources    = "api-resources"      // APIResourcesRequest → APIResourcesResponse
	OpNamespaces      = "namespaces"         // Empty → NamespacesResponse
	OpList            = "list"               // ListRequest → ListResponse
	OpGet             = "get"                // ObjectRequest → ObjectResponse
	OpEvents          = "events"             // ObjectRequest → EventsResponse
	OpPreview         = "preview"            // ApplyRequest → PreviewResponse
	OpApply           = "apply"              // ApplyRequest → ApplyResponse
	OpDelete          = "delete"             // DeleteRequest → Empty
	OpManifestPreview = "manifest-preview"   // ManifestRequest → ManifestResponse
	OpManifestApply   = "manifest-apply"     // ManifestRequest → ManifestResponse
	OpScale           = "scale"              // ScaleRequest → Empty
	OpRestart         = "restart"            // ObjectRequest → Empty
	OpSetImage        = "set-image"          // SetImageRequest → Empty
	OpRevisions       = "revisions"          // ObjectRequest → RevisionsResponse
	OpRollback        = "rollback"           // RollbackRequest → Empty
	OpPause           = "pause"              // PauseRequest → Empty
	OpCronTrigger     = "cronjob-trigger"    // ObjectRequest → ApplyResponse（新建的 Job）
	OpCronSuspend     = "cronjob-suspend"    // SuspendRequest → Empty
	OpPodEvict        = "pod-evict"          // ObjectRequest → Empty
	OpPodResize       = "pod-resize"         // ResizeRequest → Empty
	OpNodeCordon      = "node-cordon"        // CordonRequest → Empty
	OpDrainPreview    = "node-drain-preview" // DrainRequest → DrainPreviewResponse
	OpSecretReveal    = "secret-reveal"      // ObjectRequest → SecretRevealResponse
)

// 流名（InternalStreamPath 之后的路径段）。
const (
	// StreamWatch WatchRequest。事件 change：data = WatchEvent（不含对象内容，合并为至多每秒一条）。
	StreamWatch = "watch"
	// StreamPodLog PodLogRequest。事件 log：id = 行游标，data = LogLine；事件 end：data = StreamEnd。
	StreamPodLog = "pod-log"
	// StreamWorkloadLog WorkloadLogRequest。事件同 StreamPodLog；另有事件 pods：data = LogPods。
	StreamWorkloadLog = "workload-log"
	// StreamDrain DrainRequest。事件 progress：data = DrainProgress；事件 end：data = StreamEnd。
	StreamDrain = "node-drain"
)

// SSE 事件名。
const (
	EventChange   = "change"
	EventLog      = "log"
	EventPods     = "pods"
	EventProgress = "progress"
	EventEnd      = "end"
	EventPing     = "ping"
)

// ErrorBody 内部接口的错误响应；core 据此构造带 reason 的业务错误。
type ErrorBody struct {
	Code    int    `json:"code"`
	Reason  string `json:"reason"`
	Message string `json:"message"`
}

// 错误原因（与 core/api/k8s/v1 的 ErrorReason 同名，由 core 的守护测试比对）。
const (
	ReasonUnspecified     = "K8S_UNSPECIFIED"
	ReasonInvalidArgument = "K8S_INVALID_ARGUMENT"    // 400
	ReasonForbidden       = "K8S_FORBIDDEN"           // 403：集群拒绝（数据范围不足）
	ReasonNotFound        = "K8S_NOT_FOUND"           // 404
	ReasonConflict        = "K8S_CONFLICT"            // 409：对象已被他人修改 / 已存在
	ReasonRejected        = "K8S_REJECTED"            // 422：集群校验或准入拒绝
	ReasonClusterNotFound = "K8S_CLUSTER_NOT_FOUND"   // 404
	ReasonClusterOffline  = "K8S_CLUSTER_UNREACHABLE" // 503：集群不可达或未通过接入自检
	ReasonNotOwner        = "K8S_NOT_OWNER"           // 421：该实例不负责此集群，core 重新选实例后重试
	ReasonCacheSyncing    = "K8S_CACHE_SYNCING"       // 503：缓存建立中，稍后重试
	ReasonUnsupported     = "K8S_UNSUPPORTED"         // 400：该资源不支持此操作
	ReasonTooManyStreams  = "K8S_TOO_MANY_STREAMS"    // 429：并发日志流 / 终端会话超限
	ReasonExecDisabled    = "K8S_EXEC_DISABLED"       // 403：该集群禁止终端
	ReasonIdentity        = "K8S_IDENTITY_INVALID"    // 401：身份头缺失、签名错误或过期
	ReasonUpstream        = "K8S_UPSTREAM_ERROR"      // 502：集群返回了未归类的错误
	ReasonPlaneDown       = "K8S_PLANE_UNAVAILABLE"   // 503：没有可用的数据面实例（仅 core 产生）

	// 集群终端启动失败的原因（随 ExecStatus.Code 给到前端，用来给出对应的处理提示）。
	ReasonShellImage       = "K8S_SHELL_IMAGE_PULL"           // 422：集群拉不到工具镜像
	ReasonShellStart       = "K8S_SHELL_START_FAILED"         // 502：工具容器组没能创建或启动
	ReasonShellUnreachable = "K8S_SHELL_PLATFORM_UNREACHABLE" // 502：工具容器组连不到平台地址
)

// Empty 空请求 / 空响应。
type Empty struct{}

// Ref 定位一个资源对象。集群级资源 Namespace 为空；核心组 Group 为空。
type Ref struct {
	Group     string `json:"group"`
	Version   string `json:"version"`
	Resource  string `json:"resource"`
	Namespace string `json:"namespace,omitempty"`
	Name      string `json:"name,omitempty"`
}

// ObjectRequest 针对单个对象的请求。
type ObjectRequest struct {
	Ref Ref `json:"ref"`
}
