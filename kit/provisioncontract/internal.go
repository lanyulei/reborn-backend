package provisioncontract

// ---------------------------------------------------------------------------
// core ↔ 执行引擎的内部接口（三期）
//
// 引擎此前只通过数据库与 core 协作。下面几件事必须同步问答、且只有持有主密钥的引擎做得了，所以加这一组接口：
//
//   - 候选项查询：表单里的实时候选项（可用区、规格、镜像、专有网络、子网、安全组）要用云账号的只读凭据查云，
//     凭据密文只有引擎解得开；
//   - 状态导出：状态文件只有引擎解得开，导出（迁出平台）由引擎打包；
//   - 状态迁入：上传的状态文件由引擎校验、登记谱系并写成第 1 个状态版本；
//   - 云账号连通性检查：用云账号的两组凭据各问一次云「我是谁」，凭据密文只有引擎解得开。
//
// 挂在引擎的健康检查 / 指标监听上（kit/httpx.NewPlaneServer），每个请求带 kit/planeid 的签名身份头，
// 密钥是 server.internal_key（与 core 的 provision.internal_key 同一个）。用户的鉴权、数据范围、审计都在 core：
// 引擎只认「这是 core 代某个用户来的」。
// ---------------------------------------------------------------------------

import "encoding/json"

// 内部接口的路径。
const (
	InternalPrefix = "/internal/provision/v1"
	// InternalOptionsPath 候选项查询（POST，JSON）。
	InternalOptionsPath = InternalPrefix + "/options"
	// InternalStatePath 栈的状态：GET 导出（返回 tar.gz）；POST 迁入（请求体是状态文件原文）。{id} 是栈的标识。
	InternalStatePath = InternalPrefix + "/stacks/{id}/state"
	// InternalStateInspectPath 上传状态的预检（POST，请求体是状态文件原文）：只解析、核对归属，不写入。
	InternalStateInspectPath = InternalPrefix + "/stacks/{id}/state/inspect"
	// InternalAccountVerifyPath 云账号凭据的连通性检查（POST，无请求体）。{id} 是云账号的标识。
	InternalAccountVerifyPath = InternalPrefix + "/accounts/{id}/verify"
)

// InternalService core 在身份头里登记的服务名。
const InternalService = "core"

// 限额。
const (
	// MaxOptionItems 一次候选项查询至多返回多少项。
	MaxOptionItems = 2000
	// MaxOptionText 候选项单个文本字段的字符数上限。
	MaxOptionText = 255
	// MaxExportBytes 一次导出的压缩包上限（状态至多 32MiB、模板至多 1MiB；状态与模块文本的压缩比高，留足余量）。
	MaxExportBytes = MaxStateBytes + (4 << 20)
)

// OptionsRequest 候选项查询。
type OptionsRequest struct {
	// AccountID 云账号：引擎取它的只读凭据去查。
	AccountID string `json:"account_id"`
	// Query 查询名（Options*）。
	Query string `json:"query"`
	// Region 地域（必填）：由 core 给出——栈的地域，或新建栈时表单里选的。
	Region string `json:"region"`
	// Params 查询依赖的取值：vpc（专有网络标识）、zone（可用区）。
	Params map[string]string `json:"params,omitempty"`
}

// OptionItem 一个候选项。
type OptionItem struct {
	// Value 写进变量的取值（资源的标识）。
	Value string `json:"value"`
	// Label 显示名；Detail 补充说明（规格的核数与内存、镜像的系统……）。
	Label  string `json:"label,omitempty"`
	Detail string `json:"detail,omitempty"`
}

// OptionsResponse 候选项查询的应答。
type OptionsResponse struct {
	Items []OptionItem `json:"items"`
	// FetchedAt 这份结果在引擎里缓存的时刻（Unix 秒）；同一账号、地域、查询、参数在缓存期内直接复用。
	FetchedAt int64 `json:"fetched_at,omitempty"`
}

// 一组凭据的检查结果（CredentialCheck.Status）。
const (
	// VerifyOK 云厂商认这组凭据：返回了它对应的身份。
	VerifyOK = "ok"
	// VerifyFailed 云厂商明确拒绝了这组凭据（密钥不存在、已禁用、签名不对）。
	VerifyFailed = "failed"
	// VerifyUnknown 没有得到结论：云接口暂时不可用、超时、被限流，或这组凭据解不出来。
	VerifyUnknown = "unknown"
	// VerifyUnsupported 不支持检查：云厂商不在支持之列，或这组凭据里没有那一对访问密钥变量。
	VerifyUnsupported = "unsupported"
)

// CredentialCheck 一组凭据的检查结果。
type CredentialCheck struct {
	// Status 结果（Verify*）。
	Status string `json:"status"`
	// AccountID 凭据所属的云账号（主账号）标识；Principal 凭据对应的身份（子账号 / 角色的 ARN）。只有 VerifyOK 时有。
	AccountID string `json:"account_id,omitempty"`
	Principal string `json:"principal,omitempty"`
	// Message 失败或没有结论时的说明（云返回的错误码与说明，不含凭据）。
	Message string `json:"message,omitempty"`
}

// AccountVerifyResponse 云账号连通性检查的应答：只读凭据与写凭据各查一次「当前身份」，不访问任何资源。
// 配置了临时凭据签发时，写凭据查的是换取临时凭据用的那对长期密钥，不实际扮演角色。
type AccountVerifyResponse struct {
	Read  CredentialCheck `json:"read"`
	Write CredentialCheck `json:"write"`
}

// StateResourceRef 上传的状态里的一个资源。
type StateResourceRef struct {
	Address    string `json:"address"`
	Type       string `json:"type"`
	Provider   string `json:"provider,omitempty"`
	ExternalID string `json:"external_id,omitempty"`
}

// StateInspectResponse 状态预检的应答。
type StateInspectResponse struct {
	// Serial / Lineage 状态文件自带的序号与谱系标识。
	Serial  int64  `json:"serial"`
	Lineage string `json:"lineage"`
	// Resources 状态里的资源（按地址升序）。
	Resources []StateResourceRef `json:"resources"`
	// ForeignResources 已属于别的栈的云上标识（升序）；有则不能迁入。
	ForeignResources []string `json:"foreign_resources,omitempty"`
}

// StateImportResponse 状态迁入的应答：已写成栈的第 1 个状态版本。
type StateImportResponse struct {
	VersionID     string             `json:"version_id"`
	Serial        int64              `json:"serial"`
	Lineage       string             `json:"lineage"`
	ResourceCount int32              `json:"resource_count"`
	Resources     []StateResourceRef `json:"resources"`
}

// ExportManifest 导出压缩包里的清单（manifest.json）。不含任何凭据。
type ExportManifest struct {
	// StackID / StackName / Region 栈的标识信息。
	StackID   string `json:"stack_id"`
	StackName string `json:"stack_name"`
	Region    string `json:"region"`
	// TemplateVersionLabel 导出所用的模板版本标签；RevisionSeq 修订的栈内序号。
	TemplateVersionLabel string `json:"template_version_label,omitempty"`
	RevisionSeq          int32  `json:"revision_seq"`
	// StateSerial 导出的状态版本的序号。
	StateSerial int64 `json:"state_serial"`
	// SensitiveVariables 没有导出取值的敏感变量名（要手工填进 terraform.tfvars）。
	SensitiveVariables []string `json:"sensitive_variables,omitempty"`
	// ExportedAt 导出时刻（RFC 3339）。
	ExportedAt string `json:"exported_at"`
}

// InternalError 内部接口的错误体（JSON）：引擎对 core 说明拒绝的原因，core 据此映射成对用户的错误。
type InternalError struct {
	// Reason 拒绝的原因码：not_found / denied / invalid / conflict / unavailable。
	Reason string `json:"reason"`
	// Message 说明（不含凭据与状态内容）。
	Message string `json:"message"`
}

// MarshalInternalError 编码错误体。
func MarshalInternalError(reason, message string) []byte {
	b, _ := json.Marshal(InternalError{Reason: reason, Message: message})
	return b
}

// 内部接口错误体里的原因码。
const (
	InternalReasonNotFound    = "not_found"
	InternalReasonDenied      = "denied"
	InternalReasonInvalid     = "invalid"
	InternalReasonConflict    = "conflict"
	InternalReasonUnavailable = "unavailable"
	InternalReasonTooLarge    = "too_large"
)
