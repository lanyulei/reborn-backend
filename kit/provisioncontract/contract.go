// Package provisioncontract 是资源编排三方——core 控制面（provision 域）、执行引擎与执行节点
// （backend/provision）——之间的数据契约：三者互不 import 业务代码，共享的只有 provision_* 表
// 「落库长什么样」（jsonb 列结构、状态字面量）、引擎与节点之间的 HTTP 协议，以及各方必须算出同一结果的
// 纯函数（变更集摘要、状态变化是否可由计划解释）。任何一方改契约必须改这里。
//
// 契约与执行器无关：这里没有任何 OpenTofu 的格式。执行器的输出由节点里的适配器翻译成本包的结构，
// 换执行器只换适配器。本包不 import 任何驱动与传输层，biz 层可用。
//
// 表结构见 core/migrations/0184_provision_init.up.sql。
package provisioncontract

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
)

// 栈的稳定状态（provision_stack.status）。「有运行在途」「有计划待审批」不是状态，分别由
// active_run_id、active_plan_id 表达，这样一次核对结束后不必记住之前是什么状态。
const (
	StackEmpty      = "empty"       // 新建，尚无状态
	StackSynced     = "synced"      // 声明、状态、实际三者一致（以最近一次执行或核对为准）
	StackPartial    = "partial"     // 上一次执行有资源失败：状态如实记录了已完成的部分，需重新计划
	StackNeedsCheck = "needs_check" // 结果未知（节点失联、灾难恢复之后）：只允许只读核对
	StackDrifted    = "drifted"     // 实际与状态不一致：只允许只读核对与「状态跟随实际」
	StackDestroyed  = "destroyed"   // 整栈已销毁，终态
)

// StackAllowsPlan 报告该状态下能否发起变更计划。
func StackAllowsPlan(status string) bool {
	return status == StackEmpty || status == StackSynced || status == StackPartial
}

// 运行类型（provision_run.kind / Task.Kind）。
const (
	RunPlan  = "plan"  // 先只读核对，无差异才生成计划；只读凭据；不写状态
	RunApply = "apply" // 执行前再核对一次，然后执行已批准的那份计划文件；写凭据
	RunCheck = "check" // 只读核对；只读凭据；不写状态
	RunSync  = "sync"  // 状态跟随实际：把实际值写进状态，不改任何云上资源；只读凭据
	// RunValidate 模板校验（三期）：不属于任何栈，不读云、不写状态；节点对模板版本的文件做 init + validate。
	RunValidate = "validate"
	// RunDetach 迁出平台（三期）：把栈内全部资源移出状态（tofu state rm），不改任何云上资源；不需要凭据。
	RunDetach = "detach"
)

// ValidRunKind 报告运行类型是否受支持。
func ValidRunKind(k string) bool {
	return k == RunPlan || k == RunApply || k == RunCheck || k == RunSync || k == RunValidate || k == RunDetach
}

// RunNeedsStack 报告该类运行是否属于某个栈（有云账号、修订、栈锁与状态序号）。只有模板校验不属于栈：
// 它挂在模板版本上（provision_run.template_version_id），不占栈、不占云账号名额。
func RunNeedsStack(kind string) bool { return kind != RunValidate }

// RunWritesCloud 报告该类运行是否会改动云上资源：只有执行类会，暂停开关也只拦它。
func RunWritesCloud(kind string) bool { return kind == RunApply }

// RunReadsCloud 报告该类运行是否会读云上的资源：计划、执行、核对、状态同步要；模板校验与迁出不读。
func RunReadsCloud(kind string) bool {
	return kind == RunPlan || kind == RunApply || kind == RunCheck || kind == RunSync
}

// RunWritesState 报告该类运行是否允许写状态；其余类型的状态写入一律拒绝。
func RunWritesState(kind string) bool {
	return kind == RunApply || kind == RunSync || kind == RunDetach
}

// 运行状态（provision_run.status）。
const (
	RunQueued    = "queued"    // 排队中
	RunRunning   = "running"   // 执行中
	RunSucceeded = "succeeded" // 成功（含「无差异」「无变更」）
	RunFailed    = "failed"    // 失败：未改动云上资源，或已如实记录到状态
	RunUnknown   = "unknown"   // 结果未知：节点失联，执行可能仍在进行
	RunCanceled  = "canceled"  // 排队期间被撤销，从未开始
)

// RunTerminal 报告运行是否已结束。
func RunTerminal(status string) bool {
	return status == RunSucceeded || status == RunFailed || status == RunUnknown || status == RunCanceled
}

// 节点上报的结束方式（FinishRequest.Outcome / provision_run.outcome）。
const (
	OutcomeOK          = "ok"          // 完成：计划已生成 / 执行成功 / 核对无差异 / 状态已同步
	OutcomeNoChanges   = "no_changes"  // 计划类：声明与实际一致，没有要做的变更
	OutcomeDrifted     = "drifted"     // 实际与状态不一致：计划类不生成计划，执行类在动手之前放弃
	OutcomeStale       = "stale"       // 执行类：计划文件或变更集摘要对不上、状态在计划之后变过；未动手
	OutcomeRejected    = "rejected"    // 静态检查不通过（本地执行类扩展点、白名单外的 provider、外部模块来源）
	OutcomeErrored     = "errored"     // 执行器报错；执行类且 Applied 为真时可能已完成一部分
	OutcomeInterrupted = "interrupted" // 被停止（紧急停止、续租失败自停、超时）；执行类可能已完成一部分
	OutcomeError       = "error"       // 未能启动（工作目录、沙箱、执行器不可用）
)

// 计划状态（provision_plan.status）。
const (
	PlanBlocked   = "blocked"    // 被计划守卫拦截，不能提交审批
	PlanPending   = "pending"    // 待审批
	PlanApproved  = "approved"   // 已批准，等待执行（含冷静期）
	PlanRejected  = "rejected"   // 审批未通过
	PlanApplying  = "applying"   // 执行中
	PlanApplied   = "applied"    // 已执行
	PlanFailed    = "failed"     // 执行失败或结果未知：计划已消耗，不能再用
	PlanVoid      = "void"       // 作废：状态或实际在计划之后变过、被撤回、恢复纪元变更
	PlanExpired   = "expired"    // 超过有效期
	PlanNoChanges = "no_changes" // 没有变更，仅留痕
)

// PlanOpen 报告计划是否仍占着栈的「当前计划」位（待审批 / 已批准 / 执行中）。
func PlanOpen(status string) bool {
	return status == PlanPending || status == PlanApproved || status == PlanApplying
}

// 销毁许可状态（provision_destroy_permit.status）。
const (
	PermitPending  = "pending"
	PermitApproved = "approved"
	PermitRejected = "rejected"
	PermitUsed     = "used"
	PermitRevoked  = "revoked"
	PermitExpired  = "expired"
)

// 未采纳状态的处理状态（provision_pending_state.status）。
const (
	PendingStateOpen      = "pending"   // 待审核
	PendingStateApproved  = "approved"  // 已批准采纳，等引擎写入为新的状态版本
	PendingStateAdopted   = "adopted"   // 已采纳
	PendingStateDiscarded = "discarded" // 已放弃
	PendingStateFailed    = "failed"    // 采纳失败（谱系或序号对不上）
)

// 状态版本恢复申请的状态（provision_state_restore.status）。
const (
	StateRestorePending  = "pending"  // 待审批
	StateRestoreApproved = "approved" // 已批准，等引擎把旧版本写成新的状态版本
	StateRestoreRestored = "restored" // 已恢复
	StateRestoreRejected = "rejected" // 已驳回 / 已取消
	StateRestoreFailed   = "failed"   // 恢复失败（原因见 fail_reason）
)

// StateRestoreOpen 报告恢复申请是否尚未了结（待审批或已批准）。
func StateRestoreOpen(status string) bool {
	return status == StateRestorePending || status == StateRestoreApproved
}

// 档位（provision_stack.tier）。
const (
	TierStandard = "standard"
	TierStrict   = "strict"
)

// 模板分层（provision_template.layer）。
const (
	LayerNetwork = "network"
	LayerData    = "data"
	LayerCompute = "compute"
	LayerOther   = "other"
)

// ValidLayer 报告分层取值是否受支持。
func ValidLayer(l string) bool {
	return l == LayerNetwork || l == LayerData || l == LayerCompute || l == LayerOther
}

// 平台保留的变量与标签。
const (
	// VarPlatformTags 平台注入的变量名（map(string)）：模板必须声明它并把它合并进每个支持标签的资源。
	VarPlatformTags = "platform_tags"
	// VarPlatformRegion 平台注入的变量名（string）：栈的地域。模板必须声明它，并用它配置 provider 的地域，
	// 这样栈上登记的地域就是资源实际所在的地域，而且建栈后改不了。
	VarPlatformRegion = "platform_region"
	// TagStack 栈标签的键，值为栈 ID。只打栈标签，不打运行标签：运行标签每次执行都变，会让全部资源
	// 每次都出现一条修改。
	TagStack = "reborn_stack"
)

// PlatformVariable 报告变量名是否由平台注入（模板必须声明、使用者不能给值、不能列进表单定义）。
func PlatformVariable(name string) bool {
	return name == VarPlatformTags || name == VarPlatformRegion
}

// 限额。
const (
	// MaxTemplateFiles 一个模板版本的文件数上限；MaxTemplateBytes 全部文件内容的字节数上限。
	MaxTemplateFiles = 200
	MaxTemplateBytes = 1 << 20
	// MaxVariables 一个模板版本的变量个数上限。
	MaxVariables = 100
	// MaxStateBytes 一份状态文件的字节数上限（未压缩）。
	MaxStateBytes = 32 << 20
	// MaxPlanFileBytes 一份计划文件的字节数上限。
	MaxPlanFileBytes = 32 << 20
	// MaxChangeSetBytes 中性变更集序列化后的字节数上限。
	MaxChangeSetBytes = 16 << 20
	// MaxLogChunkBytes 单个日志块的字节数上限；MaxLogChunks 一次上报携带的日志块数上限。
	MaxLogChunkBytes = 256 << 10
	MaxLogChunks     = 16
	// MaxLogBytes 一次运行的日志总字节数上限；超出后内容丢弃并标记截断（序号照常确认）。
	MaxLogBytes = 32 << 20
	// MaxEvents 一次上报携带的进度事件数上限。
	MaxEvents = 200
	// MaxErrorLen provision_run.error 的字符数上限。
	MaxErrorLen = 2048
)

// ---------------------------------------------------------------------------
// 模板版本的 jsonb 结构
// ---------------------------------------------------------------------------

// 变量类型（Variable.Type）。
const (
	VarString = "string"
	VarNumber = "number"
	VarBool   = "bool"
	VarList   = "list" // 字符串列表
	VarMap    = "map"  // 字符串到字符串
)

// ValidVarType 报告变量类型是否受支持。
func ValidVarType(t string) bool {
	return t == VarString || t == VarNumber || t == VarBool || t == VarList || t == VarMap
}

// Variable 模板版本里一个变量的表单定义（provision_template_version.variables 的元素）。
type Variable struct {
	// Name 变量名，与模块里声明的一致。
	Name string `json:"name"`
	Type string `json:"type"`
	// Label 展示名；Help 填写说明。
	Label string `json:"label,omitempty"`
	Help  string `json:"help,omitempty"`
	// Required 必填；Sensitive 敏感（值加密存放，计划、日志、状态展示里打码）。
	Required  bool `json:"required,omitempty"`
	Sensitive bool `json:"sensitive,omitempty"`
	// Immutable 建栈后不可修改（例如可用区这类一改就重建的变量）。
	Immutable bool `json:"immutable,omitempty"`
	// Default 缺省值（JSON 字面量）；Options 下拉候选（仅 string / number）。
	Default json.RawMessage `json:"default,omitempty"`
	Options []VarOption     `json:"options,omitempty"`
	// Group 表单里的分组名：同名的变量排在一起；空 = 不分组。
	Group string `json:"group,omitempty"`
	// ShowIf 显隐联动：被引用的变量取给定取值之一时才显示（也才要求必填）。
	ShowIf *VarCondition `json:"show_if,omitempty"`
	// Rule 取值校验（长度、格式、范围、条数）。
	Rule *VarRule `json:"rule,omitempty"`
	// OptionsSource 实时候选项：取值从栈所在云账号的云上实时查，替代静态的 Options。
	OptionsSource *VarOptionsSource `json:"options_source,omitempty"`
}

// VarOption 下拉候选项。
type VarOption struct {
	Label string          `json:"label"`
	Value json.RawMessage `json:"value"`
}

// ---------------------------------------------------------------------------
// 修订的 jsonb 结构
// ---------------------------------------------------------------------------

// ReferenceSnapshot 修订里记下的一条跨栈引用：取值时下层栈的状态序号与输出值摘要
// （provision_revision.refs 的元素）。执行前这两项与下层栈当前值不一致，计划作废。
type ReferenceSnapshot struct {
	// Variable 注入到本栈的变量名；SourceStackID 下层栈；Output 下层栈的输出名。
	Variable      string `json:"variable"`
	SourceStackID string `json:"source_stack_id"`
	Output        string `json:"output"`
	// StateSerial 取值时下层栈的状态序号；Digest 输出值（JSON）的 SHA-256。
	StateSerial int64  `json:"state_serial"`
	Digest      string `json:"digest"`
}

// StateOutput 状态里的一个输出值（provision_state_version.outputs 的值）。敏感输出不存值。
type StateOutput struct {
	Sensitive bool            `json:"sensitive,omitempty"`
	Value     json.RawMessage `json:"value,omitempty"`
}

// OutputDigest 输出值的摘要（十六进制 SHA-256），ReferenceSnapshot.Digest 的算法：先把值整理成规范 JSON
// （键有序、紧凑、数字保持原文）再取摘要，不受 jsonb 存取时空白与键序变化的影响。core 记引用快照与引擎
// 派发前核对都调用它；值为空返回错误。
func OutputDigest(value json.RawMessage) (string, error) {
	canon, err := canonicalJSON(value)
	if err != nil {
		return "", fmt.Errorf("provisioncontract: output value: %w", err)
	}
	if canon == nil {
		return "", errors.New("provisioncontract: output value is empty")
	}
	sum := sha256.Sum256(canon)
	return hex.EncodeToString(sum[:]), nil
}

// ---------------------------------------------------------------------------
// 中性变更集
// ---------------------------------------------------------------------------

// 资源动作（ResourceChange.Action）。
const (
	ActionCreate  = "create"
	ActionUpdate  = "update"
	ActionReplace = "replace" // 销毁后重建或先建后销毁，见 CreateBeforeDestroy
	ActionDelete  = "delete"
	// ActionMove 只改资源地址（模板里的 moved 声明），云上资源不动。原地址在 PreviousAddress。
	// 改地址的同时还有别的变化时，动作仍是修改 / 替换 / 销毁，PreviousAddress 一并带上。
	ActionMove = "move"
	// ActionImport 把云上已有的资源纳管进状态（存量资源导入）：只写状态，不改云上资源。
	ActionImport = "import"
	// ActionForget 把资源移出状态而不销毁：只写状态，不改云上资源。
	ActionForget = "forget"
)

// ValidAction 报告资源动作是否受支持。
func ValidAction(a string) bool {
	switch a {
	case ActionCreate, ActionUpdate, ActionReplace, ActionDelete, ActionMove, ActionImport, ActionForget:
		return true
	}
	return false
}

// ActionWritesCloud 报告该动作是否会改动云上资源（创建、修改、替换、销毁）。改地址、导入、移出只动状态。
func ActionWritesCloud(a string) bool {
	return a == ActionCreate || a == ActionUpdate || a == ActionReplace || a == ActionDelete
}

// ActionDestroys 报告该动作是否会销毁现有资源（销毁与替换）。
func ActionDestroys(a string) bool { return a == ActionDelete || a == ActionReplace }

// ChangeSet 一次计划的中性变更集：只含有变化的资源，按地址升序。
// 落库于 provision_plan.changeset / provision_run.changeset / provision_run.drift。
type ChangeSet struct {
	Resources []ResourceChange `json:"resources"`
	Outputs   []OutputChange   `json:"outputs,omitempty"`
}

// ResourceChange 一个资源实例的变化。
type ResourceChange struct {
	// Address 资源实例的完整地址（含模块前缀与下标），在一个栈内唯一。
	Address string `json:"address"`
	// Type 资源类型（如 alicloud_instance）；Provider 提供方的来源地址。
	Type     string `json:"type"`
	Provider string `json:"provider"`
	Action   string `json:"action"`
	// PreviousAddress 资源经 moved 声明改了地址时的原地址；没有改地址为空。
	PreviousAddress string `json:"previous_address,omitempty"`
	// CreateBeforeDestroy 替换时是否先建后销毁；缺省是先销毁后重建。
	CreateBeforeDestroy bool `json:"create_before_destroy,omitempty"`
	// ReplacePaths 引起替换的属性路径（点分）。
	ReplacePaths []string `json:"replace_paths,omitempty"`
	// ExternalID 云上的资源标识（变化前的 id 属性）；新建时为空。
	ExternalID string `json:"external_id,omitempty"`
	// Before / After 变化前后的属性（JSON 对象）。敏感值已由节点打码，执行后才知道的值为 null 并列在 Unknown。
	Before  json.RawMessage `json:"before,omitempty"`
	After   json.RawMessage `json:"after,omitempty"`
	Unknown []string        `json:"unknown,omitempty"`
	// ConfigKnown / Config 只在差异（只读核对读到的实际与状态的差异）里出现：节点从模板的配置里读出这个资源
	// 声明了哪些顶层属性、各由哪个变量赋值（Config 的键是属性名，值是变量名；声明了但不是整个取自一个变量——
	// 字面量、表达式、嵌套块——为空串）。只有根模块里的资源能读出来（ConfigKnown 为真）；子模块里的资源读不出
	// （变量经模块入参转手），ConfigKnown 为假、Config 为空。core 据此判断「采纳」能不能把实际值写回变量。
	ConfigKnown bool              `json:"config_known,omitempty"`
	Config      map[string]string `json:"config,omitempty"`
	// ImportDrift 只在 ActionImport 上有：导入时资源在云上的实际值与声明不一致（Before 是实际值，After 是声明值）。
	// 这样的计划由 core 的守卫拦截——先把声明改成与实际一致，再导入。
	ImportDrift bool `json:"import_drift,omitempty"`
}

// ConfigVariable 属性 attr 在模板里是否整个取自一个变量：是则返回变量名。declared 报告模板是否声明了这个属性
// （没声明的属性只存在于状态与实际里，采纳时只更新状态即可）。ConfigKnown 为假时一律 ("", false)。
func (rc *ResourceChange) ConfigVariable(attr string) (variable string, declared bool) {
	if !rc.ConfigKnown {
		return "", false
	}
	v, ok := rc.Config[attr]
	return v, ok
}

// OutputChange 一个输出值的变化。
type OutputChange struct {
	Name      string `json:"name"`
	Action    string `json:"action"`
	Sensitive bool   `json:"sensitive,omitempty"`
}

// Counts 变更集的分类计数。Import / Forget 是只动状态的动作（存量资源导入、移出而不销毁）。
type Counts struct {
	Create  int32 `json:"create"`
	Update  int32 `json:"update"`
	Replace int32 `json:"replace"`
	Delete  int32 `json:"delete"`
	Import  int32 `json:"import,omitempty"`
	Forget  int32 `json:"forget,omitempty"`
}

// Destroys 会销毁现有资源的条数（销毁 + 替换）。
func (c Counts) Destroys() int32 { return c.Delete + c.Replace }

// Total 云上有变化的资源总数（只改地址的不计）。
func (c Counts) Total() int32 { return c.Create + c.Update + c.Replace + c.Delete }

// Counts 统计各类动作的条数。只改地址（ActionMove）不改云上资源，不计入。
func (cs *ChangeSet) Counts() Counts {
	var c Counts
	if cs == nil {
		return c
	}
	for i := range cs.Resources {
		switch cs.Resources[i].Action {
		case ActionCreate:
			c.Create++
		case ActionUpdate:
			c.Update++
		case ActionReplace:
			c.Replace++
		case ActionDelete:
			c.Delete++
		case ActionImport:
			c.Import++
		case ActionForget:
			c.Forget++
		}
	}
	return c
}

// StateOnly 报告变更集是否只动状态（导入、移出、改地址），不改动任何云上资源。这样的计划执行时只读凭据就够。
func (cs *ChangeSet) StateOnly() bool {
	if cs == nil {
		return true
	}
	return !slices.ContainsFunc(cs.Resources, func(r ResourceChange) bool { return ActionWritesCloud(r.Action) })
}

// Empty 报告变更集是否没有任何资源变化。
func (cs *ChangeSet) Empty() bool { return cs == nil || len(cs.Resources) == 0 }

// Normalize 把变更集整理成规范形式：资源按地址升序、属性 JSON 重排为键有序的紧凑形式。
// 摘要与落库都以规范形式为准；动作不合法或地址重复返回错误。
func (cs *ChangeSet) Normalize() error {
	if cs == nil {
		return nil
	}
	slices.SortFunc(cs.Resources, func(a, b ResourceChange) int {
		switch {
		case a.Address < b.Address:
			return -1
		case a.Address > b.Address:
			return 1
		}
		return 0
	})
	for i := range cs.Resources {
		r := &cs.Resources[i]
		if r.Address == "" || !ValidAction(r.Action) {
			return fmt.Errorf("provisioncontract: resource %q has invalid action %q", r.Address, r.Action)
		}
		if i > 0 && cs.Resources[i-1].Address == r.Address {
			return fmt.Errorf("provisioncontract: duplicate resource address %q", r.Address)
		}
		// 只改地址必须给出原地址；原地址不能等于现地址；新建、导入、移出的资源没有原地址。
		if r.PreviousAddress == r.Address || (r.Action == ActionMove && r.PreviousAddress == "") ||
			((r.Action == ActionCreate || r.Action == ActionImport || r.Action == ActionForget) && r.PreviousAddress != "") {
			return fmt.Errorf("provisioncontract: resource %q has invalid previous address %q", r.Address, r.PreviousAddress)
		}
		// 导入没有「替换」：它只是把实际值原样记进状态（声明与实际不一致时会带未知属性，由守卫拦下）。
		if r.Action == ActionImport && len(r.ReplacePaths) > 0 {
			return fmt.Errorf("provisioncontract: imported resource %q must not carry replace paths", r.Address)
		}
		// 只有导入才标「声明与实际不一致」。
		if r.ImportDrift && r.Action != ActionImport {
			return fmt.Errorf("provisioncontract: resource %q: import drift is only meaningful for imports", r.Address)
		}
		var err error
		if r.Before, err = canonicalJSON(r.Before); err != nil {
			return fmt.Errorf("provisioncontract: resource %q before: %w", r.Address, err)
		}
		if r.After, err = canonicalJSON(r.After); err != nil {
			return fmt.Errorf("provisioncontract: resource %q after: %w", r.Address, err)
		}
		slices.Sort(r.ReplacePaths)
		slices.Sort(r.Unknown)
	}
	slices.SortFunc(cs.Outputs, func(a, b OutputChange) int {
		switch {
		case a.Name < b.Name:
			return -1
		case a.Name > b.Name:
			return 1
		}
		return 0
	})
	return nil
}

// canonicalJSON 把一段 JSON 重新编码为键有序的紧凑形式；空输入原样返回。数字保持原文，不经 float64。
func canonicalJSON(raw json.RawMessage) (json.RawMessage, error) {
	if len(bytes.TrimSpace(raw)) == 0 {
		return nil, nil
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var v any // 任意属性结构只在这里过一次，出去仍是 RawMessage
	if err := dec.Decode(&v); err != nil {
		return nil, err
	}
	if dec.More() {
		return nil, errors.New("trailing data")
	}
	return json.Marshal(v)
}

// Digest 变更集的 SHA-256（十六进制）。计划生成时与执行前各算一次，必须相同：审批人看到的就是要执行的。
// 调用前须先 Normalize。
func (cs *ChangeSet) Digest() (string, error) {
	b, err := json.Marshal(cs)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:]), nil
}

// ---------------------------------------------------------------------------
// 状态变化是否可由计划解释（状态读写的第三条不变式）
// ---------------------------------------------------------------------------

// ErrStateDelta 状态里资源集合的变化不能由本次运行解释。
var ErrStateDelta = errors.New("provisioncontract: state resource set changed in a way the run cannot explain")

// CheckStateDelta 核对一次状态写入：base 是运行开始时状态里的资源地址，next 是要写入的状态里的资源地址，
// cs 是本次运行执行的变更集（RunSync / RunDetach 传 nil）。规则：
//   - 执行类：凭空出现的资源必须是计划里新建、替换或导入的；消失的资源必须是计划里销毁、替换或移出的。
//     计划里改了地址的资源（PreviousAddress 非空）：新地址可以出现，原地址可以消失。
//     允许停在任何中间结果上（执行到一半时的快照同样满足）。
//   - 状态跟随实际：不得出现新资源；资源可以消失（云上已被带外删除）。
//   - 迁出平台：不得出现新资源；资源可以消失（这正是迁出要做的事），执行结束时状态为空。
//   - 其余类型不允许写状态。
//
// 违反时返回包装了 ErrStateDelta 的错误，并指出第一个对不上的地址。
func CheckStateDelta(kind string, base, next []string, cs *ChangeSet) error {
	if !RunWritesState(kind) {
		return fmt.Errorf("%w: run kind %q must not write state", ErrStateDelta, kind)
	}
	baseSet := make(map[string]struct{}, len(base))
	for _, a := range base {
		baseSet[a] = struct{}{}
	}
	mayAppear := map[string]struct{}{}
	mayVanish := map[string]struct{}{}
	if kind == RunApply && cs != nil {
		for i := range cs.Resources {
			r := &cs.Resources[i]
			switch r.Action {
			case ActionCreate:
				mayAppear[r.Address] = struct{}{}
			case ActionDelete:
				mayVanish[r.Address] = struct{}{}
			case ActionReplace:
				mayAppear[r.Address] = struct{}{}
				mayVanish[r.Address] = struct{}{}
			case ActionImport:
				mayAppear[r.Address] = struct{}{}
			case ActionForget:
				mayVanish[r.Address] = struct{}{}
			}
			if r.PreviousAddress != "" {
				mayAppear[r.Address] = struct{}{}
				mayVanish[r.PreviousAddress] = struct{}{}
			}
		}
	}
	nextSet := make(map[string]struct{}, len(next))
	for _, a := range next {
		nextSet[a] = struct{}{}
		if _, ok := baseSet[a]; ok {
			continue
		}
		if _, ok := mayAppear[a]; !ok {
			return fmt.Errorf("%w: %q appeared", ErrStateDelta, a)
		}
	}
	for _, a := range base {
		if _, ok := nextSet[a]; ok {
			continue
		}
		if kind == RunSync || kind == RunDetach {
			continue
		}
		if _, ok := mayVanish[a]; !ok {
			return fmt.Errorf("%w: %q vanished", ErrStateDelta, a)
		}
	}
	return nil
}

// ---------------------------------------------------------------------------
// 计划守卫的发现（provision_plan.guard）
// ---------------------------------------------------------------------------

// 发现的级别（GuardFinding.Level）。
const (
	GuardBlock    = "block"    // 拦截：计划不能提交审批
	GuardElevated = "elevated" // 升级审批：需要更高一级的第二个批准人
	GuardWarn     = "warn"     // 提示：审批页置顶显示
)

// 发现的规则（GuardFinding.Rule）。
const (
	RuleProtectedDestroy = "protected_destroy" // 受保护资源被销毁或替换，且没有与之逐项一致的销毁许可
	RuleDestroyProtect   = "destroy_protect"   // 栈开着「禁止销毁」
	RuleStackSize        = "stack_size"        // 栈的资源数超过上限
	RuleBlastRadius      = "blast_radius"      // 一次销毁或替换的资源过多
	RuleMissingTag       = "missing_tag"       // 支持标签的资源没有带栈标签
	RuleDeletionGuard    = "deletion_guard"    // 有状态资源没有开启云上的删除保护
	RuleUpgradeChanges   = "upgrade_changes"   // 模板或 provider 升级引出了资源变更
	RuleStaleReference   = "stale_reference"   // 引用的下层栈输出在计划之后变过
	RuleCascadeDelete    = "cascade_delete"    // 被销毁或替换的资源在云上有连带删除（提示，见 Cascade*）
	RuleRevertDrift      = "revert_drift"      // 回滚计划：执行后带外改动会被声明覆盖（提示）
	RuleImportMismatch   = "import_mismatch"   // 导入的资源在云上的实际值与声明不一致（拦截：先让声明与实际一致）
	RuleForgetDeclared   = "forget_declared"   // 要移出的资源模板里仍在声明，移出后下一份计划会把它重建（拦截）
	RuleImportBusy       = "import_busy"       // 要导入的资源已经属于别的栈（拦截）
	RuleNotForTicket     = "not_for_ticket"    // 计划含销毁 / 替换或需要升级审批，不能随工单审批（拦截工单这条路）
)

// 连带删除的类别（GuardFinding.Cascade 的取值）：这类资源被销毁时，云上会跟着一起没了的东西。
// 按资源类型维护的连带关系表只是提示，覆盖面不保证完整；前端按类别码给出本地化文案。
const (
	CascadeAttachedDisks = "attached_disks" // 随实例一起释放的云盘（配置为随实例释放的数据盘）
	CascadePublicIP      = "public_ip"      // 实例的公网 IP
	CascadeBackups       = "backups"        // 数据库的自动备份
	CascadeData          = "data"           // 资源里存放的数据
	CascadeObjects       = "objects"        // 对象存储桶里的全部对象
	CascadeEncryptedData = "encrypted_data" // 用这把密钥加密的数据，密钥删除后无法再解密
	CascadeListeners     = "listeners"      // 负载均衡的监听与转发规则
)

// GuardFinding 计划守卫的一条发现。
type GuardFinding struct {
	Level string `json:"level"`
	Rule  string `json:"rule"`
	// Address 涉及的资源地址；针对整个计划的发现为空。RuleCascadeDelete 时是资源类型（同类资源合并成一条）。
	Address string `json:"address,omitempty"`
	// Detail 给人看的补充（数值、属性名），不含敏感值。
	Detail string `json:"detail,omitempty"`
	// Count 该发现涉及的资源数（RuleCascadeDelete：同类资源合并成一条时是资源个数）。
	Count int32 `json:"count,omitempty"`
	// Cascade 连带删除的类别（Cascade*），只有 RuleCascadeDelete 有。
	Cascade []string `json:"cascade,omitempty"`
}

// PermitTarget 销毁许可点名的一个资源（provision_destroy_permit.targets 的元素）。
type PermitTarget struct {
	Address    string `json:"address"`
	ExternalID string `json:"external_id,omitempty"`
}

// ---------------------------------------------------------------------------
// 运行结果摘要（provision_run.result）
// ---------------------------------------------------------------------------

// 失败原因的归类（ResourceFailure.Category / RunResult.ErrorCategory）：节点把执行器与云接口的报错归成
// 这几类，页面据此给出本地化的常见原因，原文留在 message 里。
const (
	ErrCatQuota        = "quota"             // 配额不足
	ErrCatOutOfStock   = "out_of_stock"      // 库存不足
	ErrCatThrottled    = "throttling"        // 被限流，稍后重试即可
	ErrCatInvalidParam = "invalid_parameter" // 参数冲突或不合法
	ErrCatPermission   = "permission_denied" // 凭据无权限、被拒绝（含子账号未授权）
	ErrCatNotFound     = "not_found"         // 依赖的资源、镜像或可用区不存在
	ErrCatConflict     = "conflict"          // 资源状态冲突（已被占用、正在变更中）
	ErrCatTimeout      = "timeout"           // 网络超时或连接失败
)

// RunResult 运行结束后的摘要。
type RunResult struct {
	Counts Counts `json:"counts"`
	// Failures 执行中失败的资源及原因（已打码）。
	Failures []ResourceFailure `json:"failures,omitempty"`
	// Violations 静态检查不通过的原因（OutcomeRejected）。
	Violations []string `json:"violations,omitempty"`
	// ErrorCategory 整体失败原因（provision_run.error）的归类（ErrCat*）；归不进去或运行成功时为空。
	ErrorCategory string `json:"error_category,omitempty"`
	// WaiversDropped 豁免没有生效的原因（已打码）：覆盖文件通不过执行器的校验（资源或属性已不在模板里）时，节点
	// 丢弃全部豁免照常运行——宁可多报差异，也不让一条过时的豁免卡住这个栈的全部运行。空 = 豁免已生效或没有豁免。
	WaiversDropped string `json:"waivers_dropped,omitempty"`
	// Detached 迁出平台：从状态里移出了多少个资源。
	Detached int32 `json:"detached,omitempty"`
	// Diagnostics 模板校验（RunValidate）读到的诊断（错误在前），至多 MaxDiagnostics 条。
	Diagnostics []Diagnostic `json:"diagnostics,omitempty"`
	// StateAtRisk 会改状态的运行结束时，节点不能确认引擎里的状态版本就是执行器最后的状态：最终状态没被接受为
	// 状态版本（只作为未采纳状态上传、留在节点隔离目录），或执行器被强杀 / 被信号结束 / 容器客户端先退出而没有
	// 留下最终状态。为真时云上可能有不在状态里的资源：core 落账把栈置为「需要核对」而不是「部分完成」。
	// 旧节点不带它（按假处理，行为与升级前一致）。
	StateAtRisk bool `json:"state_at_risk,omitempty"`
}

// MaxDiagnostics 一次模板校验上报的诊断条数上限。
const MaxDiagnostics = 100

// Diagnostic 模板校验的一条诊断。
type Diagnostic struct {
	// Severity error 或 warning。
	Severity string `json:"severity"`
	Summary  string `json:"summary"`
	Detail   string `json:"detail,omitempty"`
	// File / Line / Column 诊断所在的位置（模块文件的相对路径；执行器整体报错时为空）。
	File   string `json:"file,omitempty"`
	Line   int32  `json:"line,omitempty"`
	Column int32  `json:"column,omitempty"`
}

// ResourceFailure 一个资源的失败原因。
type ResourceFailure struct {
	Address string `json:"address"`
	Message string `json:"message"`
	// Category 失败原因的归类（ErrCat*）；归不进去为空。
	Category string `json:"category,omitempty"`
}
