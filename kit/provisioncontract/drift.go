package provisioncontract

import (
	"bytes"
	"encoding/json"
	"fmt"
	"regexp"
	"slices"
	"strings"
)

// 本文件是带外变更（漂移）一侧的契约：漂移项、三种处理、豁免、运行的触发来源、云操作审计事件的归类。
// core、引擎、节点三方引用；字面量只在这里出现一次。

// 漂移项的种类（provision_drift.kind）。
const (
	DriftAttribute     = "attribute"      // 只读核对读到的差异：实际与状态不一致（含资源被带外删除）
	DriftExternalWrite = "external_write" // 云操作审计日志里，受管资源上非平台身份的写操作
	DriftOrphan        = "orphan"         // 孤儿资源：云上存在、与栈有关、但不在状态里
)

// ValidDriftKind 报告漂移项种类是否受支持。
func ValidDriftKind(k string) bool {
	return k == DriftAttribute || k == DriftExternalWrite || k == DriftOrphan
}

// 漂移项的发现来源（provision_drift.source）。
const (
	DriftFromCheck = "check" // 只读核对（人工、定时、事件触发、计划前、执行前）
	DriftFromAudit = "audit" // 云操作审计日志
	DriftFromCMDB  = "cmdb"  // 资源管理的云采集（带栈标签而不在状态里的资源）
)

// 漂移项的确定程度（provision_drift.certainty）。
const (
	// CertaintyConfirmed 确认：有核对结果或审计事件作证。未处理的确认项使栈保持「漂移待处理」。
	CertaintyConfirmed = "confirmed"
	// CertaintySuspected 疑似：只凭标签发现（标签可能被复制到与平台无关的资源上）。只提示，不锁定栈。
	CertaintySuspected = "suspected"
)

// 漂移项的状态（provision_drift.status）。
const (
	DriftOpen     = "open"     // 待处理
	DriftResolved = "resolved" // 已处理：采纳或回滚之后不再有差异
	DriftWaived   = "waived"   // 已豁免：该属性登记为允许带外修改
	DriftClosed   = "closed"   // 已关闭：人确认已在平台之外处理
	DriftCleared  = "cleared"  // 已消失：之后的核对不再读到这条差异（没有人处理）
)

// 漂移的处理方式（provision_drift_resolution.kind / provision_drift.resolution）。
const (
	ResolveAdopt  = "adopt"  // 采纳：状态跟随实际（可同时指定一个声明已跟上实际的修订）
	ResolveRevert = "revert" // 回滚：生成并执行一次计划，让实际回到声明
	ResolveWaive  = "waive"  // 豁免：把属性登记为允许带外修改，之后不再比较
	ResolveClose  = "close"  // 关闭：外部写操作、孤儿资源由人在平台之外处理后确认
)

// ValidResolveKind 报告处理方式是否受支持。
func ValidResolveKind(k string) bool {
	return k == ResolveAdopt || k == ResolveRevert || k == ResolveWaive || k == ResolveClose
}

// 处理申请的状态（provision_drift_resolution.status）。
const (
	ResolutionPending  = "pending"  // 待审批
	ResolutionApproved = "approved" // 已批准，等待执行（提交状态同步 / 核对）
	ResolutionRunning  = "running"  // 执行中：对应的运行或计划尚未结束
	ResolutionDone     = "done"     // 已完成
	ResolutionFailed   = "failed"   // 执行失败（原因见 fail_reason）；栈保持原状，可重新申请
	ResolutionRejected = "rejected" // 已驳回 / 已取消
)

// ResolutionOpen 报告处理申请是否尚未了结。
func ResolutionOpen(status string) bool {
	return status == ResolutionPending || status == ResolutionApproved || status == ResolutionRunning
}

// 运行的触发来源（provision_run.trigger）。
const (
	TriggerManual     = "manual"     // 人提交
	TriggerSchedule   = "schedule"   // 定时核对
	TriggerEvent      = "event"      // 事件触发的核对（云采集发现受管资源变化、审计日志里的自动化身份写操作）
	TriggerResolution = "resolution" // 漂移处理引出的运行
	TriggerLaunch     = "launch"     // 已批准的计划派发出的执行
	TriggerTicket     = "ticket"     // 工单「提交资源编排」引出的运行
	TriggerTransfer   = "transfer"   // 栈的拆分 / 合并引出的运行（平台自动批准并推进）
	TriggerConfirm    = "confirm"    // 导入 / 移出执行后的确认计划（必须没有变更）
	TriggerDetach     = "detach"     // 迁出平台
)

// ---------------------------------------------------------------------------
// 豁免
// ---------------------------------------------------------------------------

const (
	// MaxWaivers 一个栈至多登记的豁免条数；MaxWaiverAttributes 一条豁免至多列出的属性数。
	MaxWaivers          = 64
	MaxWaiverAttributes = 32
)

// Waiver 一条豁免：根模块里某个资源的若干顶层属性允许带外修改。节点据此生成覆盖文件
// （lifecycle.ignore_changes），并在只读核对的结果里忽略只涉及这些属性的差异。
type Waiver struct {
	// Address 资源的地址「类型.名称」：只支持根模块里的资源，不带实例下标（对该资源的全部实例生效）。
	Address string `json:"address"`
	// Attributes 允许带外修改的顶层属性名，升序去重。
	Attributes []string `json:"attributes"`
}

var (
	waiverAddressPattern   = regexp.MustCompile(`^[a-z][a-z0-9_]{0,127}\.[A-Za-z_][A-Za-z0-9_-]{0,127}$`)
	waiverAttributePattern = regexp.MustCompile(`^[a-z][a-z0-9_]{0,127}$`)
)

// Normalize 校验并规范化一条豁免（属性升序去重）。地址与属性名只允许标识符字符：它们会被原样写进节点生成的
// 配置文件，不接受任何其它字符。
func (w *Waiver) Normalize() error {
	if !waiverAddressPattern.MatchString(w.Address) {
		return fmt.Errorf("waiver address %q must be a root-module resource like type.name", w.Address)
	}
	if len(w.Attributes) == 0 || len(w.Attributes) > MaxWaiverAttributes {
		return fmt.Errorf("waiver for %s must list 1 to %d attributes", w.Address, MaxWaiverAttributes)
	}
	for _, a := range w.Attributes {
		if !waiverAttributePattern.MatchString(a) {
			return fmt.Errorf("waiver attribute %q of %s is not a plain attribute name", a, w.Address)
		}
	}
	attrs := slices.Clone(w.Attributes)
	slices.Sort(attrs)
	w.Attributes = slices.Compact(attrs)
	return nil
}

// NormalizeWaivers 校验并规范化一组豁免：按地址升序，同一地址至多一条，条数不超过 MaxWaivers。
func NormalizeWaivers(ws []Waiver) ([]Waiver, error) {
	if len(ws) > MaxWaivers {
		return nil, fmt.Errorf("at most %d waivers per stack", MaxWaivers)
	}
	out := slices.Clone(ws)
	for i := range out {
		if err := out[i].Normalize(); err != nil {
			return nil, err
		}
	}
	slices.SortFunc(out, func(a, b Waiver) int { return strings.Compare(a.Address, b.Address) })
	for i := 1; i < len(out); i++ {
		if out[i].Address == out[i-1].Address {
			return nil, fmt.Errorf("duplicate waiver for %s", out[i].Address)
		}
	}
	return out, nil
}

// WaiverAddress 由资源实例的完整地址得出可以登记豁免的资源地址：去掉实例下标。模块里的资源、数据源不支持豁免
// （覆盖文件只能改根模块里的资源块），ok 为假。
func WaiverAddress(instance string) (addr string, ok bool) {
	if strings.HasPrefix(instance, "module.") || strings.HasPrefix(instance, "data.") {
		return "", false
	}
	if i := strings.IndexByte(instance, '['); i >= 0 {
		instance = instance[:i]
	}
	if !waiverAddressPattern.MatchString(instance) {
		return "", false
	}
	return instance, true
}

// ChangedAttributes 变化前后两个属性对象里取值不同的顶层属性名（升序）。任何一边不是 JSON 对象（资源被删除、
// 新出现）时返回 nil：那不是属性级的差异。
func ChangedAttributes(before, after json.RawMessage) []string {
	var b, a map[string]json.RawMessage
	if json.Unmarshal(before, &b) != nil || json.Unmarshal(after, &a) != nil || b == nil || a == nil {
		return nil
	}
	var out []string
	for k, bv := range b {
		if av, ok := a[k]; !ok || !jsonEqual(bv, av) {
			out = append(out, k)
		}
	}
	for k := range a {
		if _, ok := b[k]; !ok {
			out = append(out, k)
		}
	}
	slices.Sort(out)
	return out
}

// jsonEqual 两段 JSON 的取值是否相同（忽略空白与对象键的顺序）。数字按原文比较，不经浮点数：超出浮点精度的
// 大数差一位也算不同。
func jsonEqual(x, y json.RawMessage) bool {
	if bytes.Equal(bytes.TrimSpace(x), bytes.TrimSpace(y)) {
		return true
	}
	xb, err1 := canonicalJSON(x)
	yb, err2 := canonicalJSON(y)
	return err1 == nil && err2 == nil && bytes.Equal(xb, yb)
}

// ApplyWaivers 从只读核对读到的差异里去掉已豁免的部分：一个资源的差异只涉及已豁免的属性时整条去掉。
// 资源被删除、新出现、只改地址的差异不受豁免影响。返回新的变更集，不改入参。
func ApplyWaivers(drift *ChangeSet, waivers []Waiver) *ChangeSet {
	if drift == nil || len(drift.Resources) == 0 || len(waivers) == 0 {
		return drift
	}
	byAddr := make(map[string][]string, len(waivers))
	for _, w := range waivers {
		byAddr[w.Address] = w.Attributes
	}
	out := &ChangeSet{Outputs: drift.Outputs, Resources: make([]ResourceChange, 0, len(drift.Resources))}
	for _, rc := range drift.Resources {
		if rc.Action == ActionUpdate {
			if addr, ok := WaiverAddress(rc.Address); ok {
				changed := ChangedAttributes(rc.Before, rc.After)
				if waived := byAddr[addr]; len(changed) > 0 && len(waived) > 0 && subset(changed, waived) {
					continue
				}
			}
		}
		out.Resources = append(out.Resources, rc)
	}
	return out
}

// subset 报告升序的 a 是否全部出现在升序的 b 里。
func subset(a, b []string) bool {
	for _, x := range a {
		if _, ok := slices.BinarySearch(b, x); !ok {
			return false
		}
	}
	return true
}

// ---------------------------------------------------------------------------
// 云操作审计事件
// ---------------------------------------------------------------------------

// 审计事件里写操作身份的归类（provision_audit_event.actor_kind）。
const (
	ActorPlatform   = "platform"   // 平台自己的身份（云账号上登记的访问密钥，或平台签发的临时凭据会话）
	ActorService    = "service"    // 云厂商自身的服务身份（自动续费、系统维护、托管服务的自动调整）
	ActorAutomation = "automation" // 客户登记的自动化身份（备份、弹性伸缩、运维平台）
	ActorHuman      = "human"      // 其余一律按人工处理
)

// 审计事件的处理结论（provision_audit_event.verdict）。
const (
	AuditPending  = "pending"  // 待处理
	AuditIgnored  = "ignored"  // 不需要处理（平台身份对受管资源的写入、与任何栈无关）
	AuditDrift    = "drift"    // 已生成漂移项
	AuditChecked  = "checked"  // 已请求一次只读核对（服务身份、自动化身份）
	AuditOrphan   = "orphan"   // 已生成孤儿资源漂移项
	AuditObserved = "observed" // 平台身份的创建事件：留作孤儿资源比对，资源已在状态里
)

// AuditIdentity 云账号上登记的一个自动化身份：审计事件的身份与之相符时，只触发一次只读核对，不直接生成漂移项。
type AuditIdentity struct {
	// Match 匹配方式：principal = 身份标识（子账号 ID、角色 ID），access_key = 访问密钥 ID，name = 用户名或角色名。
	Match string `json:"match"`
	Value string `json:"value"`
	// Note 这个身份是做什么的（备份、弹性伸缩……）。
	Note string `json:"note,omitempty"`
}

// 自动化身份的匹配方式。
const (
	IdentityPrincipal = "principal"
	IdentityAccessKey = "access_key"
	IdentityName      = "name"
)

// MaxAuditIdentities 一个云账号至多登记的自动化身份数。
const MaxAuditIdentities = 50

// NormalizeAuditIdentities 校验一组自动化身份：匹配方式合法、取值非空且不超过 128 字符、不重复。
func NormalizeAuditIdentities(ids []AuditIdentity) ([]AuditIdentity, error) {
	if len(ids) > MaxAuditIdentities {
		return nil, fmt.Errorf("at most %d automation identities per account", MaxAuditIdentities)
	}
	out := make([]AuditIdentity, 0, len(ids))
	seen := make(map[string]struct{}, len(ids))
	for _, id := range ids {
		id.Value, id.Note = strings.TrimSpace(id.Value), strings.TrimSpace(id.Note)
		switch {
		case id.Match != IdentityPrincipal && id.Match != IdentityAccessKey && id.Match != IdentityName:
			return nil, fmt.Errorf("unknown identity match %q", id.Match)
		case id.Value == "" || len(id.Value) > 128:
			return nil, fmt.Errorf("identity value must be 1 to 128 characters")
		case len(id.Note) > 255:
			return nil, fmt.Errorf("identity note must be at most 255 characters")
		}
		key := id.Match + "\x00" + id.Value
		if _, dup := seen[key]; dup {
			return nil, fmt.Errorf("duplicate identity %s=%s", id.Match, id.Value)
		}
		seen[key] = struct{}{}
		out = append(out, id)
	}
	return out, nil
}

// AuditKind 云账号的 provider 标识对应哪家云的操作审计接口（取值同 STS*）；不支持的返回空串。
// provider 是展示用的自由标识，这里只认 OpenTofu provider 的名字与厂商的常用写法。
func AuditKind(provider string) string {
	switch provider {
	case "alicloud", "aliyun":
		return STSAliyun
	case "tencentcloud", "tencent":
		return STSTencent
	}
	return ""
}

// SensitiveText 变更集 / 差异里敏感值的替身：节点按 provider 的敏感标记与键名规则把值换成它；core 据此判断
// 一个实际值能不能写回变量（已打码的不能）。
const SensitiveText = "(sensitive)"

// MaskAccessKey 访问密钥 ID 的打码形式：只留首尾各 4 位；不足 12 位的全部打码。
func MaskAccessKey(id string) string {
	if id == "" {
		return ""
	}
	if len(id) < 12 {
		return "****"
	}
	return id[:4] + "****" + id[len(id)-4:]
}
