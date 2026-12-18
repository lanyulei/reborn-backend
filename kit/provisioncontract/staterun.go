package provisioncontract

import (
	"encoding/json"
	"fmt"
	"regexp"
	"slices"
	"strings"
)

// ---------------------------------------------------------------------------
// 状态操作清单（三期）：存量资源导入、移出而不销毁
//
// 模板本身仍然不许写 import / removed 块（登记模板时的静态检查照旧拒绝）：这两种块改变的是「状态里有哪些资源」，
// 平台要按清单核对。清单由人在栈上登记（provision_state_op），随下一次计划下发，节点把它翻译成配置片段。
// ---------------------------------------------------------------------------

// 状态操作的种类（StateOp.Kind）。
const (
	OpImport = "import"
	OpForget = "forget"
)

// 状态操作的状态（provision_state_op.status）。
const (
	OpPending   = "pending"   // 已登记，等下一次计划带上
	OpPlanned   = "planned"   // 已进某份计划（plan_id）；计划作废 / 被拒绝时回到 pending
	OpDone      = "done"      // 计划执行成功
	OpFailed    = "failed"    // 计划里没有它（模板没声明、已在状态里……）或计划失败，原因见 fail_reason；可删除后重登记
	OpCancelled = "cancelled" // 计划执行前被取消
)

// 状态操作的来源（provision_state_op.source）。
const (
	OpSourceManual   = "manual"   // 人在栈上登记
	OpSourceOrphan   = "orphan"   // 从疑似孤儿资源的漂移项「导入到状态」
	OpSourceTransfer = "transfer" // 栈的拆分 / 合并
)

// MaxStateOps 一个栈一次计划里至多带多少条状态操作。
const MaxStateOps = 200

// StateOp 一条状态操作：导入一个存量资源，或把一个资源移出状态。
type StateOp struct {
	Kind string `json:"kind"`
	// Address 资源在栈里的地址（根模块里的实例地址，可带一层下标：alicloud_instance.web[0]）。子模块里的资源
	// 平台核对不了「模板声明了它」，不接受。
	Address string `json:"address"`
	// ExternalID 导入时资源在云上的标识；移出时为空（取状态里的）。
	ExternalID string `json:"external_id,omitempty"`
}

// ImportSpec 下发给节点的一条导入。
type ImportSpec struct {
	Address string `json:"address"`
	ID      string `json:"id"`
}

var (
	addressAtom  = `[a-z][a-z0-9_-]*(\.[a-z0-9_-]+)*`
	addressIndex = `(\[\d+\]|\["[A-Za-z0-9_./:-]*"\])?`
	// addressRe 资源实例地址的形态：类型.名称[.……]，可带一层下标（序号或字符串键）。地址会原样写进配置片段，
	// 只接受这几种字符。只认根模块里的资源。
	addressRe = regexp.MustCompile(`^` + addressAtom + addressIndex + `$`)
	// typeRe 资源类型的形态（provider 的资源类型名）。
	typeRe = regexp.MustCompile(`^[a-z][a-z0-9_]*$`)
	// idRe 云上资源标识允许的字符：不含引号、反斜杠、换行与控制字符（它也要写进配置片段）。
	idRe = regexp.MustCompile(`^[A-Za-z0-9_./:@=+,\- ]{1,512}$`)
)

// ValidResourceAddress 报告地址是否是可以写进配置片段的资源实例地址。
func ValidResourceAddress(a string) bool { return addressRe.MatchString(a) }

// ValidResourceType 报告资源类型是否形如 provider 的资源类型名。
func ValidResourceType(t string) bool { return typeRe.MatchString(t) }

// ValidExternalID 报告云上资源标识是否可以原样写进配置片段（不含控制字符与配置语法字符）。
func ValidExternalID(id string) bool { return idRe.MatchString(id) }

// outsideRootModule 报告地址是否不是根模块里的受管资源：数据源（data.<类型>.<名称>）或子模块里的资源
// （module.<名>.……）。两者都不能导入 / 移出：平台核对不了「模板声明了它」。
func outsideRootModule(a string) bool {
	first := strings.SplitN(strings.SplitN(a, "[", 2)[0], ".", 2)[0]
	return first == "data" || first == "module"
}

// NormalizeStateOps 校验并规范化一份状态操作清单：地址与标识合法、同一条清单里地址不重复、导入与移出不指向
// 同一个地址；结果按种类、地址升序。超过 MaxStateOps 条返回错误。
func NormalizeStateOps(ops []StateOp) ([]StateOp, error) {
	if len(ops) > MaxStateOps {
		return nil, fmt.Errorf("provisioncontract: at most %d state operations per plan", MaxStateOps)
	}
	out := make([]StateOp, 0, len(ops))
	seen := make(map[string]struct{}, len(ops))
	for _, op := range ops {
		op.Address, op.ExternalID = strings.TrimSpace(op.Address), strings.TrimSpace(op.ExternalID)
		switch {
		case op.Kind != OpImport && op.Kind != OpForget:
			return nil, fmt.Errorf("provisioncontract: unknown state operation %q", op.Kind)
		case !ValidResourceAddress(op.Address):
			return nil, fmt.Errorf("provisioncontract: resource address %q is not a valid instance address", op.Address)
		case outsideRootModule(op.Address):
			return nil, fmt.Errorf("provisioncontract: %q is not a managed resource of the root module", op.Address)
		case op.Kind == OpImport && !ValidExternalID(op.ExternalID):
			return nil, fmt.Errorf("provisioncontract: resource %s: the cloud id is empty or contains characters that are not allowed", op.Address)
		case op.Kind == OpForget && op.ExternalID != "":
			return nil, fmt.Errorf("provisioncontract: resource %s: forgetting takes no cloud id", op.Address)
		}
		if _, dup := seen[op.Address]; dup {
			return nil, fmt.Errorf("provisioncontract: resource %s appears twice in the state operations", op.Address)
		}
		seen[op.Address] = struct{}{}
		out = append(out, op)
	}
	sortStateOps(out)
	return out, nil
}

func sortStateOps(ops []StateOp) {
	slices.SortFunc(ops, func(a, b StateOp) int {
		if c := strings.Compare(a.Kind, b.Kind); c != 0 {
			return c
		}
		return strings.Compare(a.Address, b.Address)
	})
}

// EncodeStateOps 把清单编码成 jsonb 的落库形式（StateOp 数组）。
func EncodeStateOps(ops []StateOp) []byte {
	b, _ := json.Marshal(ops)
	return b
}

// DecodeStateOps 解码 jsonb 里的清单；解析不了返回空清单与 false。
func DecodeStateOps(raw []byte) ([]StateOp, bool) {
	if len(strings.TrimSpace(string(raw))) == 0 {
		return nil, true
	}
	var ops []StateOp
	if json.Unmarshal(raw, &ops) != nil {
		return nil, false
	}
	return ops, true
}

// SplitStateOps 把清单拆成下发给节点的两部分。
func SplitStateOps(ops []StateOp) (imports []ImportSpec, forgets []string) {
	for _, op := range ops {
		switch op.Kind {
		case OpImport:
			imports = append(imports, ImportSpec{Address: op.Address, ID: op.ExternalID})
		case OpForget:
			forgets = append(forgets, op.Address)
		}
	}
	return imports, forgets
}
