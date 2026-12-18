// Package tfstate 解析执行器（OpenTofu）的状态文件（格式版本 4），取出引擎核对状态写入所需的最小信息：
// 谱系标识、执行器序号、输出值、受管资源实例的地址清单。纯函数、只依赖标准库，任何层可用。
//
// 这是引擎里唯一认识执行器状态格式的地方：契约（kit/provisioncontract）与执行器无关，换执行器时
// 换掉本包与节点里的适配器即可。
package tfstate

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
)

// FormatVersion 受支持的状态文件格式版本。
const FormatVersion = 4

// 落库列宽（core/migrations/0184：provision_stack_resource 与 provision_state_version）。
const (
	maxLineageLen    = 64
	maxAddressLen    = 512
	maxTypeLen       = 128
	maxProviderLen   = 255
	maxExternalIDLen = 512
)

// ErrMalformed 状态文件不是受支持的格式；以 %w 包装具体原因。
var ErrMalformed = errors.New("tfstate: malformed state")

// State 一份状态文件里引擎关心的内容。
type State struct {
	// Lineage 谱系标识：一个栈的状态从创建起不变。
	Lineage string
	// Serial 执行器自己的序号：每次内容变化加一。
	Serial int64
	// Outputs 输出值；敏感输出不带值。
	Outputs map[string]Output
	// Instances 受管资源实例，按地址升序，地址不重复。
	Instances []Instance
}

// Output 一个输出值。
type Output struct {
	Sensitive bool
	// Value 输出值的 JSON 原文；Sensitive 为真时为空。
	Value json.RawMessage
}

// Instance 一个受管资源实例。
type Instance struct {
	// Address 完整地址：[模块路径.]类型.名称[下标]。
	Address string
	Type    string
	// Provider provider 的来源地址（如 registry.opentofu.org/hashicorp/aws）。
	Provider string
	// ExternalID 云上的资源标识（id 属性是字符串时取它），没有则为空。
	ExternalID string
	// DependsOn 这个实例依赖的资源（状态里记下的 dependencies：不带下标的资源地址，升序去重；至多 MaxDependencies 条）。
	// 只供栈详情画依赖拓扑，不参与任何判定。
	DependsOn []string
}

// MaxDependencies 一个实例最多记下的依赖条数（超出的丢弃：拓扑图不需要更多）。
const MaxDependencies = 64

// Addresses 全部受管资源实例的地址（升序）。
func (s *State) Addresses() []string {
	out := make([]string, len(s.Instances))
	for i := range s.Instances {
		out[i] = s.Instances[i].Address
	}
	return out
}

// rawState 状态文件的线上结构（只列用到的字段）。
type rawState struct {
	Version   *int                 `json:"version"`
	Serial    *json.Number         `json:"serial"`
	Lineage   string               `json:"lineage"`
	Outputs   map[string]rawOutput `json:"outputs"`
	Resources []rawResource        `json:"resources"`
}

type rawOutput struct {
	Value     json.RawMessage `json:"value"`
	Sensitive bool            `json:"sensitive"`
}

type rawResource struct {
	Module    string        `json:"module"`
	Mode      string        `json:"mode"`
	Type      string        `json:"type"`
	Name      string        `json:"name"`
	Provider  string        `json:"provider"`
	Instances []rawInstance `json:"instances"`
}

type rawInstance struct {
	// IndexKey 没有（单实例）、数字（count）或字符串（for_each）。
	IndexKey json.RawMessage `json:"index_key"`
	// Deposed 非空 = 先建后销毁过程中被替下、等待销毁的旧对象，与当前对象同一个地址。
	Deposed    string `json:"deposed"`
	Attributes struct {
		ID json.RawMessage `json:"id"`
	} `json:"attributes"`
	// Dependencies 执行器记下的依赖（不带下标的资源地址）。
	Dependencies []string `json:"dependencies"`
}

// modeManaged 受管资源；其余（data 数据源等）不计入资源清单。
const modeManaged = "managed"

// Parse 解析状态文件。格式版本不是 4、缺谱系或序号、地址超长或不是合法 JSON 时返回包装了 ErrMalformed 的错误。
func Parse(raw []byte) (*State, error) {
	var rs rawState
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(&rs); err != nil {
		return nil, fmt.Errorf("%w: not a json object", ErrMalformed)
	}
	if dec.More() {
		return nil, fmt.Errorf("%w: trailing data", ErrMalformed)
	}
	if rs.Version == nil || *rs.Version != FormatVersion {
		return nil, fmt.Errorf("%w: unsupported format version", ErrMalformed)
	}
	if rs.Serial == nil {
		return nil, fmt.Errorf("%w: missing serial", ErrMalformed)
	}
	serial, err := rs.Serial.Int64()
	if err != nil || serial < 0 {
		return nil, fmt.Errorf("%w: invalid serial", ErrMalformed)
	}
	if rs.Lineage == "" || len(rs.Lineage) > maxLineageLen || strings.IndexByte(rs.Lineage, 0) >= 0 {
		return nil, fmt.Errorf("%w: missing or oversized lineage", ErrMalformed)
	}
	st := &State{Lineage: rs.Lineage, Serial: serial, Outputs: make(map[string]Output, len(rs.Outputs))}
	for name, o := range rs.Outputs {
		out := Output{Sensitive: o.Sensitive}
		if !o.Sensitive {
			out.Value = o.Value
		}
		st.Outputs[name] = out
	}
	// 同一地址至多一行：被替下的旧对象（deposed）与当前对象同址，当前对象的标识优先。
	index := map[string]int{}
	for i := range rs.Resources {
		r := &rs.Resources[i]
		if r.Mode != modeManaged {
			continue
		}
		if r.Type == "" || r.Name == "" {
			return nil, fmt.Errorf("%w: resource without type or name", ErrMalformed)
		}
		base := r.Type + "." + r.Name
		if r.Module != "" {
			base = r.Module + "." + base
		}
		provider := truncate(providerSource(r.Provider), maxProviderLen)
		for j := range r.Instances {
			in := &r.Instances[j]
			key, err := indexSuffix(in.IndexKey)
			if err != nil {
				return nil, err
			}
			addr := base + key
			if len(addr) > maxAddressLen || strings.IndexByte(addr, 0) >= 0 {
				return nil, fmt.Errorf("%w: resource address longer than %d bytes or contains NUL", ErrMalformed, maxAddressLen)
			}
			inst := Instance{
				Address: addr, Type: truncate(r.Type, maxTypeLen), Provider: provider,
				ExternalID: truncate(stringValue(in.Attributes.ID), maxExternalIDLen), DependsOn: dependencies(in.Dependencies),
			}
			if at, dup := index[addr]; dup {
				if in.Deposed == "" {
					st.Instances[at] = inst
				}
				continue
			}
			index[addr] = len(st.Instances)
			st.Instances = append(st.Instances, inst)
		}
	}
	sort.Slice(st.Instances, func(a, b int) bool { return st.Instances[a].Address < st.Instances[b].Address })
	return st, nil
}

// dependencies 整理一个实例的依赖清单：去掉空的、超长的、含 NUL 的与数据源（data.），升序去重，至多 MaxDependencies 条。
func dependencies(raw []string) []string {
	if len(raw) == 0 {
		return nil
	}
	out := make([]string, 0, min(len(raw), MaxDependencies))
	for _, d := range raw {
		if d == "" || len(d) > maxAddressLen || strings.IndexByte(d, 0) >= 0 || strings.HasPrefix(d, "data.") || strings.Contains(d, ".data.") {
			continue
		}
		out = append(out, d)
	}
	sort.Strings(out)
	out = slices.Compact(out)
	if len(out) > MaxDependencies {
		out = out[:MaxDependencies]
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// indexSuffix 实例下标的地址后缀：没有为空，数字为 [N]，字符串为 ["key"]（转义口径同执行器）。
func indexSuffix(raw json.RawMessage) (string, error) {
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 || bytes.Equal(raw, []byte("null")) {
		return "", nil
	}
	if raw[0] == '"' {
		var s string
		if err := json.Unmarshal(raw, &s); err != nil {
			return "", fmt.Errorf("%w: invalid index key", ErrMalformed)
		}
		return "[" + quoteKey(s) + "]", nil
	}
	var n json.Number
	if err := json.Unmarshal(raw, &n); err != nil {
		return "", fmt.Errorf("%w: invalid index key", ErrMalformed)
	}
	if _, err := n.Int64(); err != nil {
		return "", fmt.Errorf("%w: invalid index key", ErrMalformed)
	}
	return "[" + n.String() + "]", nil
}

// quoteKey 按执行器输出资源地址的口径给字符串下标加引号：转义引号、反斜杠、换行、回车、制表符，
// 以及模板起始符（${ → $${，%{ → %%{）。变更集里的地址由执行器给出，两边必须逐字节相同。
func quoteKey(s string) string {
	var b strings.Builder
	b.Grow(len(s) + 2)
	b.WriteByte('"')
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch c {
		case '\n':
			b.WriteString(`\n`)
		case '\r':
			b.WriteString(`\r`)
		case '\t':
			b.WriteString(`\t`)
		case '"':
			b.WriteString(`\"`)
		case '\\':
			b.WriteString(`\\`)
		case '$', '%':
			b.WriteByte(c)
			if i+1 < len(s) && s[i+1] == '{' {
				b.WriteByte(c)
			}
		default:
			b.WriteByte(c)
		}
	}
	b.WriteByte('"')
	return b.String()
}

// providerSource 从状态里的 provider 配置地址（如 module.a.provider["registry.opentofu.org/hashicorp/aws"].west）
// 取出来源地址；不是这种形态时原样返回。
func providerSource(s string) string {
	const open = `provider["`
	i := strings.Index(s, open)
	if i < 0 {
		return s
	}
	rest := s[i+len(open):]
	j := strings.Index(rest, `"]`)
	if j < 0 {
		return s
	}
	return rest[:j]
}

// stringValue raw 是 JSON 字符串时返回其值，否则为空。
func stringValue(raw json.RawMessage) string {
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 || raw[0] != '"' {
		return ""
	}
	var s string
	if err := json.Unmarshal(raw, &s); err != nil {
		return ""
	}
	return s
}

// truncate 去掉 NUL（数据库的文本列不接受）并按字节截断到至多 n 字节，不切坏 UTF-8。
func truncate(s string, n int) string {
	if strings.IndexByte(s, 0) >= 0 {
		s = strings.ReplaceAll(s, "\x00", "")
	}
	if len(s) <= n {
		return s
	}
	cut := n
	for cut > 0 && s[cut]&0xC0 == 0x80 {
		cut--
	}
	return s[:cut]
}
