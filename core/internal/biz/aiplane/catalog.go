package aiplane

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"slices"

	"github.com/lanyulei/reborn/backend/kit/aicontract"
)

// Catalog 工具目录：core 从可授权接口的 proto 描述符生成（service/aiplane），经 tool-catalog 内部接口下发给数据面，
// 也用于计算每次对话的可用工具清单、判定委托令牌能调哪些接口。Version 是内容的 SHA-256 前缀（ETag）。
type Catalog struct {
	tools   []aicontract.ToolSpec
	version string
	raw     []byte
	byName  map[string]int
	byOp    map[string]int
	byCode  map[string]int
	modules []string
}

// NewCatalog 由工具清单构造目录（按名字排序后编码，版本只随内容变）。
func NewCatalog(tools []aicontract.ToolSpec) (*Catalog, error) {
	tools = slices.Clone(tools)
	slices.SortFunc(tools, func(a, b aicontract.ToolSpec) int {
		if a.Name < b.Name {
			return -1
		}
		if a.Name > b.Name {
			return 1
		}
		return 0
	})
	c := &Catalog{tools: tools, byName: make(map[string]int, len(tools)), byOp: make(map[string]int, len(tools)), byCode: make(map[string]int, len(tools))}
	for i, t := range tools {
		if t.Name == "" || t.Operation == "" || t.Code == "" {
			return nil, fmt.Errorf("aiplane: tool %q is missing name, operation or code", t.Name)
		}
		if _, dup := c.byName[t.Name]; dup {
			return nil, fmt.Errorf("aiplane: duplicate tool name %q", t.Name)
		}
		c.byName[t.Name], c.byOp[t.Operation], c.byCode[t.Code] = i, i, i
		if !slices.Contains(c.modules, t.Module) {
			c.modules = append(c.modules, t.Module)
		}
	}
	body, err := json.Marshal(tools)
	if err != nil {
		return nil, err
	}
	sum := sha256.Sum256(body)
	c.version = hex.EncodeToString(sum[:8])
	c.raw, err = json.Marshal(aicontract.ToolCatalog{Version: c.version, Tools: tools})
	if err != nil {
		return nil, err
	}
	return c, nil
}

// Version 目录版本。
func (c *Catalog) Version() string { return c.version }

// JSON 下发给数据面的编码（aicontract.ToolCatalog）。
func (c *Catalog) JSON() []byte { return c.raw }

// Tools 全部工具（只读视图）。
func (c *Catalog) Tools() []aicontract.ToolSpec { return c.tools }

// Len 工具数。
func (c *Catalog) Len() int { return len(c.tools) }

// Find 按工具名查找；未命中返回 nil。
func (c *Catalog) Find(name string) *aicontract.ToolSpec {
	if i, ok := c.byName[name]; ok {
		return &c.tools[i]
	}
	return nil
}

// HasOperation 该 proto full method 是否在目录里（委托令牌只放行目录内的操作）。
func (c *Catalog) HasOperation(operation string) bool {
	_, ok := c.byOp[operation]
	return ok
}

// HasTool 该工具名是否在目录里（技能声明的建议工具据此校验）。
func (c *Catalog) HasTool(name string) bool {
	_, ok := c.byName[name]
	return ok
}

// NamesForCodes 把用户的有效授权操作 code 换成目录内的工具名（授权 ∩ 目录），按目录顺序。
func (c *Catalog) NamesForCodes(codes []string) []string {
	if len(codes) == 0 {
		return []string{}
	}
	idx := make([]int, 0, len(codes))
	for _, code := range codes {
		if i, ok := c.byCode[code]; ok {
			idx = append(idx, i)
		}
	}
	slices.Sort(idx)
	idx = slices.Compact(idx)
	out := make([]string, 0, len(idx))
	for _, i := range idx {
		out = append(out, c.tools[i].Name)
	}
	return out
}
