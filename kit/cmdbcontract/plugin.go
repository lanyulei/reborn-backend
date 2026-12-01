package cmdbcontract

import (
	"bytes"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"unicode/utf8"
)

// 采集器插件（kit/pluginhost 的 cmdb 分组）的调用契约。采集源的 provider 不是内置提供方时，
// 数据面把它当作插件名，以 PluginMethodDiscover 调用同名插件；请求与响应都是 JSON。
//
// 插件按页返回资源：数据面带着上一页给的 NextCursor 再次调用，直到 NextCursor 为空。
// 任何一页失败整次采集即失败（不进入对账，不会误判资源消失）。插件必须幂等：进程崩溃后整次采集会从头重来。

// PluginMethodDiscover 采集方法名。
const PluginMethodDiscover = "discover"

const (
	// PluginConfigMaxBytes 插件采集源配置（JSON 对象）的字节上限。
	PluginConfigMaxBytes = 64 << 10
	// PluginPageMaxResources 插件单页返回的资源数上限。
	PluginPageMaxResources = 5000
	// PluginExternalIDMaxLen / PluginNameMaxLen 资源的外部标识与展示名的字符数上限（与暂存表的列宽一致）。
	PluginExternalIDMaxLen = 128
	PluginNameMaxLen       = 128
	// PluginMaxAttrs / PluginMaxRelations 一条资源的属性数与关系数上限。
	PluginMaxAttrs     = 256
	PluginMaxRelations = 64
)

type (
	// PluginDiscoverRequest 采集请求。
	PluginDiscoverRequest struct {
		// SourceID / SourceName 采集源的标识与名称。
		SourceID   string `json:"source_id"`
		SourceName string `json:"source_name"`
		// Env 采集源配置的缺省环境标识，可空。
		Env string `json:"env,omitempty"`
		// Config 采集源配置（JSON 对象，结构由插件自己定义；不含凭据）。
		Config json.RawMessage `json:"config"`
		// Credential 凭据明文：只在这一次调用里传给插件，插件不得落盘或写日志。
		Credential string `json:"credential"`
		// Cursor 上一页返回的 NextCursor；第一页为空。
		Cursor string `json:"cursor,omitempty"`
	}

	// PluginResource 插件返回的一条资源（含义同数据面的归一化资源）。
	PluginResource struct {
		// ModelCode 资源类型编码；必须在该插件登记的 models 之内，否则整次采集失败。
		ModelCode string `json:"model_code"`
		// ExternalID 外部系统里的唯一标识，同一采集源内稳定不变。
		ExternalID string `json:"external_id"`
		// Name 展示名。
		Name string `json:"name"`
		// Attrs 属性：键为模型字段编码，模型未定义的键被丢弃。
		Attrs map[string]any `json:"attrs,omitempty"`
		// Relations 与同一次采集里其他资源的关系。
		Relations []StagingRelation `json:"relations,omitempty"`
	}

	// PluginDiscoverResponse 采集响应（一页）。
	PluginDiscoverResponse struct {
		// Resources 本页资源，至多 PluginPageMaxResources 条。
		Resources []PluginResource `json:"resources"`
		// NextCursor 下一页的游标；空表示采集结束。必须与本次请求的 Cursor 不同。
		NextCursor string `json:"next_cursor,omitempty"`
	}
)

// IsBuiltinProvider 报告 provider 是否是内置提供方（而不是插件名）。
func IsBuiltinProvider(provider string) bool {
	return slices.Contains(Providers(), provider)
}

// ValidatePluginConfig 校验插件采集源的配置：必须是 JSON 对象且不超过 PluginConfigMaxBytes，
// 返回去掉多余空白的规范形式。结构由插件自己解释，这里不看键。
func ValidatePluginConfig(raw []byte) ([]byte, error) {
	if len(raw) > PluginConfigMaxBytes {
		return nil, fmt.Errorf("%w: config is larger than %d bytes", ErrConfigInvalid, PluginConfigMaxBytes)
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(raw, &obj); err != nil || obj == nil {
		return nil, fmt.Errorf("%w: config must be a JSON object", ErrConfigInvalid)
	}
	var out bytes.Buffer
	if err := json.Compact(&out, raw); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrConfigInvalid, err)
	}
	return out.Bytes(), nil
}

// Validate 校验插件返回的一条资源的形状（类型是否在登记范围内由调用方另行核对）。插件的输出不可信：
// 任何一条不合格，整次采集按失败处理，而不是写进一部分。
func (r *PluginResource) Validate() error {
	switch {
	case r.ExternalID == "" || strings.TrimSpace(r.ExternalID) != r.ExternalID || utf8.RuneCountInString(r.ExternalID) > PluginExternalIDMaxLen:
		return fmt.Errorf("external_id %q must be 1-%d characters without surrounding spaces", truncateForError(r.ExternalID), PluginExternalIDMaxLen)
	case utf8.RuneCountInString(r.Name) > PluginNameMaxLen:
		return fmt.Errorf("name of %s is longer than %d characters", r.ExternalID, PluginNameMaxLen)
	case len(r.Attrs) > PluginMaxAttrs:
		return fmt.Errorf("%s has more than %d attributes", r.ExternalID, PluginMaxAttrs)
	case len(r.Relations) > PluginMaxRelations:
		return fmt.Errorf("%s has more than %d relations", r.ExternalID, PluginMaxRelations)
	}
	for _, rel := range r.Relations {
		if rel.Type == "" || rel.PeerModel == "" || rel.PeerExternalID == "" || utf8.RuneCountInString(rel.PeerExternalID) > PluginExternalIDMaxLen ||
			(rel.Direction != DirectionOutgoing && rel.Direction != DirectionIncoming) {
			return fmt.Errorf("%s has a malformed relation (type, direction outgoing / incoming, peer_model and peer_external_id are required)", r.ExternalID)
		}
	}
	return nil
}

// truncateForError 报错信息里引用插件给的字符串时截短，避免把超长内容带进运行记录。
func truncateForError(s string) string {
	const limit = 64
	if utf8.RuneCountInString(s) <= limit {
		return s
	}
	return string([]rune(s)[:limit]) + "…"
}
