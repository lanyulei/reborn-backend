// Package attrs 云采集器共用的小工具：组装资源属性（空值不写）、把各家的时间写法归一成 RFC3339，
// 以及对厂商响应里类型不稳定的标量做宽松解码。
//
// 为什么空值不写：属性落库后按字段归属对账——采集器给出空串 / 0，会把同步可写（both）字段上人工补的值
// 覆盖成空；不给出这个键则保留原值。厂商没返回的属性一律不写。
package attrs

import (
	"bytes"
	"encoding/json"
	"strconv"
	"strings"
	"time"
)

// Map 一条资源的属性（采集器输出键 → 值）。
type Map map[string]any

// Str 写入非空字符串。
func (m Map) Str(key, value string) {
	if value != "" {
		m[key] = value
	}
}

// Int 写入正整数（0 与负数视为厂商没给出）。
func (m Map) Int(key string, value int) {
	if value > 0 {
		m[key] = value
	}
}

// Time 写入时间：value 按 layouts 依次尝试解析（不带时区的写法按 loc 解释），归一成 UTC 的 RFC3339；
// 解析不了或是零值时间（厂商用 0000-00-00 表示「没有」）时不写。
func (m Map) Time(key, value string, loc *time.Location, layouts ...string) {
	if t, ok := ParseTime(value, loc, layouts...); ok {
		m[key] = t.UTC().Format(time.RFC3339)
	}
}

// ParseTime 按 layouts 依次解析 value；零值时间（公元 1 年及以前）视为没有。
func ParseTime(value string, loc *time.Location, layouts ...string) (time.Time, bool) {
	value = strings.TrimSpace(value)
	if value == "" || strings.HasPrefix(value, "0000-") {
		return time.Time{}, false
	}
	if loc == nil {
		loc = time.UTC
	}
	for _, layout := range layouts {
		if t, err := time.ParseInLocation(layout, value, loc); err == nil {
			return t, t.Year() > 1
		}
	}
	return time.Time{}, false
}

// Atoi 宽松地把字符串转成整数：空串、非数字返回 0；小数取整数部分。
func Atoi(s string) int {
	s = strings.TrimSpace(s)
	if n, err := strconv.Atoi(s); err == nil {
		return n
	}
	if f, err := strconv.ParseFloat(s, 64); err == nil {
		return int(f)
	}
	return 0
}

// Int 宽松解码的整数：厂商接口对同一个数值字段有时给数字、有时给字符串（阿里云的 SDK 为此内置了模糊解码），
// 严格解码的话一个次要字段的类型出入就会让整次采集失败。数字、数字字符串都接受；null、空串、非数字得 0。
type Int int

// UnmarshalJSON implements json.Unmarshaler.
func (i *Int) UnmarshalJSON(b []byte) error {
	*i = Int(Atoi(string(bytes.Trim(bytes.TrimSpace(b), `"`))))
	return nil
}

// Bool 宽松解码的布尔：true / false、"true" / "false"、1 / 0 都接受；其余得 false。
type Bool bool

// UnmarshalJSON implements json.Unmarshaler.
func (v *Bool) UnmarshalJSON(b []byte) error {
	s := strings.ToLower(string(bytes.Trim(bytes.TrimSpace(b), `"`)))
	*v = s == "true" || s == "1"
	return nil
}

// String 宽松解码的字符串：字符串原样，数字 / 布尔取其字面，null、对象、数组得空串。
type String string

// UnmarshalJSON implements json.Unmarshaler.
func (v *String) UnmarshalJSON(b []byte) error {
	b = bytes.TrimSpace(b)
	switch {
	case len(b) == 0 || b[0] == '{' || b[0] == '[' || string(b) == "null":
		*v = ""
	case b[0] == '"':
		var s string
		if err := json.Unmarshal(b, &s); err != nil {
			return err
		}
		*v = String(s)
	default:
		*v = String(b)
	}
	return nil
}

// 云上标签的上限：超出的键 / 值截断、条目丢弃，免得异常大的标签把资源属性撑大。
const (
	maxTags     = 64
	maxTagKey   = 128
	maxTagValue = 256
)

// Tags 云资源的标签（键 → 值）。各云、各产品返回标签的形状不一：条目数组（键名 Key / Value 或 TagKey / TagValue）、
// 外面再包一层的对象（{"Tag": [...]}），或者直接是键值对象；都解成同一个 map。认不出的形状当作没有标签，
// 不让整次采集因为标签解析失败——标签只是附加信息。
type Tags map[string]string

// UnmarshalJSON implements json.Unmarshaler.
func (t *Tags) UnmarshalJSON(b []byte) error {
	*t = nil
	var items []struct {
		Key      string `json:"Key"`
		Value    String `json:"Value"`
		TagKey   string `json:"TagKey"`
		TagValue String `json:"TagValue"`
	}
	if json.Unmarshal(b, &items) == nil {
		out := make(Tags, min(len(items), maxTags))
		for _, it := range items {
			out.put(firstNonEmpty(it.Key, it.TagKey), firstNonEmpty(string(it.Value), string(it.TagValue)))
		}
		*t = out.orNil()
		return nil
	}
	var object map[string]json.RawMessage
	if json.Unmarshal(b, &object) != nil {
		return nil
	}
	// 外面包了一层：{"Tag": [...]}。
	if raw, ok := object["Tag"]; ok && len(object) == 1 && bytes.HasPrefix(bytes.TrimSpace(raw), []byte("[")) {
		return t.UnmarshalJSON(raw)
	}
	out := make(Tags, min(len(object), maxTags))
	for k, raw := range object {
		var v String
		if json.Unmarshal(raw, &v) != nil {
			continue
		}
		out.put(k, string(v))
	}
	*t = out.orNil()
	return nil
}

func (t Tags) put(key, value string) {
	// 去掉 NUL：资源管理把它存成 jsonb，jsonb 不接受 \u0000，一个脏字符会让整次对账失败。
	key, value = strings.ReplaceAll(key, "\x00", ""), strings.ReplaceAll(value, "\x00", "")
	if key == "" || len(key) > maxTagKey || len(t) >= maxTags {
		return
	}
	if len(value) > maxTagValue {
		value = strings.ToValidUTF8(value[:maxTagValue], "")
	}
	t[key] = value
}

func (t Tags) orNil() Tags {
	if len(t) == 0 {
		return nil
	}
	return t
}

// Tags 有标签时写入 key（值是键 → 值对象）；没有标签不写（字段归同步所有，缺失即清空）。
func (m Map) Tags(key string, tags Tags) {
	if len(tags) == 0 {
		return
	}
	out := make(map[string]any, len(tags))
	for k, v := range tags {
		out[k] = v
	}
	m[key] = out
}

func firstNonEmpty(a, b string) string {
	if a != "" {
		return a
	}
	return b
}
