package elasticsearch

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"slices"
	"strconv"
	"strings"

	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
)

// 翻页游标与上下文定位键。两者对调用方不透明（base64url 的 JSON），但都由客户端带回，所以解码后逐项校验形态，
// 畸形的一律 400。它们只决定「从哪一行接着取」，数据范围每次请求都重新注入，篡改游标换不来范围外的数据。

// sortKey 一行的排序键：[时间, _index, _seq_no]。
type sortKey struct {
	// T 时间排序值的十进制字符串（date 是毫秒，date_nanos 是纳秒；原样带回给 search_after，不经 float64）。
	T string `json:"t"`
	// I 所在索引（具体索引名）。
	I string `json:"i"`
	// Q _seq_no。
	Q int64 `json:"q"`
}

func (k sortKey) valid() bool {
	return validInt(k.T) && validIndexName(k.I) && k.Q >= 0
}

// values search_after 的取值。delta 加在 _seq_no 上：0 = 严格从这一行之后；∓1 = 从这一行起（含它与同键的行）。
func (k sortKey) values(delta int64) []any {
	return []any{json.Number(k.T), k.I, k.Q + delta}
}

// validInt 十进制整数（可带负号，int64 范围内）。
func validInt(s string) bool {
	if s == "" || len(s) > 20 {
		return false
	}
	_, err := strconv.ParseInt(s, 10, 64)
	return err == nil && (s[0] == '-' || s[0] >= '0' && s[0] <= '9')
}

// validIndexName 具体索引名：1–255 字节，不含通配、分隔与控制字符。
func validIndexName(s string) bool {
	if s == "" || len(s) > 255 {
		return false
	}
	for i := 0; i < len(s); i++ {
		if c := s[i]; c <= ' ' || c == 0x7f || strings.IndexByte(`*?,/\"<>|#`, c) >= 0 {
			return false
		}
	}
	return true
}

// 游标的边界。
const (
	cursorVersion = 1
	// maxSeen 游标里至多记多少个「页尾同键的行」的 _id。同键的行分布在同一索引的不同分片上，至多是主分片数。
	maxSeen = 64
	// maxDocIDBytes ES 的 _id 至多 512 字节。
	maxDocIDBytes = 512
)

// cursor 翻页游标：上一页最后一行的排序键、与它同键且已经给出的行、累计已给出的行数。
type cursor struct {
	V int `json:"v"`
	// Asc 排序方向（游标只能用在同方向的查询上）。
	Asc bool `json:"a,omitempty"`
	sortKey
	// Seen 排序键等于本键且已给出的行的 _id：下一页从本键起（含）取，再排除它们。为空 = 同键的行太多记不下，
	// 下一页严格从本键之后取（剩下的同键行会被跳过，见 nextCursor）。
	Seen []string `json:"x,omitempty"`
	// N 本次检索累计已给出的行数（对照数据源的 max_rows）。
	N int32 `json:"n"`
	// Origin 实时追踪的「起点」游标：首次轮询还没有任何行时给出，表示「还没有位置，从时间范围起点取」。
	// 它不带排序键，只能用在升序查询上。
	Origin bool `json:"o,omitempty"`
}

// originCursor 实时追踪的起点游标（见 cursor.Origin）。
func originCursor() string {
	return encodeOpaque(cursor{V: cursorVersion, Asc: true, Origin: true})
}

// decodeCursor 解码并校验游标；空串返回 nil。
func decodeCursor(s string, asc bool) (*cursor, error) {
	if s == "" {
		return nil, nil
	}
	var c cursor
	if !decodeOpaque(s, tc.MaxCursorBytes, &c) || c.V != cursorVersion {
		return nil, tc.Errorf(tc.ReasonQueryInvalid, "cursor is malformed")
	}
	if c.Origin {
		// 起点游标不带任何位置：别的字段都必须是零值。
		if !c.Asc || !asc || c.sortKey != (sortKey{}) || len(c.Seen) != 0 || c.N != 0 {
			return nil, tc.Errorf(tc.ReasonQueryInvalid, "cursor is malformed")
		}
		return &c, nil
	}
	if !c.valid() || c.N <= 0 || len(c.Seen) > maxSeen {
		return nil, tc.Errorf(tc.ReasonQueryInvalid, "cursor is malformed")
	}
	for _, id := range c.Seen {
		if id == "" || len(id) > maxDocIDBytes {
			return nil, tc.Errorf(tc.ReasonQueryInvalid, "cursor is malformed")
		}
	}
	if c.Asc != asc {
		return nil, tc.Errorf(tc.ReasonQueryInvalid, "cursor belongs to a query with the other sort direction")
	}
	return &c, nil
}

// after 游标对应的续取条件；nil 游标与起点游标 = 从头取。
func (c *cursor) after() *resume {
	if c == nil || c.Origin {
		return nil
	}
	if len(c.Seen) == 0 {
		return &resume{after: c.values(0)}
	}
	// 升序时「从本键起」= 严格大于 (T, I, Q-1)；降序时是严格小于 (T, I, Q+1)。
	delta := int64(-1)
	if !c.Asc {
		delta = 1
	}
	return &resume{after: c.values(delta), index: c.I, seen: c.Seen}
}

// resume 续取条件：search_after 的取值，以及要排除的行（索引 index 里 _id 在 seen 之内的）。
type resume struct {
	after []any
	index string
	seen  []string
}

// nextCursor 由本页的结果生成下一页的游标。keys / hits 与本页的行一一对应且非空；prev 是本页用的游标。
func nextCursor(prev *cursor, keys []sortKey, hits []hit, asc bool, total int32) string {
	last := keys[len(keys)-1]
	c := cursor{V: cursorVersion, Asc: asc, sortKey: last, N: total}
	i := len(keys) - 1
	for ; i >= 0 && keys[i] == last; i-- {
		c.Seen = append(c.Seen, hits[i].ID)
	}
	// 整页都是同一个键、而且与上一页的页尾同键：上一页记下的那几行还得继续排除。
	if i < 0 && prev != nil && !prev.Origin && prev.sortKey == last {
		c.Seen = append(c.Seen, prev.Seen...)
	}
	if len(c.Seen) <= maxSeen {
		if s := encodeOpaque(c); len(s) <= tc.MaxCursorBytes {
			return s
		}
	}
	// 同键的行多到游标记不下（一个索引有上百个主分片、且恰好在页尾并列）：退到严格续取，保证翻页一定前进，
	// 代价是这一组里还没给出的行被跳过。
	c.Seen = nil
	return encodeOpaque(c)
}

// contextKeyVersion 上下文定位键的版本。
const contextKeyVersion = 1

// sourceKeys 标识「同一来源」的标准字段：容器日志按 pod（连同它的 namespace、cluster），主机日志按 host，
// 两者都没有时按 service（与 ClickHouse 适配器一致）。
var sourceKeys = []string{tc.StdPod, tc.StdNamespace, tc.StdCluster, tc.StdHost, tc.StdService}

// contextKey 上下文定位键：锚点行的排序键与它的来源。
type contextKey struct {
	V int `json:"v"`
	sortKey
	// Source 来源：标准字段键 → 值。
	Source map[string]string `json:"s,omitempty"`
}

// sourceOf 从一行的标准字段里取来源：有 pod 用 pod + namespace + cluster（有值的那些），否则用 host，再否则用 service。
func sourceOf(std map[string]string) map[string]string {
	src := map[string]string{}
	if std[tc.StdPod] != "" {
		for _, k := range []string{tc.StdPod, tc.StdNamespace, tc.StdCluster} {
			if v := std[k]; v != "" {
				src[k] = v
			}
		}
	} else if v := std[tc.StdHost]; v != "" {
		src[tc.StdHost] = v
	} else if v := std[tc.StdService]; v != "" {
		src[tc.StdService] = v
	}
	return src
}

// encodeContextKey 生成定位键；超过长度上限（来源的值异常地长）返回空串，该行不提供上下文。
func encodeContextKey(k sortKey, std map[string]string) string {
	s := encodeOpaque(contextKey{V: contextKeyVersion, sortKey: k, Source: sourceOf(std)})
	if len(s) > tc.MaxContextKeyBytes {
		return ""
	}
	return s
}

// decodeContextKey 解码并校验定位键。
func decodeContextKey(s string) (*contextKey, error) {
	var k contextKey
	if !decodeOpaque(s, tc.MaxContextKeyBytes, &k) || k.V != contextKeyVersion || !k.valid() {
		return nil, tc.Errorf(tc.ReasonQueryInvalid, "context_key is malformed")
	}
	for name, v := range k.Source {
		if !slices.Contains(sourceKeys, name) || v == "" {
			return nil, tc.Errorf(tc.ReasonQueryInvalid, "context_key is malformed")
		}
	}
	return &k, nil
}

func encodeOpaque(v any) string {
	raw, _ := json.Marshal(v) // 只含字符串、整数与布尔，不会失败
	return base64.RawURLEncoding.EncodeToString(raw)
}

// decodeOpaque 解 base64url + JSON：不接受未知字段与尾随内容。
func decodeOpaque(s string, limit int, out any) bool {
	if s == "" || len(s) > limit {
		return false
	}
	raw, err := base64.RawURLEncoding.DecodeString(s)
	if err != nil {
		return false
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if dec.Decode(out) != nil {
		return false
	}
	return !dec.More()
}
