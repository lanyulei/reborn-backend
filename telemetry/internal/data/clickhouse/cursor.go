package clickhouse

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"strconv"
	"strings"

	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
)

// 游标、行标识、上下文定位键。三者对调用方都是不透明的字符串；它们只决定「从哪儿接着取 / 取谁的上下文」，
// 不携带任何授权——数据范围每次都重新注入并复核，所以不需要签名，只需要校验形态。

// position 排序键空间里的一个位置：时间戳（Unix 纳秒）+ 行次序键。
type position struct {
	ts int64
	h  uint64
}

// cursor 翻页游标：上一页最后一行的位置。
type cursor struct {
	pos position
	// skip 位置恰好等于 pos 的行里已经给出去的行数。表里可以有完全相同的行（时间与各列都一样，次序键也就一样），
	// 下一页从 pos 起（含）取并跳过这么多行：相同的行不丢也不重。
	skip int
	// served 本次检索（含之前各页）已经给出的行数，用来在 max_rows 处截止。
	served int
}

// cursorWire 游标的线上形态（JSON 后 base64url）。数字都用字符串：纳秒与 UInt64 超出 JSON 数字的安全范围。
type cursorWire struct {
	V int    `json:"v"`
	T string `json:"t"`
	H string `json:"h"`
	S int    `json:"s"`
	N int    `json:"n"`
	// D 排序方向（a 升序 / d 降序）：游标只能接着同一方向的查询用。
	D string `json:"d"`
}

const (
	cursorVersion = 1
	// maxCursorSkip / maxCursorServed 游标里计数的上界（防伪造的游标让 OFFSET 变得离谱）。
	maxCursorSkip   = 1 << 20
	maxCursorServed = 1 << 30
)

func dirTag(asc bool) string {
	if asc {
		return "a"
	}
	return "d"
}

// encodeCursor 编码游标。
func encodeCursor(c cursor, asc bool) string {
	raw, _ := json.Marshal(cursorWire{
		V: cursorVersion, T: strconv.FormatInt(c.pos.ts, 10), H: strconv.FormatUint(c.pos.h, 10),
		S: c.skip, N: c.served, D: dirTag(asc),
	})
	return base64.RawURLEncoding.EncodeToString(raw)
}

var errBadCursor = tc.Errorf(tc.ReasonQueryInvalid, "cursor is malformed or does not belong to this query")

// decodeCursor 解码并校验游标；空串返回 nil（第一页）。
func decodeCursor(s string, asc bool) (*cursor, error) {
	if s == "" {
		return nil, nil
	}
	var w cursorWire
	if err := decodeWire(s, tc.MaxCursorBytes, &w); err != nil {
		return nil, errBadCursor
	}
	ts, err1 := strconv.ParseInt(w.T, 10, 64)
	h, err2 := strconv.ParseUint(w.H, 10, 64)
	if err1 != nil || err2 != nil || w.V != cursorVersion || ts <= 0 || w.D != dirTag(asc) ||
		w.S < 0 || w.S > maxCursorSkip || w.N < 0 || w.N > maxCursorServed {
		return nil, errBadCursor
	}
	return &cursor{pos: position{ts: ts, h: h}, skip: w.S, served: w.N}, nil
}

// decodeWire base64url → 严格的 JSON（不接受未知字段与尾随内容）。
func decodeWire(s string, limit int, out any) error {
	if len(s) > limit {
		return errBadCursor
	}
	raw, err := base64.RawURLEncoding.DecodeString(s)
	if err != nil {
		return err
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(out); err != nil {
		return err
	}
	if dec.More() {
		return errBadCursor
	}
	return nil
}

// nextCursor 一页取完后的游标。rows 是这一页给出去的行（非空），prev 是这一页用的游标（第一页为 nil）。
func nextCursor(prev *cursor, rows []position, served int) cursor {
	last := rows[len(rows)-1]
	same := 0
	for i := len(rows) - 1; i >= 0 && rows[i] == last; i-- {
		same++
	}
	// 整页都停在上一页的位置上（一大批完全相同的行）：累计跳过数。
	if same == len(rows) && prev != nil && prev.pos == last {
		same += prev.skip
	}
	return cursor{pos: last, skip: same, served: served}
}

// rowID 行标识：时间戳-次序键（16 位十六进制）。表没有主键，这是能合成的最稳定的标识；完全相同的行标识相同。
func rowID(p position) string {
	h := strconv.FormatUint(p.h, 16)
	return strconv.FormatInt(p.ts, 10) + "-" + strings.Repeat("0", 16-len(h)) + h
}

// parseRowID 从行标识里取出次序键。
func parseRowID(id string) (uint64, bool) {
	_, hex, ok := strings.Cut(id, "-")
	if !ok || len(hex) != 16 {
		return 0, false
	}
	h, err := strconv.ParseUint(hex, 16, 64)
	return h, err == nil
}

// contextFields 上下文定位键里允许出现的标准字段。
var contextFields = []string{tc.StdCluster, tc.StdNamespace, tc.StdPod, tc.StdHost, tc.StdService}

// contextWire 上下文定位键的线上形态：一行日志的「来源」。
type contextWire struct {
	V int `json:"v"`
	// F 标准字段键 → 值。
	F map[string]string `json:"f"`
}

// contextSource 一行日志的来源：有 pod 用 pod（连同有值的 namespace、cluster），否则用 host，再否则用 service。
// 都没有返回 nil（这一行取不了上下文）。
func contextSource(std map[string]string) map[string]string {
	pick := func(keys ...string) map[string]string {
		out := map[string]string{}
		for _, k := range keys {
			if v := std[k]; v != "" {
				out[k] = v
			}
		}
		return out
	}
	switch {
	case std[tc.StdPod] != "":
		return pick(tc.StdPod, tc.StdNamespace, tc.StdCluster)
	case std[tc.StdHost] != "":
		return pick(tc.StdHost)
	case std[tc.StdService] != "":
		return pick(tc.StdService)
	}
	return nil
}

// encodeContextKey 编码上下文定位键；来源为空返回空串。
func encodeContextKey(src map[string]string) string {
	if len(src) == 0 {
		return ""
	}
	raw, _ := json.Marshal(contextWire{V: cursorVersion, F: src})
	if s := base64.RawURLEncoding.EncodeToString(raw); len(s) <= tc.MaxContextKeyBytes {
		return s
	}
	return ""
}

// decodeContextKey 解码并校验上下文定位键：只允许 contextFields 里的键，取值非空且不超长。
func decodeContextKey(s string) (map[string]string, error) {
	bad := tc.Errorf(tc.ReasonQueryInvalid, "context_key is malformed")
	var w contextWire
	if err := decodeWire(s, tc.MaxContextKeyBytes, &w); err != nil || w.V != cursorVersion || len(w.F) == 0 {
		return nil, bad
	}
	for k, v := range w.F {
		allowed := false
		for _, f := range contextFields {
			allowed = allowed || f == k
		}
		if !allowed || v == "" || len(v) > tc.MaxFilterValue {
			return nil, bad
		}
	}
	return w.F, nil
}
