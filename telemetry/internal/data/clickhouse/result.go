package clickhouse

import (
	"bytes"
	"encoding/json"
	"net/http"
	"strconv"

	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
)

// 结果解析。语句都以 FORMAT JSONCompactEachRow 结尾：每行一个 JSON 数组，列按位置对应。

var errUnparsable = tc.Errorf(tc.ReasonDatasourceUnreachable, "clickhouse returned a response that cannot be parsed")

// decodeLines 把响应体切成行、每行解成单元格。解不出来时看它是不是异常文本（结果发到一半才出错，
// ClickHouse 会把异常接在数据后面）。
func decodeLines(raw []byte) ([][]json.RawMessage, error) {
	var out [][]json.RawMessage
	for _, line := range bytes.Split(raw, []byte{'\n'}) {
		if len(bytes.TrimSpace(line)) == 0 {
			continue
		}
		var cells []json.RawMessage
		if err := json.Unmarshal(line, &cells); err != nil {
			if _, _, ok := parseException(raw); ok {
				return nil, exceptionError(http.StatusInternalServerError, raw)
			}
			return nil, errUnparsable
		}
		out = append(out, cells)
	}
	return out, nil
}

// cellString 单元格 → 字符串；null 为空串。
func cellString(cell json.RawMessage) (string, error) {
	var s *string
	if err := json.Unmarshal(cell, &s); err != nil {
		return "", errUnparsable
	}
	if s == nil {
		return "", nil
	}
	return *s, nil
}

// cellInt 单元格 → 整数。ClickHouse 把 64 位整数输出成带引号的字符串，较小的整数输出成数字，两种都接受。
func cellInt(cell json.RawMessage) (int64, error) {
	v, err := strconv.ParseInt(string(bytes.Trim(cell, `"`)), 10, 64)
	if err != nil {
		return 0, errUnparsable
	}
	return v, nil
}

// decodeColumns system.columns 的结果：name, type, default_kind。
func decodeColumns(raw []byte) ([]colInfo, error) {
	lines, err := decodeLines(raw)
	if err != nil {
		return nil, err
	}
	out := make([]colInfo, 0, len(lines))
	for _, cells := range lines {
		if len(cells) != 3 {
			return nil, errUnparsable
		}
		var in colInfo
		for i, dst := range []*string{&in.Name, &in.Type, &in.DefaultKind} {
			if *dst, err = cellString(cells[i]); err != nil {
				return nil, err
			}
		}
		out = append(out, in)
	}
	return out, nil
}

// rawRow 一行检索结果：位置 + 各列的值（下标同 table.cols；Map 列的值在 maps 里，其余在 vals 里）。
type rawRow struct {
	pos  position
	vals []string
	maps []map[string]string
}

// decodeRows rowsSQL 的结果。
func decodeRows(t *table, raw []byte) ([]rawRow, error) {
	lines, err := decodeLines(raw)
	if err != nil {
		return nil, err
	}
	out := make([]rawRow, 0, len(lines))
	for _, cells := range lines {
		if len(cells) != len(t.cols)+2 {
			return nil, errUnparsable
		}
		ts, err := cellInt(cells[0])
		if err != nil {
			return nil, err
		}
		hs, err := cellString(cells[1])
		if err != nil {
			return nil, err
		}
		h, err := strconv.ParseUint(hs, 10, 64)
		if err != nil {
			return nil, errUnparsable
		}
		row := rawRow{pos: position{ts: ts, h: h}, vals: make([]string, len(t.cols)), maps: make([]map[string]string, len(t.cols))}
		for _, c := range t.cols {
			cell := cells[c.idx+2]
			if c.kind == colMap {
				if err := json.Unmarshal(cell, &row.maps[c.idx]); err != nil {
					return nil, errUnparsable
				}
				continue
			}
			if row.vals[c.idx], err = cellString(cell); err != nil {
				return nil, err
			}
		}
		out = append(out, row)
	}
	return out, nil
}

// value 字段在这一行里的值——与 fieldRef.sql 同一个视图：列的字符串形式，或 Map 键的值（缺键为空串）。
func (r fieldRef) value(row *rawRow) string {
	switch {
	case !r.isKey:
		// Map 列整体不当作字段值（语句那边是 toString(map)，这里给空：复核只会更严）。
		return row.vals[r.col.idx]
	case r.alt == nil:
		return row.maps[r.col.idx][r.key]
	}
	if v, ok := row.maps[r.col.idx][r.key]; ok {
		return v
	}
	return row.maps[r.alt.idx][r.key]
}

// stdRowKeys 行的 Std 里给出的标准字段键：时间与消息有专门的字段，不重复放。
var stdRowKeys = []string{tc.StdLevel, tc.StdService, tc.StdCluster, tc.StdNamespace, tc.StdPod, tc.StdHost, tc.StdTraceID}

// toLogRow 一行结果 → 契约里的日志行。Std 只放映射过且这一行有值的键（数据范围的复核只看它）；
// Fields 是其余各列与 Map 的各个键（「Map 列名.键」），空值不放。充当消息的 Map 键不放：消息要过脱敏与截断，
// Fields 里留一份原文会绕过按 message 字段圈定的脱敏规则（与消息是普通列时不进 Fields 同一口径）。
func toLogRow(t *table, row *rawRow) tc.LogRow {
	out := tc.LogRow{
		ID:   rowID(row.pos),
		TsNs: strconv.FormatInt(row.pos.ts, 10),
		Std:  map[string]string{},
	}
	if ref, ok := t.std[tc.StdMessage]; ok {
		out.Message = ref.value(row)
	}
	for _, k := range stdRowKeys {
		if ref, ok := t.std[k]; ok {
			if v := ref.value(row); v != "" {
				out.Std[k] = v
			}
		}
	}
	out.Level = out.Std[tc.StdLevel]
	out.Fields = map[string]string{}
	for _, c := range t.cols {
		switch {
		case t.stdCols[c.idx]:
		case c.kind == colMap:
			for k, v := range row.maps[c.idx] {
				if v != "" && !t.isMessageKey(c, k) {
					out.Fields[c.name+"."+k] = v
				}
			}
		case row.vals[c.idx] != "":
			out.Fields[c.name] = row.vals[c.idx]
		}
	}
	out.ContextKey = encodeContextKey(contextSource(out.Std))
	return out
}

// isMessageKey 报告 Map 列 c 的键 key 是否充当日志消息（消息映射到「Map 列名.键」，或没写明是哪个 Map 的键时
// 日志属性列与资源属性列里的同名键都算）。
func (t *table) isMessageKey(c *column, key string) bool {
	ref, ok := t.std[tc.StdMessage]
	return ok && ref.isKey && ref.key == key && (ref.col == c || ref.alt == c)
}
