package loki

import (
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"slices"

	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
)

// 翻页游标。Loki 没有稳定的行 ID 与 search_after，翻页只能靠时间：下一页从边界时间戳（含）继续查，
// 再把「边界时间戳上已经返回过的行」按行标识剔掉。这样同一纳秒有多行时既不重也不漏。
//
// 编码（base64url，无填充）：版本 1 字节 | 方向 1 字节 | 边界时间戳 8 字节 | 已返回行数 4 字节 | 行标识前缀 8 字节 × N。

const (
	cursorVersion = 1
	cursorHeader  = 1 + 1 + 8 + 4
	// seenKeyLen 游标里一个行标识前缀的字节数（行标识的前 8 字节；同一纳秒内 64 位足够区分）。
	seenKeyLen = 8
	// maxCursorSeen 游标里最多带多少个行标识。同一纳秒上的行比这还多时游标放不下，翻页会跳过该纳秒上剩余的行
	// （见 nextCursor）；256 个编码后约 2.8KB，在 tc.MaxCursorBytes 之内。
	maxCursorSeen = 256
)

// cursor 解码后的游标。
type cursor struct {
	asc bool
	// ts 边界时间戳（纳秒）：上一页最后一行的时间。
	ts int64
	// seen 边界时间戳上已经返回过的行（行标识的前 16 个十六进制字符）。
	seen []string
	// done 之前各页一共返回了多少行（用于 max_rows 截止）。
	done int32
}

func (c *cursor) has(id string) bool {
	return len(id) >= 2*seenKeyLen && slices.Contains(c.seen, id[:2*seenKeyLen])
}

func encodeCursor(c cursor) string {
	buf := make([]byte, cursorHeader, cursorHeader+seenKeyLen*len(c.seen))
	buf[0] = cursorVersion
	if c.asc {
		buf[1] = 1
	}
	binary.BigEndian.PutUint64(buf[2:], uint64(c.ts))    //nolint:gosec // 时间戳为正
	binary.BigEndian.PutUint32(buf[10:], uint32(c.done)) //nolint:gosec // 行数非负
	for _, s := range c.seen {
		key, _ := hex.DecodeString(s)
		buf = append(buf, key...)
	}
	return base64.RawURLEncoding.EncodeToString(buf)
}

// decodeCursor 解码并校验游标的形态；空串返回 nil。方向与本次查询不一致的游标拒绝。
func decodeCursor(s string, asc bool) (*cursor, error) {
	if s == "" {
		return nil, nil
	}
	bad := tc.Errorf(tc.ReasonQueryInvalid, "cursor is malformed or does not belong to this query")
	buf, err := base64.RawURLEncoding.DecodeString(s)
	if err != nil || len(buf) < cursorHeader || (len(buf)-cursorHeader)%seenKeyLen != 0 {
		return nil, bad
	}
	n := (len(buf) - cursorHeader) / seenKeyLen
	ts, done := binary.BigEndian.Uint64(buf[2:]), binary.BigEndian.Uint32(buf[10:])
	if buf[0] != cursorVersion || buf[1] > 1 || (buf[1] == 1) != asc || n > maxCursorSeen || ts == 0 || ts > 1<<62 || done > 1<<30 {
		return nil, bad
	}
	c := &cursor{asc: asc, ts: int64(ts), done: int32(done), seen: make([]string, 0, n)}
	for i := 0; i < n; i++ {
		c.seen = append(c.seen, hex.EncodeToString(buf[cursorHeader+i*seenKeyLen:cursorHeader+(i+1)*seenKeyLen]))
	}
	return c, nil
}

// nextCursor 以本页的行算出下一页的游标。rows 非空、已按展示顺序排好。
func nextCursor(prev *cursor, rows []row, asc bool, done int32) cursor {
	last := rows[len(rows)-1].ts
	next := cursor{asc: asc, ts: last, done: done}
	for i := len(rows) - 1; i >= 0 && rows[i].ts == last; i-- {
		next.seen = append(next.seen, rows[i].id[:2*seenKeyLen])
	}
	if prev != nil && prev.ts == last {
		// 整页都还在上一页的边界时间戳上：之前剔掉的行要继续剔。
		next.seen = append(next.seen, prev.seen...)
	}
	if len(next.seen) > maxCursorSeen {
		// 同一纳秒上的行多到游标放不下：越过这个时间戳继续，该纳秒上还没返回的行会被跳过（已知局限）。
		next.seen = nil
		if asc {
			next.ts++
		} else {
			next.ts--
		}
	}
	return next
}
