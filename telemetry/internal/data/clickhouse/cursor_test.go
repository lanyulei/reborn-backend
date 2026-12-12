package clickhouse

import (
	"encoding/base64"
	"testing"

	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
)

func TestCursorRoundTrip(t *testing.T) {
	t.Parallel()
	in := cursor{pos: position{ts: 1_765_497_600_123_456_789, h: 18_446_744_073_709_551_615}, skip: 3, served: 250}
	for _, asc := range []bool{false, true} {
		s := encodeCursor(in, asc)
		out, err := decodeCursor(s, asc)
		if err != nil || *out != in {
			t.Fatalf("round trip (asc=%v) = %+v, %v", asc, out, err)
		}
		// 游标只能接着同一方向的查询用。
		if _, err := decodeCursor(s, !asc); tc.ReasonOf(err) != tc.ReasonQueryInvalid {
			t.Errorf("cursor accepted for the opposite direction: %v", err)
		}
	}
	if c, err := decodeCursor("", false); c != nil || err != nil {
		t.Errorf("empty cursor = %v, %v", c, err)
	}
	enc := func(js string) string { return base64.RawURLEncoding.EncodeToString([]byte(js)) }
	bad := []string{
		"not-base64!", enc("not json"), enc(`[]`), enc(`{}`),
		enc(`{"v":2,"t":"1","h":"1","s":0,"n":0,"d":"d"}`),
		enc(`{"v":1,"t":"-5","h":"1","s":0,"n":0,"d":"d"}`),
		enc(`{"v":1,"t":"1 OR 1=1","h":"1","s":0,"n":0,"d":"d"}`),
		enc(`{"v":1,"t":"1","h":"-1","s":0,"n":0,"d":"d"}`),
		enc(`{"v":1,"t":"1","h":"99999999999999999999999","s":0,"n":0,"d":"d"}`),
		enc(`{"v":1,"t":"1","h":"1","s":-1,"n":0,"d":"d"}`),
		enc(`{"v":1,"t":"1","h":"1","s":99999999,"n":0,"d":"d"}`),
		enc(`{"v":1,"t":"1","h":"1","s":0,"n":-1,"d":"d"}`),
		enc(`{"v":1,"t":"1","h":"1","s":0,"n":0,"d":"x"}`),
		enc(`{"v":1,"t":"1","h":"1","s":0,"n":0,"d":"d","sql":"x"}`),
		enc(`{"v":1,"t":"1","h":"1","s":0,"n":0,"d":"d"}{"v":1}`),
		enc(`{"v":1,"t":1,"h":"1","s":0,"n":0,"d":"d"}`),
	}
	for _, s := range bad {
		if c, err := decodeCursor(s, false); tc.ReasonOf(err) != tc.ReasonQueryInvalid {
			t.Errorf("cursor %q accepted: %+v, %v", s, c, err)
		}
	}
}

func TestNextCursor(t *testing.T) {
	t.Parallel()
	p := func(ts int64, h uint64) position { return position{ts: ts, h: h} }
	// 页尾有两行位置相同：下一页从该位置起（含）取，跳过这两行。
	got := nextCursor(nil, []position{p(9, 1), p(8, 7), p(8, 7)}, 3)
	if got != (cursor{pos: p(8, 7), skip: 2, served: 3}) {
		t.Errorf("first page = %+v", got)
	}
	// 下一页整页还是这个位置（一批完全相同的行）：跳过数累计。
	got = nextCursor(&got, []position{p(8, 7), p(8, 7), p(8, 7)}, 6)
	if got != (cursor{pos: p(8, 7), skip: 5, served: 6}) {
		t.Errorf("same-position page = %+v", got)
	}
	// 走到了新的位置：重新计数。
	got = nextCursor(&got, []position{p(8, 7), p(8, 2)}, 8)
	if got != (cursor{pos: p(8, 2), skip: 1, served: 8}) {
		t.Errorf("moved on = %+v", got)
	}
}

func TestRowIDAndContextKey(t *testing.T) {
	t.Parallel()
	id := rowID(position{ts: 1_765_497_600_000_000_000, h: 0xab})
	if id != "1765497600000000000-00000000000000ab" {
		t.Fatalf("rowID = %s", id)
	}
	if h, ok := parseRowID(id); !ok || h != 0xab {
		t.Errorf("parseRowID = %d, %v", h, ok)
	}
	for _, bad := range []string{"", "abc", "1-ab", "1-zzzzzzzzzzzzzzzz", "1-00000000000000ab0"} {
		if _, ok := parseRowID(bad); ok {
			t.Errorf("parseRowID(%q) accepted", bad)
		}
	}

	// 来源：有 pod 用 pod + namespace + cluster；否则 host；再否则 service；都没有就没有上下文。
	std := map[string]string{tc.StdPod: "p", tc.StdNamespace: "n", tc.StdCluster: "c", tc.StdHost: "h", tc.StdService: "s", tc.StdLevel: "INFO"}
	src := contextSource(std)
	if len(src) != 3 || src[tc.StdPod] != "p" || src[tc.StdNamespace] != "n" || src[tc.StdCluster] != "c" {
		t.Errorf("pod source = %v", src)
	}
	if src := contextSource(map[string]string{tc.StdHost: "h", tc.StdService: "s"}); len(src) != 1 || src[tc.StdHost] != "h" {
		t.Errorf("host source = %v", src)
	}
	if contextSource(map[string]string{tc.StdLevel: "INFO"}) != nil || encodeContextKey(nil) != "" {
		t.Error("a row without a source must not get a context key")
	}
	back, err := decodeContextKey(encodeContextKey(src))
	if err != nil || len(back) != 3 || back[tc.StdPod] != "p" {
		t.Errorf("context key round trip = %v, %v", back, err)
	}
	enc := func(js string) string { return base64.RawURLEncoding.EncodeToString([]byte(js)) }
	for _, bad := range []string{
		"", "???", enc(`{"v":1,"f":{}}`), enc(`{"v":1,"f":{"level":"x"}}`), enc(`{"v":1,"f":{"pod":""}}`),
		enc(`{"v":9,"f":{"pod":"x"}}`), enc(`{"v":1,"f":{"pod":"x"},"extra":1}`), enc(`{"v":1,"f":{"Body":"x"}}`),
	} {
		if got, err := decodeContextKey(bad); tc.ReasonOf(err) != tc.ReasonQueryInvalid {
			t.Errorf("context key %q accepted: %v, %v", bad, got, err)
		}
	}
}
