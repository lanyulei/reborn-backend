package elasticsearch

import (
	"encoding/base64"
	"reflect"
	"strings"
	"testing"

	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
)

func b64(s string) string { return base64.RawURLEncoding.EncodeToString([]byte(s)) }

func TestCursorRoundTrip(t *testing.T) {
	t.Parallel()
	k1 := sortKey{T: "1700000000001", I: "logs-1", Q: 5}
	k2 := sortKey{T: "1700000000000", I: "logs-1", Q: 9}
	hits := []hit{{ID: "a"}, {ID: "b"}, {ID: "c"}}

	// 页尾两行同键：都记进游标；下一页从该键起（含）并排除它们。
	s := nextCursor(nil, []sortKey{k1, k2, k2}, hits, false, 3)
	c, err := decodeCursor(s, false)
	if err != nil {
		t.Fatal(err)
	}
	if c.sortKey != k2 || c.N != 3 || !reflect.DeepEqual(c.Seen, []string{"c", "b"}) {
		t.Fatalf("cursor = %+v", c)
	}
	r := c.after()
	wantJSON(t, "desc resume", r.after, `[1700000000000,"logs-1",10]`)
	if r.index != "logs-1" || !reflect.DeepEqual(r.seen, []string{"c", "b"}) {
		t.Fatalf("resume = %+v", r)
	}
	// 升序：从 (T, I, Q-1) 之后。
	asc, _ := decodeCursor(nextCursor(nil, []sortKey{k2}, hits[:1], true, 1), true)
	wantJSON(t, "asc resume", asc.after().after, `[1700000000000,"logs-1",8]`)
	// 方向不一致的游标拒绝。
	if _, err := decodeCursor(s, true); tc.ReasonOf(err) != tc.ReasonQueryInvalid {
		t.Errorf("direction mismatch = %v", err)
	}
	// 整页同键且与上一页页尾同键：上一页记下的行继续排除。
	next, _ := decodeCursor(nextCursor(c, []sortKey{k2, k2}, []hit{{ID: "d"}, {ID: "e"}}, false, 5), false)
	if !reflect.DeepEqual(next.Seen, []string{"e", "d", "c", "b"}) || next.N != 5 {
		t.Errorf("carried cursor = %+v", next)
	}
	// 同键的行多到记不下：退到严格续取（不排除、不回退 _seq_no），保证前进。
	many := make([]sortKey, maxSeen+1)
	manyHits := make([]hit, maxSeen+1)
	for i := range many {
		many[i], manyHits[i] = k2, hit{ID: "id"}
	}
	strict, err := decodeCursor(nextCursor(nil, many, manyHits, false, maxSeen+1), false)
	if err != nil || len(strict.Seen) != 0 {
		t.Fatalf("strict cursor = %+v, %v", strict, err)
	}
	if r := strict.after(); r.seen != nil {
		t.Errorf("strict resume = %+v", r)
	} else {
		wantJSON(t, "strict resume", r.after, `[1700000000000,"logs-1",9]`)
	}
	// 第一页。
	if c, err := decodeCursor("", false); c != nil || err != nil || c.after() != nil {
		t.Errorf("empty cursor = %v, %v", c, err)
	}
}

func TestCursorRejectsMalformed(t *testing.T) {
	t.Parallel()
	ok := `{"v":1,"t":"1700000000000","i":"logs-1","q":3,"x":["a"],"n":10}`
	if _, err := decodeCursor(b64(ok), false); err != nil {
		t.Fatalf("valid cursor rejected: %v", err)
	}
	bad := []string{
		"!!!not-base64!!!",
		b64(`not json`),
		b64(`[1,2,3]`),
		b64(`null`),
		b64(ok + `{"v":1}`), // 尾随内容
		b64(`{"v":2,"t":"1700000000000","i":"logs-1","q":3,"n":10}`),            // 版本
		b64(`{"v":1,"t":"1700000000000","i":"logs-1","q":3,"n":10,"query":{}}`), // 未知字段
		b64(`{"v":1,"t":"17e11","i":"logs-1","q":3,"n":10}`),
		b64(`{"v":1,"t":"","i":"logs-1","q":3,"n":10}`),
		b64(`{"v":1,"t":"99999999999999999999","i":"logs-1","q":3,"n":10}`),
		b64(`{"v":1,"t":1700000000000,"i":"logs-1","q":3,"n":10}`), // 类型不对
		b64(`{"v":1,"t":"1700000000000","i":"logs-*","q":3,"n":10}`),
		b64(`{"v":1,"t":"1700000000000","i":"a,b","q":3,"n":10}`),
		b64(`{"v":1,"t":"1700000000000","i":"","q":3,"n":10}`),
		b64(`{"v":1,"t":"1700000000000","i":"logs-1","q":-1,"n":10}`),
		b64(`{"v":1,"t":"1700000000000","i":"logs-1","q":3,"n":0}`),
		b64(`{"v":1,"t":"1700000000000","i":"logs-1","q":3,"n":-5}`),
		b64(`{"v":1,"t":"1700000000000","i":"logs-1","q":3,"x":[""],"n":10}`),
		b64(`{"v":1,"t":"1700000000000","i":"logs-1","q":3,"x":["` + strings.Repeat("a", maxDocIDBytes+1) + `"],"n":10}`),
		b64(`{"v":1,"t":"1700000000000","i":"logs-1","q":3,"x":[` + strings.Repeat(`"a",`, maxSeen) + `"a"],"n":10}`),
		strings.Repeat("A", tc.MaxCursorBytes+1),
	}
	for _, s := range bad {
		if c, err := decodeCursor(s, false); tc.ReasonOf(err) != tc.ReasonQueryInvalid {
			t.Errorf("cursor %.60q accepted: %+v, %v", s, c, err)
		}
	}
}

func TestContextKey(t *testing.T) {
	t.Parallel()
	k := sortKey{T: "1700000000000", I: "logs-1", Q: 3}
	// 有 pod：来源是 pod + namespace + cluster（host 不参与）；没有 pod：host。
	s := encodeContextKey(k, map[string]string{tc.StdPod: "p-1", tc.StdNamespace: "pay", tc.StdCluster: "prod", tc.StdHost: "node-1", tc.StdLevel: "info"})
	got, err := decodeContextKey(s)
	if err != nil || got.sortKey != k || !reflect.DeepEqual(got.Source, map[string]string{tc.StdPod: "p-1", tc.StdNamespace: "pay", tc.StdCluster: "prod"}) {
		t.Fatalf("pod key = %+v, %v", got, err)
	}
	got, _ = decodeContextKey(encodeContextKey(k, map[string]string{tc.StdHost: "vm-1", tc.StdNamespace: "x"}))
	if !reflect.DeepEqual(got.Source, map[string]string{tc.StdHost: "vm-1"}) {
		t.Fatalf("host key = %+v", got)
	}
	// 既没有 pod 也没有 host（应用直接写入的日志）：按 service。
	got, _ = decodeContextKey(encodeContextKey(k, map[string]string{tc.StdService: "pay-api", tc.StdNamespace: "x"}))
	if !reflect.DeepEqual(got.Source, map[string]string{tc.StdService: "pay-api"}) {
		t.Fatalf("service key = %+v", got)
	}
	// 来源的值长到放不进定位键：不给定位键。
	if s := encodeContextKey(k, map[string]string{tc.StdHost: strings.Repeat("h", tc.MaxContextKeyBytes)}); s != "" {
		t.Errorf("oversized key = %d bytes", len(s))
	}
	for _, s := range []string{
		"", "%%%", b64(`{}`),
		b64(`{"v":1,"t":"1","i":"logs-*","q":0}`),
		b64(`{"v":1,"t":"1","i":"logs-1","q":0,"s":{"level":"x"}}`), // 不是来源字段
		b64(`{"v":1,"t":"1","i":"logs-1","q":0,"s":{"pod":""}}`),
		b64(`{"v":1,"t":"1","i":"logs-1","q":0,"filter":"x"}`),
	} {
		if k, err := decodeContextKey(s); tc.ReasonOf(err) != tc.ReasonQueryInvalid {
			t.Errorf("context key %q accepted: %+v", s, k)
		}
	}
}
