package clickhouse

import (
	"encoding/json"
	"regexp"
	"slices"
	"strings"
	"testing"

	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
)

// 消息映射到 Map 的键（LogAttributes.msg）时，Fields 里不再留一份原文：否则按 message 圈定的脱敏规则对它不生效。
// 其它 Map 键照常进 Fields；消息是普通列时也不进 Fields（既有口径）。
func TestToLogRowHidesMessageMapKey(t *testing.T) {
	t.Parallel()
	spec := &tc.ClickHouseSpec{Database: "otel", Table: "otel_logs", Schema: tc.CHSchemaOTel}
	tbl, _, err := buildTable(spec, tc.Mapping{Message: "LogAttributes.msg"}, otelColumns())
	if err != nil {
		t.Fatal(err)
	}
	row := &rawRow{pos: position{ts: 1700000000000000000, h: 7}, vals: make([]string, len(tbl.cols)), maps: make([]map[string]string, len(tbl.cols))}
	row.vals[tbl.byName["Body"].idx] = "raw body"
	row.vals[tbl.byName["ServiceName"].idx] = "api"
	row.maps[tbl.byName["LogAttributes"].idx] = map[string]string{"msg": "card 4111111111111111", "http.status": "500"}
	row.maps[tbl.byName["ResourceAttributes"].idx] = map[string]string{"k8s.namespace.name": "pay", "msg": "resource msg"}
	got := toLogRow(tbl, row)
	if got.Message != "card 4111111111111111" {
		t.Fatalf("message = %q", got.Message)
	}
	for _, leak := range []string{"LogAttributes.msg"} {
		if _, has := got.Fields[leak]; has {
			t.Fatalf("message copy leaked into Fields[%s]: %v", leak, got.Fields)
		}
	}
	if got.Fields["LogAttributes.http.status"] != "500" || got.Fields["ResourceAttributes.k8s.namespace.name"] != "pay" ||
		got.Fields["Body"] != "raw body" || got.Fields["ResourceAttributes.msg"] != "resource msg" || got.Std[tc.StdNamespace] != "pay" {
		t.Fatalf("fields = %v std = %v", got.Fields, got.Std)
	}

	// 没写明是哪个 Map 的键：日志属性与资源属性里的同名键都是消息的来源，都不进 Fields。
	tbl, _, err = buildTable(spec, tc.Mapping{Message: "msg"}, otelColumns())
	if err != nil {
		t.Fatal(err)
	}
	got = toLogRow(tbl, row)
	if got.Message != "card 4111111111111111" || got.Fields["LogAttributes.msg"] != "" || got.Fields["ResourceAttributes.msg"] != "" {
		t.Fatalf("unqualified message key: message=%q fields=%v", got.Message, got.Fields)
	}
	// 消息是普通列（缺省的 Body）：Body 不进 Fields，Map 里的 msg 只是普通字段。
	otel := otelTable(t)
	got = toLogRow(otel, row)
	if got.Message != "raw body" || got.Fields["Body"] != "" || got.Fields["LogAttributes.msg"] != "card 4111111111111111" {
		t.Fatalf("plain message column: message=%q fields=%v", got.Message, got.Fields)
	}
}

// 上下文的语句：定位键里的来源（客户端可改写）只决定「哪个来源」，数据范围照常是最外层合取的最后一项；
// 伪造一个范围外的来源，语句里仍带着范围条件，查不到范围外的行。时间界按锚点 ± 窗口。
func TestContextCondsKeepScopeUnderForgedKey(t *testing.T) {
	t.Parallel()
	tbl := otelTable(t)
	scope := tc.Scope{Grants: []tc.Grant{{Conds: []tc.Cond{{Field: tc.StdNamespace, Values: []string{"pay"}}}}}}
	forged := map[string]string{tc.StdPod: "evil-0", tc.StdNamespace: "kube-system", tc.StdCluster: "other"}
	const ts, window = int64(1700000000_000000000), int64(7_200_000_000_000)
	scopeRe := regexp.MustCompile("AND \\(\\(`ResourceAttributes`\\[\\{p\\d+:String\\}\\] IN \\(\\{p\\d+:String\\}\\)\\)\\) ORDER BY ")
	for _, asc := range []bool{false, true} {
		b := &binder{}
		c, err := contextConds(tbl, b, forged, scope, ts, 9, window, asc)
		if err != nil {
			t.Fatal(err)
		}
		sql := rowsSQL(tbl, c, asc, 5, 0)
		if !scopeRe.MatchString(sql) {
			t.Fatalf("asc=%v: scope is not the last conjunct:\n%s", asc, sql)
		}
		vals := values(b)
		if !slices.Contains(vals, "pay") || !slices.Contains(vals, "k8s.namespace.name") {
			t.Fatalf("asc=%v: scope values missing from params %v", asc, vals)
		}
		// 来源条件带着伪造的值，但只是用户条件那一组（范围之前）。
		where := sql[strings.Index(sql, " WHERE ")+7 : strings.Index(sql, " ORDER BY ")]
		scopeIdx := strings.LastIndex(where, " AND ((")
		for _, v := range []string{"evil-0", "kube-system", "other"} {
			if !slices.Contains(vals, v) {
				t.Fatalf("asc=%v: source value %q missing", asc, v)
			}
		}
		if !strings.Contains(where[:scopeIdx], "`ResourceAttributes`[{p") || !strings.Contains(where[scopeIdx:], "IN (") {
			t.Fatalf("asc=%v: unexpected WHERE shape: %s", asc, where)
		}
		// 时间界：锚点 ± 窗口（纳秒）落在参数里。
		lo, hi := ts-window, ts
		if asc {
			lo, hi = ts, ts+window
		}
		if !slices.Contains(vals, jsonNum(lo)) || !slices.Contains(vals, jsonNum(hi)) {
			t.Fatalf("asc=%v: time bounds %d / %d missing from %v", asc, lo, hi, vals)
		}
	}
	// 定位键里有该数据源没映射的字段：拒绝。
	custom, _, err := buildTable(&tc.ClickHouseSpec{Database: "d", Table: "t", Schema: tc.CHSchemaCustom}, tc.Mapping{Time: "ts"},
		[]colInfo{{Name: "ts", Type: "DateTime"}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := contextConds(custom, &binder{}, map[string]string{tc.StdPod: "x"}, tc.Unrestricted(), ts, 1, window, true); tc.ReasonOf(err) != tc.ReasonQueryInvalid {
		t.Fatalf("unmapped source field = %v", err)
	}
	// 无权的范围也不会放行：范围部分恒为假。
	b := &binder{}
	c, err := contextConds(tbl, b, map[string]string{tc.StdPod: "x"}, tc.Scope{}, ts, 1, window, true)
	if err != nil || c.scope != "(0)" {
		t.Fatalf("denied scope = %q, %v", c.scope, err)
	}
}

func jsonNum(n int64) string {
	raw, _ := json.Marshal(n)
	return string(raw)
}
