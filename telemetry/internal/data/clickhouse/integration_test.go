//go:build integration

package clickhouse

// 真机集成测试：需要一个 ClickHouse（spec §8 的 tel-ch 容器）。
//
//	docker run -d --name tel-ch --memory 900m -p 18123:8123 -e CLICKHOUSE_PASSWORD=telemetry \
//	  -e CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT=1 clickhouse/clickhouse-server:24.8-alpine
//	TELEMETRY_CH_URL=http://127.0.0.1:18123 go test -tags integration ./internal/data/clickhouse/
//
// 可选 TELEMETRY_CH_USER / TELEMETRY_CH_PASSWORD（缺省 default / telemetry，须有建库建用户的权限）。
// 测试自己建库 telemetry_test、两张表（OTel 结构的 otel_logs、自建结构的 app_logs）与只读账号 tel_ro，
// 表空时灌入固定的数据；都不删，留给整体联调。

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/lanyulei/reborn/backend/kit/netguard"
	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
	"github.com/lanyulei/reborn/backend/telemetry/internal/biz"
	"github.com/lanyulei/reborn/backend/telemetry/internal/data"
)

const (
	itDatabase   = "telemetry_test"
	itROUser     = "tel_ro"
	itROPassword = "telemetry_ro"
	// 行数：otel_logs 600 行不同的 + 3 行完全重复的（第 10 行共 3 份、第 11 行共 2 份）；app_logs 400 行。
	itOTelRows     = 603
	itOTelDistinct = 600
	itCustomRows   = 400
)

// 测试数据的时间范围：2026-12-12 00:00:00 UTC 起一小时（数据只占前几分钟）。
var (
	itFrom = time.Date(2026, 12, 12, 0, 0, 0, 0, time.UTC).UnixMilli()
	itTo   = itFrom + 3600_000
)

var itSeed = []string{
	"CREATE DATABASE IF NOT EXISTS " + itDatabase,
	// OpenTelemetry Collector clickhouse exporter 的日志表结构（去掉了压缩与跳数索引的声明）。
	`CREATE TABLE IF NOT EXISTS telemetry_test.otel_logs (
		Timestamp DateTime64(9), TimestampTime DateTime DEFAULT toDateTime(Timestamp),
		TraceId String, SpanId String, TraceFlags UInt8,
		SeverityText LowCardinality(String), SeverityNumber UInt8, ServiceName LowCardinality(String), Body String,
		ResourceSchemaUrl LowCardinality(String), ResourceAttributes Map(LowCardinality(String), String),
		ScopeSchemaUrl LowCardinality(String), ScopeName String, ScopeVersion LowCardinality(String),
		ScopeAttributes Map(LowCardinality(String), String), LogAttributes Map(LowCardinality(String), String)
	) ENGINE = MergeTree PARTITION BY toDate(TimestampTime) PRIMARY KEY (ServiceName, TimestampTime)
	ORDER BY (ServiceName, TimestampTime, Timestamp)`,
	// 自建结构：毫秒时间列、命名空间在属性 Map 里、带一个整数列与一个 Nullable 列。
	`CREATE TABLE IF NOT EXISTS telemetry_test.app_logs (
		ts DateTime64(3, 'UTC'), lvl LowCardinality(String), msg String, app String, cluster String, pod String,
		node String, trace String, code Int32, note Nullable(String), attrs Map(String, String)
	) ENGINE = MergeTree PARTITION BY toDate(ts) ORDER BY (app, ts)`,
	"CREATE USER IF NOT EXISTS " + itROUser + " IDENTIFIED WITH sha256_password BY '" + itROPassword + "' SETTINGS readonly = 1",
	"GRANT SELECT ON " + itDatabase + ".* TO " + itROUser,
}

// otel_logs 的数据：每秒三行（同一秒的三行时间戳完全相同，翻页要靠次序键），集群 / 命名空间 / 服务 / 级别轮转。
const itOTelInsert = `INSERT INTO telemetry_test.otel_logs
	(Timestamp, TraceId, SpanId, SeverityText, SeverityNumber, ServiceName, Body, ResourceAttributes, LogAttributes)
	SELECT toDateTime64('2026-12-12 00:00:00', 9, 'UTC') + toIntervalSecond(intDiv(number, 3)),
		lower(hex(MD5(toString(number)))) AS trace, substring(trace, 1, 16),
		['INFO', 'WARN', 'ERROR', 'DEBUG'][number % 4 + 1], [9, 13, 17, 5][number % 4 + 1],
		['api', 'worker', 'gateway'][intDiv(number, 2) % 3 + 1],
		concat('request ', toString(number), ' handled path=/v1/items/', toString(number % 7), if(number % 10 = 0, ' 100%_done [special]', '')),
		map('k8s.cluster.name', ['prod', 'staging'][number % 2 + 1],
			'k8s.namespace.name', ['default', 'payments', 'kube-system'][number % 3 + 1] AS ns,
			'k8s.pod.name', concat(ns, '-pod-', toString(number % 4)),
			'host.name', concat('node-', toString(number % 5))),
		map('http.status', toString(200 + (number % 4) * 100), 'user', concat('u', toString(number % 9)))
	FROM numbers(600) WHERE `

const itCustomInsert = `INSERT INTO telemetry_test.app_logs
	SELECT toDateTime64('2026-12-12 00:00:00', 3, 'UTC') + toIntervalSecond(intDiv(number, 2)),
		['info', 'warn', 'error'][number % 3 + 1], concat('job ', toString(number), ' step ', toString(number % 5)),
		['billing', 'search'][number % 2 + 1], ['prod', 'staging'][intDiv(number, 2) % 2 + 1],
		concat('pod-', toString(number % 6)), concat('node-', toString(number % 3)), lower(hex(MD5(toString(number)))),
		200 + (number % 4) * 100, if(number % 5 = 0, NULL, concat('note-', toString(number))),
		map('k8s.ns', ['team-a', 'team-b', 'team-c'][number % 3 + 1], 'user', concat('u', toString(number % 9)))
	FROM numbers(400)`

// itEnv 一次测试的环境：适配器、管理员账号的直查通道。
type itEnv struct {
	t     *testing.T
	a     *Adapter
	c     *data.Client
	url   string
	admin *biz.Target
}

func newITEnv(t *testing.T) *itEnv {
	t.Helper()
	url := os.Getenv("TELEMETRY_CH_URL")
	if url == "" {
		t.Skip("TELEMETRY_CH_URL is not set")
	}
	user, pass := os.Getenv("TELEMETRY_CH_USER"), os.Getenv("TELEMETRY_CH_PASSWORD")
	if user == "" {
		user, pass = "default", "telemetry"
	}
	// 测试后端在回环地址上：策略显式放行。
	c := data.NewClient(netguard.Policy{}, nil)
	e := &itEnv{t: t, a: New(c), c: c, url: url}
	e.admin = e.target("", user, pass, "otel_logs", tc.CHSchemaOTel)
	for _, sql := range itSeed {
		e.exec(sql)
	}
	if e.direct("SELECT count() FROM telemetry_test.otel_logs") == 0 {
		e.exec(itOTelInsert + "1")
		e.exec(itOTelInsert + "number IN (10, 11)")
		e.exec(itOTelInsert + "number = 10")
	}
	if e.direct("SELECT count() FROM telemetry_test.app_logs") == 0 {
		e.exec(itCustomInsert)
	}
	if n := e.direct("SELECT count() FROM telemetry_test.otel_logs"); n != itOTelRows {
		t.Fatalf("otel_logs has %d rows, want %d (drop the table to reseed)", n, itOTelRows)
	}
	if n := e.direct("SELECT count() FROM telemetry_test.app_logs"); n != itCustomRows {
		t.Fatalf("app_logs has %d rows, want %d (drop the table to reseed)", n, itCustomRows)
	}
	return e
}

func (e *itEnv) target(id, user, pass, table, schema string) *biz.Target {
	spec := tc.DatasourceSpec{
		Connection: tc.Connection{URL: e.url, AuthType: tc.AuthBasic, Username: user},
		ClickHouse: &tc.ClickHouseSpec{Database: itDatabase, Table: table, Schema: schema},
	}
	if schema == tc.CHSchemaCustom {
		spec.Mapping = tc.Mapping{
			Time: "ts", Level: "lvl", Message: "msg", Service: "app", Cluster: "cluster", Namespace: "k8s.ns",
			Pod: "pod", Host: "node", TraceID: "trace",
		}
		spec.ClickHouse.AttrsColumn = "attrs"
	}
	return &biz.Target{ID: id, Version: 1, Kind: tc.KindClickHouse, Signal: tc.SignalLog, Enabled: true, Spec: spec, Secret: pass, Inline: id == ""}
}

func (e *itEnv) otel() *biz.Target {
	return e.target("00000000-0000-7000-8000-00000000c001", e.admin.Spec.Connection.Username, e.admin.Secret, "otel_logs", tc.CHSchemaOTel)
}

func (e *itEnv) custom() *biz.Target {
	return e.target("00000000-0000-7000-8000-00000000c002", e.admin.Spec.Connection.Username, e.admin.Secret, "app_logs", tc.CHSchemaCustom)
}

func itRequest(t *biz.Target, scope tc.Scope) *biz.Request {
	return &biz.Request{Target: t, Scope: scope, Limits: t.Spec.Limits.WithDefaults(), Timeout: 20 * time.Second}
}

// exec 用管理员账号直接执行一条语句（不经适配器的语句生成），返回响应体。
func (e *itEnv) exec(sql string) string {
	e.t.Helper()
	status, raw, err := e.c.Do(context.Background(), e.admin, data.Call{Method: http.MethodPost, Body: []byte(sql)})
	if err != nil || status != http.StatusOK {
		e.t.Fatalf("exec %.60q: HTTP %d %s %v", sql, status, raw, err)
	}
	return strings.TrimSpace(string(raw))
}

// direct 直接查表得到一个整数（对照用）。
func (e *itEnv) direct(sql string) int {
	e.t.Helper()
	n, err := strconv.Atoi(e.exec(sql))
	if err != nil {
		e.t.Fatalf("direct %.60q: %v", sql, err)
	}
	return n
}

// pageAll 用游标翻到底，返回全部行；顺带检查每页不超过 limit、时间戳按方向单调。
func (e *itEnv) pageAll(req *biz.Request, q tc.LogQuery) []tc.LogRow {
	e.t.Helper()
	var all []tc.LogRow
	for page := 0; ; page++ {
		res, err := e.a.Search(context.Background(), req, &q)
		if err != nil {
			e.t.Fatalf("search page %d: %v", page, err)
		}
		if len(res.Rows) > int(q.Limit) {
			e.t.Fatalf("page %d has %d rows, limit %d", page, len(res.Rows), q.Limit)
		}
		all = append(all, res.Rows...)
		if res.NextCursor == "" || page > 1000 {
			break
		}
		q.Cursor = res.NextCursor
	}
	for i := 1; i < len(all); i++ {
		prev, _ := strconv.ParseInt(all[i-1].TsNs, 10, 64)
		cur, _ := strconv.ParseInt(all[i].TsNs, 10, 64)
		if (q.Asc() && cur < prev) || (!q.Asc() && cur > prev) {
			e.t.Fatalf("rows are not ordered at %d: %d then %d", i, prev, cur)
		}
	}
	return all
}

func distinctIDs(rows []tc.LogRow) int {
	seen := map[string]bool{}
	for _, r := range rows {
		seen[r.ID] = true
	}
	return len(seen)
}

func itQuery(limit int32) tc.LogQuery { return tc.LogQuery{FromMs: itFrom, ToMs: itTo, Limit: limit} }

func grant(conds ...tc.Cond) tc.Grant { return tc.Grant{Conds: conds} }

func cond(field string, values ...string) tc.Cond { return tc.Cond{Field: field, Values: values} }

func TestIntegrationConnection(t *testing.T) {
	e := newITEnv(t)
	ctx := context.Background()
	if v := e.exec("SELECT version()"); !strings.HasPrefix(v, "24.8") {
		t.Logf("ClickHouse version %s (verified against 24.8)", v)
	}
	for _, tgt := range []*biz.Target{e.otel(), e.custom()} {
		if err := e.a.Test(ctx, itRequest(tgt, tc.Unrestricted())); err != nil {
			t.Errorf("Test(%s) = %v", tgt.Spec.ClickHouse.Table, err)
		}
	}
	message := func(tgt *biz.Target) string {
		err := e.a.Test(ctx, itRequest(tgt, tc.Unrestricted()))
		if tc.ReasonOf(err) != tc.ReasonDatasourceUnreachable {
			t.Fatalf("Test = %v, want an unreachable error", err)
		}
		return err.Error()
	}
	// 认证失败、库不存在、表不存在、连不上、映射对不上：说明各不相同，且不含凭据。
	wrong := e.target("", "default", "wrong-password-xyz", "otel_logs", tc.CHSchemaOTel)
	if msg := message(wrong); !strings.Contains(msg, "rejected the credentials") || strings.Contains(msg, "wrong-password-xyz") {
		t.Errorf("wrong password: %s", msg)
	}
	noTable := e.otel()
	noTable.Inline, noTable.Spec.ClickHouse.Table = true, "no_such_table"
	if msg := message(noTable); !strings.Contains(msg, "table does not exist") {
		t.Errorf("missing table: %s", msg)
	}
	noDB := e.otel()
	noDB.Inline, noDB.Spec.ClickHouse.Database = true, "no_such_db"
	if msg := message(noDB); !strings.Contains(msg, "database does not exist") {
		t.Errorf("missing database: %s", msg)
	}
	down := e.otel()
	down.Inline, down.Spec.Connection.URL = true, "http://127.0.0.1:1"
	if msg := message(down); !strings.Contains(msg, "cannot reach the datasource") {
		t.Errorf("unreachable: %s", msg)
	}
	badMap := e.custom()
	badMap.Inline, badMap.Spec.Mapping.Time = true, "msg"
	if msg := message(badMap); !strings.Contains(msg, "time field") {
		t.Errorf("bad time mapping: %s", msg)
	}
}

// TestIntegrationParams 绑定参数原样往返：引号、反斜杠、控制字符、占位符形状的文本、多字节字符。
func TestIntegrationParams(t *testing.T) {
	e := newITEnv(t)
	for _, v := range []string{
		"plain", "", `it's "quoted"`, `back\slash \n \\ \'`, "tab\there\nnewline\r\x00nul\b\f", "{p0:String} {x:Int64}",
		"中文 ’ ‘ émoji 🙂", "'; DROP TABLE telemetry_test.otel_logs; --", "a\\", "%_\\%",
	} {
		b := &binder{}
		raw, err := e.a.query(context.Background(), itRequest(e.otel(), tc.Unrestricted()), "SELECT "+b.str(v)+" FORMAT JSONCompactEachRow", b)
		if err != nil {
			t.Errorf("%q: %v", v, err)
			continue
		}
		lines, err := decodeLines(raw)
		if err != nil || len(lines) != 1 {
			t.Errorf("%q: lines = %v, %v", v, lines, err)
			continue
		}
		if got, _ := cellString(lines[0][0]); got != v {
			t.Errorf("round trip %q = %q", v, got)
		}
	}
}

func TestIntegrationOTelSearch(t *testing.T) {
	e := newITEnv(t)
	ctx := context.Background()
	req := itRequest(e.otel(), tc.Unrestricted())

	// 翻页到底不重不漏：每秒三行同时间戳，另有完全相同的行（同一位置 3 份 / 2 份），页长取会切开它们的值。
	for _, dir := range []string{tc.DirectionDesc, tc.DirectionAsc} {
		for _, limit := range []int32{1, 2, 37, 500} {
			if limit == 1 && dir == tc.DirectionAsc {
				continue // 单行页跑一个方向就够了
			}
			q := itQuery(limit)
			q.Direction = dir
			rows := e.pageAll(req, q)
			if len(rows) != itOTelRows || distinctIDs(rows) != itOTelDistinct {
				t.Errorf("%s limit %d: %d rows, %d distinct; want %d, %d", dir, limit, len(rows), distinctIDs(rows), itOTelRows, itOTelDistinct)
			}
		}
	}

	// 行的形态。
	q := itQuery(5)
	q.Filters = []tc.Filter{{Field: "TraceId", Op: tc.OpEq, Values: []string{e.exec("SELECT lower(hex(MD5('7')))")}}}
	res, err := e.a.Search(ctx, req, &q)
	if err != nil || len(res.Rows) != 1 || res.NextCursor != "" {
		t.Fatalf("row by trace id: %+v, %v", res, err)
	}
	row := res.Rows[0]
	wantStd := map[string]string{
		tc.StdLevel: "DEBUG", tc.StdService: "api", tc.StdCluster: "staging", tc.StdNamespace: "payments",
		tc.StdPod: "payments-pod-3", tc.StdHost: "node-2", tc.StdTraceID: q.Filters[0].Values[0],
	}
	for k, v := range wantStd {
		if row.Std[k] != v {
			t.Errorf("std[%s] = %q, want %q", k, row.Std[k], v)
		}
	}
	if row.Message != "request 7 handled path=/v1/items/0" || row.Level != "DEBUG" || row.TsNs != strconv.FormatInt((itFrom+2000)*1_000_000, 10) ||
		row.Fields["LogAttributes.http.status"] != "500" || row.Fields["ResourceAttributes.k8s.pod.name"] != "payments-pod-3" ||
		row.Fields["SeverityNumber"] != "5" || row.Fields["Body"] != "" || row.Fields["ScopeName"] != "" || row.ContextKey == "" {
		t.Errorf("row = %+v", row)
	}

	// builder 的各种条件，行数与直接查表一致。
	const base = "SELECT count() FROM telemetry_test.otel_logs WHERE "
	cases := []struct {
		name    string
		filters []tc.Filter
		keyword string
		where   string
	}{
		{"eq std", []tc.Filter{{Field: "level", Op: tc.OpEq, Values: []string{"ERROR"}}}, "", "SeverityText = 'ERROR'"},
		{"in map key", []tc.Filter{{Field: "namespace", Op: tc.OpIn, Values: []string{"default", "payments"}}}, "", "ResourceAttributes['k8s.namespace.name'] IN ('default', 'payments')"},
		{"ne + not_in", []tc.Filter{{Field: "service", Op: tc.OpNe, Values: []string{"api"}}, {Field: "LogAttributes.http.status", Op: tc.OpNotIn, Values: []string{"200", "300"}}}, "", "ServiceName != 'api' AND LogAttributes['http.status'] NOT IN ('200', '300')"},
		{"bare attribute key", []tc.Filter{{Field: "user", Op: tc.OpEq, Values: []string{"u3"}}}, "", "LogAttributes['user'] = 'u3'"},
		{"bare resource key", []tc.Filter{{Field: "host.name", Op: tc.OpEq, Values: []string{"node-1"}}}, "", "ResourceAttributes['host.name'] = 'node-1'"},
		// 包含：% 与 _ 是普通字符（只有带 "100%_done" 的行命中，而不是任意字符）；大小写不敏感。
		{"contains literal wildcards", []tc.Filter{{Field: "message", Op: tc.OpContains, Values: []string{"100%_DONE"}}}, "", "position(Body, '100%_done') > 0"},
		{"not_contains", []tc.Filter{{Field: "Body", Op: tc.OpNotContains, Values: []string{"[special]"}}}, "", "position(Body, '[special]') = 0"},
		{"regex", []tc.Filter{{Field: "message", Op: tc.OpRegex, Values: []string{`^request \d+ handled path=/v1/items/[0-2]$`}}}, "", "match(Body, '^request \\\\d+ handled path=/v1/items/[0-2]$')"},
		{"not_regex", []tc.Filter{{Field: "pod", Op: tc.OpNotRegex, Values: []string{"-pod-[01]$"}}}, "", "NOT match(ResourceAttributes['k8s.pod.name'], '-pod-[01]$')"},
		{"exists", []tc.Filter{{Field: "LogAttributes.user", Op: tc.OpExists}, {Field: "ResourceAttributes.nope", Op: tc.OpNotExists}}, "", "1"},
		{"not_exists column", []tc.Filter{{Field: "ScopeName", Op: tc.OpExists}}, "", "0"},
		{"numeric column", []tc.Filter{{Field: "SeverityNumber", Op: tc.OpEq, Values: []string{"17"}}}, "", "SeverityNumber = 17"},
		{"keyword", nil, "PATH=/v1/items/3", "positionCaseInsensitive(Body, 'path=/v1/items/3') > 0"},
		{"injection attempt as value", []tc.Filter{{Field: "level", Op: tc.OpEq, Values: []string{"x' OR '1'='1"}}}, "') OR 1=1 --", "0"},
	}
	for _, c := range cases {
		q := itQuery(500)
		q.Filters, q.Keyword = c.filters, c.keyword
		want := e.direct(base + c.where)
		if got := len(e.pageAll(req, q)); got != want {
			t.Errorf("%s: %d rows, direct query says %d", c.name, got, want)
		}
	}
	if n := e.direct(base + "position(Body, '100%_done') > 0"); n != 62 {
		t.Errorf("seed sanity: %d rows carry the wildcard marker, want 62", n)
	}

	// max_rows 在游标里累计：到了就不再给游标。
	limited := itRequest(e.otel(), tc.Unrestricted())
	limited.Limits.MaxRows = 90
	if rows := e.pageAll(limited, itQuery(40)); len(rows) != 90 {
		t.Errorf("max_rows: got %d rows, want 90", len(rows))
	}

	// 实时追踪：升序 + 游标轮询；取完后游标仍在，再轮询得到空页与同一个游标。
	tail := itQuery(500)
	tail.Direction, tail.Tail = tc.DirectionAsc, true
	var total int
	for i := 0; i < 5; i++ {
		res, err := e.a.Search(ctx, req, &tail)
		if err != nil || res.NextCursor == "" {
			t.Fatalf("tail poll %d: %+v, %v", i, res, err)
		}
		total += len(res.Rows)
		if i >= 2 && (len(res.Rows) != 0 || res.NextCursor != tail.Cursor) {
			t.Errorf("tail poll %d after the end: %d rows, cursor changed = %v", i, len(res.Rows), res.NextCursor != tail.Cursor)
		}
		tail.Cursor = res.NextCursor
	}
	if total != itOTelRows {
		t.Errorf("tail delivered %d rows, want %d", total, itOTelRows)
	}

	// 坏游标、方向不符的游标、查询不合法。
	bad := itQuery(10)
	bad.Cursor = "AAAA"
	if _, err := e.a.Search(ctx, req, &bad); tc.ReasonOf(err) != tc.ReasonQueryInvalid {
		t.Errorf("bad cursor: %v", err)
	}
	for name, q := range map[string]tc.LogQuery{
		"invalid regex":     {Filters: []tc.Filter{{Field: "message", Op: tc.OpRegex, Values: []string{"(unclosed"}}}},
		"unknown column":    {Native: "NoSuchColumn = 1"},
		"type mismatch":     {Native: "SeverityNumber = 'abc'"},
		"non-boolean":       {Native: "Body"},
		"statement keyword": {Native: "1=1 UNION ALL SELECT 1"},
	} {
		q.FromMs, q.ToMs, q.Limit = itFrom, itTo, 10
		if _, err := e.a.Search(ctx, req, &q); tc.ReasonOf(err) != tc.ReasonQueryInvalid {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestIntegrationNative(t *testing.T) {
	e := newITEnv(t)
	req := itRequest(e.otel(), tc.Unrestricted())
	const base = "SELECT count() FROM telemetry_test.otel_logs WHERE "
	// 片段与对照的 WHERE 写法相同时只写一份。
	cases := []struct{ native, where string }{
		{"SeverityText = 'ERROR' AND ResourceAttributes['k8s.namespace.name'] = 'payments'", ""},
		{"level IN ('ERROR', 'WARN') and not (service = 'api' or pod like '%-pod-0')", "SeverityText IN ('ERROR', 'WARN') AND NOT (ServiceName = 'api' OR ResourceAttributes['k8s.pod.name'] LIKE '%-pod-0')"},
		{"SeverityNumber >= 13 AND SeverityNumber < 17", ""},
		{"toInt64OrZero(LogAttributes['http.status']) >= 400 OR LOWER(SeverityText) = 'debug'", "toInt64OrZero(LogAttributes['http.status']) >= 400 OR lower(SeverityText) = 'debug'"},
		{`Body LIKE '%100\%\_done%'`, ""},
		{"Body ILIKE '%SPECIAL%' AND positionCaseInsensitive(Body, 'ITEMS/0') > 0", ""},
		{`match(Body, '^request \\d{3} ') AND NOT endsWith(Body, '6')`, ""},
		{"mapContains(LogAttributes, 'user') AND LogAttributes['user'] NOT IN ('u1', 'u2') AND startsWith(TraceId, 'a')", ""},
		{"length(Body) > 40 OR TraceFlags = 1 OR SeverityNumber IN (5, 9.0, -1)", ""},
		{"Body = 'x'' OR 1=1 --'", "0"},
		{"1=1", "1"},
	}
	for _, c := range cases {
		where := c.where
		if where == "" {
			where = c.native
		}
		q := itQuery(500)
		q.Native = c.native
		want := e.direct(base + where)
		if got := len(e.pageAll(req, q)); got != want {
			t.Errorf("%s: %d rows, direct query says %d", c.native, got, want)
		}
	}
}

// TestIntegrationScope 单 Grant / 多 Grant / 不受限：返回的行全部在范围内，行数与直接查表一致；
// 用户条件（builder 与原生片段）怎么写都拿不到范围外的数据；聚合类结果同样只统计范围内的行。
func TestIntegrationScope(t *testing.T) {
	e := newITEnv(t)
	ctx := context.Background()
	scopes := []struct {
		name  string
		scope tc.Scope
		where string
	}{
		{"unrestricted", tc.Unrestricted(), "1"},
		{
			"single grant",
			tc.Scope{Grants: []tc.Grant{grant(cond("cluster", "prod"), cond("namespace", "default", "payments"))}},
			"ResourceAttributes['k8s.cluster.name'] = 'prod' AND ResourceAttributes['k8s.namespace.name'] IN ('default', 'payments')",
		},
		{
			"multiple grants",
			tc.Scope{Grants: []tc.Grant{
				grant(cond("cluster", "prod"), cond("namespace", "kube-system")),
				grant(cond("cluster", "staging"), cond("pod", "payments-pod-1", "default-pod-0")),
				grant(cond("service", "gateway"), cond("host", "node-4")),
			}},
			"(ResourceAttributes['k8s.cluster.name'] = 'prod' AND ResourceAttributes['k8s.namespace.name'] = 'kube-system')" +
				" OR (ResourceAttributes['k8s.cluster.name'] = 'staging' AND ResourceAttributes['k8s.pod.name'] IN ('payments-pod-1', 'default-pod-0'))" +
				" OR (ServiceName = 'gateway' AND ResourceAttributes['host.name'] = 'node-4')",
		},
		{"no match", tc.Scope{Grants: []tc.Grant{grant(cond("cluster", "elsewhere"))}}, "0"},
		{"injection attempt as scope value", tc.Scope{Grants: []tc.Grant{grant(cond("cluster", "prod') OR ('1'='1"))}}, "0"},
	}
	// 试图越权的用户条件：每一个单独看都能匹配范围外的行。
	attempts := []tc.LogQuery{
		{},
		{Native: "1=1"},
		{Native: "Body != '' OR 1=1"},
		{Native: "cluster != 'prod' OR namespace NOT IN ('default', 'payments') OR NOT (1=0)"},
		{Native: "(ResourceAttributes['k8s.cluster.name'] = 'staging') OR (ServiceName = 'api') OR mapContains(ResourceAttributes, 'host.name')"},
		{Filters: []tc.Filter{{Field: "cluster", Op: tc.OpNe, Values: []string{"prod"}}}},
		{Filters: []tc.Filter{{Field: "namespace", Op: tc.OpIn, Values: []string{"kube-system", "default"}}}},
		{Keyword: "request"},
	}
	const base = "SELECT count() FROM telemetry_test.otel_logs WHERE "
	for _, s := range scopes {
		req := itRequest(e.otel(), s.scope)
		inScope := e.direct(base + s.where)
		if s.name == "unrestricted" && inScope != itOTelRows || strings.Contains(s.name, "grant") && (inScope == 0 || inScope == itOTelRows) {
			t.Fatalf("%s: scope selects %d rows; the case does not discriminate", s.name, inScope)
		}
		for _, q := range attempts {
			q.FromMs, q.ToMs, q.Limit = itFrom, itTo, 97
			rows := e.pageAll(req, q)
			for _, r := range rows {
				if !s.scope.Allows(r.Std) {
					t.Fatalf("%s / %+v: row outside the scope: %v", s.name, q, r.Std)
				}
			}
			if len(rows) > inScope {
				t.Errorf("%s / %+v: %d rows, more than the %d rows in scope", s.name, q, len(rows), inScope)
			}
			// 恒真的用户条件：正好拿到范围内的全部行。
			if (q.Native == "1=1" || q.Native == "Body != '' OR 1=1" || (q.Native == "" && q.Filters == nil && q.Keyword == "") || q.Keyword != "") && len(rows) != inScope {
				t.Errorf("%s / %+v: %d rows, want all %d rows in scope", s.name, q, len(rows), inScope)
			}
		}

		// 直方图、取值统计只数范围内的行。
		q := itQuery(0)
		q.Native = "1=1 OR cluster = 'staging'"
		hist, err := e.a.Histogram(ctx, req, &q)
		if err != nil {
			t.Fatalf("%s: histogram: %v", s.name, err)
		}
		var total int64
		for _, b := range hist.Buckets {
			total += b.Total
		}
		if total != int64(inScope) {
			t.Errorf("%s: histogram counts %d rows, want %d", s.name, total, inScope)
		}
		values, err := e.a.FieldValues(ctx, req, &tc.LogFieldValuesQuery{LogQuery: q, Field: "namespace"})
		if err != nil {
			t.Fatalf("%s: field values: %v", s.name, err)
		}
		total = 0
		for _, v := range values.Values {
			total += v.Count
			if n := e.direct(base + "(" + s.where + ") AND ResourceAttributes['k8s.namespace.name'] = '" + v.Value + "'"); int64(n) != v.Count {
				t.Errorf("%s: namespace %s counted %d, direct query says %d", s.name, v.Value, v.Count, n)
			}
		}
		if total != int64(inScope) {
			t.Errorf("%s: field values count %d rows, want %d", s.name, total, inScope)
		}
	}

	// 范围字段在数据源上没有落点（自建表不映射 host）：该 Grant 匹配不到任何行。
	unmapped := e.custom()
	unmapped.ID, unmapped.Spec.Mapping.Host = "00000000-0000-7000-8000-00000000c003", ""
	rows := e.pageAll(itRequest(unmapped, tc.Scope{Grants: []tc.Grant{grant(cond("host", "node-1"))}}), itQuery(100))
	if len(rows) != 0 {
		t.Errorf("unmapped scope field returned %d rows", len(rows))
	}
}

func TestIntegrationReadonlyAccount(t *testing.T) {
	e := newITEnv(t)
	ctx := context.Background()
	ro := e.target("00000000-0000-7000-8000-00000000c004", itROUser, itROPassword, "otel_logs", tc.CHSchemaOTel)
	req := itRequest(ro, tc.Scope{Grants: []tc.Grant{grant(cond("cluster", "prod"))}})
	key := cacheKey(ro)
	if _, cached := e.a.noSettings.get(key); cached {
		t.Fatal("the downgrade is cached before any query")
	}
	// 只读账号不允许改设置：第一次查询去掉设置重试，并记住结论。
	if err := e.a.Test(ctx, req); err != nil {
		t.Fatalf("Test with the readonly account: %v", err)
	}
	if _, cached := e.a.noSettings.get(key); !cached {
		t.Error("the settings downgrade was not cached")
	}
	want := e.direct("SELECT count() FROM telemetry_test.otel_logs WHERE ResourceAttributes['k8s.cluster.name'] = 'prod'")
	if rows := e.pageAll(req, itQuery(200)); len(rows) != want {
		t.Errorf("readonly account: %d rows, want %d", len(rows), want)
	}
	// 普通账号的查询带着保护性设置，且在只读模式下执行。
	b := &binder{}
	raw, err := e.a.query(ctx, itRequest(e.otel(), tc.Unrestricted()),
		"SELECT toString(getSetting('readonly')), toString(getSetting('max_execution_time')), toString(getSetting('max_result_rows')),"+
			" toString(getSetting('result_overflow_mode')), toString(getSetting('max_memory_usage')) FORMAT JSONCompactEachRow", b)
	if err != nil {
		t.Fatal(err)
	}
	if got := strings.TrimSpace(string(raw)); got != `["1", "20", "20000", "break", "1073741824"]` {
		t.Errorf("settings in effect = %s", got)
	}
	// 只读模式下写不了：即便语句生成有漏洞，也只能是查询。
	if _, err := e.a.query(ctx, itRequest(e.otel(), tc.Unrestricted()), "CREATE TABLE telemetry_test.should_not_exist (a Int8) ENGINE = Memory", &binder{}); err == nil {
		t.Error("a write statement went through")
	}
	// 超时走 max_execution_time，归成超时。
	slow := itRequest(e.otel(), tc.Unrestricted())
	slow.Timeout = time.Second
	_, err = e.a.query(ctx, slow, "SELECT count() FROM numbers(100000000000) WHERE NOT ignore(cityHash64(number)) FORMAT JSONCompactEachRow", &binder{})
	if tc.ReasonOf(err) != tc.ReasonQueryTimeout {
		t.Errorf("slow query: %v", err)
	}
}

func TestIntegrationHistogramFieldsContext(t *testing.T) {
	e := newITEnv(t)
	ctx := context.Background()
	req := itRequest(e.otel(), tc.Unrestricted())

	// 直方图：一小时 → 60 秒一个桶；数据占前 200 秒，每秒 3 行（外加 3 行重复的，都在第一个桶里）。
	q := itQuery(0)
	hist, err := e.a.Histogram(ctx, req, &q)
	if err != nil {
		t.Fatal(err)
	}
	if hist.IntervalMs != 60_000 || len(hist.Buckets) != 4 {
		t.Fatalf("histogram = %+v", hist)
	}
	wantTotals := []int64{183, 180, 180, 60}
	for i, b := range hist.Buckets {
		var byLevel int64
		for _, n := range b.ByLevel {
			byLevel += n
		}
		if b.TsMs != itFrom+int64(i)*60_000 || b.Total != wantTotals[i] || byLevel != b.Total || len(b.ByLevel) != 4 {
			t.Errorf("bucket %d = %+v", i, b)
		}
	}
	q.Filters = []tc.Filter{{Field: "level", Op: tc.OpEq, Values: []string{"ERROR"}}}
	if hist, err = e.a.Histogram(ctx, req, &q); err != nil || len(hist.Buckets) != 4 || len(hist.Buckets[0].ByLevel) != 1 || hist.Buckets[1].Total != 45 {
		t.Errorf("filtered histogram = %+v, %v", hist, err)
	}

	// 字段：表的列 + Map 里采样到的键；标准字段有标注；列出来的名字都能当过滤字段用。
	fields, err := e.a.Fields(ctx, req, &tc.LogFieldsQuery{FromMs: itFrom, ToMs: itTo})
	if err != nil {
		t.Fatal(err)
	}
	byName := map[string]tc.FieldInfo{}
	for _, f := range fields.Fields {
		byName[f.Name] = f
	}
	for name, std := range map[string]string{
		"Timestamp": tc.StdTime, "Body": tc.StdMessage, "SeverityText": tc.StdLevel, "ServiceName": tc.StdService, "SpanId": "",
		"ResourceAttributes": "", "ResourceAttributes.k8s.cluster.name": tc.StdCluster, "ResourceAttributes.k8s.pod.name": tc.StdPod,
		"ResourceAttributes.host.name": tc.StdHost, "LogAttributes.http.status": "", "LogAttributes.user": "",
	} {
		if f, ok := byName[name]; !ok || f.Std != std || f.Type == "" {
			t.Errorf("field %s = %+v, %v; want std %q", name, f, ok, std)
		}
	}
	for _, f := range fields.Fields {
		fq := itQuery(1)
		fq.Filters = []tc.Filter{{Field: f.Name, Op: tc.OpExists}}
		if _, err := e.a.Search(ctx, req, &fq); err != nil {
			t.Errorf("listed field %s cannot be used as a filter: %v", f.Name, err)
		}
	}

	// 取值：按次数降序，至多 20 个，空值不计。
	q = itQuery(0)
	values, err := e.a.FieldValues(ctx, req, &tc.LogFieldValuesQuery{LogQuery: q, Field: "level"})
	if err != nil || len(values.Values) != 4 {
		t.Fatalf("level values = %+v, %v", values, err)
	}
	if !slices.IsSortedFunc(values.Values, func(a, b tc.FieldValue) int { return int(b.Count - a.Count) }) {
		t.Errorf("values are not sorted by count: %+v", values.Values)
	}
	if values, err = e.a.FieldValues(ctx, req, &tc.LogFieldValuesQuery{LogQuery: q, Field: "TraceId"}); err != nil || len(values.Values) != tc.FieldValuesTop {
		t.Errorf("trace id values = %d, %v", len(values.Values), err)
	}
	// 指定个数：limit 就是 Top N 的 N。
	top := q
	top.Limit = 37
	if values, err = e.a.FieldValues(ctx, req, &tc.LogFieldValuesQuery{LogQuery: top, Field: "TraceId"}); err != nil || len(values.Values) != 37 {
		t.Errorf("trace id values with limit 37 = %d, %v", len(values.Values), err)
	}
	if values, err = e.a.FieldValues(ctx, req, &tc.LogFieldValuesQuery{LogQuery: q, Field: "LogAttributes.user"}); err != nil || len(values.Values) != 9 {
		t.Errorf("user values = %+v, %v", values, err)
	}
	if values, err = e.a.FieldValues(ctx, req, &tc.LogFieldValuesQuery{LogQuery: q, Field: "ScopeName"}); err != nil || len(values.Values) != 0 {
		t.Errorf("empty column values = %+v, %v", values, err)
	}

	// 上下文：同一个 pod（连同命名空间、集群）里，该行之前 / 之后的行，升序，含该行本身。
	sq := itQuery(1)
	sq.Filters = []tc.Filter{{Field: "TraceId", Op: tc.OpEq, Values: []string{e.exec("SELECT lower(hex(MD5('300')))")}}}
	res, err := e.a.Search(ctx, req, &sq)
	if err != nil || len(res.Rows) != 1 {
		t.Fatalf("anchor row: %+v, %v", res, err)
	}
	anchor := res.Rows[0]
	// 同一来源的全部行（按时间、次序键升序）作为对照。
	all := itQuery(500)
	all.Direction = tc.DirectionAsc
	all.Filters = []tc.Filter{
		{Field: "pod", Op: tc.OpEq, Values: []string{anchor.Std[tc.StdPod]}},
		{Field: "namespace", Op: tc.OpEq, Values: []string{anchor.Std[tc.StdNamespace]}},
		{Field: "cluster", Op: tc.OpEq, Values: []string{anchor.Std[tc.StdCluster]}},
	}
	source := e.pageAll(req, all)
	at := slices.IndexFunc(source, func(r tc.LogRow) bool { return r.ID == anchor.ID })
	if at < 5 || at+7 >= len(source) {
		t.Fatalf("anchor at %d of %d rows; the case needs neighbours on both sides", at, len(source))
	}
	cres, err := e.a.Context(ctx, req, &tc.LogContextQuery{ContextKey: anchor.ContextKey, TsNs: anchor.TsNs, ID: anchor.ID, Before: 5, After: 7})
	if err != nil || len(cres.Rows) != 13 {
		t.Fatalf("context = %d rows, %v", len(cres.Rows), err)
	}
	for i, r := range cres.Rows {
		if want := source[at-5+i]; r.ID != want.ID {
			t.Errorf("context row %d = %s, want %s", i, r.ID, want.ID)
		}
	}
	// 上下文同样受数据范围约束：范围不含该来源时什么都拿不到。
	other := itRequest(e.otel(), tc.Scope{Grants: []tc.Grant{grant(cond("cluster", "elsewhere"))}})
	if cres, err = e.a.Context(ctx, other, &tc.LogContextQuery{ContextKey: anchor.ContextKey, TsNs: anchor.TsNs, ID: anchor.ID, Before: 5, After: 5}); err != nil || len(cres.Rows) != 0 {
		t.Errorf("context outside the scope = %d rows, %v", len(cres.Rows), err)
	}
	for _, bad := range []tc.LogContextQuery{
		{ContextKey: "AAAA", TsNs: anchor.TsNs, ID: anchor.ID},
		{ContextKey: anchor.ContextKey, TsNs: anchor.TsNs, ID: "nope"},
		{ContextKey: anchor.ContextKey, TsNs: "12", ID: anchor.ID},
	} {
		if _, err := e.a.Context(ctx, req, &bad); tc.ReasonOf(err) != tc.ReasonQueryInvalid {
			t.Errorf("bad context query %+v: %v", bad, err)
		}
	}
}

func TestIntegrationCustomSchema(t *testing.T) {
	e := newITEnv(t)
	ctx := context.Background()
	req := itRequest(e.custom(), tc.Unrestricted())
	const base = "SELECT count() FROM telemetry_test.app_logs WHERE "

	for _, dir := range []string{tc.DirectionDesc, tc.DirectionAsc} {
		q := itQuery(33)
		q.Direction = dir
		if rows := e.pageAll(req, q); len(rows) != itCustomRows || distinctIDs(rows) != itCustomRows {
			t.Errorf("%s: %d rows, %d distinct; want %d", dir, len(rows), distinctIDs(rows), itCustomRows)
		}
	}

	q := itQuery(5)
	q.Filters = []tc.Filter{{Field: "trace_id", Op: tc.OpEq, Values: []string{e.exec("SELECT lower(hex(MD5('7')))")}}}
	res, err := e.a.Search(ctx, req, &q)
	if err != nil || len(res.Rows) != 1 {
		t.Fatalf("row by trace id: %+v, %v", res, err)
	}
	row := res.Rows[0]
	if row.Message != "job 7 step 2" || row.Level != "warn" || row.Std[tc.StdService] != "search" || row.Std[tc.StdCluster] != "staging" ||
		row.Std[tc.StdNamespace] != "team-b" || row.Std[tc.StdPod] != "pod-1" || row.Std[tc.StdHost] != "node-1" ||
		row.TsNs != strconv.FormatInt((itFrom+3000)*1_000_000, 10) || row.Fields["code"] != "500" || row.Fields["note"] != "note-7" ||
		row.Fields["attrs.user"] != "u7" || row.Fields["msg"] != "" || row.Fields["ts"] != "" {
		t.Errorf("row = %+v", row)
	}

	cases := []struct {
		name  string
		q     tc.LogQuery
		where string
	}{
		{"std on map key", tc.LogQuery{Filters: []tc.Filter{{Field: "namespace", Op: tc.OpEq, Values: []string{"team-a"}}}}, "attrs['k8s.ns'] = 'team-a'"},
		{"int column", tc.LogQuery{Filters: []tc.Filter{{Field: "code", Op: tc.OpIn, Values: []string{"400", "500"}}}}, "code IN (400, 500)"},
		{"nullable exists", tc.LogQuery{Filters: []tc.Filter{{Field: "note", Op: tc.OpExists}}}, "note IS NOT NULL"},
		{"nullable not_exists", tc.LogQuery{Filters: []tc.Filter{{Field: "note", Op: tc.OpNotExists}}}, "note IS NULL"},
		{"keyword", tc.LogQuery{Keyword: "STEP 3"}, "positionCaseInsensitive(msg, 'step 3') > 0"},
		{"native", tc.LogQuery{Native: "code >= 400 AND attrs['user'] IN ('u1', 'u2') AND level != 'info'"}, "code >= 400 AND attrs['user'] IN ('u1', 'u2') AND lvl != 'info'"},
		{"native std", tc.LogQuery{Native: "namespace = 'team-c' OR (host = 'node-0' AND service = 'billing')"}, "attrs['k8s.ns'] = 'team-c' OR (node = 'node-0' AND app = 'billing')"},
		{"native nullable", tc.LogQuery{Native: "note LIKE 'note-1%' AND NOT startsWith(pod, 'pod-5')"}, "note LIKE 'note-1%' AND NOT startsWith(pod, 'pod-5')"},
	}
	for _, c := range cases {
		c.q.FromMs, c.q.ToMs, c.q.Limit = itFrom, itTo, 150
		want := e.direct(base + c.where)
		if got := len(e.pageAll(req, c.q)); got != want || want == 0 {
			t.Errorf("%s: %d rows, direct query says %d", c.name, got, want)
		}
	}

	// 数据范围：命名空间在属性 Map 里，集群与主机是列。
	scope := tc.Scope{Grants: []tc.Grant{
		grant(cond("cluster", "prod"), cond("namespace", "team-a", "team-b")),
		grant(cond("host", "node-2"), cond("service", "search")),
	}}
	inScope := e.direct(base + "(cluster = 'prod' AND attrs['k8s.ns'] IN ('team-a', 'team-b')) OR (node = 'node-2' AND app = 'search')")
	scoped := itRequest(e.custom(), scope)
	for _, native := range []string{"", "1=1", "cluster = 'staging' OR namespace = 'team-c' OR 1=1"} {
		q := itQuery(64)
		q.Native = native
		rows := e.pageAll(scoped, q)
		for _, r := range rows {
			if !scope.Allows(r.Std) {
				t.Fatalf("native %q: row outside the scope: %v", native, r.Std)
			}
		}
		if len(rows) != inScope || inScope == 0 || inScope == itCustomRows {
			t.Errorf("native %q: %d rows, want %d", native, len(rows), inScope)
		}
	}

	// 直方图（毫秒时间列）、字段、取值、上下文。
	hq := itQuery(0)
	hist, err := e.a.Histogram(ctx, scoped, &hq)
	var total int64
	if err == nil {
		for _, b := range hist.Buckets {
			total += b.Total
		}
	}
	if err != nil || total != int64(inScope) || hist.IntervalMs != 60_000 {
		t.Errorf("histogram: %d rows, want %d; %v", total, inScope, err)
	}
	fields, err := e.a.Fields(ctx, req, &tc.LogFieldsQuery{FromMs: itFrom, ToMs: itTo})
	if err != nil {
		t.Fatal(err)
	}
	std := map[string]string{}
	for _, f := range fields.Fields {
		std[f.Name] = f.Std
	}
	if std["ts"] != tc.StdTime || std["attrs.k8s.ns"] != tc.StdNamespace || std["node"] != tc.StdHost || len(std) != 13 {
		t.Errorf("fields = %v", std)
	}
	values, err := e.a.FieldValues(ctx, req, &tc.LogFieldValuesQuery{LogQuery: itQuery(0), Field: "code"})
	if err != nil || len(values.Values) != 4 || values.Values[0].Count != 100 {
		t.Errorf("code values = %+v, %v", values, err)
	}
	cres, err := e.a.Context(ctx, req, &tc.LogContextQuery{ContextKey: row.ContextKey, TsNs: row.TsNs, ID: row.ID, Before: 100, After: 2})
	// 该行是这个来源的第一行：往前没有，往后两行。
	if err != nil || len(cres.Rows) != 3 || cres.Rows[0].ID != row.ID {
		t.Fatalf("context = %d rows, %v", len(cres.Rows), err)
	}
	for _, r := range cres.Rows {
		if r.Std[tc.StdPod] != "pod-1" || r.Std[tc.StdNamespace] != "team-b" || r.Std[tc.StdCluster] != "staging" {
			t.Errorf("context row from another source: %v", r.Std)
		}
	}
}

// 实时追踪的契约（tc.LogQuery.Tail）：每次都给游标（没有行也给），不受 max_rows 约束，追到头后再写入的数据能接着拿到。
// 用独立的表，不动其它用例依赖的那批数据。
func TestIntegrationTailContract(t *testing.T) {
	e := newITEnv(t)
	table := fmt.Sprintf("tail_%d", time.Now().UnixNano())
	e.exec("CREATE TABLE " + itDatabase + "." + table + " (ts DateTime64(3, 'UTC'), msg String) ENGINE = MergeTree ORDER BY ts")
	t.Cleanup(func() { e.exec("DROP TABLE IF EXISTS " + itDatabase + "." + table) })
	base := time.Now().Add(-time.Minute).UnixMilli()
	n := 0
	put := func(count int) {
		t.Helper()
		values := make([]string, 0, count)
		for range count {
			values = append(values, fmt.Sprintf("(fromUnixTimestamp64Milli(%d), 'tail-%d')", base+int64(n), n))
			n++
		}
		e.exec("INSERT INTO " + itDatabase + "." + table + " VALUES " + strings.Join(values, ", "))
	}
	target := e.target("", e.admin.Spec.Connection.Username, e.admin.Secret, table, tc.CHSchemaCustom)
	target.Spec.Mapping, target.Spec.ClickHouse.AttrsColumn = tc.Mapping{Time: "ts", Message: "msg"}, ""
	req := itRequest(target, tc.Unrestricted())
	req.Limits.MaxRows = 4 // 追踪不累计 max_rows：下面一共要取 9 行
	q := tc.LogQuery{FromMs: base - 1000, ToMs: base + 60_000, Limit: 3, Direction: tc.DirectionAsc, Tail: true}
	var got []string
	poll := func(want int) {
		t.Helper()
		res, err := e.a.Search(context.Background(), req, &q)
		if err != nil {
			t.Fatal(err)
		}
		if res.NextCursor == "" {
			t.Fatalf("tail poll returned no cursor (rows = %d)", len(res.Rows))
		}
		if len(res.Rows) != want {
			t.Fatalf("tail poll rows = %d, want %d", len(res.Rows), want)
		}
		for _, r := range res.Rows {
			got = append(got, r.Message)
		}
		q.Cursor = res.NextCursor
	}
	poll(0) // 首次轮询还没有数据：给起点游标
	poll(0) // 拿着起点游标再问一次：仍然可用
	put(5)
	poll(3)
	poll(2)
	poll(0) // 追到头：游标原样返回
	put(4)
	poll(3)
	poll(1)
	poll(0)
	for i, m := range got {
		if m != fmt.Sprintf("tail-%d", i) {
			t.Fatalf("row %d = %q; all = %v", i, m, got)
		}
	}
	if len(got) != 9 {
		t.Fatalf("got %d rows, want 9", len(got))
	}
}
