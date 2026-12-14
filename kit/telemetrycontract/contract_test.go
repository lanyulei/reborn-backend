package telemetrycontract

import (
	"bytes"
	"encoding/json"
	"net/http"
	"reflect"
	"strings"
	"testing"
)

func TestKindsAndCapabilities(t *testing.T) {
	t.Parallel()
	for _, k := range Kinds() {
		sig, ok := KindSignal(k)
		if !ok || !ValidSignal(sig) {
			t.Fatalf("kind %q has no signal", k)
		}
		c := CapabilitiesOf(k)
		switch sig {
		case SignalLog:
			if !c.Histogram || !c.Fields || c.Services {
				t.Fatalf("log kind %q capabilities = %+v", k, c)
			}
		case SignalTrace:
			if !c.Services || c.Histogram || c.Native {
				t.Fatalf("trace kind %q capabilities = %+v", k, c)
			}
		case SignalLink:
			if c != (Capabilities{}) {
				t.Fatalf("link kind must have no capability, got %+v", c)
			}
		}
	}
	if _, ok := KindSignal("splunk"); ok {
		t.Fatal("unknown kind must not resolve")
	}
	if CapabilitiesOf("splunk") != (Capabilities{}) {
		t.Fatal("unknown kind must have no capability")
	}
}

func TestReasonStatus(t *testing.T) {
	t.Parallel()
	cases := map[string]int{
		ReasonPlaneUnavailable: 503, ReasonDatasourceNotFound: 404, ReasonDatasourceNameExists: 409, ReasonDatasourceInUse: 409,
		ReasonDatasourceDisabled: 409, ReasonDatasourceUnreachable: 502, ReasonDatasourceAddressBlocked: 400,
		ReasonQueryInvalid: 400, ReasonQueryTimeout: 504, ReasonRangeTooLarge: 400, ReasonScopeDenied: 403,
		ReasonScopeTooComplex: 400, ReasonBusy: 429, ReasonVersionConflict: 409, ReasonUnsupported: 400, ReasonForbidden: 403,
	}
	for reason, want := range cases {
		if got, ok := ReasonStatus(reason); !ok || got != want {
			t.Errorf("ReasonStatus(%s) = %d, %v; want %d", reason, got, ok, want)
		}
		if !strings.HasPrefix(reason, "TELEMETRY_") {
			t.Errorf("reason %q lacks the TELEMETRY_ prefix", reason)
		}
	}
	if got, ok := ReasonStatus("NOPE"); ok || got != http.StatusInternalServerError {
		t.Fatalf("unknown reason = %d, %v", got, ok)
	}
	err := Errorf(ReasonBusy, "datasource %s is busy", "x")
	if ReasonOf(err) != ReasonBusy || err.Status() != 429 {
		t.Fatalf("Errorf = %v", err)
	}
}

func TestOpPaths(t *testing.T) {
	t.Parallel()
	seen := map[string]bool{}
	for _, op := range append(Ops(), OpStatus) {
		p := OpPath(op)
		if !strings.HasPrefix(p, "/internal/telemetry/v1/") || strings.HasSuffix(p, "/") || seen[p] {
			t.Fatalf("bad or duplicate path %q", p)
		}
		seen[p] = true
	}
}

func TestSpecRoundTrip(t *testing.T) {
	t.Parallel()
	in := DatasourceSpec{
		Connection: Connection{URL: "https://es:9200", AuthType: AuthBasic, Username: "u", HeaderNames: []string{"X-Key"}, TimeoutMs: 5000},
		Mapping:    Mapping{Time: "@timestamp", Message: "log", Namespace: "kubernetes.namespace_name"},
		Limits:     Limits{PageSize: 200},
		K8sScope:   true, K8sCluster: "prod", Env: "prod",
		ES: &ESSpec{Index: "logs-*", Flavor: ESFlavorOpenSearch},
	}
	raw, err := json.Marshal(in)
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{`"auth_type"`, `"header_names"`, `"timeout_ms"`, `"k8s_scope"`, `"k8s_cluster"`, `"page_size"`, `"es"`} {
		if !strings.Contains(string(raw), key) {
			t.Fatalf("stored spec lacks %s: %s", key, raw)
		}
	}
	var out DatasourceSpec
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(in, out) {
		t.Fatalf("round trip = %+v", out)
	}
	if got := out.Limits.WithDefaults(); got.MaxRangeHours != 168 || got.PageSize != 200 || got.MaxRows != 10000 || got.Concurrency != 10 {
		t.Fatalf("limits defaults = %+v", got)
	}
	if got := (Limits{PageSize: 9999}).WithDefaults().PageSize; got != MaxPageSize {
		t.Fatalf("page size clamp = %d", got)
	}
	if (Connection{}).Timeout() != DefaultTimeoutMs || (Connection{TimeoutMs: 99999}).Timeout() != MaxTimeoutMs {
		t.Fatal("connection timeout defaults")
	}
	if out.Mapping.Field(StdNamespace) != "kubernetes.namespace_name" || out.Mapping.Std("@timestamp") != StdTime || out.Mapping.Std("nope") != "" {
		t.Fatal("mapping lookup")
	}
}

func TestSettingsDefaults(t *testing.T) {
	t.Parallel()
	got := (Settings{QueryTimeoutSeconds: 600, UserConcurrency: 5}).WithDefaults()
	want := Settings{DefaultRangeMinutes: 15, QueryTimeoutSeconds: 30, UserConcurrency: 5, ExportMaxRows: 50000, AuditRetentionDays: 180, TailMaxMinutes: 30}
	if got != want {
		t.Fatalf("settings = %+v", got)
	}
}

func TestValidFieldName(t *testing.T) {
	t.Parallel()
	for _, ok := range []string{"level", "@timestamp", "_id", "kubernetes.labels.app/name", "k8s-pod", "a", strings.Repeat("a", 128)} {
		if !ValidFieldName(ok) {
			t.Errorf("%q should be valid", ok)
		}
	}
	for _, bad := range []string{"", "1abc", ".a", "a b", "a;drop", "a\"b", "a`b", "a'b", "a{b}", "字段", "a\nb", "-a", strings.Repeat("a", 129)} {
		if ValidFieldName(bad) {
			t.Errorf("%q should be invalid", bad)
		}
	}
	for _, k := range StdKeys() {
		if !IsStdKey(k) || !ValidFieldName(k) {
			t.Errorf("std key %q", k)
		}
	}
}

func TestResolveField(t *testing.T) {
	t.Parallel()
	m := Mapping{Service: "app", Namespace: "kubernetes.namespace_name"}
	if f, std, ok := ResolveField(m, StdService); !ok || f != "app" || std != StdService {
		t.Fatalf("std mapped = %q %q %v", f, std, ok)
	}
	if _, _, ok := ResolveField(m, StdCluster); ok {
		t.Fatal("unmapped std key must not resolve")
	}
	if f, std, ok := ResolveField(m, "kubernetes.namespace_name"); !ok || f != "kubernetes.namespace_name" || std != StdNamespace {
		t.Fatalf("raw mapped = %q %q %v", f, std, ok)
	}
	if f, std, ok := ResolveField(m, "custom.field"); !ok || f != "custom.field" || std != "" {
		t.Fatalf("raw = %q %q %v", f, std, ok)
	}
	if _, _, ok := ResolveField(m, "bad field"); ok {
		t.Fatal("invalid name must not resolve")
	}
}

func cond(field string, values ...string) Cond { return Cond{Field: field, Values: values} }
func grant(conds ...Cond) Grant                { return Grant{Conds: conds} }

func TestNormalizeScope(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		in   []Grant
		want Scope
	}{
		{"empty input is denied", nil, Scope{}},
		{"empty conds is unrestricted", []Grant{grant(cond(StdCluster, "a")), grant()}, Unrestricted()},
		{
			"values deduped and sorted, conds ordered",
			[]Grant{grant(cond(StdNamespace, "b", "a", "b", ""), cond(StdCluster, "c1"))},
			Scope{Grants: []Grant{grant(cond(StdCluster, "c1"), cond(StdNamespace, "a", "b"))}},
		},
		{
			"narrower grant is dropped",
			[]Grant{grant(cond(StdCluster, "c1"), cond(StdNamespace, "a")), grant(cond(StdCluster, "c1"))},
			Scope{Grants: []Grant{grant(cond(StdCluster, "c1"))}},
		},
		{
			"subset values are dropped regardless of order",
			[]Grant{grant(cond(StdNamespace, "a")), grant(cond(StdNamespace, "a", "b")), grant(cond(StdNamespace, "b"))},
			Scope{Grants: []Grant{grant(cond(StdNamespace, "a", "b"))}},
		},
		{
			"duplicates collapse",
			[]Grant{grant(cond(StdService, "x")), grant(cond(StdService, "x"))},
			Scope{Grants: []Grant{grant(cond(StdService, "x"))}},
		},
		{
			"unrelated grants are both kept",
			[]Grant{grant(cond(StdCluster, "c2"), cond(StdNamespace, "a")), grant(cond(StdCluster, "c1"))},
			Scope{Grants: []Grant{grant(cond(StdCluster, "c1")), grant(cond(StdCluster, "c2"), cond(StdNamespace, "a"))}},
		},
		{
			"same field twice intersects",
			[]Grant{grant(cond(StdNamespace, "a", "b"), cond(StdNamespace, "b", "c"))},
			Scope{Grants: []Grant{grant(cond(StdNamespace, "b"))}},
		},
		{"empty intersection drops the grant", []Grant{grant(cond(StdNamespace, "a"), cond(StdNamespace, "b"))}, Scope{}},
		{"cond with only blank values drops the grant, not widens it", []Grant{grant(cond(StdNamespace, ""))}, Scope{}},
		{"unknown field drops the grant", []Grant{grant(cond("level", "error"))}, Scope{}},
	}
	for _, tc := range cases {
		got, err := NormalizeScope(tc.in)
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		if !reflect.DeepEqual(got, tc.want) {
			t.Errorf("%s: got %+v, want %+v", tc.name, got, tc.want)
		}
	}
	if !(Scope{}).Denied() || Unrestricted().Denied() {
		t.Fatal("Denied")
	}
}

func TestNormalizeScope_TooComplexAndInputUntouched(t *testing.T) {
	t.Parallel()
	var many []Grant
	for i := range MaxGrants + 1 {
		many = append(many, grant(cond(StdNamespace, strings.Repeat("n", i+1))))
	}
	if _, err := NormalizeScope(many); ReasonOf(err) != ReasonScopeTooComplex {
		t.Fatalf("want TELEMETRY_SCOPE_TOO_COMPLEX, got %v", err)
	}
	if _, err := NormalizeScope(many[:MaxGrants]); err != nil {
		t.Fatalf("exactly %d grants must pass: %v", MaxGrants, err)
	}
	in := []Grant{grant(cond(StdNamespace, "b", "a"))}
	if _, err := NormalizeScope(in); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(in[0].Conds[0].Values, []string{"b", "a"}) {
		t.Fatal("NormalizeScope must not modify its input")
	}
}

func TestScopeAllows(t *testing.T) {
	t.Parallel()
	s, err := NormalizeScope([]Grant{
		grant(cond(StdCluster, "prod"), cond(StdNamespace, "pay", "order")),
		grant(cond(StdService, "gateway")),
	})
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		row  map[string]string
		want bool
	}{
		{map[string]string{StdCluster: "prod", StdNamespace: "pay"}, true},
		{map[string]string{StdCluster: "prod", StdNamespace: "order", StdService: "x"}, true},
		{map[string]string{StdCluster: "prod", StdNamespace: "kube-system"}, false},
		{map[string]string{StdCluster: "test", StdNamespace: "pay"}, false},
		{map[string]string{StdNamespace: "pay"}, false},                          // 缺 cluster：不通过
		{map[string]string{StdCluster: "prod", StdNamespace: ""}, false},         // 空值：不通过
		{map[string]string{StdService: "gateway", StdCluster: "anything"}, true}, // 第二个 Grant
		{map[string]string{StdService: "Gateway"}, false},                        // 区分大小写
		{map[string]string{}, false},
		{nil, false},
	}
	for _, tc := range cases {
		if got := s.Allows(tc.row); got != tc.want {
			t.Errorf("Allows(%v) = %v, want %v", tc.row, got, tc.want)
		}
	}
	if !Unrestricted().Allows(nil) {
		t.Fatal("unrestricted allows everything")
	}
	if (Scope{}).Allows(map[string]string{StdCluster: "prod"}) {
		t.Fatal("denied scope allows nothing")
	}
	if got := s.Fields(); !reflect.DeepEqual(got, []string{StdCluster, StdNamespace, StdService}) {
		t.Fatalf("Fields = %v", got)
	}
}

func TestValidateConds(t *testing.T) {
	t.Parallel()
	if err := ValidateConds(nil); err != nil {
		t.Fatalf("empty conds are valid: %v", err)
	}
	if err := ValidateConds([]Cond{cond(StdCluster, "a"), cond(StdNamespace, "b")}); err != nil {
		t.Fatal(err)
	}
	for name, conds := range map[string][]Cond{
		"non-scope field": {cond(StdLevel, "error")},
		"raw field":       {cond("kubernetes.namespace_name", "a")},
		"duplicate field": {cond(StdCluster, "a"), cond(StdCluster, "b")},
		"no values":       {cond(StdCluster)},
		"blank value":     {cond(StdCluster, "")},
		"padded value":    {cond(StdCluster, " a")},
	} {
		if err := ValidateConds(conds); ReasonOf(err) != ReasonQueryInvalid {
			t.Errorf("%s: want TELEMETRY_QUERY_INVALID, got %v", name, err)
		}
	}
}

func TestLogQueryValidate(t *testing.T) {
	t.Parallel()
	ok := func() *LogQuery { return &LogQuery{FromMs: 1000, ToMs: 2000} }
	if err := ok().Validate(); err != nil {
		t.Fatal(err)
	}
	mutations := map[string]func(*LogQuery){
		"range reversed":   func(q *LogQuery) { q.ToMs = 500 },
		"range missing":    func(q *LogQuery) { q.FromMs = 0 },
		"native too long":  func(q *LogQuery) { q.Native = strings.Repeat("a", MaxNativeBytes+1) },
		"keyword too long": func(q *LogQuery) { q.Keyword = strings.Repeat("字", MaxKeywordRunes+1) },
		"too many filters": func(q *LogQuery) { q.Filters = make([]Filter, MaxFilters+1) },
		"bad filter field": func(q *LogQuery) { q.Filters = []Filter{{Field: "a b", Op: OpEq, Values: []string{"x"}}} },
		"bad filter op":    func(q *LogQuery) { q.Filters = []Filter{{Field: "a", Op: "like", Values: []string{"x"}}} },
		"eq needs a value": func(q *LogQuery) { q.Filters = []Filter{{Field: "a", Op: OpEq}} },
		"exists no value":  func(q *LogQuery) { q.Filters = []Filter{{Field: "a", Op: OpExists, Values: []string{"x"}}} },
		"in too many": func(q *LogQuery) {
			q.Filters = []Filter{{Field: "a", Op: OpIn, Values: make([]string, MaxFilterValues+1)}}
		},
		"limit over page":   func(q *LogQuery) { q.Limit = MaxPageSize + 1 },
		"limit over export": func(q *LogQuery) { q.Export = true; q.Limit = MaxExportLimit + 1 },
		"bad direction":     func(q *LogQuery) { q.Direction = "up" },
	}
	for name, mutate := range mutations {
		q := ok()
		mutate(q)
		if err := q.Validate(); ReasonOf(err) != ReasonQueryInvalid {
			t.Errorf("%s: want TELEMETRY_QUERY_INVALID, got %v", name, err)
		}
	}
	exp := ok()
	exp.Export, exp.Limit = true, MaxExportLimit
	if err := exp.Validate(); err != nil {
		t.Fatalf("export limit: %v", err)
	}
	if err := CheckRange(0+1, 1+169*3600*1000, 168); ReasonOf(err) != ReasonRangeTooLarge {
		t.Fatalf("want TELEMETRY_RANGE_TOO_LARGE, got %v", err)
	}
	if err := CheckRange(1, 1+168*3600*1000, 168); err != nil {
		t.Fatalf("exact limit must pass: %v", err)
	}
}

func TestTraceQueriesValidate(t *testing.T) {
	t.Parallel()
	if err := (&TraceQuery{FromMs: 1, ToMs: 2, Tags: map[string]string{"http.status_code": "500"}, Limit: 100}).Validate(); err != nil {
		t.Fatal(err)
	}
	if err := (&TraceQuery{FromMs: 1, ToMs: 2, MinDurationMs: 10, MaxDurationMs: 5}).Validate(); err == nil {
		t.Fatal("reversed duration range must fail")
	}
	if err := (&TraceQuery{FromMs: 1, ToMs: 2, Tags: map[string]string{"a b": "x"}}).Validate(); err == nil {
		t.Fatal("bad tag key must fail")
	}
	if err := (&GetTraceQuery{TraceID: "4bf92f3577b34da6a3ce929d0e0e4736"}).Validate(); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []string{"", "xyz", "abc/../", strings.Repeat("a", 65)} {
		if err := (&GetTraceQuery{TraceID: bad}).Validate(); err == nil {
			t.Errorf("trace id %q must fail", bad)
		}
	}
	if err := (&LogContextQuery{ContextKey: "k", TsNs: "1700000000000000000", Before: 10, After: 10}).Validate(); err != nil {
		t.Fatal(err)
	}
	if err := (&LogContextQuery{ContextKey: "k", TsNs: "17e9"}).Validate(); err == nil {
		t.Fatal("non-decimal ts_ns must fail")
	}
}

func TestHistogramInterval(t *testing.T) {
	t.Parallel()
	for _, span := range []int64{1000, 15 * 60000, 3600000, 24 * 3600000, 7 * 24 * 3600000} {
		iv := HistogramInterval(0, span)
		if n := span / iv; n > HistogramBuckets || n < 1 {
			t.Errorf("span %dms → interval %dms → %d buckets", span, iv, n)
		}
	}
	if HistogramInterval(10, 10) <= 0 {
		t.Fatal("empty range must still give a positive interval")
	}
}

func TestMaskRuleCompile(t *testing.T) {
	t.Parallel()
	if _, err := CompileMaskRule(MaskRule{Pattern: `\d{11}`, Mode: MaskModeKeep, KeepHead: 3, KeepTail: 4}); err != nil {
		t.Fatal(err)
	}
	for name, r := range map[string]MaskRule{
		"empty pattern":     {Mode: MaskModeReplace},
		"too long":          {Pattern: strings.Repeat("a", MaxMaskPatternLen+1), Mode: MaskModeReplace},
		"bad regex":         {Pattern: `(`, Mode: MaskModeReplace},
		"lookahead (RE2)":   {Pattern: `a(?=b)`, Mode: MaskModeReplace},
		"matches empty":     {Pattern: `\d*`, Mode: MaskModeReplace},
		"bad mode":          {Pattern: `a`, Mode: 3},
		"keep out of range": {Pattern: `a`, Mode: MaskModeKeep, KeepHead: MaxMaskKeep + 1},
		"bad field":         {Pattern: `a`, Mode: MaskModeReplace, Fields: []string{"a b"}},
	} {
		if _, err := CompileMaskRule(r); err == nil {
			t.Errorf("%s: must fail", name)
		}
	}
}

func TestMaskApply(t *testing.T) {
	t.Parallel()
	replace, err := CompileMaskRule(MaskRule{Pattern: `(?i)bearer\s+[a-z0-9._-]+`, Mode: MaskModeReplace})
	if err != nil {
		t.Fatal(err)
	}
	if got := replace.Apply("Authorization: Bearer abc.def-1 ok"); got != "Authorization: *** ok" {
		t.Fatalf("replace = %q", got)
	}
	keep, err := CompileMaskRule(MaskRule{Pattern: `1[3-9]\d{9}`, Mode: MaskModeKeep, KeepHead: 3, KeepTail: 4})
	if err != nil {
		t.Fatal(err)
	}
	if got := keep.Apply("tel 13812345678, 13900001111"); got != "tel 138****5678, 139****1111" {
		t.Fatalf("keep = %q", got)
	}
	// 片段不比 head+tail 长：全部遮住，不原样放出。
	short, _ := CompileMaskRule(MaskRule{Pattern: `\d+`, Mode: MaskModeKeep, KeepHead: 3, KeepTail: 4})
	if got := short.Apply("pin 1234567 and 12345678"); got != "pin ******* and 123*5678" {
		t.Fatalf("short = %q", got)
	}
	// 按字符而不是字节保留。
	cjk, _ := CompileMaskRule(MaskRule{Pattern: `姓名：\p{Han}+`, Mode: MaskModeKeep, KeepHead: 4, KeepTail: 0})
	if got := cjk.Apply("姓名：张三丰"); got != "姓名：张**" {
		t.Fatalf("cjk = %q", got)
	}
}

func TestMasker(t *testing.T) {
	t.Parallel()
	rules := []MaskRule{
		{ID: "phone", Pattern: `1[3-9]\d{9}`, Mode: MaskModeKeep, KeepHead: 3, KeepTail: 4, Enabled: true},
		{ID: "token", Pattern: `tok_[a-z0-9]+`, Mode: MaskModeReplace, Fields: []string{"auth", MaskFieldMessage}, Enabled: true},
		{ID: "other-ds", Pattern: `secret`, Mode: MaskModeReplace, DatasourceIDs: []string{"ds2"}, Enabled: true},
		{ID: "disabled", Pattern: `user`, Mode: MaskModeReplace},
		{ID: "broken", Pattern: `(`, Mode: MaskModeReplace, Enabled: true},
	}
	m, invalid := NewMasker(rules, "ds1")
	if !reflect.DeepEqual(invalid, []string{"broken"}) {
		t.Fatalf("invalid = %v", invalid)
	}
	row := LogRow{
		Message: "user 13812345678 tok_abc secret",
		Std:     map[string]string{StdService: "svc-13812345678"},
		Fields:  map[string]string{"auth": "tok_abc", "note": "tok_abc 13812345678"},
	}
	m.Row(&row)
	if row.Message != "user 138****5678 *** secret" {
		t.Fatalf("message = %q", row.Message)
	}
	if row.Fields["auth"] != "***" || row.Fields["note"] != "tok_abc 138****5678" {
		t.Fatalf("fields = %v", row.Fields)
	}
	if row.Std[StdService] != "svc-13812345678" {
		t.Fatal("std values must not be masked")
	}
	sp := Span{
		Attributes: map[string]string{"auth": "tok_x"}, Resource: map[string]string{"phone": "13812345678"},
		Events: []SpanEvent{{Attributes: map[string]string{"auth": "tok_y"}}},
	}
	m.Span(&sp)
	if sp.Attributes["auth"] != "***" || sp.Resource["phone"] != "138****5678" || sp.Events[0].Attributes["auth"] != "***" {
		t.Fatalf("span = %+v", sp)
	}
	if m2, _ := NewMasker(rules, "ds2"); m2.Message("secret") != "***" {
		t.Fatal("datasource-scoped rule must apply to its datasource")
	}
	var nilMasker *Masker
	if !nilMasker.Empty() || nilMasker.Message("x") != "x" {
		t.Fatal("nil masker is a no-op")
	}
}

func TestLinkMatches(t *testing.T) {
	t.Parallel()
	ctx := map[string]string{"cluster": "prod", "namespace": "pay"}
	if !LinkMatches(nil, ctx) {
		t.Fatal("empty match is the fallback")
	}
	if !LinkMatches([]LinkMatch{{Key: "cluster", Values: []string{"prod", "stage"}}, {Key: "namespace", Values: []string{"pay"}}}, ctx) {
		t.Fatal("all conditions satisfied")
	}
	if LinkMatches([]LinkMatch{{Key: "cluster", Values: []string{"prod"}}, {Key: "pod", Values: []string{"x"}}}, ctx) {
		t.Fatal("missing key must not match")
	}
}

func TestEnvelopeAndSealedHeaders(t *testing.T) {
	t.Parallel()
	env, err := NewEnvelope("ds", Unrestricted(), &LogQuery{FromMs: 1, ToMs: 2, Keyword: "x"})
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := json.Marshal(env)
	var out Envelope
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatal(err)
	}
	var q LogQuery
	if err := json.Unmarshal(out.Query, &q); err != nil || q.Keyword != "x" || !out.Scope.Unrestricted || out.DatasourceID != "ds" {
		t.Fatalf("envelope round trip = %+v / %+v", out, q)
	}
	// 「无权」与「不受限」在线上必须可区分：scope 恒带 unrestricted 键。
	denied, _ := json.Marshal(Envelope{})
	if !strings.Contains(string(denied), `"unrestricted":false`) {
		t.Fatalf("denied scope must be explicit on the wire: %s", denied)
	}
	sealed, err := EncodeSealedHeaders(SealedHeaders{"X-Key": {0x01, 0xff}})
	if err != nil {
		t.Fatal(err)
	}
	h, err := DecodeSealedHeaders(sealed)
	if err != nil || !bytes.Equal(h["X-Key"], []byte{0x01, 0xff}) {
		t.Fatalf("sealed headers = %v, %v", h, err)
	}
	if raw, _ := EncodeSealedHeaders(nil); raw != nil {
		t.Fatal("empty sealed headers encode to nil")
	}
	if h, err := DecodeSealedHeaders(nil); err != nil || len(h) != 0 {
		t.Fatal("empty column decodes to empty")
	}
	if _, err := DecodeSealedHeaders([]byte("not json")); err == nil {
		t.Fatal("malformed sealed headers must be rejected")
	}
	// 沿用凭据的指示随信封走，不带任何凭据。
	reuse, _ := json.Marshal(InlineDatasource{Kind: KindLoki, ReuseFrom: "id", ReuseSecret: true, ReuseHeaders: []string{"X-Key"}}) //nolint:gosec // G117：测试的就是凭据字段的序列化形态
	var in InlineDatasource
	if err := json.Unmarshal(reuse, &in); err != nil || in.ReuseFrom != "id" || !in.ReuseSecret || len(in.ReuseHeaders) != 1 || in.Secret != "" {
		t.Fatalf("inline reuse round trip = %+v, %v", in, err)
	}
}

func TestEffectiveMapping(t *testing.T) {
	t.Parallel()
	saved := Mapping{Service: "svc", Namespace: "ns_col"}
	// OTel 表结构的 ClickHouse：没填的键取缺省来源，填了的以填的为准；资源属性列改名时缺省键跟着走。
	otel := DatasourceSpec{Mapping: saved, ClickHouse: &ClickHouseSpec{Schema: CHSchemaOTel}}
	m := EffectiveMapping(KindClickHouse, otel)
	if m.Time != "Timestamp" || m.Message != "Body" || m.Level != "SeverityText" || m.TraceID != "TraceId" ||
		m.Service != "svc" || m.Namespace != "ns_col" || m.Cluster != "ResourceAttributes.k8s.cluster.name" ||
		m.Pod != "ResourceAttributes.k8s.pod.name" || m.Host != "ResourceAttributes.host.name" {
		t.Fatalf("otel effective mapping = %+v", m)
	}
	otel.ClickHouse = &ClickHouseSpec{ResourceColumn: "Res"} // schema 留空 = otel
	if m := EffectiveMapping(KindClickHouse, otel); m.Cluster != "Res.k8s.cluster.name" {
		t.Fatalf("resource column must drive the defaults: %+v", m)
	}
	// 自建表与其它类型：只认保存的映射。
	custom := DatasourceSpec{Mapping: saved, ClickHouse: &ClickHouseSpec{Schema: CHSchemaCustom}}
	if m := EffectiveMapping(KindClickHouse, custom); m != saved {
		t.Fatalf("custom schema must not get defaults: %+v", m)
	}
	// 链路数据源：没填的键取 OTel 语义约定的资源属性键，填了的以填的为准。
	for _, kind := range []string{KindJaeger, KindTempo} {
		m := EffectiveMapping(kind, DatasourceSpec{Mapping: Mapping{Namespace: "ns_attr"}})
		if m.Namespace != "ns_attr" || m.Cluster != "k8s.cluster.name" || m.Pod != "k8s.pod.name" ||
			m.Host != "host.name" || m.Service != "service.name" || m.Time != "" || m.Message != "" {
			t.Fatalf("%s effective mapping = %+v", kind, m)
		}
	}
	for _, kind := range []string{KindElasticsearch, KindLoki, KindLink} {
		if m := EffectiveMapping(kind, DatasourceSpec{Mapping: saved, ClickHouse: &ClickHouseSpec{}}); m != saved {
			t.Fatalf("%s must not get defaults: %+v", kind, m)
		}
	}
}

func TestFieldValuesTopAndTail(t *testing.T) {
	t.Parallel()
	q := LogFieldValuesQuery{LogQuery: LogQuery{FromMs: 1, ToMs: 2}, Field: StdService}
	if q.Top() != FieldValuesTop {
		t.Fatalf("default top = %d", q.Top())
	}
	q.Limit = MaxFieldValues
	if err := q.Validate(); err != nil || q.Top() != MaxFieldValues {
		t.Fatalf("max top = %d, %v", q.Top(), err)
	}
	q.Limit = MaxFieldValues + 1
	if ReasonOf(q.Validate()) != ReasonQueryInvalid {
		t.Fatal("limit above MaxFieldValues must be rejected")
	}
	// 导出放宽的是检索的 limit，不是取值个数。
	q.Export = true
	if ReasonOf(q.Validate()) != ReasonQueryInvalid {
		t.Fatal("export must not widen the field values limit")
	}
	tail := LogQuery{FromMs: 1, ToMs: 2, Tail: true}
	if ReasonOf(tail.Validate()) != ReasonQueryInvalid {
		t.Fatal("tail without direction=asc must be rejected")
	}
	tail.Direction = DirectionAsc
	if err := tail.Validate(); err != nil {
		t.Fatal(err)
	}
}

// 字段取值按别名查也要脱敏：phone.keyword / user.phone / 映射成消息的后端字段，都不能绕开作用字段的规则。
func TestMaskerQueriedValue(t *testing.T) {
	m, _ := NewMasker([]MaskRule{
		{ID: "phone", Pattern: `1\d{10}`, Mode: MaskModeReplace, Fields: []string{"LogAttributes.user.phone"}, Enabled: true},
		{ID: "msg", Pattern: `tok_[a-z0-9]+`, Mode: MaskModeReplace, Fields: []string{MaskFieldMessage}, Enabled: true},
	}, "")
	for _, c := range []struct {
		field     string
		isMessage bool
		in        string
		masked    bool
	}{
		{"LogAttributes.user.phone", false, "13800138000", true},
		{"user.phone", false, "13800138000", true},
		{"phone.keyword", false, "13800138000", true},
		{"LogAttributes.user.phone.raw", false, "13800138000", true},
		{"telephone", false, "13800138000", false}, // 不是按「.」分段的后缀
		{"log", true, "tok_abc", true},
		{"log", false, "tok_abc", false},
		{"message", false, "tok_abc", true},
	} {
		got := m.QueriedValue(c.field, c.isMessage, c.in)
		if (got != c.in) != c.masked {
			t.Errorf("QueriedValue(%q, %t, %q) = %q, masked want %t", c.field, c.isMessage, c.in, got, c.masked)
		}
	}
}

// 规则里写的是别名（phone.keyword、user.phone）、行里是规范名（phone、LogAttributes.user.phone）时也要遮；
// 操作名与事件名按不限定字段的规则遮。
func TestMaskerLooseFieldMatch(t *testing.T) {
	t.Parallel()
	m, invalid := NewMasker([]MaskRule{
		{ID: "phone", Pattern: `1[3-9]\d{9}`, Mode: MaskModeReplace, Fields: []string{"phone.keyword"}, Enabled: true},
		{ID: "user", Pattern: `secret`, Mode: MaskModeReplace, Fields: []string{"user.phone"}, Enabled: true},
		{ID: "any", Pattern: `tok_[a-z0-9]+`, Mode: MaskModeReplace, Enabled: true},
		{ID: "op-only", Pattern: `card`, Mode: MaskModeReplace, Fields: []string{MaskFieldOperation}, Enabled: true},
	}, "ds1")
	if len(invalid) != 0 {
		t.Fatalf("invalid = %v", invalid)
	}
	row := LogRow{Message: "card", Fields: map[string]string{
		"phone": "13812345678", "LogAttributes.user.phone": "secret", "note": "13812345678", "phone.raw": "13812345678",
	}}
	m.Row(&row)
	if row.Fields["phone"] != "***" || row.Fields["LogAttributes.user.phone"] != "***" || row.Fields["phone.raw"] != "***" {
		t.Fatalf("aliases must be masked: %v", row.Fields)
	}
	if row.Fields["note"] != "13812345678" || row.Message != "card" {
		t.Fatalf("unrelated fields must not be masked: %v %q", row.Fields, row.Message)
	}
	sp := Span{Operation: "GET /card tok_abc", Events: []SpanEvent{{Name: "tok_evt card"}}}
	m.Span(&sp)
	if sp.Operation != "GET /*** ***" || sp.Events[0].Name != "*** card" {
		t.Fatalf("span = %+v", sp)
	}
	if m.Operation("tok_x") != "***" {
		t.Fatal("Operation() must apply field-less rules")
	}
}
