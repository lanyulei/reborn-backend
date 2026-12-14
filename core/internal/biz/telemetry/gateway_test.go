package biz

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"

	kerrors "github.com/go-kratos/kratos/v3/errors"
)

const (
	gwUser = "0198a2b0-0000-7000-8000-000000000001"
	gwDS   = "0198a2b0-0000-7000-8000-0000000000d1"
)

type gwDatasources struct {
	DatasourceRepo
	ds    *Datasource
	calls int
}

func (f *gwDatasources) Get(context.Context, string) (*Datasource, error) {
	f.calls++
	if f.ds == nil {
		return nil, ErrDatasourceNotFound
	}
	return f.ds, nil
}

type gwPlane struct {
	mu      sync.Mutex
	off     bool
	envs    []*tc.Envelope
	result  string
	err     error
	entered chan struct{} // 非 nil：每次调用进来时发一个信号
	release chan struct{} // 非 nil：调用阻塞到它关闭
}

func (f *gwPlane) Configured() bool { return !f.off }

func (f *gwPlane) Call(_ context.Context, _ string, env *tc.Envelope) (json.RawMessage, error) {
	f.mu.Lock()
	f.envs = append(f.envs, env)
	f.mu.Unlock()
	if f.entered != nil {
		f.entered <- struct{}{}
	}
	if f.release != nil {
		<-f.release
	}
	return json.RawMessage(f.result), f.err
}

func (f *gwPlane) Status(context.Context) (*tc.PlaneStatus, error) { return &tc.PlaneStatus{}, nil }

func (f *gwPlane) calls() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.envs)
}

type gwPerms struct {
	native, export, unmask bool
	err                    error
}

func (f gwPerms) CanNative(context.Context, string) (bool, error) { return f.native, f.err }
func (f gwPerms) CanExport(context.Context, string) (bool, error) { return f.export, f.err }
func (f gwPerms) CanUnmask(context.Context, string) (bool, error) { return f.unmask, f.err }
func (f gwPerms) CanUpdateDatasource(context.Context, string) (bool, error) {
	return false, f.err
}

type gwSettings struct {
	SettingRepo
	settings tc.Settings
}

func (f gwSettings) Get(context.Context) (*Setting, error) {
	return &Setting{Settings: f.settings}, nil
}

type gwAudits struct {
	AuditRepo
	mu   sync.Mutex
	rows []*QueryAudit
	err  error
}

func (f *gwAudits) InsertBatch(_ context.Context, batch []*QueryAudit) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return f.err
	}
	f.rows = append(f.rows, batch...)
	return nil
}

// gwFixture 一套带桩的网关。flush 把审计缓冲写完并返回落下的记录（之后不能再记）。
type gwFixture struct {
	ds     *gwDatasources
	plane  *gwPlane
	perms  *gwPerms
	rules  *fakeRules
	gw     *Gateway
	logs   *LogQueryUsecase
	traces *TraceQueryUsecase
	audits *gwAudits
	flush  func() []*QueryAudit
}

func newGateway(t *testing.T, settings tc.Settings) *gwFixture {
	t.Helper()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	f := &gwFixture{
		ds:    &gwDatasources{ds: scopeTestDS(func(ds *Datasource) { ds.ID, ds.Name = gwDS, "prod-es" })},
		plane: &gwPlane{result: `{"rows":[{"id":"1","ts_ns":"1","message":"m"},{"id":"2","ts_ns":"2","message":"m"}],"dropped":1,"took_ms":5}`},
		perms: &gwPerms{},
		rules: &fakeRules{rules: []*ScopeRule{rule("", cond(tc.StdNamespace, "a"))}},
	}
	repo := &gwAudits{}
	f.audits = repo
	audits, closeAudits := NewAuditUsecase(repo, gwSettings{}, logger)
	t.Cleanup(closeAudits)
	f.flush = func() []*QueryAudit {
		closeAudits()
		repo.mu.Lock()
		defer repo.mu.Unlock()
		return repo.rows
	}
	f.gw = NewGateway(GatewayDeps{
		Datasources: f.ds, Plane: f.plane, Perms: f.perms, Audits: audits, Log: logger,
		Settings: NewSettingCache(gwSettings{settings: settings}),
		Scopes:   NewScopeCalculator(ScopeDeps{Roles: &fakeRoles{ids: []string{"r1"}}, Rules: f.rules, K8s: &fakeK8s{}}),
	})
	f.logs, f.traces = NewLogQueryUsecase(f.gw), NewTraceQueryUsecase(f.gw)
	return f
}

func gwQuery() tc.LogQuery {
	return tc.LogQuery{DatasourceID: gwDS, FromMs: 1_700_000_000_000, ToMs: 1_700_000_600_000, Keyword: "timeout"}
}

var gwCaller = Caller{UserID: gwUser, Username: "alice", ClientIP: "10.0.0.9"}

func TestGatewayForwardsScopeAndAudits(t *testing.T) {
	f := newGateway(t, tc.Settings{QueryTimeoutSeconds: 7})
	res, err := f.logs.Search(context.Background(), gwCaller, gwQuery(), QueryOptions{})
	if err != nil || len(res.Rows) != 2 {
		t.Fatalf("Search() = %+v, %v", res, err)
	}
	env := f.plane.envs[0]
	if env.DatasourceID != gwDS || env.Unmask || env.TimeoutMs != 7000 || env.Scope.Unrestricted ||
		len(env.Scope.Grants) != 1 || env.Scope.Grants[0].Conds[0].Field != tc.StdNamespace {
		t.Fatalf("envelope = %+v", env)
	}
	if f.ds.calls != 1 || f.rules.calls != 1 {
		t.Fatalf("datasource read %d times, rules %d times; want once each", f.ds.calls, f.rules.calls)
	}
	rows := f.flush()
	if len(rows) != 1 {
		t.Fatalf("audits = %d, want 1", len(rows))
	}
	a := rows[0]
	if a.Status != tc.AuditOK || a.Rows != 2 || a.Dropped != 1 || a.Op != tc.OpLogSearch || a.Signal != tc.SignalLog ||
		a.UserID != gwUser || a.Username != "alice" || a.ClientIP != "10.0.0.9" || a.DatasourceID != gwDS || a.DatasourceName != "prod-es" ||
		a.FromTime == nil || a.ToTime == nil || !strings.Contains(string(a.Query), `"keyword":"timeout"`) {
		t.Fatalf("audit = %+v query=%s", a, a.Query)
	}
}

// 各类拒绝 / 失败：状态码、reason、不转发到数据面、审计的结果。
func TestGatewayRejections(t *testing.T) {
	cases := []struct {
		name       string
		setup      func(f *gwFixture, q *tc.LogQuery, opt *QueryOptions)
		code       int
		reason     string
		wantStatus int32 // 0 = 不应有审计
	}{
		{
			"数据面未部署：503，不读库不记审计", func(f *gwFixture, _ *tc.LogQuery, _ *QueryOptions) { f.plane.off = true },
			503, ErrPlaneUnavailable.Reason, 0,
		},
		{
			"查询不合法", func(_ *gwFixture, q *tc.LogQuery, _ *QueryOptions) {
				q.Filters = []tc.Filter{{Field: "a b", Op: tc.OpEq, Values: []string{"x"}}}
			},
			400, ErrQueryInvalid.Reason, tc.AuditFailed,
		},
		{
			"导出才放宽 limit", func(_ *gwFixture, q *tc.LogQuery, _ *QueryOptions) { q.Limit = tc.MaxPageSize + 1 },
			400, ErrQueryInvalid.Reason, tc.AuditFailed,
		},
		{
			// 非管理员拿不存在的 ID 来查，与「没有范围」是同一个 403（不泄露数据源是否存在）。
			"数据源不存在", func(f *gwFixture, _ *tc.LogQuery, _ *QueryOptions) { f.ds.ds = nil },
			403, ErrScopeDenied.Reason, tc.AuditDenied,
		},
		{
			"数据源停用", func(f *gwFixture, _ *tc.LogQuery, _ *QueryOptions) { f.ds.ds.Enabled = false },
			409, ErrDatasourceDisabled.Reason, tc.AuditFailed,
		},
		{
			"信号不符", func(f *gwFixture, _ *tc.LogQuery, _ *QueryOptions) { f.ds.ds.Signal = tc.SignalTrace },
			400, ErrUnsupported.Reason, tc.AuditFailed,
		},
		{"时间跨度超过数据源上限", func(f *gwFixture, q *tc.LogQuery, _ *QueryOptions) {
			f.ds.ds.Spec.Limits.MaxRangeHours = 1
			q.ToMs = q.FromMs + 2*3600*1000
		}, 400, ErrRangeTooLarge.Reason, tc.AuditFailed},
		{
			"原生查询无权", func(_ *gwFixture, q *tc.LogQuery, _ *QueryOptions) { q.Native = "level:error" },
			403, ErrForbidden.Reason, tc.AuditDenied,
		},
		{
			"导出无权", func(_ *gwFixture, q *tc.LogQuery, _ *QueryOptions) { q.Export = true },
			403, ErrForbidden.Reason, tc.AuditDenied,
		},
		{
			"不脱敏无权", func(_ *gwFixture, _ *tc.LogQuery, opt *QueryOptions) { opt.Unmask = true },
			403, ErrForbidden.Reason, tc.AuditDenied,
		},
		{"权限判定出错：不放行", func(f *gwFixture, _ *tc.LogQuery, opt *QueryOptions) {
			f.perms.unmask, f.perms.err, opt.Unmask = true, kerrors.InternalServer("DB", "down"), true
		}, 500, "DB", tc.AuditFailed},
		{
			"没有数据范围", func(f *gwFixture, _ *tc.LogQuery, _ *QueryOptions) { f.rules.rules = nil },
			403, ErrScopeDenied.Reason, tc.AuditDenied,
		},
		{
			"范围规则读取失败：不放行", func(f *gwFixture, _ *tc.LogQuery, _ *QueryOptions) {
				f.rules.err = kerrors.InternalServer("DB", "down")
			},
			500, "DB", tc.AuditFailed,
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			f := newGateway(t, tc.Settings{})
			q, opt := gwQuery(), QueryOptions{}
			c.setup(f, &q, &opt)
			_, err := f.logs.Search(context.Background(), gwCaller, q, opt)
			if kerrors.Code(err) != c.code || kerrors.Reason(err) != c.reason {
				t.Fatalf("err = %v, want %d %s", err, c.code, c.reason)
			}
			if f.plane.calls() != 0 {
				t.Fatal("a rejected query must not reach the data plane")
			}
			if n := f.gw.gates.gate; n != nil && n.Keys() != 0 {
				t.Fatal("the user gate must be released")
			}
			rows := f.flush()
			if c.wantStatus == 0 {
				if len(rows) != 0 || f.ds.calls != 0 {
					t.Fatalf("audits = %d, datasource reads = %d; want none", len(rows), f.ds.calls)
				}
				return
			}
			if len(rows) != 1 || rows[0].Status != c.wantStatus || rows[0].Reason != c.reason {
				t.Fatalf("audits = %+v, want one with status %d reason %s", rows, c.wantStatus, c.reason)
			}
		})
	}
}

// 在数据源上没有数据范围的人，不论数据源停用、信号不符还是查询超出它的限额，得到的都是同一个 403：
// 不能从错误的差别里看出数据源的状态与配置。
func TestGatewayScopeDeniedHidesDatasourceState(t *testing.T) {
	states := map[string]func(f *gwFixture, q *tc.LogQuery){
		"正常":   func(*gwFixture, *tc.LogQuery) {},
		"停用":   func(f *gwFixture, _ *tc.LogQuery) { f.ds.ds.Enabled = false },
		"信号不符": func(f *gwFixture, _ *tc.LogQuery) { f.ds.ds.Signal = tc.SignalTrace },
		"跨度超限": func(f *gwFixture, q *tc.LogQuery) {
			f.ds.ds.Spec.Limits.MaxRangeHours = 1
			q.ToMs = q.FromMs + 2*3600*1000
		},
		"缺少原生查询权限": func(_ *gwFixture, q *tc.LogQuery) { q.Native = "level:error" },
	}
	for name, setup := range states {
		t.Run(name, func(t *testing.T) {
			f := newGateway(t, tc.Settings{})
			f.rules.rules = nil // 没有任何范围规则
			q := gwQuery()
			setup(f, &q)
			_, err := f.logs.Search(context.Background(), gwCaller, q, QueryOptions{})
			if kerrors.Code(err) != 403 || kerrors.Reason(err) != ErrScopeDenied.Reason {
				t.Fatalf("err = %v, want 403 %s", err, ErrScopeDenied.Reason)
			}
			if rows := f.flush(); len(rows) != 1 || rows[0].Status != tc.AuditDenied {
				t.Fatalf("audits = %+v, want one denied", rows)
			}
		})
	}
}

// 字段取值的个数随查询下发（缺省由数据面取 20）；翻页 / 导出 / 轮询的字段不下发。
func TestGatewayFieldValuesLimit(t *testing.T) {
	f := newGateway(t, tc.Settings{})
	f.plane.result = `{"values":[]}`
	q := tc.LogFieldValuesQuery{LogQuery: gwQuery(), Field: tc.StdNamespace}
	q.Limit, q.Cursor, q.Export = 300, "c", true
	if _, err := f.logs.FieldValues(context.Background(), gwCaller, q, QueryOptions{}); err != nil {
		t.Fatal(err)
	}
	var sent tc.LogFieldValuesQuery
	if err := json.Unmarshal(f.plane.envs[0].Query, &sent); err != nil || sent.Limit != 300 || sent.Cursor != "" || sent.Export {
		t.Fatalf("forwarded query = %+v, %v", sent, err)
	}
	q.Limit = tc.MaxFieldValues + 1
	if _, err := f.logs.FieldValues(context.Background(), gwCaller, q, QueryOptions{}); kerrors.Reason(err) != ErrQueryInvalid.Reason {
		t.Fatalf("limit above the cap: err = %v", err)
	}
}

// 有权限时三个标记才生效：unmask 进信封，native / export 进审计；直方图不认 export。
func TestGatewayGrantedFlags(t *testing.T) {
	f := newGateway(t, tc.Settings{})
	f.perms.native, f.perms.export, f.perms.unmask = true, true, true
	q := gwQuery()
	q.Native, q.Export, q.Limit, q.Tail, q.Direction = "level:error", true, tc.MaxExportLimit, true, tc.DirectionAsc
	if _, err := f.logs.Search(context.Background(), gwCaller, q, QueryOptions{Unmask: true}); err != nil {
		t.Fatal(err)
	}
	if !f.plane.envs[0].Unmask {
		t.Fatal("unmask must be forwarded once permitted")
	}
	f.perms.export = false
	f.plane.result = `{"interval_ms":1000,"buckets":[]}`
	if _, err := f.logs.Histogram(context.Background(), gwCaller, q); err != nil {
		t.Fatalf("histogram must ignore export: %v", err)
	}
	rows := f.flush()
	if len(rows) != 2 || !rows[0].Native || !rows[0].Export || !rows[0].Unmask || rows[1].Export || rows[1].Unmask {
		t.Fatalf("audits = %+v", rows)
	}
}

// 导出与查看未脱敏内容的审计同步落库：写不进则 503、不给结果；普通查询走缓冲不受影响。审计里的查询内容不含游标。
func TestGatewayAuditSyncForExportAndUnmask(t *testing.T) {
	f := newGateway(t, tc.Settings{})
	f.perms.export, f.perms.unmask = true, true
	q := gwQuery()
	q.Cursor = "opaque-cursor"
	f.audits.err = errors.New("db down")
	for name, run := range map[string]func() error{
		"export": func() error {
			eq := q
			eq.Export = true
			_, err := f.logs.Search(context.Background(), gwCaller, eq, QueryOptions{})
			return err
		},
		"unmask": func() error {
			_, err := f.logs.Search(context.Background(), gwCaller, q, QueryOptions{Unmask: true})
			return err
		},
	} {
		if err := run(); !errors.Is(err, ErrAuditUnavailable) {
			t.Fatalf("%s with audit down = %v, want ErrAuditUnavailable", name, err)
		}
	}
	if _, err := f.logs.Search(context.Background(), gwCaller, q, QueryOptions{}); err != nil {
		t.Fatalf("a plain query must not depend on the audit store: %v", err)
	}
	f.audits.err = nil
	if _, err := f.logs.Search(context.Background(), gwCaller, q, QueryOptions{Unmask: true}); err != nil {
		t.Fatal(err)
	}
	rows := f.flush()
	if len(rows) != 2 { // 同步的那条 + 缓冲里的那条
		t.Fatalf("audits = %d, want 2", len(rows))
	}
	for _, a := range rows {
		if strings.Contains(string(a.Query), "opaque-cursor") {
			t.Fatalf("audit query must not carry the cursor: %s", a.Query)
		}
	}
	if !rows[0].Unmask || rows[1].Unmask {
		t.Fatalf("unmask flags = %v / %v", rows[0].Unmask, rows[1].Unmask)
	}
}

// 导出行数上限由服务端计数：同一条件的导出从第一页起累计，超过设置后拒绝；重新从第一页开始则重置。
func TestGatewayExportLedger(t *testing.T) {
	f := newGateway(t, tc.Settings{ExportMaxRows: 3})
	f.perms.export = true
	page := func(cursor string) error {
		q := gwQuery()
		q.Export, q.Cursor = true, cursor
		_, err := f.logs.Search(context.Background(), gwCaller, q, QueryOptions{})
		return err
	}
	if err := page(""); err != nil { // 2 行
		t.Fatal(err)
	}
	if err := page("c1"); err != nil { // 累计 4 行：这一页之前还没到 3
		t.Fatal(err)
	}
	if err := page("c2"); !errors.Is(err, ErrQueryInvalid) || !strings.Contains(err.Error(), "export limit") {
		t.Fatalf("third page = %v, want the export limit error", err)
	}
	if err := page(""); err != nil {
		t.Fatalf("restarting from the first page must reset the count: %v", err)
	}
	other := gwQuery()
	other.Export, other.Cursor, other.Keyword = true, "c9", "another"
	if _, err := f.logs.Search(context.Background(), gwCaller, other, QueryOptions{}); err != nil {
		t.Fatalf("a different export must have its own count: %v", err)
	}
}

// 实时追踪的时间范围必须贴着此刻：历史时间段、或起点早于「最长时长 + 余量」的 tail 请求被拒绝（带着 tail 标记
// 翻页不能拉走整个时间窗）。
func TestCheckTailWindow(t *testing.T) {
	t.Parallel()
	now := time.Now()
	ms := func(d time.Duration) int64 { return now.Add(d).UnixMilli() }
	cases := []struct {
		name         string
		fromMs, toMs int64
		ok           bool
	}{
		{"刚打开：往前 1 分钟到此刻", ms(-time.Minute), ms(time.Minute), true},
		{"追了 30 分钟", ms(-31 * time.Minute), ms(time.Minute), true},
		{"起点太早", ms(-7 * 24 * time.Hour), ms(time.Minute), false},
		{"结束时间不是此刻", ms(-time.Minute), ms(-10 * time.Minute), false},
	}
	for _, c := range cases {
		err := checkTailWindow(c.fromMs, c.toMs, 30, now)
		if (err == nil) != c.ok {
			t.Errorf("%s: err = %v, ok want %v", c.name, err, c.ok)
		}
	}
}

// 实时追踪的轮询 60 秒内同一用户同一数据源同一次追踪只记一条；带着 tail 标记换条件、或查历史时间段的不归并
// （标记是调用者填的，不能凭它少记审计）；数据面的 5xx 说明不透给调用者。
func TestGatewayTailDedupAndSanitize(t *testing.T) {
	f := newGateway(t, tc.Settings{})
	search := func(q tc.LogQuery, want error) {
		t.Helper()
		q.Tail, q.Direction = true, tc.DirectionAsc
		if _, err := f.logs.Search(context.Background(), gwCaller, q, QueryOptions{}); !errors.Is(err, want) {
			t.Fatalf("err = %v, want %v", err, want)
		}
	}
	live := gwQuery()
	live.FromMs = time.Now().Add(-time.Minute).UnixMilli()
	for i := range 3 { // 同一次追踪：结束时间往后推，条件与开始时间不变
		live.ToMs = time.Now().Add(time.Duration(i+1) * time.Minute).UnixMilli()
		search(live, nil)
	}
	other := live
	other.Keyword = "password"
	search(other, nil) // 换了条件
	for range 2 {
		search(gwQuery(), ErrQueryInvalid) // 历史时间段：tail 只能追此刻，拒绝（各记一条失败的审计）
	}
	f.plane.err = PlaneError(502, ErrDatasourceUnreachable.Reason, "dial tcp 10.1.2.3:9200: connection refused")
	_, err := f.logs.Search(context.Background(), gwCaller, gwQuery(), QueryOptions{})
	if kerrors.Code(err) != 502 || strings.Contains(err.Error(), "10.1.2.3") {
		t.Fatalf("err = %v, want a 502 without the backend address", err)
	}
	f.plane.err = PlaneError(400, ErrQueryInvalid.Reason, "unexpected token at 12")
	if _, err = f.logs.Search(context.Background(), gwCaller, gwQuery(), QueryOptions{}); !strings.Contains(err.Error(), "unexpected token") {
		t.Fatalf("err = %v, 4xx details must be kept", err)
	}
	if rows := f.flush(); len(rows) != 6 { // 1 条轮询 + 1 条换条件 + 2 条历史 + 2 条失败
		t.Fatalf("audits = %d, want 6", len(rows))
	}
}

// 每用户并发闸：在途满了排队，排队也满了 429；别的用户不受影响；所有路径都释放。
func TestGatewayUserConcurrency(t *testing.T) {
	f := newGateway(t, tc.Settings{UserConcurrency: 1})
	f.plane.entered, f.plane.release = make(chan struct{}, 8), make(chan struct{})
	var wg sync.WaitGroup
	run := func(caller Caller) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _ = f.logs.Search(context.Background(), caller, gwQuery(), QueryOptions{})
		}()
	}
	run(gwCaller)
	<-f.plane.entered // 第一个在途
	run(gwCaller)     // 第二个排队
	deadline := time.Now().Add(2 * time.Second)
	for f.gw.gates.gate.Refs(gwUser) < 2 {
		if time.Now().After(deadline) {
			t.Fatal("second query never queued")
		}
		time.Sleep(time.Millisecond)
	}
	if _, err := f.logs.Search(context.Background(), gwCaller, gwQuery(), QueryOptions{}); !errors.Is(err, ErrBusy) {
		t.Fatalf("third concurrent query: err = %v, want ErrBusy", err)
	}
	other := gwCaller
	other.UserID = "0198a2b0-0000-7000-8000-000000000002"
	run(other)
	<-f.plane.entered // 别的用户照常进入
	close(f.plane.release)
	wg.Wait()
	if f.gw.gates.gate.Keys() != 0 {
		t.Fatal("gate slots must be released on every path")
	}
	busy := 0
	for _, a := range f.flush() {
		if a.Reason == ErrBusy.Reason && a.Status == tc.AuditFailed {
			busy++
		}
	}
	if busy != 1 {
		t.Fatalf("busy audits = %d, want 1", busy)
	}
}

func TestClipAuditQuery(t *testing.T) {
	if got := string(clipAuditQuery(json.RawMessage(`{"keyword":"a\u0000b"}`))); strings.Contains(got, `\u0000`) || !json.Valid([]byte(got)) {
		t.Fatalf("NUL must be replaced: %s", got)
	}
	// 字面的反斜杠加 u0000（JSON 里是 \\u0000）不是 NUL：原样保留，结果仍是合法 JSON。
	if got := string(clipAuditQuery(json.RawMessage(`{"keyword":"a\\u0000b\u0000"}`))); got != `{"keyword":"a\\u0000b�"}` {
		t.Fatalf("escaped backslash must be kept: %s", got)
	}
	for _, bad := range []string{``, `[1]`, `{"a":`, `"x"`} {
		if got := string(clipAuditQuery(json.RawMessage(bad))); got != "{}" {
			t.Fatalf("clip(%q) = %s, want {}", bad, got)
		}
	}
	// 满是要转义的字符（引号）与多字节字符：截断后仍是合法 JSON、不超限、带 truncated。
	big, _ := json.Marshal(map[string]string{"native": strings.Repeat(`"查询"`, 3000)})
	got := clipAuditQuery(big)
	var out struct {
		Truncated bool   `json:"truncated"`
		Head      string `json:"head"`
	}
	if len(got) > MaxAuditQueryBytes || json.Unmarshal(got, &out) != nil || !out.Truncated || out.Head == "" {
		t.Fatalf("clipped = %d bytes: %s", len(got), got)
	}
}

func TestTailDedupIsBounded(t *testing.T) {
	var d tailDedup
	now := time.Now()
	if !d.first("k", now) || d.first("k", now.Add(tailAuditWindow-time.Second)) || !d.first("k", now.Add(tailAuditWindow)) {
		t.Fatal("one record per window per key")
	}
	d = tailDedup{}
	for i := range tailAuditMaxKeys + 50 {
		if !d.first(strings.Repeat("x", 1)+string(rune(i)), now) {
			t.Fatal("a full table must not suppress records")
		}
	}
	if len(d.seen) > tailAuditMaxKeys {
		t.Fatalf("table grew to %d, bound is %d", len(d.seen), tailAuditMaxKeys)
	}
	if !d.first("late", now.Add(2*tailAuditWindow)) || len(d.seen) != 1 {
		t.Fatalf("expired keys must be swept, size = %d", len(d.seen))
	}
}
