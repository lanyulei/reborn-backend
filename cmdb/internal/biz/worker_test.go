package biz

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net"
	"net/url"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lanyulei/reborn/backend/kit/breaker"
	"github.com/lanyulei/reborn/backend/kit/cmdbcontract"
	"github.com/lanyulei/reborn/backend/kit/netguard"
)

func testLogger() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

// ---- 桩 ----

type fakeStore struct {
	mu        sync.Mutex
	source    *Source
	task      *Task
	claimed   bool
	renews    int
	renewErr  error
	renewFail int             // 前 N 次续约返回瞬时错误
	active    map[string]bool // 类型 → 该来源下仍有未退役资源
	// scopedActive 「类型|属性|取值」→ 该来源在这个范围里仍有未退役资源；scopedQueries 记下查过的键。
	scopedActive  map[string]bool
	scopedQueries []string
	scopes        []ClaimScope // 每次领取时带的范围
	finished      []finishCall
	deferred      []deferCall
	staging       map[string][]*Resource
	// statsRefreshed 对账前刷新暂存表统计的次数。
	statsRefreshed int
	cleared        []string
	fields         map[string][]ModelField
	reconcile      []ReconcileParams
	relations      []string
	recErr         error
	counts         Counts
	samples        []cmdbcontract.RunError
}

type finishCall struct {
	status  string
	counts  Counts
	err     string
	samples []cmdbcontract.RunError
}

type deferCall struct {
	task  Task
	delay time.Duration
}

func newFakeStore() *fakeStore {
	return &fakeStore{
		staging: map[string][]*Resource{},
		fields: map[string][]ModelField{
			cmdbcontract.ModelCloudHost:      {{Code: "instance_id", Owner: "both"}, {Code: "private_ip", Owner: "both"}, {Code: "owner_note", Owner: "manual"}},
			cmdbcontract.ModelPhysicalServer: {{Code: "ip", Owner: "both"}},
			cmdbcontract.ModelVirtualMachine: {{Code: "ip", Owner: "both"}},
		},
	}
}

func (f *fakeStore) Get(_ context.Context, id string) (*Source, error) {
	if f.source == nil || f.source.ID != id {
		return nil, errors.New("source not found")
	}
	return f.source, nil
}

func (f *fakeStore) Claim(_ context.Context, token string, _ time.Duration, scope ClaimScope) (*Task, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.scopes = append(f.scopes, scope)
	if f.task == nil || f.claimed {
		return nil, nil
	}
	f.claimed = true
	t := *f.task
	t.Token, t.Attempts, t.RunID = token, 1, "run-1"
	return &t, nil
}

func (f *fakeStore) Renew(context.Context, *Task, time.Duration) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.renews++
	if f.renews <= f.renewFail {
		return errors.New("db blip")
	}
	return f.renewErr
}

func (f *fakeStore) Finish(_ context.Context, _ *Task, status string, counts Counts, runErr string, samples []cmdbcontract.RunError) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.finished = append(f.finished, finishCall{status, counts, runErr, samples})
	return nil
}

func (f *fakeStore) Defer(_ context.Context, task *Task, delay time.Duration) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.deferred = append(f.deferred, deferCall{*task, delay})
	f.claimed = false // 放回队列：下一次 Claim 可再领
	return nil
}

func (f *fakeStore) Append(_ context.Context, runID string, rows []*Resource) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.staging[runID] = append(f.staging[runID], rows...)
	return nil
}

func (f *fakeStore) Models(_ context.Context, runID string) ([]string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	seen := map[string]bool{}
	var out []string
	for _, r := range f.staging[runID] {
		if !seen[r.ModelCode] {
			seen[r.ModelCode] = true
			out = append(out, r.ModelCode)
		}
	}
	return out, nil
}

func (f *fakeStore) Count(_ context.Context, runID string) (int32, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return int32(len(f.staging[runID])), nil //nolint:gosec // 测试桩，行数远小于 int32 上界
}

func (f *fakeStore) RefreshStats(context.Context) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.statsRefreshed++
	return nil
}

func (f *fakeStore) Clear(_ context.Context, runID string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.cleared = append(f.cleared, runID)
	delete(f.staging, runID)
	return nil
}

func (f *fakeStore) Fields(_ context.Context, model string) ([]ModelField, error) {
	return f.fields[model], nil
}

func (f *fakeStore) ReconcileModel(_ context.Context, p ReconcileParams) (Counts, []cmdbcontract.RunError, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.reconcile = append(f.reconcile, p)
	return f.counts, f.samples, f.recErr
}

func (f *fakeStore) HasActive(_ context.Context, model, _ string) (bool, error) {
	return f.active[model], nil
}

func (f *fakeStore) HasActiveScoped(_ context.Context, model, _, attr, value string) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	key := model + "|" + attr + "|" + value
	f.scopedQueries = append(f.scopedQueries, key)
	return f.scopedActive[key], nil
}

func (f *fakeStore) ReconcileRelations(_ context.Context, runID, source string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.relations = append(f.relations, runID+"|"+source)
	return nil
}

type fakeOpener struct{ err error }

func (o fakeOpener) Open(ct []byte) (string, error) { return "plain:" + string(ct), o.err }

type fakeCollector struct {
	provider string
	items    []*Resource
	err      error
	gotCred  string
	block    bool
	// emptyRegions 采集结束时经 ReportEmptyScope 报告的空地域；emptyModel 是报告所针对的类型（缺省云主机）。
	emptyRegions []string
	emptyModel   string
}

func firstNonEmptyModel(m string) string {
	if m == "" {
		return cmdbcontract.ModelCloudHost
	}
	return m
}

func (c *fakeCollector) Provider() string { return c.provider }

func (c *fakeCollector) Discover(ctx context.Context, _ *Source, credential string, sink Sink) error {
	c.gotCred = credential
	if c.block {
		<-ctx.Done()
		return ctx.Err()
	}
	for _, r := range c.items {
		if err := sink.Put(ctx, r); err != nil {
			return err
		}
	}
	for _, region := range c.emptyRegions {
		ReportEmptyScope(sink, firstNonEmptyModel(c.emptyModel), cmdbcontract.RegionAttr, region)
	}
	return c.err
}

type fakeNotifier struct {
	mu     sync.Mutex
	events []SyncEvent
}

func (n *fakeNotifier) Notify(_ context.Context, e SyncEvent) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.events = append(n.events, e)
	return nil
}

func newWorker(store *fakeStore, collectors ...Collector) *WorkerUsecase {
	return newWorkerWithNotifier(store, &fakeNotifier{}, collectors...)
}

func newWorkerWithNotifier(store *fakeStore, n Notifier, collectors ...Collector) *WorkerUsecase {
	uc := NewWorkerUsecase(store, store, store, store, store, fakeOpener{}, n, collectors, testLogger())
	return uc.WithOptions(WorkerOptions{Lease: 30 * time.Millisecond, CollectTimeout: time.Second, StagingBatch: 2})
}

func aliyunSource() *Source {
	return &Source{ID: "src-1", Provider: cmdbcontract.ProviderAliyun, Credential: []byte("ct"), Config: []byte(`{"regions":["cn-hangzhou","cn-beijing","cn-shenzhen"],"access_key_id":"ak"}`), Env: "prod", GracePeriodSeconds: 60}
}

// ---- 用例 ----

func TestWorker_NoTask(t *testing.T) {
	t.Parallel()
	store := newFakeStore()
	if n, err := newWorker(store).RunOnce(context.Background(), "w"); n != 0 || err != nil {
		t.Fatalf("RunOnce = %d err=%v", n, err)
	}
}

func TestWorker_Success(t *testing.T) {
	t.Parallel()
	store := newFakeStore()
	store.source = aliyunSource()
	store.task = &Task{ID: "t1", SourceID: "src-1", Trigger: cmdbcontract.TriggerManual}
	store.counts = Counts{Created: 2, Updated: 1}
	store.samples = []cmdbcontract.RunError{{Reason: "x"}}
	col := &fakeCollector{provider: cmdbcontract.ProviderAliyun, items: []*Resource{
		{ModelCode: cmdbcontract.ModelCloudHost, ExternalID: "i-1", Name: " web ", Attrs: map[string]any{"instance_id": "i-1", "private_ip": "10.0.0.1", "owner_note": "x", "unknown": 1}},
		{ModelCode: cmdbcontract.ModelCloudHost, ExternalID: "i-2", Attrs: map[string]any{"instance_id": "i-2", "private_ip": nil}},
		{ModelCode: cmdbcontract.ModelCloudHost, ExternalID: "i-3", Attrs: map[string]any{"instance_id": "i-3"}},
		{ModelCode: "unknown_model", ExternalID: "x"},
	}}
	uc := newWorker(store, col)
	n, err := uc.RunOnce(context.Background(), "w")
	if n != 1 || err != nil {
		t.Fatalf("RunOnce = %d err=%v", n, err)
	}
	if col.gotCred != "plain:ct" {
		t.Fatalf("credential must be decrypted and passed: %q", col.gotCred)
	}
	// 暂存：未知类型丢弃、人工字段与未定义键过滤、nil 值丢弃、名称裁剪/回退。
	rows := store.staging["run-1"]
	if len(rows) != 0 { // 已 Clear
		t.Fatalf("staging must be cleared after run, got %d", len(rows))
	}
	if len(store.cleared) != 1 || store.cleared[0] != "run-1" {
		t.Fatalf("cleared = %v", store.cleared)
	}
	if len(store.reconcile) != 1 {
		t.Fatalf("reconcile calls = %d", len(store.reconcile))
	}
	if store.statsRefreshed != 1 {
		t.Fatalf("staging stats must be refreshed once before reconcile, got %d", store.statsRefreshed)
	}
	p := store.reconcile[0]
	if p.ModelCode != cmdbcontract.ModelCloudHost || p.Source != "sync:src-1" || p.Env != "prod" || p.Grace != time.Minute ||
		len(p.ManualKeys) != 1 || p.ManualKeys[0] != "owner_note" || p.SkipDisappear {
		t.Fatalf("reconcile params = %+v", p)
	}
	if len(store.relations) != 1 || store.relations[0] != "run-1|sync:src-1" {
		t.Fatalf("relations = %v", store.relations)
	}
	if len(store.finished) != 1 || store.finished[0].status != cmdbcontract.TaskSucceeded || store.finished[0].counts.Created != 2 || store.finished[0].counts.Discovered != 3 {
		t.Fatalf("finished = %+v", store.finished)
	}
}

func TestWorker_SinkFiltering(t *testing.T) {
	t.Parallel()
	store := newFakeStore()
	sink := newStagingSink(store, store, "r", 10)
	ctx := context.Background()
	if err := sink.Put(ctx, &Resource{ModelCode: cmdbcontract.ModelCloudHost, ExternalID: "i-1", Name: "  ", Attrs: map[string]any{"instance_id": "i-1", "owner_note": "manual", "zzz": 1, "private_ip": nil}}); err != nil {
		t.Fatal(err)
	}
	if err := sink.Put(ctx, &Resource{ModelCode: "nope", ExternalID: "x"}); err != nil {
		t.Fatal(err)
	}
	if err := sink.Put(ctx, &Resource{ModelCode: cmdbcontract.ModelCloudHost}); err == nil {
		t.Fatal("missing external_id must be rejected")
	}
	if err := sink.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	rows := store.staging["r"]
	if len(rows) != 1 || rows[0].Name != "i-1" || len(rows[0].Attrs) != 1 || rows[0].Attrs["instance_id"] != "i-1" {
		t.Fatalf("filtered rows = %+v", rows)
	}
}

func TestWorker_EmptyDiscoverySkipsDisappear(t *testing.T) {
	t.Parallel()
	store := newFakeStore()
	store.source = &Source{ID: "src-1", Provider: cmdbcontract.ProviderVMware, Credential: []byte("ct"), Config: []byte(`{"url":"https://vcenter.example.com/sdk","username":"u"}`)}
	store.task = &Task{ID: "t1", SourceID: "src-1"}
	uc := newWorker(store, &fakeCollector{provider: cmdbcontract.ProviderVMware})
	if _, err := uc.RunOnce(context.Background(), "w"); err != nil {
		t.Fatal(err)
	}
	// VMware 可写两类型：即使本次为空也逐类型对账（但跳过消失判定）。
	if len(store.reconcile) != 2 || !store.reconcile[0].SkipDisappear || !store.reconcile[1].SkipDisappear {
		t.Fatalf("reconcile = %+v", store.reconcile)
	}
	if store.finished[0].status != cmdbcontract.TaskSucceeded || store.finished[0].counts.Discovered != 0 {
		t.Fatalf("finished = %+v", store.finished)
	}
}

// TestWorker_PerModelEmptyGuard 主机采到了、虚拟机一条没有（类型停用被 sink 丢弃 / 账号
// 失去可见性）：只有采到数据的类型做消失判定，0 行的类型跳过——否则全部虚拟机被整批退役。
func TestWorker_PerModelEmptyGuard(t *testing.T) {
	t.Parallel()
	store := newFakeStore()
	store.source = &Source{ID: "src-1", Provider: cmdbcontract.ProviderVMware, Credential: []byte("ct"), Config: []byte(`{"url":"https://vcenter.example.com/sdk","username":"u"}`)}
	store.task = &Task{ID: "t1", SourceID: "src-1"}
	store.active = map[string]bool{cmdbcontract.ModelVirtualMachine: true}
	delete(store.fields, cmdbcontract.ModelVirtualMachine) // 类型停用：采集行在入暂存前被丢弃
	col := &fakeCollector{provider: cmdbcontract.ProviderVMware, items: []*Resource{
		{ModelCode: cmdbcontract.ModelPhysicalServer, ExternalID: "h-1", Attrs: map[string]any{"ip": "10.0.0.1"}},
		{ModelCode: cmdbcontract.ModelVirtualMachine, ExternalID: "vm-1", Attrs: map[string]any{"ip": "10.0.1.1"}},
	}}
	if _, err := newWorker(store, col).RunOnce(context.Background(), "w"); err != nil {
		t.Fatal(err)
	}
	if len(store.reconcile) != 2 {
		t.Fatalf("reconcile = %+v", store.reconcile)
	}
	for _, p := range store.reconcile {
		if want := p.ModelCode == cmdbcontract.ModelVirtualMachine; p.SkipDisappear != want {
			t.Fatalf("model %s SkipDisappear = %v, want %v", p.ModelCode, p.SkipDisappear, want)
		}
	}
	if store.finished[0].status != cmdbcontract.TaskSucceeded || store.finished[0].counts.Discovered != 1 {
		t.Fatalf("finished = %+v", store.finished)
	}
}

// 多地域采集里某个地域一台都没采到（凭据失去该地域的可见性时云厂商返回空列表而不是错误）：库里该地域
// 还有这个采集源的资源时，这个地域的资源本轮不做消失判定（其它地域照常），并在运行记录里留一条说明；
// 运行本身仍是成功。
func TestWorker_EmptyRegionWithActiveResourcesSkipsDisappear(t *testing.T) {
	t.Parallel()
	store := newFakeStore()
	store.fields[cmdbcontract.ModelCloudHost] = append(store.fields[cmdbcontract.ModelCloudHost], ModelField{Code: "region", Owner: "both"})
	store.source = &Source{ID: "src-1", Provider: cmdbcontract.ProviderAliyun, Credential: []byte("ct"), Config: []byte(`{"regions":["cn-hangzhou","cn-beijing","cn-shenzhen"],"access_key_id":"ak"}`)}
	store.task = &Task{ID: "t1", SourceID: "src-1"}
	store.scopedActive = map[string]bool{cmdbcontract.ModelCloudHost + "|region|cn-beijing": true}
	col := &fakeCollector{provider: cmdbcontract.ProviderAliyun, emptyRegions: []string{"cn-shenzhen", "cn-beijing", "cn-beijing"}, items: []*Resource{
		{ModelCode: cmdbcontract.ModelCloudHost, ExternalID: "i-1", Attrs: map[string]any{"instance_id": "i-1", "region": "cn-hangzhou"}},
	}}
	if _, err := newWorker(store, col).RunOnce(context.Background(), "w"); err != nil {
		t.Fatal(err)
	}
	if len(store.reconcile) != 1 {
		t.Fatalf("reconcile = %+v", store.reconcile)
	}
	if p := store.reconcile[0]; p.SkipDisappear || p.KeepScopeAttr != "region" || !slices.Equal(p.KeepScopeValues, []string{"cn-beijing"}) {
		t.Fatalf("reconcile = %+v", p)
	}
	// 重复上报只查一次；两个空地域各查一次。
	if want := []string{cmdbcontract.ModelCloudHost + "|region|cn-shenzhen", cmdbcontract.ModelCloudHost + "|region|cn-beijing"}; !slices.Equal(store.scopedQueries, want) {
		t.Fatalf("scoped queries = %v", store.scopedQueries)
	}
	fin := store.finished[0]
	if fin.status != cmdbcontract.TaskSucceeded || fin.counts.Discovered != 1 || fin.err != "" {
		t.Fatalf("finished = %+v", fin)
	}
	// 只为库里还有资源的那个地域留说明。
	if len(fin.samples) != 1 || fin.samples[0].ModelCode != cmdbcontract.ModelCloudHost || fin.samples[0].Name != "region=cn-beijing" ||
		!strings.Contains(fin.samples[0].Reason, "disappearance check is skipped") {
		t.Fatalf("samples = %+v", fin.samples)
	}
}

// 空地域在库里没有这个采集源的资源（从没用过的地域）：不影响消失判定，也不留说明。
func TestWorker_EmptyRegionWithoutResourcesKeepsDisappear(t *testing.T) {
	t.Parallel()
	store := newFakeStore()
	store.fields[cmdbcontract.ModelCloudHost] = append(store.fields[cmdbcontract.ModelCloudHost], ModelField{Code: "region", Owner: "both"})
	store.source = &Source{ID: "src-1", Provider: cmdbcontract.ProviderAliyun, Credential: []byte("ct"), Config: []byte(`{"regions":["cn-hangzhou","cn-beijing","cn-shenzhen"],"access_key_id":"ak"}`)}
	store.task = &Task{ID: "t1", SourceID: "src-1"}
	store.active = map[string]bool{cmdbcontract.ModelCloudHost: true} // 别的地域有资源：不能因此误保护
	col := &fakeCollector{provider: cmdbcontract.ProviderAliyun, emptyRegions: []string{"cn-shenzhen"}, items: []*Resource{
		{ModelCode: cmdbcontract.ModelCloudHost, ExternalID: "i-1", Attrs: map[string]any{"instance_id": "i-1", "region": "cn-hangzhou"}},
	}}
	if _, err := newWorker(store, col).RunOnce(context.Background(), "w"); err != nil {
		t.Fatal(err)
	}
	if len(store.reconcile) != 1 || store.reconcile[0].SkipDisappear || len(store.reconcile[0].KeepScopeValues) != 0 {
		t.Fatalf("reconcile = %+v", store.reconcile)
	}
	if len(store.scopedQueries) != 1 || len(store.finished[0].samples) != 0 {
		t.Fatalf("scoped queries = %v, samples = %+v", store.scopedQueries, store.finished[0].samples)
	}
}

// 地域属性不落库（类型上没有 region 字段，或它是人工归属）时无从按地域比对：只要该类型下还有这个采集源的
// 资源，就整个类型不做消失判定；一个都没有则不保护。
func TestWorker_EmptyRegionWithoutRegionFieldFallsBackToModel(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		fields []ModelField
		active bool
		skip   bool
	}{
		{"no region field, active resources", nil, true, true},
		{"no region field, nothing active", nil, false, false},
		{"manual region field, active resources", []ModelField{{Code: "region", Owner: "manual"}}, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			store := newFakeStore()
			store.fields[cmdbcontract.ModelCloudHost] = append(store.fields[cmdbcontract.ModelCloudHost], tc.fields...)
			store.source = &Source{ID: "src-1", Provider: cmdbcontract.ProviderAliyun, Credential: []byte("ct"), Config: []byte(`{"regions":["cn-hangzhou","cn-beijing","cn-shenzhen"],"access_key_id":"ak"}`)}
			store.task = &Task{ID: "t1", SourceID: "src-1"}
			store.active = map[string]bool{cmdbcontract.ModelCloudHost: tc.active}
			col := &fakeCollector{provider: cmdbcontract.ProviderAliyun, emptyRegions: []string{"cn-beijing"}, items: []*Resource{
				{ModelCode: cmdbcontract.ModelCloudHost, ExternalID: "i-1", Attrs: map[string]any{"instance_id": "i-1"}},
			}}
			if _, err := newWorker(store, col).RunOnce(context.Background(), "w"); err != nil {
				t.Fatal(err)
			}
			if len(store.reconcile) != 1 || store.reconcile[0].SkipDisappear != tc.skip || len(store.scopedQueries) != 0 {
				t.Fatalf("reconcile = %+v, scoped queries = %v", store.reconcile, store.scopedQueries)
			}
			if got := len(store.finished[0].samples); (got == 1) != tc.skip {
				t.Fatalf("samples = %+v", store.finished[0].samples)
			}
		})
	}
}

// field_map 把 region 改名写到别的字段时，按改名后的字段比对库里的资源。
func TestWorker_EmptyRegionFollowsFieldMap(t *testing.T) {
	t.Parallel()
	store := newFakeStore()
	store.fields[cmdbcontract.ModelCloudHost] = append(store.fields[cmdbcontract.ModelCloudHost], ModelField{Code: "area", Owner: "sync"})
	store.source = &Source{
		ID: "src-1", Provider: cmdbcontract.ProviderAliyun, Credential: []byte("ct"),
		Config: []byte(`{"regions":["cn-hangzhou","cn-beijing"],"access_key_id":"ak","field_map":{"region":"area"}}`),
	}
	store.task = &Task{ID: "t1", SourceID: "src-1"}
	store.scopedActive = map[string]bool{cmdbcontract.ModelCloudHost + "|area|cn-beijing": true}
	col := &fakeCollector{provider: cmdbcontract.ProviderAliyun, emptyRegions: []string{"cn-beijing"}, items: []*Resource{
		{ModelCode: cmdbcontract.ModelCloudHost, ExternalID: "i-1", Attrs: map[string]any{"instance_id": "i-1", "region": "cn-hangzhou"}},
	}}
	if _, err := newWorker(store, col).RunOnce(context.Background(), "w"); err != nil {
		t.Fatal(err)
	}
	if len(store.reconcile) != 1 || len(store.finished[0].samples) != 1 {
		t.Fatalf("reconcile = %+v, samples = %+v", store.reconcile, store.finished[0].samples)
	}
	if p := store.reconcile[0]; p.SkipDisappear || p.KeepScopeAttr != "area" || !slices.Equal(p.KeepScopeValues, []string{"cn-beijing"}) {
		t.Fatalf("reconcile = %+v", p)
	}
}

// 多类资源：空范围只保护报告的那个类型在那个地域的资源；别的类型、别的地域照常做消失判定。没有选的类型
// 不进入对账。
func TestWorker_EmptyScopeIsPerModel(t *testing.T) {
	t.Parallel()
	store := newFakeStore()
	region := ModelField{Code: "region", Owner: "both"}
	store.fields[cmdbcontract.ModelCloudHost] = append(store.fields[cmdbcontract.ModelCloudHost], region)
	store.fields[cmdbcontract.ModelCloudDatabase] = []ModelField{{Code: "instance_id", Owner: "both"}, region}
	store.fields[cmdbcontract.ModelCloudDisk] = []ModelField{{Code: "instance_id", Owner: "both"}, region}
	store.source = &Source{
		ID: "src-1", Provider: cmdbcontract.ProviderAliyun, Credential: []byte("ct"),
		Config: []byte(`{"regions":["cn-hangzhou","cn-beijing"],"resources":["cloud_host","cloud_database"],"access_key_id":"ak"}`),
	}
	store.task = &Task{ID: "t1", SourceID: "src-1"}
	store.scopedActive = map[string]bool{
		cmdbcontract.ModelCloudDatabase + "|region|cn-beijing": true,
		cmdbcontract.ModelCloudHost + "|region|cn-beijing":     true, // 没有被报告为空：不该被查到，也不该被保护
	}
	col := &fakeCollector{provider: cmdbcontract.ProviderAliyun, emptyModel: cmdbcontract.ModelCloudDatabase, emptyRegions: []string{"cn-beijing"}, items: []*Resource{
		{ModelCode: cmdbcontract.ModelCloudHost, ExternalID: "i-1", Attrs: map[string]any{"instance_id": "i-1", "region": "cn-hangzhou"}},
		{ModelCode: cmdbcontract.ModelCloudHost, ExternalID: "i-2", Attrs: map[string]any{"instance_id": "i-2", "region": "cn-beijing"}},
		{ModelCode: cmdbcontract.ModelCloudDatabase, ExternalID: "rm-1", Attrs: map[string]any{"instance_id": "rm-1", "region": "cn-hangzhou"}},
	}}
	if _, err := newWorker(store, col).RunOnce(context.Background(), "w"); err != nil {
		t.Fatal(err)
	}
	if len(store.reconcile) != 2 {
		t.Fatalf("reconcile = %+v", store.reconcile)
	}
	for _, p := range store.reconcile {
		switch p.ModelCode {
		case cmdbcontract.ModelCloudHost:
			if p.SkipDisappear || len(p.KeepScopeValues) != 0 {
				t.Fatalf("cloud_host reconcile = %+v", p)
			}
		case cmdbcontract.ModelCloudDatabase:
			if p.SkipDisappear || p.KeepScopeAttr != "region" || !slices.Equal(p.KeepScopeValues, []string{"cn-beijing"}) {
				t.Fatalf("cloud_database reconcile = %+v", p)
			}
		default:
			t.Fatalf("unexpected model reconciled: %+v", p)
		}
	}
	if want := []string{cmdbcontract.ModelCloudDatabase + "|region|cn-beijing"}; !slices.Equal(store.scopedQueries, want) {
		t.Fatalf("scoped queries = %v", store.scopedQueries)
	}
	if fin := store.finished[0]; len(fin.samples) != 1 || fin.samples[0].ModelCode != cmdbcontract.ModelCloudDatabase {
		t.Fatalf("samples = %+v", fin.samples)
	}
}

// 采集源选了某类资源、本次这一类一条都没采到（整类为空）：进入对账但不做消失判定；没有选的类型即使库里
// 有这个采集源以前采的资源也不进入对账（保持原样）。
func TestWorker_SelectedResourcesDecideReconciledModels(t *testing.T) {
	t.Parallel()
	store := newFakeStore()
	store.fields[cmdbcontract.ModelCloudDatabase] = []ModelField{{Code: "instance_id", Owner: "both"}}
	store.fields[cmdbcontract.ModelCloudDisk] = []ModelField{{Code: "instance_id", Owner: "both"}}
	store.source = &Source{
		ID: "src-1", Provider: cmdbcontract.ProviderAliyun, Credential: []byte("ct"),
		Config: []byte(`{"region_id":"cn-hangzhou","resources":["cloud_host","cloud_database"],"access_key_id":"ak"}`),
	}
	store.task = &Task{ID: "t1", SourceID: "src-1"}
	store.active = map[string]bool{cmdbcontract.ModelCloudDatabase: true, cmdbcontract.ModelCloudDisk: true}
	col := &fakeCollector{provider: cmdbcontract.ProviderAliyun, items: []*Resource{
		{ModelCode: cmdbcontract.ModelCloudHost, ExternalID: "i-1", Attrs: map[string]any{"instance_id": "i-1"}},
	}}
	if _, err := newWorker(store, col).RunOnce(context.Background(), "w"); err != nil {
		t.Fatal(err)
	}
	got := map[string]bool{}
	for _, p := range store.reconcile {
		got[p.ModelCode] = p.SkipDisappear
	}
	if want := map[string]bool{cmdbcontract.ModelCloudHost: false, cmdbcontract.ModelCloudDatabase: true}; !maps.Equal(got, want) {
		t.Fatalf("reconciled models (→ SkipDisappear) = %v, want %v", got, want)
	}
}

// 字段映射带类型前缀时只对该类型生效，并盖过同名的不带前缀的写法。
func TestStagingSink_FieldMapPerModel(t *testing.T) {
	t.Parallel()
	store := newFakeStore()
	store.fields[cmdbcontract.ModelCloudHost] = []ModelField{{Code: "flavor", Owner: "both"}, {Code: "db_class", Owner: "both"}, {Code: "az", Owner: "both"}}
	store.fields[cmdbcontract.ModelCloudDatabase] = []ModelField{{Code: "flavor", Owner: "both"}, {Code: "db_class", Owner: "both"}, {Code: "az", Owner: "both"}}
	sink := newStagingSink(store, store, "run-1", 10)
	sink.fieldMap = map[string]string{"instance_type": "flavor", "zone": "az", "cloud_database.instance_type": "db_class"}
	for _, model := range []string{cmdbcontract.ModelCloudHost, cmdbcontract.ModelCloudDatabase} {
		if err := sink.Put(context.Background(), &Resource{ModelCode: model, ExternalID: "x", Attrs: map[string]any{"instance_type": "c6.large", "zone": "h"}}); err != nil {
			t.Fatal(err)
		}
	}
	if err := sink.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	got := map[string]map[string]any{}
	for _, r := range store.staging["run-1"] {
		got[r.ModelCode] = r.Attrs
	}
	if want := map[string]any{"flavor": "c6.large", "az": "h"}; !maps.Equal(got[cmdbcontract.ModelCloudHost], want) {
		t.Errorf("cloud_host attrs = %v, want %v", got[cmdbcontract.ModelCloudHost], want)
	}
	if want := map[string]any{"db_class": "c6.large", "az": "h"}; !maps.Equal(got[cmdbcontract.ModelCloudDatabase], want) {
		t.Errorf("cloud_database attrs = %v, want %v", got[cmdbcontract.ModelCloudDatabase], want)
	}
}

// 整次采集为空时已由整体的空集保护覆盖：不再逐地域查库，也不留说明。
func TestWorker_EmptyRegionsOnEmptyDiscovery(t *testing.T) {
	t.Parallel()
	store := newFakeStore()
	store.source = &Source{ID: "src-1", Provider: cmdbcontract.ProviderAliyun, Credential: []byte("ct"), Config: []byte(`{"regions":["cn-hangzhou","cn-beijing","cn-shenzhen"],"access_key_id":"ak"}`)}
	store.task = &Task{ID: "t1", SourceID: "src-1"}
	col := &fakeCollector{provider: cmdbcontract.ProviderAliyun, emptyRegions: []string{"cn-hangzhou", "cn-beijing"}}
	if _, err := newWorker(store, col).RunOnce(context.Background(), "w"); err != nil {
		t.Fatal(err)
	}
	if len(store.reconcile) != 1 || !store.reconcile[0].SkipDisappear || len(store.scopedQueries) != 0 || len(store.finished[0].samples) != 0 {
		t.Fatalf("reconcile = %+v, scoped queries = %v, samples = %+v", store.reconcile, store.scopedQueries, store.finished[0].samples)
	}
}

func TestWorker_CollectorErrorFailsTask(t *testing.T) {
	t.Parallel()
	store := newFakeStore()
	store.source = aliyunSource()
	store.task = &Task{ID: "t1", SourceID: "src-1"}
	uc := newWorker(store, &fakeCollector{
		provider: cmdbcontract.ProviderAliyun, err: errors.New("api down"),
		items: []*Resource{{ModelCode: cmdbcontract.ModelCloudHost, ExternalID: "i-1", Attrs: map[string]any{"instance_id": "i-1"}}},
	})
	if n, err := uc.RunOnce(context.Background(), "w"); n != 1 || err != nil {
		t.Fatalf("RunOnce = %d err=%v", n, err)
	}
	if len(store.reconcile) != 0 {
		t.Fatal("collector failure must not reconcile (would mark everything missing)")
	}
	f := store.finished[0]
	if f.status != cmdbcontract.TaskFailed || f.err == "" {
		t.Fatalf("finished = %+v", f)
	}
}

// 采集熔断只计超时 / 传输类失败：凭据 / 权限 / 配置这类快失败连续再多次也不打开；超时连续 5 次打开。
func TestWorker_BreakerCountsOnlyTransportFailures(t *testing.T) {
	t.Parallel()
	store := newFakeStore()
	store.source = aliyunSource()
	store.task = &Task{ID: "t1", SourceID: "src-1"}
	collector := &fakeCollector{provider: cmdbcontract.ProviderAliyun, err: errors.New("InvalidAccessKeyId.NotFound")}
	uc := newWorker(store, collector)
	key := cmdbcontract.ProviderAliyun + ":src-1"
	for i := 0; i < 8; i++ {
		store.claimed = false
		if n, err := uc.RunOnce(context.Background(), "w"); n != 1 || err != nil {
			t.Fatalf("run %d: RunOnce = %d err=%v", i, n, err)
		}
	}
	if st := uc.breaker.Snapshot(key).State; st != breaker.Closed {
		t.Fatalf("fast failures must not trip the breaker: state = %v", st)
	}
	if len(store.finished) != 8 || store.finished[0].status != cmdbcontract.TaskFailed {
		t.Fatalf("each fast failure is still a failed task: %+v", store.finished)
	}
	collector.err = fmt.Errorf("aliyun: describe instances: %w", context.DeadlineExceeded)
	for i := 0; i < 5; i++ {
		store.claimed = false
		if n, err := uc.RunOnce(context.Background(), "w"); n != 1 || err != nil {
			t.Fatalf("timeout run %d: RunOnce = %d err=%v", i, n, err)
		}
	}
	if st := uc.breaker.Snapshot(key).State; st != breaker.Open {
		t.Fatalf("5 consecutive timeouts must open the breaker: state = %v", st)
	}
}

func TestCollectIsFailure(t *testing.T) {
	t.Parallel()
	cases := map[string]struct {
		err  error
		want bool
	}{
		"nil":            {nil, false},
		"cancelled":      {fmt.Errorf("x: %w", context.Canceled), false},
		"deadline":       {fmt.Errorf("x: %w", context.DeadlineExceeded), true},
		"net op error":   {&net.OpError{Op: "dial", Err: errors.New("connection refused")}, true},
		"dns":            {&net.DNSError{Err: "no such host", Name: "vc.local"}, true},
		"url transport":  {&url.Error{Op: "Post", URL: "https://vc/sdk", Err: errors.New("EOF")}, true},
		"plain business": {errors.New("NoPermission"), false},
		"credential":     {fmt.Errorf("open credential: %w", errors.New("cipher: message authentication failed")), false},
		"host blocked":   {fmt.Errorf("Post \"https://x\": %w", netguard.ErrHostBlocked), false},
	}
	for name, c := range cases {
		if got := collectIsFailure(c.err); got != c.want {
			t.Errorf("%s: collectIsFailure(%v) = %v, want %v", name, c.err, got, c.want)
		}
	}
}

// 熔断打开期间：不采集、不写失败终态、不发通知；任务放回并推后（到熔断到期，最长一个采集周期），记 INFO。
func TestWorker_BreakerOpenDefersTask(t *testing.T) {
	t.Parallel()
	store := newFakeStore()
	store.source = aliyunSource()
	store.source.IntervalSeconds = 10 // 短于熔断的 30s：推后被夹到一个周期
	store.task = &Task{ID: "t1", SourceID: "src-1"}
	collector := &fakeCollector{provider: cmdbcontract.ProviderAliyun, items: []*Resource{{ModelCode: cmdbcontract.ModelCloudHost, ExternalID: "i-1", Attrs: map[string]any{"instance_id": "i-1"}}}}
	notifier := &fakeNotifier{}
	uc := newWorkerWithNotifier(store, notifier, collector)
	key := cmdbcontract.ProviderAliyun + ":src-1"
	for i := 0; i < 5; i++ {
		uc.breaker.Report(key, false)
	}
	if !uc.breaker.Open(key) {
		t.Fatal("precondition: breaker open")
	}
	if n, err := uc.RunOnce(context.Background(), "w"); n != 1 || err != nil {
		t.Fatalf("RunOnce = %d err=%v", n, err)
	}
	if collector.gotCred != "" {
		t.Fatal("collector must not be called while the breaker is open")
	}
	if len(store.finished) != 0 {
		t.Fatalf("open breaker must not finish the task as failed: %+v", store.finished)
	}
	if len(notifier.events) != 0 {
		t.Fatalf("open breaker must not emit events: %+v", notifier.events)
	}
	if len(store.deferred) != 1 || store.deferred[0].task.ID != "t1" || store.deferred[0].task.Token != "w" {
		t.Fatalf("task must be put back with its owner token: %+v", store.deferred)
	}
	if d := store.deferred[0].delay; d != 10*time.Second {
		t.Fatalf("delay = %v, want the collect interval (10s) since the breaker stays open longer", d)
	}
	if len(store.cleared) != 1 || store.cleared[0] != "run-1" {
		t.Fatalf("staging of the deferred run must be cleared: %+v", store.cleared)
	}
	// 周期长于熔断剩余时长时：推后 = 到熔断到期（≤ 30s，> 0）。
	store.source.IntervalSeconds = 3600
	if n, err := uc.RunOnce(context.Background(), "w"); n != 1 || err != nil {
		t.Fatalf("second RunOnce = %d err=%v", n, err)
	}
	if d := store.deferred[1].delay; d <= 0 || d > 30*time.Second {
		t.Fatalf("delay = %v, want (0, 30s]", d)
	}
}

func TestWorker_UnknownProviderAndMissingCredential(t *testing.T) {
	t.Parallel()
	store := newFakeStore()
	store.source = &Source{ID: "src-1", Provider: "gcp", Credential: []byte("ct")}
	store.task = &Task{ID: "t1", SourceID: "src-1"}
	uc := newWorker(store)
	if _, err := uc.RunOnce(context.Background(), "w"); err != nil {
		t.Fatal(err)
	}
	if f := store.finished[0]; f.status != cmdbcontract.TaskFailed || !contains([]string{f.err}, "no collector registered for provider: gcp") {
		t.Fatalf("finished = %+v", f)
	}
	store2 := newFakeStore()
	store2.source = &Source{ID: "src-1", Provider: cmdbcontract.ProviderAliyun}
	store2.task = &Task{ID: "t1", SourceID: "src-1"}
	if _, err := newWorker(store2, &fakeCollector{provider: cmdbcontract.ProviderAliyun}).RunOnce(context.Background(), "w"); err != nil {
		t.Fatal(err)
	}
	if f := store2.finished[0]; f.status != cmdbcontract.TaskFailed || f.err != ErrCredentialMissing.Error() {
		t.Fatalf("finished = %+v", f)
	}
}

func TestWorker_LeaseLostCancelsCollect(t *testing.T) {
	t.Parallel()
	store := newFakeStore()
	store.source = aliyunSource()
	store.task = &Task{ID: "t1", SourceID: "src-1"}
	store.renewErr = ErrLeaseLost
	col := &fakeCollector{provider: cmdbcontract.ProviderAliyun, block: true}
	uc := newWorker(store, col) // lease 30ms → 10ms 续约即失主
	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _ = uc.RunOnce(context.Background(), "w")
	}()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("lease loss must cancel a blocked collector")
	}
	if f := store.finished[0]; f.status != cmdbcontract.TaskFailed || !contains([]string{f.err}, ErrLeaseLost.Error()) {
		t.Fatalf("finished = %+v", f)
	}
}

func TestWorker_RenewsLease(t *testing.T) {
	t.Parallel()
	store := newFakeStore()
	store.source = aliyunSource()
	store.task = &Task{ID: "t1", SourceID: "src-1"}
	slow := &slowCollector{provider: cmdbcontract.ProviderAliyun, delay: 80 * time.Millisecond}
	if _, err := newWorker(store, slow).RunOnce(context.Background(), "w"); err != nil {
		t.Fatal(err)
	}
	store.mu.Lock()
	defer store.mu.Unlock()
	if store.renews < 2 {
		t.Fatalf("expected periodic renewals, got %d", store.renews)
	}
}

// TestWorker_RenewToleratesTransientError 一次续约抖动不中止同步（快速重试续上）；
// 持续失败则在租约临近到期前放弃，任务失败。
func TestWorker_RenewToleratesTransientError(t *testing.T) {
	t.Parallel()
	opts := WorkerOptions{Lease: 600 * time.Millisecond, CollectTimeout: 5 * time.Second, StagingBatch: 2}
	store := newFakeStore()
	store.source = aliyunSource()
	store.task = &Task{ID: "t1", SourceID: "src-1"}
	store.renewFail = 1
	slow := &slowCollector{provider: cmdbcontract.ProviderAliyun, delay: 450 * time.Millisecond}
	if _, err := newWorker(store, slow).WithOptions(opts).RunOnce(context.Background(), "w"); err != nil {
		t.Fatal(err)
	}
	if f := store.finished[0]; f.status != cmdbcontract.TaskSucceeded {
		t.Fatalf("one renew blip must not fail the sync: %+v", f)
	}
	if store.renews < 2 {
		t.Fatalf("failed renew must be retried, renews = %d", store.renews)
	}

	down := newFakeStore()
	down.source = aliyunSource()
	down.task = &Task{ID: "t1", SourceID: "src-1"}
	down.renewFail = 1 << 30
	blocked := &fakeCollector{provider: cmdbcontract.ProviderAliyun, block: true}
	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _ = newWorker(down, blocked).RunOnce(context.Background(), "w")
	}()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("persistent renew failure must abort before the lease runs out")
	}
	if f := down.finished[0]; f.status != cmdbcontract.TaskFailed || !strings.Contains(f.err, "db blip") {
		t.Fatalf("finished = %+v", f)
	}
}

type slowCollector struct {
	provider string
	delay    time.Duration
}

func (c *slowCollector) Provider() string { return c.provider }

func (c *slowCollector) Discover(ctx context.Context, _ *Source, _ string, _ Sink) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(c.delay):
		return nil
	}
}

// ---- 调度器 ----

type fakeScheduler struct {
	enq, stale, purge int
	err               error
	// staleItems ListStaleForNotify 的返回；listed 记录调用次数与最近一次的周期数。
	staleItems   []StaleCI
	listed       int
	listedCycles int32
}

func (f *fakeScheduler) EnqueueDue(context.Context, time.Time) (int, error) { f.enq++; return 2, f.err }

func (f *fakeScheduler) MarkStale(context.Context, int32) (int, error) { f.stale++; return 1, nil }

func (f *fakeScheduler) ListStaleForNotify(_ context.Context, cycles int32, _ int) ([]StaleCI, error) {
	f.listed++
	f.listedCycles = cycles
	return f.staleItems, nil
}

func (f *fakeScheduler) PurgeStaging(context.Context, time.Duration) (int, error) {
	f.purge++
	return 0, nil
}

func TestScheduler_TickOnce(t *testing.T) {
	t.Parallel()
	repo := &fakeScheduler{}
	notifier := &fakeNotifier{}
	uc := NewSchedulerUsecase(repo, notifier, testLogger()).WithOptions(SchedulerOptions{StaleMultiplier: 0, StagingRetention: 0})
	now := time.Now()
	if n, err := uc.TickOnce(context.Background(), now); n != 2 || err != nil {
		t.Fatalf("TickOnce = %d err=%v", n, err)
	}
	// 同一分钟内再 tick：不重复做维护。
	if _, err := uc.TickOnce(context.Background(), now.Add(10*time.Second)); err != nil {
		t.Fatal(err)
	}
	if repo.enq != 2 || repo.stale != 1 || repo.purge != 1 {
		t.Fatalf("enq=%d stale=%d purge=%d", repo.enq, repo.stale, repo.purge)
	}
	if len(notifier.events) != 1 || notifier.events[0].Type != EventSyncStale || notifier.events[0].DedupKey == "" {
		t.Fatalf("stale event = %+v", notifier.events)
	}
	// 未配置逐资源提醒：不查、不发。
	if repo.listed != 0 {
		t.Fatalf("stale notify must be off by default: listed=%d", repo.listed)
	}
	if _, err := uc.TickOnce(context.Background(), now.Add(2*time.Minute)); err != nil || repo.stale != 2 {
		t.Fatalf("maintenance must run again after a minute: stale=%d err=%v", repo.stale, err)
	}
	repo.err = errors.New("db down")
	if _, err := uc.TickOnce(context.Background(), now.Add(3*time.Minute)); err == nil {
		t.Fatal("enqueue error must propagate")
	}
}

func TestScheduler_NotifiesStaleOwners(t *testing.T) {
	t.Parallel()
	owner := "0f9c2d6e-7b1a-4c3d-9e8f-123456789abc"
	repo := &fakeScheduler{staleItems: []StaleCI{
		{ID: "ci-1", Name: "web-01", ModelCode: "cloud_host", Owner: owner, SourceID: "s1", SourceName: "阿里云", SourceDeleted: true, IntervalSeconds: 600, LastSyncedAt: time.Now().Add(-48 * time.Hour)},
		{ID: "ci-2", Name: "web-02", ModelCode: "cloud_host", Owner: owner, SourceID: "s2", SourceName: "腾讯云", SourceEnabled: true, SourceLastStatus: "failed", IntervalSeconds: 60, LastSyncedAt: time.Now().Add(-2 * time.Hour)},
	}}
	notifier := &fakeNotifier{}
	// 周期数小于陈旧倍数时按陈旧倍数计（资源先得是陈旧的）。
	uc := NewSchedulerUsecase(repo, notifier, testLogger()).WithOptions(SchedulerOptions{StaleMultiplier: 3, StaleNotifyCycles: 2})
	if _, err := uc.TickOnce(context.Background(), time.Now()); err != nil {
		t.Fatal(err)
	}
	if repo.listed != 1 || repo.listedCycles != 3 {
		t.Fatalf("listed=%d cycles=%d", repo.listed, repo.listedCycles)
	}
	var perCI []SyncEvent
	for _, e := range notifier.events {
		if e.Type == EventCIStale {
			perCI = append(perCI, e)
		}
	}
	if len(perCI) != 2 {
		t.Fatalf("ci stale events = %+v", notifier.events)
	}
	first := perCI[0]
	if first.DedupKey != EventCIStale+":ci-1" || len(first.Recipients) != 1 || first.Recipients[0] != owner {
		t.Fatalf("event = %+v", first)
	}
	// 去重有效期 = 周期 × 周期数，不短于一小时（600s × 3 = 30 分钟 → 一小时）。
	if first.DedupTTL != time.Hour {
		t.Fatalf("dedup ttl = %v", first.DedupTTL)
	}
	if first.Payload["reason"] != "采集源已被删除" || perCI[1].Payload["reason"] != "采集源最近一次同步失败" {
		t.Fatalf("reasons = %v / %v", first.Payload["reason"], perCI[1].Payload["reason"])
	}
}

func TestWorker_EmitsEvents(t *testing.T) {
	t.Parallel()
	// 失败 → critical 事件，按源去重一个周期。
	store := newFakeStore()
	store.source = aliyunSource()
	store.source.IntervalSeconds = 600
	store.task = &Task{ID: "t1", SourceID: "src-1"}
	n := &fakeNotifier{}
	uc := newWorkerWithNotifier(store, n, &fakeCollector{provider: cmdbcontract.ProviderAliyun, err: errors.New("api down")})
	if _, err := uc.RunOnce(context.Background(), "w"); err != nil {
		t.Fatal(err)
	}
	if len(n.events) != 1 || n.events[0].Type != EventSyncFailed || n.events[0].Severity != SeverityCritical ||
		n.events[0].DedupKey != EventSyncFailed+":src-1" || n.events[0].DedupTTL != 600*time.Second || n.events[0].Payload["error"] != "collect aliyun: api down" {
		t.Fatalf("failed event = %+v", n.events)
	}
	// 成功且有退役 → warning 事件；无变化 → 不通知。
	store2 := newFakeStore()
	store2.source = aliyunSource()
	store2.task = &Task{ID: "t2", SourceID: "src-1"}
	store2.counts = Counts{Disappeared: 2, Retired: 1}
	n2 := &fakeNotifier{}
	col := &fakeCollector{provider: cmdbcontract.ProviderAliyun, items: []*Resource{{ModelCode: cmdbcontract.ModelCloudHost, ExternalID: "i-1", Attrs: map[string]any{"instance_id": "i-1"}}}}
	if _, err := newWorkerWithNotifier(store2, n2, col).RunOnce(context.Background(), "w"); err != nil {
		t.Fatal(err)
	}
	if len(n2.events) != 1 || n2.events[0].Type != EventSyncDisappeared || n2.events[0].Payload["retired"] != int32(1) {
		t.Fatalf("disappeared event = %+v", n2.events)
	}
	store3 := newFakeStore()
	store3.source = aliyunSource()
	store3.task = &Task{ID: "t3", SourceID: "src-1"}
	n3 := &fakeNotifier{}
	if _, err := newWorkerWithNotifier(store3, n3, col).RunOnce(context.Background(), "w"); err != nil {
		t.Fatal(err)
	}
	if len(n3.events) != 0 {
		t.Fatalf("quiet run must not notify: %+v", n3.events)
	}
}

func TestWorker_FieldMapAndChangedEvent(t *testing.T) {
	t.Parallel()
	store := newFakeStore()
	store.source = &Source{
		ID: "src-1", Provider: cmdbcontract.ProviderAliyun, Credential: []byte("ct"),
		Config: []byte(`{"region_id":"r","access_key_id":"k","field_map":{"primary_ip":"private_ip"}}`),
	}
	store.task = &Task{ID: "t1", SourceID: "src-1"}
	store.counts = Counts{Created: 1}
	n := &fakeNotifier{}
	col := &fakeCollector{provider: cmdbcontract.ProviderAliyun, items: []*Resource{
		{ModelCode: cmdbcontract.ModelCloudHost, ExternalID: "i-1", Attrs: map[string]any{"instance_id": "i-1", "primary_ip": "10.0.0.9"}},
	}}
	uc := newWorkerWithNotifier(store, n, col)
	uc.WithOptions(WorkerOptions{StagingBatch: 100})
	// 在 Clear 之前截获暂存：用 Append 记录。
	store.staging = map[string][]*Resource{}
	if _, err := uc.RunOnce(context.Background(), "w"); err != nil {
		t.Fatal(err)
	}
	if len(n.events) != 1 || n.events[0].Type != EventSyncChanged || n.events[0].Severity != SeverityInfo || n.events[0].Payload["created"] != int32(1) {
		t.Fatalf("changed event = %+v", n.events)
	}
}

func TestStagingSink_FieldMap(t *testing.T) {
	t.Parallel()
	store := newFakeStore()
	sink := newStagingSink(store, store, "r", 10)
	sink.fieldMap = map[string]string{"primary_ip": "private_ip"}
	if err := sink.Put(context.Background(), &Resource{ModelCode: cmdbcontract.ModelCloudHost, ExternalID: "i-1", Attrs: map[string]any{"instance_id": "i-1", "primary_ip": "10.0.0.9"}}); err != nil {
		t.Fatal(err)
	}
	if err := sink.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	rows := store.staging["r"]
	if len(rows) != 1 || rows[0].Attrs["private_ip"] != "10.0.0.9" || rows[0].Attrs["primary_ip"] != nil {
		t.Fatalf("field map not applied: %+v", rows)
	}
}

type fakeMaintenance struct {
	ensured []string
	dropped []time.Time
	fail    bool
}

func (f *fakeMaintenance) EnsurePartition(_ context.Context, table string, month time.Time) error {
	if f.fail {
		return errors.New("lock timeout")
	}
	f.ensured = append(f.ensured, table+":"+month.Format("2006-01"))
	return nil
}

func (f *fakeMaintenance) DropPartitionsBefore(_ context.Context, _ string, before time.Time) (int, error) {
	f.dropped = append(f.dropped, before)
	return 1, nil
}

func (f *fakeMaintenance) PurgeRuns(context.Context, time.Duration, int) (int, error) {
	return 0, nil
}

func (f *fakeMaintenance) PurgeTasks(context.Context, time.Duration, int) (int, error) {
	return 0, nil
}

func TestMaintenance_RunOnce(t *testing.T) {
	t.Parallel()
	repo := &fakeMaintenance{}
	uc := NewMaintenanceUsecase(repo, repo, testLogger()).WithOptions(MaintenanceOptions{PartitionsAhead: 2, HistoryRetention: 30 * 24 * time.Hour})
	now := time.Date(2026, 11, 15, 10, 0, 0, 0, time.UTC)
	if err := uc.RunOnce(context.Background(), now); err != nil {
		t.Fatal(err)
	}
	if len(repo.ensured) != 3 || repo.ensured[0] != "cmdb_ci_history:2026-11" || repo.ensured[2] != "cmdb_ci_history:2027-01" {
		t.Fatalf("ensured = %v", repo.ensured)
	}
	if len(repo.dropped) != 1 || !repo.dropped[0].Equal(now.Add(-30*24*time.Hour)) {
		t.Fatalf("dropped = %v", repo.dropped)
	}
	// 保留期 0 = 不删除；单项失败返回错误但不中断其它月份。
	repo2 := &fakeMaintenance{fail: true}
	uc2 := NewMaintenanceUsecase(repo2, repo2, testLogger()).WithOptions(MaintenanceOptions{PartitionsAhead: 1, HistoryRetention: 0})
	if err := uc2.RunOnce(context.Background(), now); err == nil || len(repo2.dropped) != 0 {
		t.Fatalf("expected ensure error and no drop, got err=%v dropped=%v", err, repo2.dropped)
	}
}

type fakeWebhook struct {
	target  *WebhookTarget
	touches int
	limited bool
	queued  bool
}

func (f *fakeWebhook) GetWebhook(context.Context, string) (*WebhookTarget, error) {
	if f.target == nil {
		return nil, ErrWebhookSourceNotFound
	}
	return f.target, nil
}

func (f *fakeWebhook) TouchWebhook(context.Context, string, time.Duration) (bool, error) {
	f.touches++
	return !f.limited, nil
}

func (f *fakeWebhook) EnqueueTask(context.Context, string, string) (string, bool, error) {
	return "t1", f.queued, nil
}

func TestWebhookUsecase_Trigger(t *testing.T) {
	t.Parallel()
	sum := sha256.Sum256([]byte("tok"))
	repo := &fakeWebhook{target: &WebhookTarget{ID: "s", Enabled: true, TokenHash: sum[:]}, queued: true}
	uc := NewWebhookUsecase(repo, nil)
	if _, _, err := uc.Trigger(context.Background(), "s", "bad"); !errors.Is(err, ErrWebhookUnauthorized) || repo.touches != 0 {
		t.Fatalf("bad token: err=%v touches=%d", err, repo.touches)
	}
	if id, queued, err := uc.Trigger(context.Background(), "s", "tok"); err != nil || id != "t1" || !queued {
		t.Fatalf("ok trigger: %s %v %v", id, queued, err)
	}
	repo.limited = true
	if _, _, err := uc.Trigger(context.Background(), "s", "tok"); !errors.Is(err, ErrWebhookRateLimited) {
		t.Fatalf("rate limit: %v", err)
	}
	repo.target.Enabled = false
	if _, _, err := uc.Trigger(context.Background(), "s", "tok"); !errors.Is(err, ErrWebhookSourceNotFound) {
		t.Fatalf("disabled: %v", err)
	}
}

// settleStore 记录落账各步收到的 ctx 状态（是否已取消、是否带时限）。
type settleStore struct {
	*fakeStore
	finishCtx, clearCtx ctxState
}

type ctxState struct {
	called      bool
	err         error
	hasDeadline bool
	remaining   time.Duration
}

func captureCtx(ctx context.Context) ctxState {
	st := ctxState{called: true, err: ctx.Err()}
	if deadline, ok := ctx.Deadline(); ok {
		st.hasDeadline, st.remaining = true, time.Until(deadline)
	}
	return st
}

func (s *settleStore) Finish(ctx context.Context, task *Task, status string, counts Counts, runErr string, samples []cmdbcontract.RunError) error {
	s.finishCtx = captureCtx(ctx)
	return s.fakeStore.Finish(ctx, task, status, counts, runErr, samples)
}

func (s *settleStore) Clear(ctx context.Context, runID string) error {
	s.clearCtx = captureCtx(ctx)
	return s.fakeStore.Clear(ctx, runID)
}

type settleNotifier struct{ ctx ctxState }

func (n *settleNotifier) Notify(ctx context.Context, _ SyncEvent) error {
	n.ctx = captureCtx(ctx)
	return nil
}

func assertSettleCtx(t *testing.T, step string, st ctxState) {
	t.Helper()
	if !st.called {
		t.Fatalf("%s must be called", step)
	}
	if st.err != nil {
		t.Fatalf("%s must not see the caller's cancellation, got %v", step, st.err)
	}
	if !st.hasDeadline || st.remaining <= 0 || st.remaining > settleTimeout {
		t.Fatalf("%s must run under a bounded timeout (<= %s), got deadline=%v remaining=%s", step, settleTimeout, st.hasDeadline, st.remaining)
	}
}

// 落账（终态 / 清理暂存 / 结果通知）不随调用方取消，但必须有界：此前是无时限的 WithoutCancel，
// 停机时数据库不可达会一直挂到进程被强杀。
func TestWorker_SettleContextsAreBounded(t *testing.T) {
	t.Parallel()
	// 任务失败收尾：三步都走到，且都带时限。
	store := &settleStore{fakeStore: newFakeStore()}
	store.source = aliyunSource()
	store.task = &Task{ID: "t1", SourceID: "src-1", Trigger: cmdbcontract.TriggerManual}
	notifier := &settleNotifier{}
	col := &fakeCollector{provider: cmdbcontract.ProviderAliyun, err: errors.New("boom")}
	uc := NewWorkerUsecase(store, store, store, store, store, fakeOpener{}, notifier, []Collector{col}, testLogger()).
		WithOptions(WorkerOptions{Lease: 30 * time.Millisecond, CollectTimeout: time.Second, StagingBatch: 2})
	if n, err := uc.RunOnce(context.Background(), "w"); n != 1 || err != nil {
		t.Fatalf("RunOnce = %d err=%v", n, err)
	}
	assertSettleCtx(t, "Finish", store.finishCtx)
	assertSettleCtx(t, "Clear", store.clearCtx)
	assertSettleCtx(t, "Notify", notifier.ctx)

	// 停机打断：调用方 ctx 已取消，清理暂存仍在未取消且有界的 ctx 上执行；不写终态。
	store = &settleStore{fakeStore: newFakeStore()}
	store.source = aliyunSource()
	store.task = &Task{ID: "t2", SourceID: "src-1", Trigger: cmdbcontract.TriggerManual}
	blocked := &fakeCollector{provider: cmdbcontract.ProviderAliyun, block: true}
	uc = NewWorkerUsecase(store, store, store, store, store, fakeOpener{}, &settleNotifier{}, []Collector{blocked}, testLogger()).
		WithOptions(WorkerOptions{Lease: 30 * time.Millisecond, CollectTimeout: 5 * time.Second, StagingBatch: 2})
	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(50*time.Millisecond, cancel)
	if n, err := uc.RunOnce(ctx, "w"); n != 1 || err != nil {
		t.Fatalf("interrupted RunOnce = %d err=%v", n, err)
	}
	assertSettleCtx(t, "Clear after shutdown", store.clearCtx)
	if store.finishCtx.called {
		t.Fatal("an interrupted task must not be finished")
	}
}

// 字段归属分流：manual → ManualKeys（同步不写），sync → SyncKeys（来源侧消失的键由对账删除），
// both 两边都不进（同步只写不删）。
func TestWorker_ReconcileParamsCarryOwnerKeys(t *testing.T) {
	t.Parallel()
	store := newFakeStore()
	store.fields[cmdbcontract.ModelCloudHost] = []ModelField{
		{Code: "instance_id", Owner: cmdbcontract.FieldOwnerBoth},
		{Code: "spec", Owner: cmdbcontract.FieldOwnerSync},
		{Code: "state", Owner: cmdbcontract.FieldOwnerSync},
		{Code: "owner_note", Owner: cmdbcontract.FieldOwnerManual},
	}
	store.source = aliyunSource()
	store.task = &Task{ID: "t1", SourceID: "src-1", Trigger: cmdbcontract.TriggerManual}
	col := &fakeCollector{provider: cmdbcontract.ProviderAliyun, items: []*Resource{
		{ModelCode: cmdbcontract.ModelCloudHost, ExternalID: "i-1", Attrs: map[string]any{"instance_id": "i-1", "spec": "4c8g"}},
	}}
	if n, err := newWorker(store, col).RunOnce(context.Background(), "w"); n != 1 || err != nil {
		t.Fatalf("RunOnce = %d err=%v", n, err)
	}
	if len(store.reconcile) != 1 {
		t.Fatalf("reconcile calls = %d", len(store.reconcile))
	}
	p := store.reconcile[0]
	if len(p.ManualKeys) != 1 || p.ManualKeys[0] != "owner_note" {
		t.Fatalf("ManualKeys = %v", p.ManualKeys)
	}
	if len(p.SyncKeys) != 2 || p.SyncKeys[0] != "spec" || p.SyncKeys[1] != "state" {
		t.Fatalf("SyncKeys = %v, want [spec state]", p.SyncKeys)
	}
}
