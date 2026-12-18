//go:build integration

package data

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"
	"unicode/utf8"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/provision"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	"github.com/lanyulei/reborn/backend/kit/cmdbcontract"
	"github.com/lanyulei/reborn/backend/kit/eventbus"
	"github.com/lanyulei/reborn/backend/kit/eventbus/events"
	pc "github.com/lanyulei/reborn/backend/kit/provisioncontract"
	"github.com/lanyulei/reborn/backend/kit/txrun"
)

// itInventory 资源管理的测试替身：记下写入的快照，按设定回答登记与栈标签查询。
type itInventory struct {
	mu         sync.Mutex
	sources    []string
	pushes     []itPush
	registered map[string]string
	tagged     []biz.TaggedResource
}

type itPush struct {
	source    string
	resources []biz.InventoryResource
	full      bool
}

func (f *itInventory) SourceExists(context.Context, string) (bool, error) { return true, nil }
func (f *itInventory) RequestSync(context.Context, string) error          { return nil }

func (f *itInventory) EnsureSource(_ context.Context, name string, _ []string) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.sources = append(f.sources, name)
	return "018f3e1a-0f00-7000-8000-00000000aa01", nil
}

func (f *itInventory) Push(_ context.Context, sourceID string, resources []biz.InventoryResource, full bool, _ []string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.pushes = append(f.pushes, itPush{source: sourceID, resources: append([]biz.InventoryResource(nil), resources...), full: full})
	return nil
}

func (f *itInventory) Registered(_ context.Context, ids []string) (map[string]string, error) {
	out := map[string]string{}
	for _, id := range ids {
		if ci, ok := f.registered[id]; ok {
			out[id] = ci
		}
	}
	return out, nil
}

func (f *itInventory) StackTagged(_ context.Context, _ string, after string, _ int) ([]biz.TaggedResource, error) {
	if after != "" {
		return nil, nil
	}
	return f.tagged, nil
}

// 采纳：被改的属性整个取自一个变量时，状态同步成功后把实际值写回变量、生成新修订并成为栈的当前修订；
// 敏感变量原样沿用。写不回去的（被带外删除）在漂移项上写明原因，不挡采纳。
func TestIntegration_DriftAdoptWritesVariables(t *testing.T) {
	e := newProvEnv(t)
	ctx := context.Background()
	approver := itID(t)
	s := e.syncedStack("adopt-vars", approver)
	before := e.stack(s.ID).CurrentRevisionID
	e.checkWith(s.ID, &pc.ChangeSet{Resources: []pc.ResourceChange{
		{
			Address: "x_vm.a", Type: "x_vm", Provider: "registry.opentofu.org/hashicorp/x", Action: pc.ActionUpdate, ExternalID: "i-a",
			Before: json.RawMessage(`{"id":"i-a","label":"a","arn":"1"}`), After: json.RawMessage(`{"id":"i-a","label":"b","arn":"2"}`),
			ConfigKnown: true, Config: map[string]string{"label": "name"},
		},
		{
			Address: "x_vm.b", Type: "x_vm", Provider: "registry.opentofu.org/hashicorp/x", Action: pc.ActionDelete, ExternalID: "i-b",
			Before: json.RawMessage(`{"id":"i-b"}`),
		},
	}})
	by := map[string]*biz.Drift{}
	for _, d := range e.openDrifts(s.ID) {
		by[d.Address] = d
	}
	if a := by["x_vm.a"]; a == nil || a.AdoptBlocker != "" || string(a.AdoptValues["name"]) != `"b"` {
		t.Fatalf("x_vm.a adopt plan: %+v", a)
	}
	if b := by["x_vm.b"]; b == nil || b.AdoptBlocker == "" || len(b.AdoptValues) != 0 {
		t.Fatalf("x_vm.b adopt plan: %+v", b)
	}

	r, err := e.drifts.Request(ctx, e.creator, biz.ResolveInput{StackID: s.ID, Kind: pc.ResolveAdopt, Reason: "实际值是对的"})
	if err != nil || string(r.Variables["name"]) != `"b"` {
		t.Fatalf("request: %+v %v", r, err)
	}
	if r, err = e.drifts.Approve(ctx, approver, r.ID, "ok"); err != nil || string(r.Variables["name"]) != `"b"` {
		t.Fatalf("approve: %+v %v", r, err)
	}
	e.engineState(s.ID, r.RunID, 1)
	e.engineFinish(r.RunID, pc.RunSucceeded, pc.OutcomeOK, false, nil)
	e.settleAll()
	got := e.resolution(r.ID)
	if got.Status != pc.ResolutionDone || got.RevisionID == "" || got.RevisionID == before {
		t.Fatalf("resolution: %+v", got)
	}
	d, err := e.stacks.Get(ctx, e.creator, s.ID)
	if err != nil || d.Stack.CurrentRevisionID != got.RevisionID || d.Latest.ID != got.RevisionID {
		t.Fatalf("stack revision: %+v %v", d.Stack, err)
	}
	if string(d.Latest.Variables["name"]) != `"b"` || len(d.Latest.SecretNames) != 1 || d.Latest.SecretNames[0] != "password" {
		t.Fatalf("adopted revision: %+v", d.Latest)
	}
	var carried bool
	e.scalar(&carried, `SELECT n.secret_variables = o.secret_variables FROM provision_revision n, provision_revision o
		WHERE n.id = $1 AND o.id = $2`, got.RevisionID, before)
	if !carried {
		t.Fatal("sensitive variables were not carried over to the adopted revision")
	}
	if len(e.openDrifts(s.ID)) != 0 {
		t.Fatalf("open drifts after adopt = %d", len(e.openDrifts(s.ID)))
	}
}

// 批准之后、状态同步落账之前有人保存过配置：写回不覆盖他保存的取值，那份修订原样是栈的最新修订。
func TestIntegration_DriftAdoptAfterConfigSaved(t *testing.T) {
	for _, tc := range []struct {
		name, saved, wantVariables string
	}{
		{name: "changed to another value", saved: `"c"`, wantVariables: `{}`},
		{name: "already the actual value", saved: `"b"`, wantVariables: `{"name":"b"}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newProvEnv(t)
			ctx := context.Background()
			approver := itID(t)
			s := e.syncedStack("adopt-saved", approver)
			before := e.stack(s.ID).CurrentRevisionID
			e.checkWith(s.ID, &pc.ChangeSet{Resources: []pc.ResourceChange{{
				Address: "x_vm.a", Type: "x_vm", Provider: "registry.opentofu.org/hashicorp/x", Action: pc.ActionUpdate, ExternalID: "i-a",
				Before: json.RawMessage(`{"id":"i-a","label":"a"}`), After: json.RawMessage(`{"id":"i-a","label":"b"}`),
				ConfigKnown: true, Config: map[string]string{"label": "name"},
			}}})
			r, err := e.drifts.Request(ctx, e.creator, biz.ResolveInput{StackID: s.ID, Kind: pc.ResolveAdopt, Reason: "实际值是对的"})
			if err != nil {
				t.Fatal(err)
			}
			if r, err = e.drifts.Approve(ctx, approver, r.ID, "ok"); err != nil {
				t.Fatal(err)
			}
			saved, err := e.stacks.SaveRevision(ctx, e.creator, s.ID, biz.RevisionInput{
				Variables: map[string]json.RawMessage{"name": json.RawMessage(tc.saved)},
			})
			if err != nil {
				t.Fatalf("save a revision while the sync run is in flight: %v", err)
			}
			e.engineState(s.ID, r.RunID, 1)
			e.engineFinish(r.RunID, pc.RunSucceeded, pc.OutcomeOK, false, nil)
			e.settleAll()

			got := e.resolution(r.ID)
			if got.Status != pc.ResolutionDone || got.RevisionID != "" {
				t.Fatalf("resolution: %+v", got)
			}
			var same bool
			e.scalar(&same, `SELECT variables IS NOT NULL AND variables = $2::jsonb FROM provision_drift_resolution WHERE id = $1`, r.ID, tc.wantVariables)
			if !same {
				var got string
				e.scalar(&got, `SELECT variables::text FROM provision_drift_resolution WHERE id = $1`, r.ID)
				t.Fatalf("resolution variables = %s, want %s", got, tc.wantVariables)
			}
			d, err := e.stacks.Get(ctx, e.creator, s.ID)
			if err != nil || d.Latest.ID != saved.ID || string(d.Latest.Variables["name"]) != tc.saved ||
				d.Stack.CurrentRevisionID != before {
				t.Fatalf("stack revision: latest %+v %v", d.Latest, err)
			}
			if n := len(e.openDrifts(s.ID)); n != 0 {
				t.Fatalf("open drifts after adopt = %d", n)
			}
		})
	}
}

// 登记兜底：没有关联云采集源的云账号，执行后把认识的资源类型写成一份全量快照（展示名「栈名/资源地址」，跨栈不重名）；
// 写完清掉标记并记下采集源。
func TestIntegration_InventoryFallback(t *testing.T) {
	e := newProvEnv(t)
	ctx := context.Background()
	s := e.syncedStack("inventory", itID(t))
	e.exec(`INSERT INTO provision_stack_resource (stack_id, address, type, provider, external_id, depends_on) VALUES
		($1, 'alicloud_instance.web', 'alicloud_instance', 'p', 'i-web', '{alicloud_vpc.main}'),
		($1, 'alicloud_vpc.main', 'alicloud_vpc', 'p', 'vpc-1', '{}'),
		($1, 'x_vm.a', 'x_vm', 'p', 'i-unknown-type', '{}'),
		($1, 'alicloud_eip.none', 'alicloud_eip', 'p', '', '{}')`, s.ID)
	if got := e.count(`SELECT count(*) FROM provision_account WHERE id = $1 AND inventory_dirty_time IS NOT NULL`, e.accountID); got != 1 {
		t.Fatal("an apply on an account without a cloud source must mark its inventory dirty")
	}
	if n, err := e.inventory.Run(ctx); err != nil || n != 1 {
		t.Fatalf("inventory.Run() = %d, %v", n, err)
	}
	if len(e.inv.pushes) != 1 || !e.inv.pushes[0].full || len(e.inv.pushes[0].resources) != 2 || len(e.inv.sources) != 1 {
		t.Fatalf("pushes: %+v sources: %v", e.inv.pushes, e.inv.sources)
	}
	// 采集源名称带前缀，且不超过采集源名称的上限（64 个字符）。
	if src := e.inv.sources[0]; src != "资源编排 · it-account" || utf8.RuneCountInString(src) > 64 {
		t.Fatalf("fallback source name = %q", src)
	}
	web := e.inv.pushes[0].resources[0]
	if web.ModelCode != cmdbcontract.ModelCloudHost || web.ExternalID != "i-web" || web.Provider != "aliyun" || web.Region != "cn-test" ||
		web.Name != "inventory/alicloud_instance.web" {
		t.Fatalf("pushed resource: %+v", web)
	}
	if got := e.count(`SELECT count(*) FROM provision_account WHERE id = $1 AND inventory_dirty_time IS NULL AND managed_source_id = $2`,
		e.accountID, e.inv.pushes[0].source); got != 1 {
		t.Fatal("inventory mark not cleared or source not recorded")
	}
	if n, err := e.inventory.Run(ctx); err != nil || n != 0 {
		t.Fatalf("second inventory.Run() = %d, %v", n, err)
	}
	// 栈资源列表带出依赖与资源管理里的登记。
	e.inv.registered["i-web"] = "ci-web"
	items, _, err := e.stacks.ListResources(ctx, e.creator, s.ID, "alicloud_", 1, 50)
	if err != nil || len(items) != 3 {
		t.Fatalf("ListResources: %d %v", len(items), err)
	}
	for _, r := range items {
		switch r.Address {
		case "alicloud_instance.web":
			if r.CIID != "ci-web" || len(r.DependsOn) != 1 || r.DependsOn[0] != "alicloud_vpc.main" {
				t.Fatalf("web: %+v", r)
			}
		default:
			if r.CIID != "" {
				t.Fatalf("%s must not be registered: %+v", r.Address, r)
			}
		}
	}
	// 受管标记按资源管理里的采集源找所属栈：没关联采集源的账号只认它的兜底采集源，别的采集源里标识相同的登记
	// 不算（不同云账号下恰好相同、或栈里由人取名的标识）；不带采集源的内部查询不限。
	repo := NewStackRepo(e.d)
	owner := func(source string) string {
		t.Helper()
		id, addr, err := repo.OwnerOf(ctx, "i-web", source)
		if err != nil || (id != "" && addr != "alicloud_instance.web") {
			t.Fatalf("OwnerOf(source %s) = %s, %s, %v", source, id, addr, err)
		}
		return id
	}
	cloud := itID(t)
	if owner(cloud) != "" || owner(e.inv.pushes[0].source) != s.ID || owner("") != s.ID {
		t.Fatal("a stack of an account without a cloud source must only be found for its fallback source")
	}
	// 关联了云采集源之后：只认这个采集源；原来的兜底采集源里那份登记成了重复的，不再算受管（才清理得掉），
	// 别的采集源照旧对不上。
	e.exec(`UPDATE provision_account SET cmdb_source_id = $2 WHERE id = $1`, e.accountID, cloud)
	if owner(cloud) != s.ID || owner(e.inv.pushes[0].source) != "" || owner(itID(t)) != "" {
		t.Fatal("after linking a cloud source only that source finds the stack")
	}
	// 关联了云采集源的账号不再标记。
	e.exec(`UPDATE provision_account SET cmdb_source_id = $2 WHERE id = $1`, e.accountID, itID(t))
	if err := basedata.NewTxManager(e.d).WithinTx(ctx, func(tx txrun.Tx) error {
		return NewAccountRepo(e.d).MarkDirty(ctx, tx, e.accountID)
	}); err != nil {
		t.Fatal(err)
	}
	if got := e.count(`SELECT count(*) FROM provision_account WHERE id = $1 AND inventory_dirty_time IS NOT NULL`, e.accountID); got != 0 {
		t.Fatal("an account with a cloud source must not be marked")
	}
}

// 登记兜底的快照受单份上限约束（与外部推送同一上限，超了数据面整份拒收）：装得下一份全量的仍是一份全量；
// 装不下的改为增量，每份不超过一批，不丢不多。
func TestIntegration_InventoryFallbackBatches(t *testing.T) {
	const mergeBatch = 5000 // 增量快照每份的上限（biz 的 inventoryMergeBatch）
	for _, tc := range []struct {
		resources, wantPushes, wantFull int
	}{{resources: 3000, wantPushes: 1, wantFull: 1}, {resources: cmdbcontract.PushMaxResources + 3000, wantPushes: 5, wantFull: 0}} {
		t.Run(fmt.Sprintf("%d resources", tc.resources), func(t *testing.T) {
			e := newProvEnv(t)
			ctx := context.Background()
			s := e.syncedStack("inventory-batch", itID(t))
			e.exec(`INSERT INTO provision_stack_resource (stack_id, address, type, provider, external_id, depends_on)
				SELECT $1, 'alicloud_instance.r' || g, 'alicloud_instance', 'p', 'i-' || g, '{}' FROM generate_series(1, $2::int) g`, s.ID, tc.resources)
			if n, err := e.inventory.Run(ctx); err != nil || n != 1 {
				t.Fatalf("inventory.Run() = %d, %v", n, err)
			}
			var total, full int
			for _, p := range e.inv.pushes {
				total += len(p.resources)
				if p.full {
					full++
				}
				if len(p.resources) > cmdbcontract.PushMaxResources || (!p.full && len(p.resources) > mergeBatch) {
					t.Fatalf("a snapshot carries %d resources (full = %v)", len(p.resources), p.full)
				}
			}
			if len(e.inv.pushes) != tc.wantPushes || total != tc.resources || full != tc.wantFull {
				t.Fatalf("pushes = %d (full %d), resources = %d, want %d pushes (%d full), %d resources",
					len(e.inv.pushes), full, total, tc.wantPushes, tc.wantFull, tc.resources)
			}
			names := map[string]struct{}{}
			for _, p := range e.inv.pushes {
				for _, r := range p.resources {
					names[r.Name] = struct{}{}
				}
			}
			if len(names) != tc.resources {
				t.Fatalf("distinct names = %d, want %d", len(names), tc.resources)
			}
		})
	}
}

// 按栈标签发现疑似孤儿：带着栈标签却不在状态里的资源登记为疑似项（不锁定栈）；进了状态或不再出现即消失。
func TestIntegration_TagOrphanScan(t *testing.T) {
	e := newProvEnv(t)
	ctx := context.Background()
	s := e.syncedStack("tag-orphan", itID(t))
	status := e.stack(s.ID).Status
	e.exec(`INSERT INTO provision_stack_resource (stack_id, address, type, provider, external_id) VALUES ($1, 'x_vm.own', 'x_vm', 'p', 'i-owned')`, s.ID)
	e.exec(`UPDATE provision_account SET cmdb_source_id = $2, create_time = now() - interval '2 hours' WHERE id = $1`, e.accountID, itID(t))
	e.inv.tagged = []biz.TaggedResource{
		{CIID: "c1", ModelCode: "cloud_host", Name: "own", ExternalID: "i-owned", StackID: s.ID},
		{CIID: "c2", ModelCode: "cloud_host", Name: "stray", ExternalID: "i-stray", StackID: s.ID},
		{CIID: "c3", ModelCode: "cloud_host", Name: "junk", ExternalID: "i-junk", StackID: "not-a-stack"},
		{CIID: "c4", ModelCode: "cloud_host", Name: "gone", ExternalID: "i-gone", StackID: itID(t)},
	}
	if n, err := e.orphans.Run(ctx); err != nil || n != 1 {
		t.Fatalf("orphans.Run() = %d, %v", n, err)
	}
	open := e.openDrifts(s.ID)
	if len(open) != 1 || open[0].Kind != pc.DriftOrphan || open[0].Source != pc.DriftFromCMDB || open[0].Certainty != pc.CertaintySuspected ||
		open[0].ExternalID != "i-stray" {
		t.Fatalf("open drifts: %+v", open)
	}
	if st := e.stack(s.ID); st.Status != status {
		t.Fatalf("a suspected orphan must not change the stack status: %s → %s", status, st.Status)
	}
	// 没到间隔不再扫。
	if n, err := e.orphans.Run(ctx); err != nil || n != 0 {
		t.Fatalf("orphans.Run() before the interval = %d, %v", n, err)
	}
	// 再次发现：并进同一条；之后它进了状态：置为已消失。
	e.exec(`UPDATE provision_account SET orphan_scan_time = now() - interval '2 hours' WHERE id = $1`, e.accountID)
	if _, err := e.orphans.Run(ctx); err != nil {
		t.Fatal(err)
	}
	if open = e.openDrifts(s.ID); len(open) != 1 || open[0].SeenCount != 2 {
		t.Fatalf("after second scan: %+v", open)
	}
	e.exec(`INSERT INTO provision_stack_resource (stack_id, address, type, provider, external_id) VALUES ($1, 'x_vm.stray', 'x_vm', 'p', 'i-stray')`, s.ID)
	e.exec(`UPDATE provision_account SET orphan_scan_time = now() - interval '2 hours' WHERE id = $1`, e.accountID)
	if _, err := e.orphans.Run(ctx); err != nil {
		t.Fatal(err)
	}
	if open = e.openDrifts(s.ID); len(open) != 0 {
		t.Fatalf("orphan must be cleared once it is in the state: %+v", open)
	}
	if got := e.count(`SELECT count(*) FROM provision_drift WHERE stack_id = $1 AND kind = 'orphan' AND status = 'cleared'`, s.ID); got != 1 {
		t.Fatalf("cleared orphans = %d, want 1", got)
	}
}

// provision.require_audit：云账号没有接入审计日志时不能新建栈、不能提交变更计划；核对不受限。
func TestIntegration_RequireAudit(t *testing.T) {
	e := newProvEnv(t)
	ctx := context.Background()
	s := e.syncedStack("need-audit", itID(t))
	e.k.Config.RequireAudit = true
	_, _, err := e.stacks.Create(ctx, e.creator, biz.StackCreate{
		Name: "no-audit", TemplateID: e.templateID, TemplateVersionID: e.versionID, AccountID: e.accountID, Region: "cn-test",
		OwnerUser: e.creator, Variables: map[string]json.RawMessage{"name": json.RawMessage(`"a"`)},
	})
	if !errors.Is(err, biz.ErrInvalid) {
		t.Fatalf("create without audit: %v, want ErrInvalid", err)
	}
	if _, err := e.runs.SubmitPlan(ctx, e.creator, s.ID, ""); !errors.Is(err, biz.ErrInvalid) {
		t.Fatalf("plan without audit: %v, want ErrInvalid", err)
	}
	if _, err := e.runs.SubmitCheck(ctx, e.creator, s.ID); err != nil {
		t.Fatalf("check must still be allowed: %v", err)
	}
	if d, err := e.stacks.Get(ctx, e.creator, s.ID); err != nil || d.AccountAuditEnabled || d.InventoryLinked {
		t.Fatalf("stack detail hints: %+v %v", d, err)
	}
}

// 资源管理里受管资源的属性变化：请求一次只读核对；重复投递、不受管的资源、不带云上标识的事件都是空操作。
func TestIntegration_CIChangeRequestsCheck(t *testing.T) {
	e := newProvEnv(t)
	ctx := context.Background()
	s := e.syncedStack("ci-change", itID(t))
	e.exec(`INSERT INTO provision_stack_resource (stack_id, address, type, provider, external_id) VALUES ($1, 'x_vm.own', 'x_vm', 'p', 'i-owned')`, s.ID)
	c := biz.NewCIChangeConsumer(e.k, e.d)
	event := func(p events.CmdbCISynced) *eventbus.Event {
		raw, err := json.Marshal(p)
		if err != nil {
			t.Fatal(err)
		}
		return &eventbus.Event{ID: itID(t), Producer: events.ProducerCore, Topic: events.TopicCmdbCISynced, Payload: raw}
	}
	requested := func() int {
		return e.count(`SELECT count(*) FROM provision_stack WHERE id = $1 AND check_request_time IS NOT NULL AND check_request_cause = 'cmdb'`, s.ID)
	}
	for _, p := range []events.CmdbCISynced{{CIID: "x"}, {CIID: "x", ExternalID: "i-else"}} {
		if err := c.Handle(ctx, event(p)); err != nil || requested() != 0 {
			t.Fatalf("Handle(%+v) = %v, requested = %d", p, err, requested())
		}
	}
	ev := event(events.CmdbCISynced{CIID: "x", ExternalID: "i-owned", SourceID: "not-a-uuid"})
	if err := c.Handle(ctx, ev); err != nil || requested() != 1 {
		t.Fatalf("Handle(owned) = %v, requested = %d", err, requested())
	}
	e.exec(`UPDATE provision_stack SET check_request_time = NULL, check_request_cause = '' WHERE id = $1`, s.ID)
	if err := c.Handle(ctx, ev); err != nil || requested() != 0 {
		t.Fatalf("redelivery must be a no-op: %v, requested = %d", err, requested())
	}
	if err := c.Handle(ctx, &eventbus.Event{ID: itID(t), Payload: json.RawMessage(`[`)}); !errors.Is(err, eventbus.ErrDrop) {
		t.Fatalf("malformed payload: %v, want ErrDrop", err)
	}
}
