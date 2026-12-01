//go:build integration

package data

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	ticketv1 "github.com/lanyulei/reborn/backend/core/api/ticket/v1"
	bizsystem "github.com/lanyulei/reborn/backend/core/internal/biz/system"
	biz "github.com/lanyulei/reborn/backend/core/internal/biz/ticket"
	bizworkflow "github.com/lanyulei/reborn/backend/core/internal/biz/workflow"
	"github.com/lanyulei/reborn/backend/core/internal/pkg/formschema"
	"github.com/lanyulei/reborn/backend/core/internal/pkg/txrun"
	ticketservice "github.com/lanyulei/reborn/backend/core/internal/service/ticket"

	"buf.build/go/protovalidate"
	jwtx "github.com/go-kratos/kratos/contrib/middleware/jwt/v3"
	"github.com/golang-jwt/jwt/v5"
	"google.golang.org/protobuf/types/known/structpb"
)

// 平台数据字段的来源桩。标识按前缀分三种：
//
//	018f3e1a-0e10-…  谁都能选
//	018f3e1a-0e20-…  只有提单人 uInit 能选（模拟「只能选自己有权查看的」）
//	其它             不存在
const (
	refOpen1   = "018f3e1a-0e10-7000-8000-000000000001"
	refOpen2   = "018f3e1a-0e10-7000-8000-000000000002"
	refOpen3   = "018f3e1a-0e10-7000-8000-000000000003"
	refPrivate = "018f3e1a-0e20-7000-8000-000000000001"
	refMissing = "018f3e1a-0e99-7000-8000-000000000001"
)

type fakeRefSource struct {
	// resource 为真时取值是 CMDB 资源（提单时一并登记为关联资源）。
	resource bool
}

var (
	// refsInTx 记下来源是否曾在事务内被调用（它们走连接池里的另一条连接，必须在事务外）。
	refsInTx atomic.Bool
	// refState 可变的来源状态：已失效的对象、改过的名称。
	refState = struct {
		sync.Mutex
		gone  map[string]bool
		names map[string]string
	}{gone: map[string]bool{}, names: map[string]string{}}
)

func resetRefState() {
	refState.Lock()
	defer refState.Unlock()
	refState.gone, refState.names = map[string]bool{}, map[string]string{}
	refsInTx.Store(false)
}

func (s fakeRefSource) option(id string) biz.RefOption {
	refState.Lock()
	name := refState.names[id]
	refState.Unlock()
	if name == "" {
		name = "对象-" + id[len(id)-1:]
	}
	o := biz.RefOption{Value: id, Label: name, Description: "说明"}
	if s.resource {
		o.Resource = &biz.Resource{ID: id, Name: name, ModelName: "云主机"}
	}
	return o
}

func (s fakeRefSource) allowed(userID, id string) bool {
	refState.Lock()
	gone := refState.gone[id]
	refState.Unlock()
	switch {
	case gone:
		return false
	case strings.HasPrefix(id, "018f3e1a-0e10-"):
		return true
	case strings.HasPrefix(id, "018f3e1a-0e20-"):
		return userID == uInit
	}
	return false
}

func (s fakeRefSource) CheckField(_ context.Context, f *biz.FormField) (string, error) {
	if f.RefScope == "" {
		f.RefScope = biz.RefScopeOwn
	}
	if slices.Contains(f.RefModels, "missing") {
		return "is limited to a resource model that does not exist", nil
	}
	return "", nil
}

func (s fakeRefSource) Options(ctx context.Context, userID string, _ *biz.FormField, q biz.RefQuery) (items, models []biz.RefOption, err error) {
	if txrun.FromContext(ctx) != nil {
		refsInTx.Store(true)
	}
	for _, id := range []string{refOpen1, refOpen2, refOpen3, refPrivate} {
		if o := s.option(id); s.allowed(userID, id) && strings.Contains(o.Label, q.Keyword) && len(items) < q.Limit {
			items = append(items, o)
		}
	}
	if s.resource {
		models = []biz.RefOption{{Value: "cloud_host", Label: "云主机"}}
	}
	return items, models, nil
}

func (s fakeRefSource) Resolve(ctx context.Context, userID string, _ *biz.FormField, ids []string) ([]biz.RefOption, error) {
	if txrun.FromContext(ctx) != nil {
		refsInTx.Store(true)
	}
	var out []biz.RefOption
	for _, id := range ids {
		if s.allowed(userID, id) {
			out = append(out, s.option(id))
		}
	}
	return out, nil
}

// testRefs 夹具登记的数据来源。
var testRefs = biz.RefSources{
	biz.SourceCI:          fakeRefSource{resource: true},
	biz.SourceRole:        fakeRefSource{},
	biz.SourceCluster:     fakeRefSource{},
	biz.SourceSchedule:    fakeRefSource{},
	biz.SourceJobTemplate: fakeRefSource{},
}

// refGraph 两级审批：第一级可以改 host / roles，看不到 secret_host；第二级没有字段权限。
const refGraph = `{"nodes":[
	{"id":"start","type":"start","name":"发起"},
	{"id":"first","type":"userTask","name":"初审","assignee":{"rules":[{"kind":"user","userIds":["` + uLead + `"]}]},
	 "formPermissions":{"host":"editable","roles":"editable","secret_host":"hidden"}},
	{"id":"second","type":"userTask","name":"复审","assignee":{"rules":[{"kind":"user","userIds":["` + uOther + `"]}]}},
	{"id":"end","type":"end","name":"结束"}],
	"edges":[{"id":"e1","source":"start","target":"first"},{"id":"e2","source":"first","target":"second"},{"id":"e3","source":"second","target":"end"}],
	"settings":{}}`

func refTemplate(t *testing.T, e *env) *biz.Template {
	t.Helper()
	ctx := context.Background()
	e.publish("ref_flow", refGraph)
	c, err := e.catalog.CreateCategory(ctx, &biz.Category{Name: "平台数据"})
	if err != nil {
		t.Fatal(err)
	}
	tpl, err := e.catalog.CreateTemplate(ctx, &biz.Template{
		CategoryID: c.ID, Name: "平台数据字段", WorkflowKey: "ref_flow", NumberPrefix: "REF", Status: biz.TemplateEnabled,
		Form: []biz.FormField{
			{Code: "reason", Name: "原因", Type: formschema.TypeString},
			{Code: "host", Name: "主机", Type: formschema.TypeRef, Source: biz.SourceCI, Required: true},
			{Code: "roles", Name: "角色", Type: formschema.TypeRef, Source: biz.SourceRole, Multiple: true},
			{Code: "secret_host", Name: "保密主机", Type: formschema.TypeRef, Source: biz.SourceCI},
		},
	})
	if err != nil {
		t.Fatalf("CreateTemplate() error = %v", err)
	}
	return tpl
}

// 模板保存：平台数据字段的来源须已登记、来源自己的配置由来源校验并归一化；配置随模板读回。
func TestIntegration_RefFields_Template(t *testing.T) {
	e := newEnv(t)
	resetRefState()
	ctx := context.Background()
	tpl := refTemplate(t, e)
	got, _, err := e.catalog.GetTemplate(ctx, tpl.ID, uSuper)
	if err != nil {
		t.Fatal(err)
	}
	host := got.Form[1]
	if host.Type != formschema.TypeRef || host.Source != biz.SourceCI || host.RefScope != biz.RefScopeOwn || !got.Form[2].Multiple {
		t.Fatalf("template read back: host %+v, roles %+v; want the source kept and the scope defaulted", host, got.Form[2])
	}
	for name, f := range map[string]biz.FormField{
		"unknown source":       {Code: "x", Name: "x", Type: formschema.TypeRef, Source: "nope"},
		"no source":            {Code: "x", Name: "x", Type: formschema.TypeRef},
		"rejected by a source": {Code: "x", Name: "x", Type: formschema.TypeRef, Source: biz.SourceCI, RefModels: []string{"missing"}},
		"source on a text":     {Code: "x", Name: "x", Type: formschema.TypeString, Source: biz.SourceCI},
	} {
		got.Form = []biz.FormField{f}
		if err := e.catalog.UpdateTemplate(ctx, got); !errors.Is(err, biz.ErrTemplateInvalid) {
			t.Errorf("%s: UpdateTemplate() error = %v, want ErrTemplateInvalid", name, err)
		}
	}
}

// 提单：所选对象在事务外按提单人校验；取值规整后进表单数据与流程变量；名称存快照（对象之后改名、失效都不
// 影响工单上的显示）；资源字段的取值登记为关联资源；幂等重试在对象失效后仍拿回原工单。
func TestIntegration_RefFields_Submit(t *testing.T) {
	e := newEnv(t)
	resetRefState()
	ctx := context.Background()
	tpl := refTemplate(t, e)
	create := func(creator, requestID string, data map[string]any) (*biz.Ticket, error) {
		return e.uc.Create(ctx, biz.CreateParams{TemplateID: tpl.ID, Title: "申请", Priority: 2, Creator: creator, RequestID: requestID, Data: data})
	}

	tk, err := create(uInit, "req-1", map[string]any{
		"reason": "扩容", "host": strings.ToUpper(refPrivate), "roles": []any{refOpen1, refOpen2, refOpen1}, "secret_host": refOpen3,
	})
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	if refsInTx.Load() {
		t.Fatal("a data source was called inside the submit transaction")
	}
	d, err := e.uc.Get(ctx, tk.ID, uInit)
	if err != nil {
		t.Fatal(err)
	}
	if d.Ticket.Data["host"] != refPrivate || !slices.Equal(anyStrings(d.Ticket.Data["roles"]), []string{refOpen1, refOpen2}) {
		t.Fatalf("ticket data = %v; want normalized, de-duplicated ids", d.Ticket.Data)
	}
	for id, want := range map[string]string{refPrivate: "对象-1", refOpen1: "对象-1", refOpen2: "对象-2", refOpen3: "对象-3"} {
		if d.Labels[id] != want {
			t.Fatalf("label of %s = %q, want %q (labels %v)", id, d.Labels[id], want, d.Labels)
		}
	}
	// 资源字段的取值登记为关联资源（角色字段的不登记）。
	linked := make([]string, 0, len(d.Resources))
	for _, r := range d.Resources {
		linked = append(linked, r.ID)
	}
	slices.Sort(linked)
	if !slices.Equal(linked, []string{refOpen3, refPrivate}) || d.Resources[0].ModelName != "云主机" {
		t.Fatalf("linked resources = %v; want the two hosts", d.Resources)
	}
	// 取值进了流程变量。
	in, err := e.rt.Get(ctx, tk.InstanceID, uInit, false)
	if err != nil || in.State.Instance.Variables["host"] != refPrivate {
		t.Fatalf("workflow variables = %v, err %v", in.State.Instance.Variables, err)
	}

	// 对象改名、失效之后：工单上仍是当时的名称；带同一幂等键重试拿回原工单，换一个键则被拒绝。
	refState.Lock()
	refState.names[refOpen1], refState.gone[refPrivate] = "改名了", true
	refState.Unlock()
	if d, err = e.uc.Get(ctx, tk.ID, uInit); err != nil || d.Labels[refOpen1] != "对象-1" || d.Labels[refPrivate] != "对象-1" {
		t.Fatalf("labels after rename = %v, err %v; want the snapshot", d.Labels, err)
	}
	again, err := create(uInit, "req-1", map[string]any{"host": refPrivate})
	if err != nil || again.ID != tk.ID {
		t.Fatalf("idempotent retry after the object vanished = %v, %v; want the first ticket", again, err)
	}
	if _, err := create(uInit, "req-2", map[string]any{"host": refPrivate}); !errors.Is(err, biz.ErrFormInvalid) {
		t.Fatalf("Create(a vanished object) error = %v, want ErrFormInvalid", err)
	}
	resetRefState()

	many := make([]any, 0, 21)
	for i := 0; i < 21; i++ {
		many = append(many, refOpen1[:len(refOpen1)-2]+string(rune('a'+i/10))+string(rune('0'+i%10)))
	}
	for name, c := range map[string]struct {
		creator string
		data    map[string]any
	}{
		"missing object":      {uInit, map[string]any{"host": refMissing}},
		"not the submitter's": {uOther, map[string]any{"host": refPrivate}},
		"required not given":  {uInit, map[string]any{"roles": []any{refOpen1}}},
		"one bad in a list":   {uInit, map[string]any{"host": refOpen1, "roles": []any{refOpen1, refMissing}}},
		"list for a single":   {uInit, map[string]any{"host": []any{refOpen1}}},
		"string for a list":   {uInit, map[string]any{"host": refOpen1, "roles": refOpen1}},
		"too many":            {uInit, map[string]any{"host": refOpen1, "roles": many}},
		"not a string at all": {uInit, map[string]any{"host": float64(1)}},
	} {
		if _, err := create(c.creator, "", c.data); !errors.Is(err, biz.ErrFormInvalid) {
			t.Errorf("%s: Create() error = %v, want ErrFormInvalid", name, err)
		}
	}
	if n := e.count("SELECT count(*) FROM ticket_order"); n != 1 {
		t.Fatalf("%d tickets after the rejected submissions, want 1", n)
	}
	// 没有平台数据字段的模板不受影响：来源一次都不调用。
	plain := e.template("普通模板", flowKey)
	refsInTx.Store(false)
	if _, err := e.uc.Create(ctx, biz.CreateParams{TemplateID: plain.ID, Title: "普通", Priority: 2, Creator: uInit, Data: map[string]any{"reason": "r"}}); err != nil {
		t.Fatalf("Create(a template without ref fields) error = %v", err)
	}
}

func anyStrings(v any) []string {
	list, _ := v.([]any)
	out := make([]string, 0, len(list))
	for _, item := range list {
		if s, ok := item.(string); ok {
			out = append(out, s)
		}
	}
	return out
}

// 处理人改表单：新选的对象按处理人校验，原来就有的不重新校验（处理人未必有权查看提单人选的对象）；
// 名称快照随之追加；新选的资源补登记为关联资源且不重复；隐藏字段的取值与名称都不给处理人。
func TestIntegration_RefFields_Amend(t *testing.T) {
	e := newEnv(t)
	resetRefState()
	ctx := context.Background()
	tpl := refTemplate(t, e)
	tk, err := e.uc.Create(ctx, biz.CreateParams{
		TemplateID: tpl.ID, Title: "申请", Priority: 2, Creator: uInit,
		Data: map[string]any{"host": refPrivate, "roles": []any{refOpen1}, "secret_host": refOpen3},
	})
	if err != nil {
		t.Fatal(err)
	}
	// 处理人视角：看不到隐藏的字段，它的取值与名称都不返回。
	d, err := e.uc.Get(ctx, tk.ID, uLead)
	if err != nil || !d.CanEditForm {
		t.Fatalf("Get(handler) canEdit %v, err %v", d.CanEditForm, err)
	}
	if _, leaked := d.Ticket.Data["secret_host"]; leaked || d.Labels[refOpen3] != "" || d.Labels[refPrivate] == "" {
		t.Fatalf("handler sees data %v, labels %v; the hidden field must not leak, the visible one must be named", d.Ticket.Data, d.Labels)
	}
	// 新增一个角色、保留原来的；主机保持提单人选的那个（处理人自己选不了它）。
	if err := e.uc.UpdateForm(ctx, tk.ID, uLead, map[string]any{"host": refPrivate, "roles": []any{refOpen1, strings.ToUpper(refOpen2)}}); err != nil {
		t.Fatalf("UpdateForm(keep + add) error = %v", err)
	}
	if refsInTx.Load() {
		t.Fatal("a data source was called inside the amend transaction")
	}
	d, _ = e.uc.Get(ctx, tk.ID, uInit)
	if !slices.Equal(anyStrings(d.Ticket.Data["roles"]), []string{refOpen1, refOpen2}) || d.Labels[refOpen2] != "对象-2" || d.Ticket.Data["host"] != refPrivate {
		t.Fatalf("after amend: data %v, labels %v", d.Ticket.Data, d.Labels)
	}
	in, err := e.rt.Get(ctx, tk.InstanceID, uInit, false)
	if err != nil || !slices.Equal(anyStrings(in.State.Instance.Variables["roles"]), []string{refOpen1, refOpen2}) {
		t.Fatalf("workflow variables after amend = %v, err %v", in.State.Instance.Variables, err)
	}
	// 处理人把主机换成另一台：新资源补登记为关联资源；再换回去（原值已不在表单里）要重新校验，处理人无权选。
	if err := e.uc.UpdateForm(ctx, tk.ID, uLead, map[string]any{"host": refOpen2}); err != nil {
		t.Fatalf("UpdateForm(change the host) error = %v", err)
	}
	if n := e.count("SELECT count(*) FROM ticket_resource WHERE ticket_id = $1", tk.ID); n != 3 {
		t.Fatalf("%d linked resources after changing the host, want 3 (two from submit, one added)", n)
	}
	if err := e.uc.UpdateForm(ctx, tk.ID, uLead, map[string]any{"host": refOpen2}); err != nil {
		t.Fatalf("UpdateForm(same host again) error = %v", err)
	}
	if n := e.count("SELECT count(*) FROM ticket_resource WHERE ticket_id = $1", tk.ID); n != 3 {
		t.Fatalf("%d linked resources after an unchanged amend, want 3", n)
	}
	for name, data := range map[string]map[string]any{
		"not the handler's": {"host": refPrivate},
		"missing object":    {"roles": []any{refOpen1, refMissing}},
		"hidden field":      {"secret_host": refOpen1},
		"clear a required":  {"host": ""},
		"list for a single": {"host": []any{refOpen1}},
	} {
		if err := e.uc.UpdateForm(ctx, tk.ID, uLead, data); !errors.Is(err, biz.ErrFormInvalid) {
			t.Errorf("%s: UpdateForm() error = %v, want ErrFormInvalid", name, err)
		}
	}
	// 清空非必填的多选。
	if err := e.uc.UpdateForm(ctx, tk.ID, uLead, map[string]any{"roles": []any{}}); err != nil {
		t.Fatalf("UpdateForm(clear roles) error = %v", err)
	}
	d, _ = e.uc.Get(ctx, tk.ID, uInit)
	if _, has := d.Ticket.Data["roles"]; has || d.Ticket.Data["host"] != refOpen2 || d.Labels[refOpen2] == "" {
		t.Fatalf("after clearing: data %v, labels %v", d.Ticket.Data, d.Labels)
	}
	// 流程照常走完。
	todo, _, _, _ := e.rt.ListTasks(ctx, uLead, bizworkflow.TaskViewTodo, "", biz.BusinessType, 1, 10)
	if _, err := e.rt.Approve(ctx, todo[0].TaskID, uLead, "ok"); err != nil {
		t.Fatalf("Approve() error = %v", err)
	}
}

// 候选项：提单时按启用的模板，改表单时按工单（须能查看）；字段须是平台数据字段；候选项按调用者过滤。
func TestIntegration_RefFields_Options(t *testing.T) {
	e := newEnv(t)
	resetRefState()
	ctx := context.Background()
	tpl := refTemplate(t, e)
	items, models, err := e.uc.FieldOptions(ctx, uInit, tpl.ID, "", "host", biz.RefQuery{})
	if err != nil || len(items) != 4 || len(models) != 1 {
		t.Fatalf("FieldOptions(submitter) = %d items, %d models, err %v; want 4 and 1", len(items), len(models), err)
	}
	if items, _, err := e.uc.FieldOptions(ctx, uOther, tpl.ID, "", "host", biz.RefQuery{}); err != nil || len(items) != 3 {
		t.Fatalf("FieldOptions(another user) = %d items, err %v; want 3", len(items), err)
	}
	if items, models, err := e.uc.FieldOptions(ctx, uInit, tpl.ID, "", "roles", biz.RefQuery{Keyword: "对象-2"}); err != nil || len(items) != 1 || len(models) != 0 {
		t.Fatalf("FieldOptions(keyword) = %v, %v, err %v", items, models, err)
	}
	for name, field := range map[string]string{"a text field": "reason", "an unknown field": "nope"} {
		if _, _, err := e.uc.FieldOptions(ctx, uInit, tpl.ID, "", field, biz.RefQuery{}); !errors.Is(err, biz.ErrFormInvalid) {
			t.Errorf("FieldOptions(%s) error = %v, want ErrFormInvalid", name, err)
		}
	}
	if _, _, err := e.uc.FieldOptions(ctx, uInit, "", "", "host", biz.RefQuery{}); !errors.Is(err, biz.ErrFormInvalid) {
		t.Fatalf("FieldOptions(neither template nor ticket) error = %v, want ErrFormInvalid", err)
	}
	// 按工单：提单人与处理人可以，无关的人不行。
	tk, err := e.uc.Create(ctx, biz.CreateParams{TemplateID: tpl.ID, Title: "申请", Priority: 2, Creator: uInit, Data: map[string]any{"host": refOpen1}})
	if err != nil {
		t.Fatal(err)
	}
	if items, _, err := e.uc.FieldOptions(ctx, uLead, "", tk.ID, "host", biz.RefQuery{}); err != nil || len(items) != 3 {
		t.Fatalf("FieldOptions(handler, by ticket) = %d items, err %v; want 3", len(items), err)
	}
	if _, _, err := e.uc.FieldOptions(ctx, uSuper+"0", "", tk.ID, "host", biz.RefQuery{}); err == nil {
		t.Fatal("FieldOptions(by ticket) served someone who cannot view the ticket")
	}
	// 模板停用后不再给候选项。
	full, _, err := e.catalog.GetTemplate(ctx, tpl.ID, uSuper)
	if err != nil {
		t.Fatal(err)
	}
	full.Status = biz.TemplateDisabled
	if err := e.catalog.UpdateTemplate(ctx, full); err != nil {
		t.Fatal(err)
	}
	if _, _, err := e.uc.FieldOptions(ctx, uInit, tpl.ID, "", "host", biz.RefQuery{}); !errors.Is(err, biz.ErrTemplateUnavailable) {
		t.Fatalf("FieldOptions(disabled template) error = %v, want ErrTemplateUnavailable", err)
	}
	// 模板设计器：已登记的来源。
	sources, _, _, err := e.catalog.FieldSources(ctx)
	if err != nil || len(sources) != len(testRefs) || !slices.Contains(sources, biz.SourceCI) || !slices.IsSorted(sources) {
		t.Fatalf("FieldSources() = %v, err %v", sources, err)
	}
}

// 接口层：平台数据字段的配置经 proto 往返不丢；请求体过得了 / 过不了 proto 校验；提单、详情、候选项的
// 响应里带着前端要用的内容（取值、名称、候选项的说明）。
func TestIntegration_RefFields_Service(t *testing.T) {
	e := newEnv(t)
	resetRefState()
	e.publish("ref_flow", refGraph)
	catalog, tickets := ticketservice.NewCatalogService(e.catalog), ticketservice.NewTicketService(e.uc)
	as := func(userID string) context.Context {
		return jwtx.NewContext(context.Background(), &bizsystem.AccessClaims{RegisteredClaims: jwt.RegisteredClaims{Subject: userID}})
	}
	c, err := e.catalog.CreateCategory(context.Background(), &biz.Category{Name: "接口"})
	if err != nil {
		t.Fatal(err)
	}
	spec := &ticketv1.TemplateSpec{
		CategoryId: c.ID, Name: "接口模板", WorkflowKey: "ref_flow", NumberPrefix: "API", Status: biz.TemplateEnabled,
		Form: []*ticketv1.FormField{
			{Code: "host", Name: "主机", Type: "ref", Source: "ci", RefScope: "all", RefModels: []string{"cloud_host"}, Required: true},
			{Code: "roles", Name: "角色", Type: "ref", Source: "role", Multiple: true},
		},
	}
	create := &ticketv1.CreateTemplateRequest{Spec: spec}
	if err := protovalidate.Validate(create); err != nil {
		t.Fatalf("a template with ref fields fails proto validation: %v", err)
	}
	created, err := catalog.CreateTemplate(as(uSuper), create)
	if err != nil {
		t.Fatalf("CreateTemplate() error = %v", err)
	}
	got, err := catalog.GetTemplate(as(uSuper), &ticketv1.GetTemplateRequest{Id: created.GetTemplate().GetId()})
	if err != nil {
		t.Fatal(err)
	}
	host, roles := got.GetTemplate().GetForm()[0], got.GetTemplate().GetForm()[1]
	if host.GetType() != "ref" || host.GetSource() != "ci" || host.GetRefScope() != "all" || !slices.Equal(host.GetRefModels(), []string{"cloud_host"}) ||
		roles.GetSource() != "role" || !roles.GetMultiple() || roles.GetRefScope() == "" {
		t.Fatalf("template read back through the API: host %v, roles %v", host, roles)
	}
	// proto 校验拦下不认识的来源 / 范围 / 类型。
	for name, f := range map[string]*ticketv1.FormField{
		"unknown source": {Code: "a", Name: "a", Type: "ref", Source: "users"},
		"unknown scope":  {Code: "a", Name: "a", Type: "ref", Source: "ci", RefScope: "mine"},
		"unknown type":   {Code: "a", Name: "a", Type: "reference"},
	} {
		bad := &ticketv1.CreateTemplateRequest{Spec: &ticketv1.TemplateSpec{CategoryId: c.ID, Name: "x", WorkflowKey: "ref_flow", NumberPrefix: "XX", Form: []*ticketv1.FormField{f}}}
		if err := protovalidate.Validate(bad); err == nil {
			t.Errorf("%s passed proto validation", name)
		}
	}

	tplID := created.GetTemplate().GetId()
	data, _ := structpb.NewStruct(map[string]any{"host": refPrivate, "roles": []any{refOpen1}})
	submitted, err := tickets.CreateTicket(as(uInit), &ticketv1.CreateTicketRequest{TemplateId: tplID, Title: "申请", Priority: 2, Data: data})
	if err != nil {
		t.Fatalf("CreateTicket() error = %v", err)
	}
	detail, err := tickets.GetTicket(as(uInit), &ticketv1.GetTicketRequest{Id: submitted.GetTicket().GetId()})
	if err != nil {
		t.Fatal(err)
	}
	if v := detail.GetTicket().GetData().AsMap(); v["host"] != refPrivate || detail.GetLabels()[refPrivate] != "对象-1" || detail.GetLabels()[refOpen1] != "对象-1" {
		t.Fatalf("GetTicket(): data %v, labels %v", v, detail.GetLabels())
	}
	if detail.GetTicket().GetForm()[0].GetSource() != "ci" {
		t.Fatal("the form snapshot on the ticket lost the data source")
	}
	// 候选项：按模板、按工单都能取；请求过得了 proto 校验，两个都不给被用例拒绝。
	req := &ticketv1.ListFieldOptionsRequest{TemplateId: &tplID, Field: "host"}
	if err := protovalidate.Validate(req); err != nil {
		t.Fatalf("ListFieldOptionsRequest fails proto validation: %v", err)
	}
	opts, err := tickets.ListFieldOptions(as(uInit), req)
	if err != nil || len(opts.GetItems()) != 4 || opts.GetItems()[0].GetLabel() == "" || opts.GetItems()[0].GetDescription() == "" || len(opts.GetModels()) != 1 {
		t.Fatalf("ListFieldOptions(by template) = %v, err %v", opts, err)
	}
	ticketID := strings.ToUpper(submitted.GetTicket().GetId())
	keyword := "对象-2"
	opts, err = tickets.ListFieldOptions(as(uLead), &ticketv1.ListFieldOptionsRequest{TicketId: &ticketID, Field: "roles", Keyword: &keyword})
	if err != nil || len(opts.GetItems()) != 1 {
		t.Fatalf("ListFieldOptions(by ticket, keyword) = %v, err %v", opts, err)
	}
	if _, err := tickets.ListFieldOptions(as(uInit), &ticketv1.ListFieldOptionsRequest{Field: "host"}); !errors.Is(err, biz.ErrFormInvalid) {
		t.Fatalf("ListFieldOptions(neither) error = %v, want ErrFormInvalid", err)
	}
	if _, err := tickets.ListFieldOptions(context.Background(), req); err == nil {
		t.Fatal("ListFieldOptions() served an anonymous caller")
	}
	sources, err := catalog.ListFieldSources(as(uSuper), &ticketv1.ListFieldSourcesRequest{})
	if err != nil || len(sources.GetSources()) != len(testRefs) {
		t.Fatalf("ListFieldSources() = %v, err %v", sources, err)
	}
}
