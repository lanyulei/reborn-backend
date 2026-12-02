//go:build integration

package data

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"

	ticketv1 "github.com/lanyulei/reborn/backend/core/api/ticket/v1"
	bizsystem "github.com/lanyulei/reborn/backend/core/internal/biz/system"
	biz "github.com/lanyulei/reborn/backend/core/internal/biz/ticket"
	bizworkflow "github.com/lanyulei/reborn/backend/core/internal/biz/workflow"
	"github.com/lanyulei/reborn/backend/core/internal/pkg/formschema"
	ticketservice "github.com/lanyulei/reborn/backend/core/internal/service/ticket"

	"buf.build/go/protovalidate"
	jwtx "github.com/go-kratos/kratos/contrib/middleware/jwt/v3"
	"github.com/golang-jwt/jwt/v5"
)

// asUser 带登录身份的上下文（直接调用接口层的方法时用）。
func asUser(userID string) context.Context {
	return jwtx.NewContext(context.Background(), &bizsystem.AccessClaims{RegisteredClaims: jwt.RegisteredClaims{Subject: userID}})
}

// fakeRoles 角色绑定桩：记下每次绑定；fail 非空时按它返回的错误失败。
type fakeRoles struct {
	mu    sync.Mutex
	bound []string
	fail  func(userID, roleID string) error
}

func (r *fakeRoles) AddRole(_ context.Context, userID, roleID string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.fail != nil {
		if err := r.fail(userID, roleID); err != nil {
			return err
		}
	}
	if pair := userID + ":" + roleID; !slices.Contains(r.bound, pair) {
		r.bound = append(r.bound, pair)
	}
	return nil
}

func (r *fakeRoles) reset(fail func(userID, roleID string) error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.bound, r.fail = nil, fail
}

func (r *fakeRoles) pairs() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.bound)
}

// testRoles 夹具登记的角色绑定。
var testRoles = &fakeRoles{}

const (
	dIT    = "018f3e1a-0d10-7000-8000-000000000002"
	dEmpty = "018f3e1a-0d10-7000-8000-000000000003"
)

// handlerGraph 发起部门负责人审批 → 处理部门负责人办理。
const handlerGraph = `{"nodes":[
	{"id":"start","type":"start","name":"发起"},
	{"id":"approve","type":"userTask","name":"部门负责人审批","assignee":{"rules":[{"kind":"deptLeader","level":1}]}},
	{"id":"handle","type":"userTask","name":"处理部门办理","assignee":{"rules":[{"kind":"handlerDeptLeader"}]}},
	{"id":"end","type":"end","name":"结束"}],
	"edges":[{"id":"e1","source":"start","target":"approve"},{"id":"e2","source":"approve","target":"handle"},{"id":"e3","source":"handle","target":"end"}],
	"settings":{}}`

// 处理部门：模板上配置的处理部门随提单带进流程，「处理部门的负责人」规则据此找人；启用的模板必须满足
// 「流程用到该规则就得配置处理部门，且该部门找得到负责人」；提单人看不到这项配置。提单时不传发起部门
// （自动提单的路径都不传）也能按发起人的主部门找到部门负责人。
func TestIntegration_HandlerDept(t *testing.T) {
	e := newEnv(t)
	resetRefState()
	ctx := context.Background()
	for _, q := range []string{
		`INSERT INTO system_dept (id, parent_id, path, name) VALUES ('` + dIT + `', NULL, '/` + dIT + `/', 'IT 部'), ('` + dEmpty + `', NULL, '/` + dEmpty + `/', '空部门')`,
		`INSERT INTO system_dept_leader (id, dept_id, user_id, sort) VALUES
			(gen_random_uuid(), '` + dTeam + `', '` + uLead + `', 1), (gen_random_uuid(), '` + dIT + `', '` + uOther + `', 1)`,
	} {
		if _, err := e.d.Pool.Exec(ctx, q); err != nil {
			t.Fatalf("seed departments: %v", err)
		}
	}
	e.publish("handler_flow", handlerGraph)
	c, err := e.catalog.CreateCategory(ctx, &biz.Category{Name: "处理部门"})
	if err != nil {
		t.Fatal(err)
	}
	spec := func(name, dept string, status int32) *biz.Template {
		return &biz.Template{
			CategoryID: c.ID, Name: name, WorkflowKey: "handler_flow", NumberPrefix: "HD", Status: status, HandlerDept: dept,
			Form: []biz.FormField{{Code: "reason", Name: "原因", Type: formschema.TypeString}},
		}
	}
	for name, tpl := range map[string]*biz.Template{
		"enabled without a handler department": spec("a", "", biz.TemplateEnabled),
		"a department that does not exist":     spec("b", "018f3e1a-0d99-7000-8000-000000000009", biz.TemplateDisabled),
		"enabled, department has no leader":    spec("c", dEmpty, biz.TemplateEnabled),
	} {
		if _, err := e.catalog.CreateTemplate(ctx, tpl); !errors.Is(err, biz.ErrTemplateInvalid) {
			t.Errorf("%s: CreateTemplate() error = %v, want ErrTemplateInvalid", name, err)
		}
	}
	// 停用状态下可以先存着：没有处理部门、或部门暂时没有负责人都行。
	for _, tpl := range []*biz.Template{spec("草稿一", "", biz.TemplateDisabled), spec("草稿二", dEmpty, biz.TemplateDisabled)} {
		if _, err := e.catalog.CreateTemplate(ctx, tpl); err != nil {
			t.Fatalf("CreateTemplate(disabled draft) error = %v", err)
		}
	}
	// 不用该规则的流程：没有处理部门照常启用。
	if _, err := e.catalog.CreateTemplate(ctx, &biz.Template{CategoryID: c.ID, Name: "不需要处理部门", WorkflowKey: flowKey, NumberPrefix: "NH", Status: biz.TemplateEnabled}); err != nil {
		t.Fatalf("CreateTemplate(flow without the rule) error = %v", err)
	}
	tpl, err := e.catalog.CreateTemplate(ctx, spec("账号开通", strings.ToUpper(dIT), biz.TemplateEnabled))
	if err != nil {
		t.Fatalf("CreateTemplate() error = %v", err)
	}
	// 目录维护者读得到处理部门及其名称；提单人读不到。
	got, labels, err := e.catalog.GetTemplate(ctx, tpl.ID, uSuper)
	if err != nil || got.HandlerDept != dIT || labels[dIT] != "IT 部" {
		t.Fatalf("GetTemplate(manager): dept %q, labels %v, err %v", got.HandlerDept, labels, err)
	}
	if got, _, err := e.catalog.GetTemplate(ctx, tpl.ID, uInit); err != nil || got.HandlerDept != "" {
		t.Fatalf("GetTemplate(submitter): dept %q, err %v; want it hidden", got.HandlerDept, err)
	}

	// 提单（不传发起部门）：先到发起人主部门的负责人，再到处理部门的负责人。
	tk, err := e.uc.Create(ctx, biz.CreateParams{TemplateID: tpl.ID, Title: "开通账号", Priority: 2, Creator: uInit, Data: map[string]any{"reason": "入职"}})
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	in, err := e.rt.Get(ctx, tk.InstanceID, uInit, false)
	if err != nil || in.State.Instance.Variables[bizworkflow.VarHandlerDept] != dIT || in.State.Instance.InitiatorDept != dTeam {
		t.Fatalf("instance: variables %v, initiator dept %q, err %v", in.State.Instance.Variables, in.State.Instance.InitiatorDept, err)
	}
	step := func(user, node string) {
		t.Helper()
		todo, _, _, err := e.rt.ListTasks(ctx, user, bizworkflow.TaskViewTodo, "", biz.BusinessType, 1, 10)
		if err != nil || len(todo) != 1 || todo[0].InstanceID != tk.InstanceID {
			t.Fatalf("todo(%s) at %s = %+v, err %v; want this ticket", user, node, todo, err)
		}
		if _, err := e.rt.Approve(ctx, todo[0].TaskID, user, "ok"); err != nil {
			t.Fatalf("Approve(%s) error = %v", node, err)
		}
	}
	step(uLead, "approve")
	step(uOther, "handle")
	if d, err := e.uc.Get(ctx, tk.ID, uInit); err != nil || d.Ticket.Status != biz.StatusCompleted || d.Action != nil {
		t.Fatalf("ticket after handling: status %d, action %v, err %v", d.Ticket.Status, d.Action, err)
	}
	// 模板之后换了处理部门：已有工单不受影响，新工单按新的部门。处理部门的负责人被撤掉后模板不能再保存为启用。
	if _, err := e.d.Pool.Exec(ctx, `DELETE FROM system_dept_leader WHERE dept_id = $1`, dIT); err != nil {
		t.Fatal(err)
	}
	got, _, _ = e.catalog.GetTemplate(ctx, tpl.ID, uSuper)
	if err := e.catalog.UpdateTemplate(ctx, got); !errors.Is(err, biz.ErrTemplateInvalid) {
		t.Fatalf("UpdateTemplate(handler department lost its leader) error = %v, want ErrTemplateInvalid", err)
	}
	// 此时提单：走到处理部门那一步找不到人，被拦住而不是自动通过。
	tk2, err := e.uc.Create(ctx, biz.CreateParams{TemplateID: tpl.ID, Title: "再开一个", Priority: 2, Creator: uInit})
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	todo, _, _, _ := e.rt.ListTasks(ctx, uLead, bizworkflow.TaskViewTodo, "", biz.BusinessType, 1, 10)
	if len(todo) != 1 || todo[0].InstanceID != tk2.InstanceID {
		t.Fatalf("todo(lead) = %+v", todo)
	}
	if _, err := e.rt.Approve(ctx, todo[0].TaskID, uLead, "ok"); !errors.Is(err, bizworkflow.ErrNoAssignee) {
		t.Fatalf("Approve(next step has no handler) error = %v, want ErrNoAssignee", err)
	}
}

func actionTemplate(t *testing.T, e *env, name, prefix string, action biz.CompleteAction) *biz.Template {
	t.Helper()
	ctx := context.Background()
	c, err := e.catalog.CreateCategory(ctx, &biz.Category{Name: "分类-" + name})
	if err != nil {
		t.Fatal(err)
	}
	tpl, err := e.catalog.CreateTemplate(ctx, &biz.Template{
		CategoryID: c.ID, Name: name, WorkflowKey: flowKey, NumberPrefix: prefix, Status: biz.TemplateEnabled, CompleteAction: action,
		Form: []biz.FormField{
			{
				Code: "roles", Name: "角色", Type: formschema.TypeRef, Source: biz.SourceRole, Multiple: true, Required: true,
				RefItems: []string{refOpen1, refOpen2, refOpen3},
			},
			{Code: "who", Name: "使用人", Type: formschema.TypeUser},
		},
	})
	if err != nil {
		t.Fatalf("CreateTemplate(%s) error = %v", name, err)
	}
	return tpl
}

// finishTicket 提单并由审批人给出结论。
func finishTicket(t *testing.T, e *env, tpl *biz.Template, data map[string]any, approve bool) *biz.Ticket {
	t.Helper()
	ctx := context.Background()
	tk, err := e.uc.Create(ctx, biz.CreateParams{TemplateID: tpl.ID, Title: "申请角色", Priority: 2, Creator: uInit, Data: data})
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	todo, _, _, err := e.rt.ListTasks(ctx, uLead, bizworkflow.TaskViewTodo, "", biz.BusinessType, 1, 50)
	if err != nil {
		t.Fatal(err)
	}
	i := slices.IndexFunc(todo, func(it *bizworkflow.TaskItem) bool { return it.InstanceID == tk.InstanceID })
	if i < 0 {
		t.Fatalf("no todo for ticket %s", tk.ID)
	}
	if approve {
		_, err = e.rt.Approve(ctx, todo[i].TaskID, uLead, "ok")
	} else {
		_, err = e.rt.Reject(ctx, todo[i].TaskID, uLead, "no")
	}
	if err != nil {
		t.Fatalf("decide: %v", err)
	}
	return tk
}

// 流程通过后自动绑定角色：通过的那个事务只登记一条待执行的动作，后台循环执行后落结果并写系统评论；
// 被拒绝的工单、没有配置动作的模板都不登记；重复执行不重复做。
func TestIntegration_CompleteAction_BindRole(t *testing.T) {
	e := newEnv(t)
	resetRefState()
	testRoles.reset(nil)
	ctx := context.Background()
	// 启用的模板配了自动绑定角色，就必须圈定能申请哪些角色；停用状态可以先存着。
	c0, err := e.catalog.CreateCategory(ctx, &biz.Category{Name: "未圈定"})
	if err != nil {
		t.Fatal(err)
	}
	open := &biz.Template{
		CategoryID: c0.ID, Name: "没有圈定角色", WorkflowKey: flowKey, NumberPrefix: "BRX", Status: biz.TemplateEnabled,
		CompleteAction: biz.CompleteAction{Kind: biz.ActionBindRole, RoleField: "roles"},
		Form:           []biz.FormField{{Code: "roles", Name: "角色", Type: formschema.TypeRef, Source: biz.SourceRole, Multiple: true}},
	}
	if _, err := e.catalog.CreateTemplate(ctx, open); !errors.Is(err, biz.ErrTemplateInvalid) {
		t.Fatalf("CreateTemplate(auto-bind without a role whitelist, enabled) error = %v, want ErrTemplateInvalid", err)
	}
	open.Status = biz.TemplateDisabled
	if _, err := e.catalog.CreateTemplate(ctx, open); err != nil {
		t.Fatalf("CreateTemplate(auto-bind without a role whitelist, disabled) error = %v", err)
	}
	toUser := actionTemplate(t, e, "给指定的人绑定", "BRU", biz.CompleteAction{Kind: biz.ActionBindRole, RoleField: "roles", UserField: "who"})
	toCreator := actionTemplate(t, e, "给提单人绑定", "BRC", biz.CompleteAction{Kind: biz.ActionBindRole, RoleField: "roles"})
	plain := actionTemplate(t, e, "没有动作", "BRN", biz.CompleteAction{})

	tk := finishTicket(t, e, toUser, map[string]any{"roles": []any{refOpen1, refOpen2}, "who": uOther}, true)
	if n := e.count("SELECT count(*) FROM ticket_action WHERE ticket_id = $1 AND status = 1 AND kind = 'bind_role'", tk.ID); n != 1 {
		t.Fatalf("%d pending actions after approval, want 1", n)
	}
	if len(testRoles.pairs()) != 0 {
		t.Fatal("roles were bound inside the approval, before the worker ran")
	}
	if d, err := e.uc.Get(ctx, tk.ID, uInit); err != nil || d.Action == nil || d.Action.Status != biz.ActionPending {
		t.Fatalf("Get() action = %+v, err %v; want pending", d.Action, err)
	}
	if n, err := e.uc.RunActions(ctx); err != nil || n != 1 {
		t.Fatalf("RunActions() = %d, %v; want 1", n, err)
	}
	if got := testRoles.pairs(); !slices.Equal(got, []string{uOther + ":" + refOpen1, uOther + ":" + refOpen2}) {
		t.Fatalf("bound = %v; want both roles for the named user", got)
	}
	d, err := e.uc.Get(ctx, tk.ID, uInit)
	if err != nil || d.Action == nil || d.Action.Status != biz.ActionDone || !strings.Contains(d.Action.Message, "对象-1") || !strings.Contains(d.Action.Message, "路人") {
		t.Fatalf("Get() action = %+v, err %v; want done, naming the user and the roles", d.Action, err)
	}
	comments, _, err := e.uc.Comments(ctx, tk.ID, uInit)
	if err != nil || len(comments) != 1 || !strings.HasPrefix(comments[0].Content, "【系统】") || comments[0].UserID != uInit {
		t.Fatalf("comments = %+v, err %v; want one system comment", comments, err)
	}
	// 再跑一轮：没有可领取的，不重复绑定、不重复评论。
	if n, err := e.uc.RunActions(ctx); err != nil || n != 0 {
		t.Fatalf("second RunActions() = %d, %v; want 0", n, err)
	}

	// 没有配置人员字段：给提单人绑定。
	testRoles.reset(nil)
	finishTicket(t, e, toCreator, map[string]any{"roles": []any{refOpen3}}, true)
	if n, err := e.uc.RunActions(ctx); err != nil || n != 1 || !slices.Equal(testRoles.pairs(), []string{uInit + ":" + refOpen3}) {
		t.Fatalf("RunActions(bind to the creator) = %d, %v, bound %v", n, err, testRoles.pairs())
	}
	// 被拒绝的、没有配置动作的：不登记。
	rejected := finishTicket(t, e, toCreator, map[string]any{"roles": []any{refOpen1}}, false)
	none := finishTicket(t, e, plain, map[string]any{"roles": []any{refOpen1}}, true)
	if n := e.count("SELECT count(*) FROM ticket_action WHERE ticket_id IN ($1, $2)", rejected.ID, none.ID); n != 0 {
		t.Fatalf("%d actions enqueued for a rejected ticket / a template without an action", n)
	}
	if d, err := e.uc.Get(ctx, none.ID, uInit); err != nil || d.Action != nil {
		t.Fatalf("Get(no action) action = %+v, err %v", d.Action, err)
	}
}

// 自动动作失败：暂时性的失败留着重试，用完次数后落为失败并在工单上说明；不可能成功的（角色已不存在）
// 不重试，直接落为失败。工单的流程结论不受影响。
func TestIntegration_CompleteAction_Failure(t *testing.T) {
	e := newEnv(t)
	resetRefState()
	ctx := context.Background()
	tpl := actionTemplate(t, e, "失败的动作", "BRF", biz.CompleteAction{Kind: biz.ActionBindRole, RoleField: "roles"})

	testRoles.reset(func(string, string) error { return errors.New("connection refused") })
	tk := finishTicket(t, e, tpl, map[string]any{"roles": []any{refOpen1}}, true)
	for attempt := 1; attempt <= 5; attempt++ {
		if n, err := e.uc.RunActions(ctx); err != nil || n != 1 {
			t.Fatalf("RunActions(attempt %d) = %d, %v; want 1", attempt, n, err)
		}
		// 领取之后租约未到期：这一轮再跑领不到。
		if n, _ := e.uc.RunActions(ctx); n != 0 {
			t.Fatalf("attempt %d: the action was claimed again before its lease expired", attempt)
		}
		status := e.count("SELECT status FROM ticket_action WHERE ticket_id = $1", tk.ID)
		if want := map[bool]int{true: int(biz.ActionFailed), false: int(biz.ActionPending)}[attempt == 5]; status != want {
			t.Fatalf("status after attempt %d = %d, want %d", attempt, status, want)
		}
		if attempt < 5 {
			// 暂时性失败：原因已记下，下次领取按退避（30s × 2^(n-1)）推后——第一次比领取时推后的 2 分钟租约早，
			// 之后逐次拉长。
			var message string
			var early, future bool
			if err := e.d.Pool.QueryRow(ctx, "SELECT message, next_time < now() + interval '2 minutes', next_time > now() FROM ticket_action WHERE ticket_id = $1", tk.ID).Scan(&message, &early, &future); err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(message, "connection refused") || !future || (attempt == 1 && !early) {
				t.Fatalf("attempt %d: message = %q, early = %v, future = %v; want the reason recorded and a backoff (shorter than the lease on the first try)", attempt, message, early, future)
			}
		}
		if _, err := e.d.Pool.Exec(ctx, "UPDATE ticket_action SET next_time = now() - interval '1 second' WHERE ticket_id = $1", tk.ID); err != nil {
			t.Fatal(err)
		}
	}
	d, err := e.uc.Get(ctx, tk.ID, uInit)
	if err != nil || d.Ticket.Status != biz.StatusCompleted || d.Action == nil || d.Action.Status != biz.ActionFailed || !strings.Contains(d.Action.Message, "connection refused") {
		t.Fatalf("after the retries: ticket status %d, action %+v, err %v", d.Ticket.Status, d.Action, err)
	}
	comments, _, _ := e.uc.Comments(ctx, tk.ID, uInit)
	if len(comments) != 1 || !strings.Contains(comments[0].Content, "请手动处理") {
		t.Fatalf("comments = %+v; want one saying it needs manual handling", comments)
	}
	// 已经落为失败的不再被领取。
	if n, _ := e.uc.RunActions(ctx); n != 0 {
		t.Fatal("a failed action was claimed again")
	}

	// 不可能成功的：第一次就落为失败。
	testRoles.reset(func(string, string) error { return bizsystem.ErrRoleNotFound })
	gone := finishTicket(t, e, tpl, map[string]any{"roles": []any{refOpen2}}, true)
	if n, err := e.uc.RunActions(ctx); err != nil || n != 1 {
		t.Fatalf("RunActions() = %d, %v", n, err)
	}
	if status := e.count("SELECT status FROM ticket_action WHERE ticket_id = $1", gone.ID); status != int(biz.ActionFailed) {
		t.Fatalf("status after a permanent failure = %d, want failed", status)
	}
	testRoles.reset(nil)
}

// 接口层：处理部门与自动动作经 proto 往返不丢，请求体过得了 / 过不了 proto 校验；详情带出动作的执行情况。
func TestIntegration_HandlerDeptAction_Service(t *testing.T) {
	e := newEnv(t)
	resetRefState()
	testRoles.reset(nil)
	ctx := context.Background()
	if _, err := e.d.Pool.Exec(ctx, `INSERT INTO system_dept_leader (id, dept_id, user_id, sort) VALUES (gen_random_uuid(), '`+dTeam+`', '`+uLead+`', 1)`); err != nil {
		t.Fatal(err)
	}
	catalog, tickets := ticketservice.NewCatalogService(e.catalog), ticketservice.NewTicketService(e.uc)
	c, err := e.catalog.CreateCategory(ctx, &biz.Category{Name: "接口"})
	if err != nil {
		t.Fatal(err)
	}
	dept := dTeam
	req := &ticketv1.CreateTemplateRequest{Spec: &ticketv1.TemplateSpec{
		CategoryId: c.ID, Name: "角色申请", WorkflowKey: flowKey, NumberPrefix: "ROLE", Status: biz.TemplateEnabled, HandlerDeptId: &dept,
		CompleteAction: &ticketv1.CompleteAction{Kind: "bind_role", RoleField: "roles"},
		Form: []*ticketv1.FormField{{
			Code: "roles", Name: "角色", Type: "ref", Source: "role", Multiple: true, Required: true, RefItems: []string{refOpen1, refOpen2},
		}},
	}}
	if err := protovalidate.Validate(req); err != nil {
		t.Fatalf("the template fails proto validation: %v", err)
	}
	created, err := catalog.CreateTemplate(asUser(uSuper), req)
	if err != nil {
		t.Fatalf("CreateTemplate() error = %v", err)
	}
	got, err := catalog.GetTemplate(asUser(uSuper), &ticketv1.GetTemplateRequest{Id: created.GetTemplate().GetId()})
	if err != nil || got.GetTemplate().GetHandlerDeptId() != dTeam || got.GetTemplate().GetLabels()[dTeam] != "研发组" ||
		got.GetTemplate().GetCompleteAction().GetKind() != "bind_role" || got.GetTemplate().GetCompleteAction().GetRoleField() != "roles" {
		t.Fatalf("GetTemplate() = %v, err %v", got.GetTemplate(), err)
	}
	// 动作类型由已登记的处理器决定（不在 proto 里枚举）：未登记的类型由用例拒绝，proto 只管形状。
	unknown := &ticketv1.CreateTemplateRequest{Spec: &ticketv1.TemplateSpec{
		CategoryId: c.ID, Name: "x", WorkflowKey: flowKey, NumberPrefix: "XX", CompleteAction: &ticketv1.CompleteAction{Kind: "run_job"},
	}}
	if _, err := catalog.CreateTemplate(asUser(uSuper), unknown); err == nil || !strings.Contains(err.Error(), "unknown action") {
		t.Fatalf("CreateTemplate(unknown action) error = %v, want it rejected by the registry", err)
	}
	for name, mutate := range map[string]func(*ticketv1.TemplateSpec){
		"malformed action kind": func(s *ticketv1.TemplateSpec) { s.CompleteAction = &ticketv1.CompleteAction{Kind: "Run Job"} },
		"bad dept id":           func(s *ticketv1.TemplateSpec) { bad := "not-a-uuid"; s.HandlerDeptId = &bad },
		"bad field code": func(s *ticketv1.TemplateSpec) {
			s.CompleteAction = &ticketv1.CompleteAction{Kind: "bind_role", RoleField: "1 x"}
		},
	} {
		bad := &ticketv1.CreateTemplateRequest{Spec: &ticketv1.TemplateSpec{CategoryId: c.ID, Name: "x", WorkflowKey: flowKey, NumberPrefix: "XX"}}
		mutate(bad.Spec)
		if err := protovalidate.Validate(bad); err == nil {
			t.Errorf("%s passed proto validation", name)
		}
	}
	tk := finishTicket(t, e, &biz.Template{ID: created.GetTemplate().GetId()}, map[string]any{"roles": []any{refOpen1}}, true)
	detail, err := tickets.GetTicket(asUser(uInit), &ticketv1.GetTicketRequest{Id: tk.ID})
	if err != nil || detail.GetAction().GetStatus() != biz.ActionPending || detail.GetAction().GetKind() != "bind_role" {
		t.Fatalf("GetTicket() action = %v, err %v; want pending", detail.GetAction(), err)
	}
	if _, err := e.uc.RunActions(ctx); err != nil {
		t.Fatal(err)
	}
	detail, err = tickets.GetTicket(asUser(uInit), &ticketv1.GetTicketRequest{Id: tk.ID})
	if err != nil || detail.GetAction().GetStatus() != biz.ActionDone || detail.GetAction().GetMessage() == "" {
		t.Fatalf("GetTicket() action = %v, err %v; want done", detail.GetAction(), err)
	}
}

// memberGraph 处理部门的成员办理（或签）。
const memberGraph = `{"nodes":[
	{"id":"start","type":"start","name":"发起"},
	{"id":"handle","type":"userTask","name":"处理部门办理","assignee":{"rules":[{"kind":"handlerDeptMember"}]}},
	{"id":"end","type":"end","name":"结束"}],
	"edges":[{"id":"e1","source":"start","target":"handle"},{"id":"e2","source":"handle","target":"end"}],
	"settings":{}}`

// 处理部门的成员：部门里每个在职成员都收到待办，任一人处理后其他人的待办消失；模板启用时按流程用到的
// 规则检查——用成员规则的流程要求处理部门有成员（不要求有负责人）。
func TestIntegration_HandlerDeptMembers(t *testing.T) {
	e := newEnv(t)
	resetRefState()
	ctx := context.Background()
	for _, q := range []string{
		`INSERT INTO system_dept (id, parent_id, path, name) VALUES ('` + dIT + `', NULL, '/` + dIT + `/', 'IT 部'), ('` + dEmpty + `', NULL, '/` + dEmpty + `/', '空部门')`,
		`INSERT INTO system_user_dept (id, user_id, dept_id, is_primary) VALUES
			(gen_random_uuid(), '` + uLead + `', '` + dIT + `', true), (gen_random_uuid(), '` + uOther + `', '` + dIT + `', true)`,
	} {
		if _, err := e.d.Pool.Exec(ctx, q); err != nil {
			t.Fatalf("seed departments: %v", err)
		}
	}
	e.publish("member_flow", memberGraph)
	c, err := e.catalog.CreateCategory(ctx, &biz.Category{Name: "部门成员"})
	if err != nil {
		t.Fatal(err)
	}
	spec := func(name, dept string) *biz.Template {
		return &biz.Template{CategoryID: c.ID, Name: name, WorkflowKey: "member_flow", NumberPrefix: "HM", Status: biz.TemplateEnabled, HandlerDept: dept}
	}
	for name, tpl := range map[string]*biz.Template{"no handler department": spec("a", ""), "department has no member": spec("b", dEmpty)} {
		if _, err := e.catalog.CreateTemplate(ctx, tpl); !errors.Is(err, biz.ErrTemplateInvalid) {
			t.Errorf("%s: CreateTemplate() error = %v, want ErrTemplateInvalid", name, err)
		}
	}
	// IT 部没有负责人，但有成员：用成员规则的流程可以启用。
	tpl, err := e.catalog.CreateTemplate(ctx, spec("资源开通", dIT))
	if err != nil {
		t.Fatalf("CreateTemplate() error = %v", err)
	}
	tk, err := e.uc.Create(ctx, biz.CreateParams{TemplateID: tpl.ID, Title: "开通云主机", Priority: 2, Creator: uInit})
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	todoOf := func(user string) []*bizworkflow.TaskItem {
		t.Helper()
		todo, _, _, err := e.rt.ListTasks(ctx, user, bizworkflow.TaskViewTodo, "", biz.BusinessType, 1, 10)
		if err != nil {
			t.Fatal(err)
		}
		return todo
	}
	lead, other := todoOf(uLead), todoOf(uOther)
	if len(lead) != 1 || len(other) != 1 || lead[0].InstanceID != tk.InstanceID || len(todoOf(uInit)) != 0 {
		t.Fatalf("todo: lead %d, other %d, creator %d; want every member of the handler department and nobody else", len(lead), len(other), len(todoOf(uInit)))
	}
	if _, err := e.rt.Approve(ctx, other[0].TaskID, uOther, "已开通"); err != nil {
		t.Fatalf("Approve() error = %v", err)
	}
	if n := len(todoOf(uLead)); n != 0 {
		t.Fatalf("the other member still has %d todo after one of them handled it", n)
	}
	if d, err := e.uc.Get(ctx, tk.ID, uInit); err != nil || d.Ticket.Status != biz.StatusCompleted {
		t.Fatalf("ticket status %d, err %v; want completed", d.Ticket.Status, err)
	}
}
