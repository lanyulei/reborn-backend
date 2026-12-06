//go:build integration

package data

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	topbiz "github.com/lanyulei/reborn/backend/core/internal/biz"
	bizk8s "github.com/lanyulei/reborn/backend/core/internal/biz/k8s"
	bizsystem "github.com/lanyulei/reborn/backend/core/internal/biz/system"
	biz "github.com/lanyulei/reborn/backend/core/internal/biz/ticket"
	bizworkflow "github.com/lanyulei/reborn/backend/core/internal/biz/workflow"
	datasystem "github.com/lanyulei/reborn/backend/core/internal/data/system"
	"github.com/lanyulei/reborn/backend/core/internal/pkg/formschema"
)

// 迁移 0101 预置的内置流程与工单模板。
var (
	builtinFlowKeys = []string{
		"builtin_leader_approval", "builtin_two_level_approval", "builtin_request_handle",
		"builtin_handler_approval", "builtin_handler_handle", "builtin_change",
	}
	builtinCategoryNames = []string{"通用服务", "权限与资源", "变更管理", "故障与值班", "容器平台"}
	builtinTemplateNames = []string{
		"通用审批申请", "咨询 / 服务请求", "账号开通申请", "生产变更申请",
		"平台角色申请", "资源权限申请", "资源变更 / 下线申请", "资源开通申请", "作业执行申请", "集群权限申请",
		"事件工单", "任务 / 改进项", "值班调整申请",
		"K8s 变更审批", "申请命名空间与配额", "申请集群权限",
	}
	// 预置为启用的模板：不需要处理部门、也没有自动绑定角色的。
	builtinEnabledTemplates = []string{"值班调整申请", "通用审批申请"}
)

const (
	// 迁移 0001 预置的超管；迁移 0025 预置的默认角色。
	seedAdmin       = "01a1b987-129c-7186-9a25-92bd159a765f"
	seedDefaultRole = "01a1b987-129c-7186-9a25-92bd159a7660"
	dParent         = "018f3e1a-0d10-7000-8000-000000000009"
)

// builtinSeed 迁移 0101 的原文。夹具每次都会清空流程 / 工单表，验证内置内容时把这份迁移重新执行一遍——它本来
// 就可以重复执行。文件改名或改号时这里会直接报错。
func builtinSeed(t *testing.T, direction string) string {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("..", "..", "..", "migrations", "0101_builtin_flows_tickets."+direction+".sql"))
	if err != nil {
		t.Fatalf("read the built-in seed migration: %v", err)
	}
	return string(raw)
}

// permissionCodeRemap 迁移 0109 里把 system_permission.operation 从 md5 改写成稳定权限码的那条 UPDATE。
func permissionCodeRemap(t *testing.T) string {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("..", "..", "..", "migrations", "0109_system_operation_codes.up.sql"))
	if err != nil {
		t.Fatalf("read the permission code migration: %v", err)
	}
	i := strings.Index(string(raw), "UPDATE system_permission")
	if i < 0 {
		t.Fatal("0109 has no permission remap statement")
	}
	grants, err := os.ReadFile(filepath.Join("..", "..", "..", "migrations", "0111_system_grant_operation_codes.up.sql"))
	if err != nil {
		t.Fatalf("read the grant code migration: %v", err)
	}
	j := strings.Index(string(grants), "UPDATE system_grant")
	if j < 0 {
		t.Fatal("0111 has no grant remap statement")
	}
	return string(raw[i:]) + "\n" + string(grants[j:])
}

func (e *env) exec(sql string, args ...any) {
	e.t.Helper()
	if _, err := e.d.Pool.Exec(context.Background(), sql, args...); err != nil {
		e.t.Fatalf("exec: %v\n%.300s", err, sql)
	}
}

// seedOrg 组织：研发组（提单人所在，负责人 uLead）挂在一个有负责人（uSuper）的上级部门下；IT 部是处理部门
// （负责人 uOther，成员 uOther、uSuper）。
func (e *env) seedOrg() {
	e.t.Helper()
	e.exec(`INSERT INTO system_dept (id, parent_id, path, name) VALUES
		('` + dParent + `', NULL, '/` + dParent + `/', '技术中心'), ('` + dIT + `', NULL, '/` + dIT + `/', 'IT 部')`)
	e.exec(`UPDATE system_dept SET parent_id = '` + dParent + `', path = '/` + dParent + `/` + dTeam + `/' WHERE id = '` + dTeam + `'`)
	e.exec(`INSERT INTO system_dept_leader (id, dept_id, user_id, sort) VALUES
		(gen_random_uuid(), '` + dTeam + `', '` + uLead + `', 1), (gen_random_uuid(), '` + dParent + `', '` + uSuper + `', 1),
		(gen_random_uuid(), '` + dIT + `', '` + uOther + `', 1)`)
	e.exec(`INSERT INTO system_user_dept (id, user_id, dept_id, is_primary) VALUES
		(gen_random_uuid(), '` + uOther + `', '` + dIT + `', true), (gen_random_uuid(), '` + uSuper + `', '` + dIT + `', true)`)
}

// decide 让 user 同意他名下属于这张工单的待办；没有则失败。
func (e *env) decide(tk *biz.Ticket, user, step string) {
	e.t.Helper()
	ctx := context.Background()
	todo, _, _, err := e.rt.ListTasks(ctx, user, bizworkflow.TaskViewTodo, "", biz.BusinessType, 1, 50)
	if err != nil {
		e.t.Fatal(err)
	}
	i := slices.IndexFunc(todo, func(it *bizworkflow.TaskItem) bool { return it.InstanceID == tk.InstanceID })
	if i < 0 {
		e.t.Fatalf("%s: %s has no todo for ticket %s", step, user, tk.Number)
	}
	if _, err := e.rt.Approve(ctx, todo[i].TaskID, user, "ok"); err != nil {
		e.t.Fatalf("%s: Approve() error = %v", step, err)
	}
}

// 迁移 0101 预置的内容在当前代码下合法、可重复执行：流程图过得了校验、带着设计器结构、模拟运行每一步都找得到人；
// 模板过得了保存时的校验，预置的启用状态符合「需要处理部门或圈定角色的先停用」；内置的不能删除。
func TestIntegration_BuiltinSeed(t *testing.T) {
	e := newEnv(t)
	resetRefState()
	ctx := context.Background()
	seed := builtinSeed(t, "up")
	e.exec(seed)
	state := func() [4]int {
		return [4]int{
			e.count("SELECT count(*) FROM workflow_definition WHERE builtin"), e.count("SELECT count(*) FROM workflow_definition_version"),
			e.count("SELECT count(*) FROM ticket_category WHERE builtin"), e.count("SELECT count(*) FROM ticket_template WHERE builtin"),
		}
	}
	// 夹具自己发布了一个流程（flowKey）：版本数多 1。
	if got := state(); got != [4]int{len(builtinFlowKeys), len(builtinFlowKeys) + 1, len(builtinCategoryNames), len(builtinTemplateNames)} {
		t.Fatalf("seeded flows / versions / categories / templates = %v", got)
	}
	first := state()
	e.exec(seed)
	if again := state(); again != first {
		t.Fatalf("re-applying the seed changed the data: %v → %v", first, again)
	}
	e.seedOrg()
	dir := bizsystem.NewDirectoryUsecase(datasystem.NewDirectoryRepo(e.d), datasystem.NewUserRepo(e.d), datasystem.NewDeptRepo(e.d))

	for _, key := range builtinFlowKeys {
		items, _, err := e.defs.List(ctx, bizworkflow.DefinitionFilter{Keyword: key}, 1, 10)
		if err != nil {
			t.Fatalf("List(%s) error = %v", key, err)
		}
		i := slices.IndexFunc(items, func(d *bizworkflow.Definition) bool { return d.Key == key })
		if i < 0 || !items[i].Builtin || items[i].Status != bizworkflow.DefinitionEnabled || items[i].PublishedVersion != 1 {
			t.Fatalf("%s: definition = %+v; want built-in, enabled and published", key, items)
		}
		d := items[i]
		v, err := e.defs.GetVersion(ctx, d.ID, 1)
		if err != nil {
			t.Fatalf("%s: GetVersion() error = %v", key, err)
		}
		g, err := bizworkflow.ParseGraph(v.Graph)
		if err != nil {
			t.Fatalf("%s: the published graph is not valid JSON: %v", key, err)
		}
		if issues := g.Validate(); len(issues) > 0 {
			t.Fatalf("%s: the published graph fails validation: %+v", key, issues)
		}
		// 随图保存的设计器结构：没有它，内置流程就不能可视化编辑。
		if !bytes.Contains(v.Graph, []byte(`"design":`)) {
			t.Fatalf("%s: the published graph carries no designer structure", key)
		}
		// 系统管理员不出现在任何环节。
		if g.UsesRule(bizworkflow.RuleSuperAdmin) {
			t.Fatalf("%s assigns work to the super admins", key)
		}
		// 模拟运行（高风险变更、处理部门 = IT 部）：每个人工任务都解析得出处理人，没有被拦住的。
		res, err := e.defs.Simulate(ctx, d.ID, v.Graph, bizworkflow.Instance{
			Initiator: uInit, InitiatorDept: dTeam,
			Variables: map[string]any{bizworkflow.VarHandlerDept: dIT, "risk_level": "high"},
		}, dir, usersAdapter{dir}, nil, nil)
		if err != nil {
			t.Fatalf("%s: Simulate() error = %v", key, err)
		}
		if res.Status != bizworkflow.InstanceCompleted {
			t.Fatalf("%s: simulated status = %d, steps %+v; want completed", key, res.Status, res.Steps)
		}
		for _, st := range res.Steps {
			if st.Type == "userTask" && (st.Blocked || st.Skipped || len(st.Assignees) == 0) {
				t.Fatalf("%s: step %s = %+v; want it assigned to someone", key, st.NodeID, st)
			}
		}
		// 删不掉：内置的不能删；仍被启用中的模板绑定着的先报「仍被引用」。
		if err := e.defs.Delete(ctx, d.ID); !errors.Is(err, bizworkflow.ErrDefinitionBuiltin) && !errors.Is(err, bizworkflow.ErrDefinitionInUse) {
			t.Fatalf("%s: Delete() error = %v, want it refused", key, err)
		}
	}

	categories, err := e.catalog.List(ctx, false)
	if err != nil {
		t.Fatalf("List() error = %v", err)
	}
	var names, enabled []string
	byName := map[string]*biz.Template{}
	for _, c := range categories {
		if !c.Builtin {
			t.Fatalf("category %q is not marked built-in", c.Name)
		}
		names = append(names, c.Name)
		for _, tt := range c.Templates {
			if !tt.Builtin {
				t.Fatalf("template %q is not marked built-in", tt.Name)
			}
			if tt.Status == biz.TemplateEnabled {
				enabled = append(enabled, tt.Name)
			}
			byName[tt.Name] = tt
		}
	}
	slices.Sort(enabled)
	if !slices.Equal(names, builtinCategoryNames) || !slices.Equal(enabled, builtinEnabledTemplates) {
		t.Fatalf("categories = %v, enabled templates = %v", names, enabled)
	}
	for _, name := range builtinTemplateNames {
		tt := byName[name]
		if tt == nil {
			t.Fatalf("built-in template %q is missing", name)
		}
		tpl, _, err := e.catalog.GetTemplate(ctx, tt.ID, uSuper)
		if err != nil {
			t.Fatalf("GetTemplate(%s) error = %v", name, err)
		}
		// 原样保存一遍：跑的是保存时的全部校验（表单字段、数据来源、SLA、自动动作、绑定的流程可发起）。
		if err := e.catalog.UpdateTemplate(ctx, tpl); err != nil {
			t.Fatalf("%s does not pass the template validation as seeded: %v", name, err)
		}
		// 资源字段：可选全部时必须限定了资源类型（见迁移里「申请的资源」的生成方式）。
		for _, f := range tpl.Form {
			if f.Type == formschema.TypeRef && f.Source == biz.SourceCI && f.RefScope == biz.RefScopeAll && len(f.RefModels) == 0 {
				t.Fatalf("%s.%s lets every resource be picked without limiting the models", name, f.Code)
			}
		}
		// 预置为停用的模板：不配置就启用会被拒绝（流程用到处理部门，或自动绑定角色没有圈定角色）。
		if tt.Status == biz.TemplateDisabled {
			tpl.Status = biz.TemplateEnabled
			if err := e.catalog.UpdateTemplate(ctx, tpl); !errors.Is(err, biz.ErrTemplateInvalid) {
				t.Fatalf("%s: enabling it without configuration error = %v, want ErrTemplateInvalid", name, err)
			}
		}
		if err := e.catalog.DeleteTemplate(ctx, tt.ID); !errors.Is(err, biz.ErrTemplateBuiltin) {
			t.Fatalf("%s: DeleteTemplate() error = %v, want ErrTemplateBuiltin", name, err)
		}
	}
	if err := e.catalog.DeleteCategory(ctx, categories[0].ID); !errors.Is(err, biz.ErrCategoryBuiltin) {
		t.Fatalf("DeleteCategory(built-in) error = %v, want ErrCategoryBuiltin", err)
	}
}

// enableBuiltin 按安装后的步骤配置并启用一张内置模板：选处理部门，给自动绑定角色的字段圈定角色。
func (e *env) enableBuiltin(name string) *biz.Template {
	e.t.Helper()
	ctx := context.Background()
	id := ""
	if err := e.d.Pool.QueryRow(ctx, `SELECT id::text FROM ticket_template WHERE name = $1 AND builtin`, name).Scan(&id); err != nil {
		e.t.Fatalf("find built-in template %q: %v", name, err)
	}
	tpl, _, err := e.catalog.GetTemplate(ctx, id, uSuper)
	if err != nil {
		e.t.Fatal(err)
	}
	tpl.Status, tpl.HandlerDept = biz.TemplateEnabled, dIT
	for i := range tpl.Form {
		if tpl.Form[i].Code == tpl.CompleteAction.RoleField && tpl.CompleteAction.Kind != "" {
			tpl.Form[i].RefItems = []string{refOpen1, refOpen2}
		}
	}
	if err := e.catalog.UpdateTemplate(ctx, tpl); err != nil {
		e.t.Fatalf("enable built-in template %q: %v", name, err)
	}
	return tpl
}

// 内置模板按安装后的步骤配置（建部门、选处理部门、圈定角色）之后能启用，并且走得通：审批到发起部门负责人，
// 办理到处理部门的成员，高风险变更多一级，角色申请通过后自动绑定，自动提单的路径不填表单也能建单。
func TestIntegration_BuiltinSeedWorks(t *testing.T) {
	e := newEnv(t)
	resetRefState()
	testRoles.reset(nil)
	ctx := context.Background()
	e.exec(builtinSeed(t, "up"))
	e.seedOrg()
	for _, name := range builtinTemplateNames {
		e.enableBuiltin(name)
	}
	submit := func(name string, data map[string]any) *biz.Ticket {
		t.Helper()
		id := ""
		if err := e.d.Pool.QueryRow(ctx, `SELECT id::text FROM ticket_template WHERE name = $1`, name).Scan(&id); err != nil {
			t.Fatal(err)
		}
		tk, err := e.uc.Create(ctx, biz.CreateParams{TemplateID: id, Title: name, Priority: 3, Creator: uInit, Data: data})
		if err != nil {
			t.Fatalf("submit %q: %v", name, err)
		}
		return tk
	}
	done := func(tk *biz.Ticket, name string) {
		t.Helper()
		if d, err := e.uc.Get(ctx, tk.ID, uInit); err != nil || d.Ticket.Status != biz.StatusCompleted {
			t.Fatalf("%s: status %d, err %v; want completed", name, d.Ticket.Status, err)
		}
	}

	// 通用审批：发起部门负责人一步。
	tk := submit("通用审批申请", map[string]any{"summary": "采购显示器", "detail": "开发用"})
	e.decide(tk, uLead, "通用审批申请 / 审批")
	done(tk, "通用审批申请")

	// 账号开通：部门负责人审批 → 处理部门的任一成员办理（两个成员都收到待办）。
	tk = submit("账号开通申请", map[string]any{"user_name": "张三", "dept": dTeam, "roles": []any{refOpen1}, "reason": "入职"})
	e.decide(tk, uLead, "账号开通申请 / 审批")
	for _, member := range []string{uOther, uSuper} {
		todo, _, _, _ := e.rt.ListTasks(ctx, member, bizworkflow.TaskViewTodo, "", biz.BusinessType, 1, 50)
		if !slices.ContainsFunc(todo, func(it *bizworkflow.TaskItem) bool { return it.InstanceID == tk.InstanceID }) {
			t.Fatalf("账号开通申请: handler department member %s has no todo", member)
		}
	}
	e.decide(tk, uSuper, "账号开通申请 / 办理")
	done(tk, "账号开通申请")

	// 生产变更（高风险）：部门负责人 → 上级负责人 → 处理部门负责人 → 发起人实施 → 处理部门成员验证。
	change := map[string]any{
		"summary": "升级数据库", "change_type": "normal", "risk_level": "high", "start_time": "2026-12-05T14:00:00Z", "end_time": "2026-12-05T16:00:00Z",
		"impact": "订单库只读 10 分钟", "plan": "1. 备份 2. 升级", "rollback_plan": "回滚到备份",
	}
	tk = submit("生产变更申请", change)
	e.decide(tk, uLead, "生产变更 / 部门负责人")
	e.decide(tk, uSuper, "生产变更 / 上级负责人")
	e.decide(tk, uOther, "生产变更 / 处理部门负责人")
	e.decide(tk, uInit, "生产变更 / 实施")
	e.decide(tk, uOther, "生产变更 / 验证")
	done(tk, "生产变更申请（高风险）")
	// 低风险：没有上级负责人那一级。
	change["risk_level"] = "low"
	tk = submit("生产变更申请", change)
	e.decide(tk, uLead, "生产变更（低风险） / 部门负责人")
	e.decide(tk, uOther, "生产变更（低风险） / 处理部门负责人")
	e.decide(tk, uInit, "生产变更（低风险） / 实施")
	e.decide(tk, uSuper, "生产变更（低风险） / 验证")
	done(tk, "生产变更申请（低风险）")

	// 平台角色申请：通过后登记自动动作，后台执行后给提单人绑定角色；没有圈定的角色选不了。
	if _, err := e.uc.Create(ctx, biz.CreateParams{
		TemplateID: e.enableBuiltin("平台角色申请").ID, Title: "申请角色", Priority: 2, Creator: uInit,
		Data: map[string]any{"roles": []any{refMissing}, "reason": "排障"},
	}); !errors.Is(err, biz.ErrFormInvalid) {
		t.Fatalf("requesting a role that cannot be picked error = %v, want ErrFormInvalid", err)
	}
	tk = submit("平台角色申请", map[string]any{"roles": []any{refOpen1}, "reason": "排障"})
	e.decide(tk, uLead, "平台角色申请 / 审批")
	if n, err := e.uc.RunActions(ctx); err != nil || n != 1 || !slices.Equal(testRoles.pairs(), []string{uInit + ":" + refOpen1}) {
		t.Fatalf("RunActions() = %d, %v, bound %v; want the role bound to the submitter", n, err, testRoles.pairs())
	}

	// 其余手动提单的模板：按必填字段提单，流程能发起（第一步找得到人）。
	for name, data := range map[string]map[string]any{
		"咨询 / 服务请求":   {"detail": "VPN 怎么申请"},
		"资源权限申请":      {"resources": []any{refOpen2}, "roles": []any{refOpen1}, "access_level": "view", "reason": "排障"},
		"资源变更 / 下线申请": {"resources": []any{refOpen1}, "change_kind": "retire", "detail": "机器过保"},
		"资源开通申请":      {"resource_type": "cloud_host", "env": "test", "spec": "4C8G 一台", "purpose": "压测"},
		"作业执行申请":      {"job": refOpen1, "targets": "web-01", "reason": "重启服务"},
		"集群权限申请":      {"cluster": refOpen1, "level": "view", "reason": "排障"},
		"值班调整申请": {
			"schedule": refOpen1, "adjust_type": "swap", "counterpart": uOther, "shift_start": "2026-12-06T01:00:00Z",
			"shift_end": "2026-12-06T10:00:00Z", "reason": "有事",
		},
	} {
		submit(name, data)
	}
	// 自动提单的路径不填表单：事件工单、任务 / 改进项照样能建单，处理部门的成员收到待办。
	for _, name := range []string{"事件工单", "任务 / 改进项"} {
		tk := submit(name, nil)
		e.decide(tk, uOther, name+" / 处理")
		done(tk, name)
	}
	// 事件工单带默认的 SLA。
	if n := e.count(`SELECT count(*) FROM ticket_order WHERE template_name = '事件工单' AND response_due IS NOT NULL AND resolve_due IS NOT NULL`); n != 1 {
		t.Fatalf("%d event tickets carry SLA deadlines, want 1", n)
	}
	// 容器平台的三张模板：能用于审批，并且能由平台代提（只填它认识的字段），到处理部门负责人那里等审批。
	changes := topbiz.NewK8sChangeTickets(&topbiz.TicketPort{Reader: NewCatalogRepo(e.d), Tickets: e.uc, Runtime: e.rt})
	for _, name := range []string{"K8s 变更审批", "申请命名空间与配额", "申请集群权限"} {
		id := ""
		if err := e.d.Pool.QueryRow(ctx, `SELECT id::text FROM ticket_template WHERE name = $1`, name).Scan(&id); err != nil {
			t.Fatal(err)
		}
		if err := changes.CheckTemplate(ctx, id); err != nil {
			t.Fatalf("%s is not usable by the container platform: %v", name, err)
		}
		ticketID, _, finished, status, err := changes.Create(ctx, bizk8s.ChangeTicket{
			TemplateID: id, Creator: uInit, Title: name + "：扩容 nginx", RequestID: "builtin-" + id,
			Fields: map[string]string{
				"summary": "扩容 nginx", "cluster": "prod", "namespace": "default", "target": "Deployment/default/nginx",
				"detail": "副本数 2 → 4", "link": "https://example.invalid/change/1", "reason": "流量上涨",
			},
		})
		if err != nil || ticketID == "" || finished || status != biz.StatusProcessing {
			t.Fatalf("%s: created by the platform = %q, finished %v, status %d, err %v; want a ticket waiting for approval", name, ticketID, finished, status, err)
		}
	}
}

// 新装机默认值只对「库里只有预置的超管一个用户」的库生效：作业审批指向内置流程，默认角色获得工单权限；
// 存量库不动，管理员已有的配置不被覆盖，重复执行不重复改。
func TestIntegration_BuiltinSeedFreshInstallDefaults(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	seed := builtinSeed(t, "up")
	t.Cleanup(func() {
		_, _ = e.d.Pool.Exec(ctx, `UPDATE job_policy SET approval_workflow_key = '' WHERE approval_workflow_key = 'builtin_leader_approval'`)
	})
	reset := func(freshInstall bool) {
		t.Helper()
		e.exec(`UPDATE job_policy SET approval_workflow_key = ''`)
		e.exec(`TRUNCATE TABLE system_permission, system_grant, system_user_role, system_dept_leader, system_user_dept CASCADE`)
		e.exec(`DELETE FROM system_role`)
		e.exec(`DELETE FROM "system_user"`)
		e.exec(`INSERT INTO system_role (id, name, code, status, builtin) VALUES ('` + seedDefaultRole + `', '默认角色', 'default', 1, true)`)
		e.exec(`INSERT INTO "system_user" (id, username, password, nickname, is_admin, status) VALUES ('` + seedAdmin + `', 'admin', 'x', '超级管理员', true, 1)`)
		if !freshInstall {
			e.exec(`INSERT INTO "system_user" (id, username, password, nickname, status) VALUES ('` + uInit + `', 'someone', 'x', '已有的用户', 1)`)
		}
	}
	state := func() (key string, version, grants, permissions int) {
		t.Helper()
		if err := e.d.Pool.QueryRow(ctx, `SELECT approval_workflow_key, version FROM job_policy WHERE id = 1`).Scan(&key, &version); err != nil {
			t.Fatal(err)
		}
		return key, version, e.count(`SELECT count(*) FROM system_grant WHERE role_id = $1`, seedDefaultRole),
			e.count(`SELECT count(*) FROM system_permission WHERE role_id = $1`, seedDefaultRole)
	}

	// 存量库（已经有别的用户）：什么都不动。
	reset(false)
	e.exec(seed)
	if key, _, grants, permissions := state(); key != "" || grants != 0 || permissions != 0 {
		t.Fatalf("an existing installation was changed: job approval %q, %d grants, %d permissions", key, grants, permissions)
	}

	// 新装机：作业审批指向内置流程；默认角色得到「我的工单」「提交工单」及其接口。
	// 0101 写入的是当时的 md5 权限码，真实装机时随后的 0109 会把它们改写成稳定权限码；这里重放 0101 后也要重放
	// 0109 的改写，才能与今天的 OperationCode 比对。
	reset(true)
	e.exec(seed)
	e.exec(permissionCodeRemap(t))
	key, version, grants, permissions := state()
	if key != "builtin_leader_approval" || permissions == 0 || grants != permissions+2 {
		t.Fatalf("a fresh installation: job approval %q, %d grants, %d permissions; want the flow wired and menu + element + apis granted", key, grants, permissions)
	}
	// 授权的接口就是权限目录里这两项今天登记的接口的子集，且包含提单、看单、处理待办这几个关键接口。
	known := map[string]bool{}
	for _, m := range bizsystem.Catalog() {
		if m.Code != "ticket.mine" {
			continue
		}
		for _, op := range m.DefaultOps {
			known[bizsystem.OperationCode(op)] = true
		}
		for _, el := range m.Elements {
			for _, op := range el.Ops {
				known[bizsystem.OperationCode(op)] = true
			}
		}
	}
	rows, err := e.d.Pool.Query(ctx, `SELECT operation FROM system_permission WHERE role_id = $1`, seedDefaultRole)
	if err != nil {
		t.Fatal(err)
	}
	var granted []string
	for rows.Next() {
		var op string
		if err := rows.Scan(&op); err != nil {
			t.Fatal(err)
		}
		granted = append(granted, op)
	}
	for _, op := range granted {
		if !known[op] {
			t.Fatalf("the default role was granted an operation (%s) outside 「我的工单」", op)
		}
	}
	for _, name := range []string{
		"/ticket.v1.TicketService/CreateTicket", "/ticket.v1.TicketService/ListMyTickets", "/ticket.v1.TicketService/ListFieldOptions",
		"/workflow.v1.WorkflowTaskService/ApproveTask", "/ticket.v1.TicketCatalogService/ListCatalog",
	} {
		if !slices.Contains(granted, bizsystem.OperationCode(name)) {
			t.Fatalf("the default role lacks %s", name)
		}
	}
	if n := e.count(`SELECT count(*) FROM system_grant WHERE role_id = $1 AND (resource_type, resource_code) IN (('menu', 'ticket.mine'), ('element', 'ticket.mine.create'))`, seedDefaultRole); n != 2 {
		t.Fatalf("%d of the menu / element grants were written, want 2", n)
	}
	if err := bizsystem.ValidateGrantCodes([]string{"ticket.mine"}, []string{"ticket.mine.create"}); err != nil {
		t.Fatalf("the granted menu / element codes are not in the permission catalog: %v", err)
	}
	e.exec(seed)
	if key2, version2, grants2, permissions2 := state(); key2 != key || version2 != version || grants2 != grants || permissions2 != permissions {
		t.Fatalf("re-applying changed the defaults: %q v%d %d/%d → %q v%d %d/%d", key, version, grants, permissions, key2, version2, grants2, permissions2)
	}

	// 管理员已经配置过：不覆盖。
	reset(true)
	e.exec(`UPDATE job_policy SET approval_workflow_key = 'my_approval'`)
	e.exec(`INSERT INTO system_grant (id, role_id, resource_type, resource_code) VALUES (gen_random_uuid(), '` + seedDefaultRole + `', 'menu', 'system.user')`)
	e.exec(seed)
	if key, _, grants, permissions := state(); key != "my_approval" || grants != 1 || permissions != 0 {
		t.Fatalf("the administrator's own configuration was overwritten: job approval %q, %d grants, %d permissions", key, grants, permissions)
	}
}

// 存量库里已有同名 / 同标识的内容：不覆盖，绑不上内置流程的模板不建；回退只删没被使用的。
func TestIntegration_BuiltinSeedLeavesExistingDataAlone(t *testing.T) {
	e := newEnv(t)
	resetRefState()
	ctx := context.Background()
	up, down := builtinSeed(t, "up"), builtinSeed(t, "down")
	// 用户自己建了一个同标识的流程、一个同名的分类和一张同名的模板。
	mine := e.template("通用审批申请", flowKey)
	e.exec(`INSERT INTO workflow_definition (id, key, name, status, draft, revision) VALUES (gen_random_uuid(), 'builtin_change', '我的变更流程', 1, '{}', 1)`)
	if _, err := e.catalog.CreateCategory(ctx, &biz.Category{Name: "容器平台", Description: "我的分类"}); err != nil {
		t.Fatal(err)
	}
	e.exec(up)
	if n := e.count(`SELECT count(*) FROM workflow_definition WHERE key = 'builtin_change' AND builtin`); n != 0 {
		t.Fatal("a flow key taken by the user was overwritten")
	}
	if n := e.count(`SELECT count(*) FROM ticket_template WHERE name = '通用审批申请' AND id = $1 AND NOT builtin`, mine.ID); n != 1 {
		t.Fatal("a template name taken by the user was overwritten")
	}
	// 绑定 builtin_change 的「生产变更申请」不建（它的流程不是内置的那一个）；其余照常，容器平台的模板挂到用户的同名分类下。
	if n := e.count(`SELECT count(*) FROM ticket_template WHERE builtin`); n != len(builtinTemplateNames)-2 {
		t.Fatalf("%d built-in templates, want %d (all but the two that could not be created)", n, len(builtinTemplateNames)-2)
	}
	if n := e.count(`SELECT count(*) FROM ticket_template t JOIN ticket_category c ON c.id = t.category_id
		WHERE t.builtin AND c.name = '容器平台' AND NOT c.builtin AND c.description = '我的分类'`); n != 3 {
		t.Fatalf("%d container-platform templates hang under the user's category, want 3", n)
	}

	// 回退：用过的留下（一张工单用着「值班调整申请」），其余删除；用户自己的内容不动。
	var onCall string
	if err := e.d.Pool.QueryRow(ctx, `SELECT id::text FROM ticket_template WHERE name = '值班调整申请'`).Scan(&onCall); err != nil {
		t.Fatal(err)
	}
	e.exec(`INSERT INTO system_dept_leader (id, dept_id, user_id, sort) VALUES (gen_random_uuid(), '` + dTeam + `', '` + uLead + `', 1)`)
	if _, err := e.uc.Create(ctx, biz.CreateParams{TemplateID: onCall, Title: "换班", Priority: 2, Creator: uInit, Data: map[string]any{
		"schedule": refOpen1, "adjust_type": "leave", "shift_start": "2026-12-06T01:00:00Z", "shift_end": "2026-12-06T10:00:00Z", "reason": "有事",
	}}); err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	e.exec(down)
	if n := e.count(`SELECT count(*) FROM ticket_template WHERE builtin`); n != 1 {
		t.Fatalf("%d built-in templates left after down, want the 1 in use", n)
	}
	if n := e.count(`SELECT count(*) FROM workflow_definition WHERE builtin`); n != 1 {
		t.Fatalf("%d built-in flows left after down, want the 1 still bound and in use", n)
	}
	if n := e.count(`SELECT count(*) FROM ticket_template WHERE id = $1`, mine.ID) + e.count(`SELECT count(*) FROM workflow_definition WHERE key = 'builtin_change'`) +
		e.count(`SELECT count(*) FROM ticket_category WHERE name = '容器平台' AND NOT builtin`); n != 3 {
		t.Fatal("down removed something the user created")
	}
	// 回退后可以重新升级。
	e.exec(up)
	if n := e.count(`SELECT count(*) FROM ticket_template WHERE builtin`); n != len(builtinTemplateNames)-2 {
		t.Fatalf("%d built-in templates after re-applying, want %d", n, len(builtinTemplateNames)-2)
	}
	var raw []byte
	if err := e.d.Pool.QueryRow(ctx, `SELECT form FROM ticket_template WHERE name = '资源权限申请'`).Scan(&raw); err != nil {
		t.Fatal(err)
	}
	var form []biz.FormField
	if err := json.Unmarshal(raw, &form); err != nil || len(form) == 0 || form[0].Code != "resources" || form[0].RefScope == "" {
		t.Fatalf("the seeded form of 「资源权限申请」 = %s, err %v", raw, err)
	}
}
