package biz

import (
	"context"
	"slices"
	"testing"
	"time"
)

// memberDir 带部门成员查询的组织目录桩：members 是各部门自己的成员，下级关系取 dirStub.parents。
type memberDir struct {
	*dirStub
	members map[string][]string
}

func (d memberDir) DeptMemberIDs(_ context.Context, deptID string, includeSub bool) ([]string, error) {
	out := slices.Clone(d.members[deptID])
	if includeSub {
		for child := range d.parents {
			for p := d.parents[child]; p != ""; p = d.parents[p] {
				if p == deptID {
					out = append(out, d.members[child]...)
					break
				}
			}
		}
	}
	slices.Sort(out)
	return slices.Compact(out), nil
}

// 部门成员规则：指定部门 / 表单所选部门 / 处理部门的全部成员都是处理人，任一人处理即通过（或签）；
// 可以连同下级部门、可以去掉发起人；部门没有成员、没有给出部门、组织目录不提供成员查询时按「处理人为空」
// 处理（缺省拦住）。
func TestDeptMemberRules(t *testing.T) {
	t.Parallel()
	graph := func(rule string) *Graph {
		return mustGraph(t, `{"nodes":[{"id":"s","type":"start"},
			{"id":"a","type":"userTask","assignee":{"rules":[`+rule+`]}},
			{"id":"e","type":"end"}],
			"edges":[{"id":"e1","source":"s","target":"a"},{"id":"e2","source":"a","target":"e"}],"settings":{"admins":["boss"]}}`)
	}
	dir := memberDir{
		dirStub: &dirStub{parents: map[string]string{"ops": "", "sre": "ops", "dba": "ops", "lab": ""}},
		members: map[string][]string{"ops": {"amy", "bob"}, "sre": {"cat", "bob"}, "dba": {"dan"}},
	}
	start := func(g *Graph, d Directory, vars map[string]any, initiator string) (*State, error) {
		st := &State{Instance: Instance{ID: "inst", Initiator: initiator, Status: InstanceRunning, Variables: vars}}
		return st, NewExecution(g, st, d, time.Now()).Start(context.Background())
	}
	pending := func(st *State) []string {
		var users []string
		for _, task := range st.Tasks {
			for _, a := range task.Assignees {
				if task.Status == TaskPending && a.Status == AssigneePending {
					users = append(users, a.UserID)
				}
			}
		}
		slices.Sort(users)
		return users
	}
	for name, c := range map[string]struct {
		rule      string
		vars      map[string]any
		initiator string
		want      []string
	}{
		"a fixed department":                {`{"kind":"deptMember","deptId":"ops"}`, nil, "init", []string{"amy", "bob"}},
		"with its sub-departments":          {`{"kind":"deptMember","deptId":"ops","includeSub":true}`, nil, "init", []string{"amy", "bob", "cat", "dan"}},
		"without the initiator":             {`{"kind":"deptMember","deptId":"ops","excludeInitiator":true}`, nil, "amy", []string{"bob"}},
		"the initiator stays by default":    {`{"kind":"deptMember","deptId":"ops"}`, nil, "amy", []string{"amy", "bob"}},
		"the department picked in the form": {`{"kind":"formDeptMember","field":"dept"}`, map[string]any{"dept": "sre"}, "init", []string{"bob", "cat"}},
		"several departments in the form":   {`{"kind":"formDeptMember","field":"dept"}`, map[string]any{"dept": []any{"sre", "dba"}}, "init", []string{"bob", "cat", "dan"}},
		"the handler department":            {`{"kind":"handlerDeptMember"}`, map[string]any{VarHandlerDept: "dba"}, "init", []string{"dan"}},
		"the handler department with subs":  {`{"kind":"handlerDeptMember","includeSub":true}`, map[string]any{VarHandlerDept: "ops"}, "init", []string{"amy", "bob", "cat", "dan"}},
	} {
		st, err := start(graph(c.rule), dir, c.vars, c.initiator)
		if err != nil || !slices.Equal(pending(st), c.want) {
			t.Errorf("%s: assignees = %v, err %v; want %v", name, pending(st), err, c.want)
		}
	}
	// 或签：任一成员同意即通过，其他人的待办随之结束。
	g := graph(`{"kind":"deptMember","deptId":"ops"}`)
	st, err := start(g, dir, nil, "init")
	if err != nil {
		t.Fatal(err)
	}
	if err := NewExecution(g, st, dir, time.Now()).Approve(context.Background(), st.Tasks[0].ID, "bob", ""); err != nil {
		t.Fatalf("Approve(bob) error = %v", err)
	}
	if st.Instance.Status != InstanceCompleted || len(pending(st)) != 0 {
		t.Fatalf("status = %d, pending %v; want completed with nothing pending", st.Instance.Status, pending(st))
	}
	// 解析不出人：缺省拦住。
	for name, c := range map[string]struct {
		rule string
		vars map[string]any
		dir  Directory
	}{
		"a department without members":   {`{"kind":"deptMember","deptId":"lab"}`, nil, dir},
		"the form names no department":   {`{"kind":"formDeptMember","field":"dept"}`, map[string]any{}, dir},
		"no handler department":          {`{"kind":"handlerDeptMember"}`, nil, dir},
		"only the initiator, excluded":   {`{"kind":"deptMember","deptId":"dba","excludeInitiator":true}`, nil, dir},
		"the directory lists no members": {`{"kind":"deptMember","deptId":"ops"}`, nil, dir.dirStub},
	} {
		initiator := "init"
		if name == "only the initiator, excluded" {
			initiator = "dan"
		}
		_, err := start(graph(c.rule), c.dir, c.vars, initiator)
		wantNoAssignee(t, err, `"a"`, "must not be skipped")
	}
	// 定义校验：指定部门的规则必须给出部门，表单部门的规则必须给出字段。
	for name, rule := range map[string]string{"no department": `{"kind":"deptMember"}`, "no field": `{"kind":"formDeptMember"}`} {
		bad, err := ParseGraph([]byte(`{"nodes":[{"id":"s","type":"start"},{"id":"a","type":"userTask","assignee":{"rules":[` + rule + `]}},{"id":"e","type":"end"}],
			"edges":[{"id":"e1","source":"s","target":"a"},{"id":"e2","source":"a","target":"e"}],"settings":{"admins":["boss"]}}`))
		if err != nil {
			t.Fatal(err)
		}
		if issues := bad.Validate(); !slices.ContainsFunc(issues, func(i Issue) bool { return i.Code == "ASSIGNEE_RULE_INVALID" }) {
			t.Errorf("%s: issues = %+v; want ASSIGNEE_RULE_INVALID", name, issues)
		}
	}
	// 流程对处理部门的用法。
	for name, c := range map[string]struct {
		rule string
		want HandlerDeptUse
	}{
		"leader":            {`{"kind":"handlerDeptLeader"}`, HandlerDeptUse{Leader: true}},
		"members":           {`{"kind":"handlerDeptMember"}`, HandlerDeptUse{Members: true}},
		"members with subs": {`{"kind":"handlerDeptMember","includeSub":true}`, HandlerDeptUse{MembersWithSub: true}},
		"not used":          {`{"kind":"deptMember","deptId":"ops"}`, HandlerDeptUse{}},
	} {
		if got := graph(c.rule).HandlerDeptUse(); got != c.want || got.Any() != (c.want != HandlerDeptUse{}) {
			t.Errorf("%s: HandlerDeptUse() = %+v, want %+v", name, got, c.want)
		}
	}
}
