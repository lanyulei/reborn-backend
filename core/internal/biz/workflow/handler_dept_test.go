package biz

import (
	"context"
	"slices"
	"testing"
	"time"
)

// 处理部门规则：取业务域在发起时给出的处理部门（流程变量 VarHandlerDept）的负责人，本级没有则向上找；
// 不排除发起人（办理环节里发起人就是该部门负责人时由他自己办）；没有给出处理部门、或整条链都没有负责人
// 时按「处理人为空」处理（缺省拦住）。UsesRule 能认出用到它的流程。
func TestHandlerDeptLeaderRule(t *testing.T) {
	t.Parallel()
	const raw = `{"nodes":[{"id":"s","type":"start"},
		{"id":"a","type":"userTask","assignee":{"rules":[{"kind":"handlerDeptLeader"}]}},
		{"id":"e","type":"end"}],
		"edges":[{"id":"e1","source":"s","target":"a"},{"id":"e2","source":"a","target":"e"}],"settings":{"admins":["boss"]}}`
	dir := &dirStub{leaders: map[string][]string{"it": {"it-lead"}, "hq": {"ceo"}}, parents: map[string]string{"it": "hq", "ops": "hq", "lab": ""}}
	start := func(vars map[string]any, initiator string) (*State, error) {
		st := &State{Instance: Instance{ID: "inst", Initiator: initiator, Status: InstanceRunning, Variables: vars}}
		return st, NewExecution(mustGraph(t, raw), st, dir, time.Now()).Start(context.Background())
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
		return users
	}
	for name, c := range map[string]struct {
		dept, initiator string
		want            []string
	}{
		"the department's own leader":   {"it", "init", []string{"it-lead"}},
		"falls back to the parent":      {"ops", "init", []string{"ceo"}},
		"the initiator is not excluded": {"it", "it-lead", []string{"it-lead"}},
	} {
		st, err := start(map[string]any{VarHandlerDept: c.dept}, c.initiator)
		if err != nil || !slices.Equal(pending(st), c.want) {
			t.Errorf("%s: assignees = %v, err %v; want %v", name, pending(st), err, c.want)
		}
	}
	for name, vars := range map[string]map[string]any{"no handler department": {}, "no leader up the chain": {VarHandlerDept: "lab"}} {
		_, err := start(vars, "init")
		wantNoAssignee(t, err, `"a"`, "must not be skipped")
		_ = name
	}
	g := mustGraph(t, raw)
	if !g.UsesRule(RuleHandlerDeptLeader) || g.UsesRule(RuleFormOncall) {
		t.Fatalf("UsesRule() = %v / %v; want true / false", g.UsesRule(RuleHandlerDeptLeader), g.UsesRule(RuleFormOncall))
	}
}

// 来自外部请求的变量里不能带保留变量：处理部门只能由业务域在进程内给出。
func TestPublicVariables(t *testing.T) {
	in := map[string]any{"reason": "x", VarHandlerDept: "d1", "_other": 1}
	out := PublicVariables(in)
	if len(out) != 1 || out["reason"] != "x" {
		t.Fatalf("PublicVariables() = %v, want only the public variable", out)
	}
	if len(in) != 3 {
		t.Fatal("PublicVariables() must not modify its argument")
	}
	plain := map[string]any{"a": 1}
	if got := PublicVariables(plain); len(got) != 1 || got["a"] != 1 {
		t.Fatalf("PublicVariables(no reserved keys) = %v", got)
	}
	if PublicVariables(nil) != nil {
		t.Fatal("PublicVariables(nil) must stay nil")
	}
}
