package biz

import (
	"context"
	"slices"
	"testing"
	"time"
)

// 表单值班表规则：取表单字段里选的值班表（一个或多个）此刻的值班人；发起人本人被剔除；字段没填、
// 值班表没人值班时按「处理人为空」处理（缺省拦住）。字段码不能为空。
func TestFormOncallRule(t *testing.T) {
	t.Parallel()
	const raw = `{"nodes":[{"id":"s","type":"start"},
		{"id":"a","type":"userTask","assignee":{"rules":[{"kind":"formOncall","field":"schedule"}]}},
		{"id":"e","type":"end"}],
		"edges":[{"id":"e1","source":"s","target":"a"},{"id":"e2","source":"a","target":"e"}],"settings":{"admins":["boss"]}}`
	duty := dutyStub{"sch-a": {"primary", "backup"}, "sch-b": {"other", "primary"}}
	start := func(vars map[string]any, initiator string) (*State, error) {
		st := &State{Instance: Instance{ID: "inst", Initiator: initiator, Status: InstanceRunning, Variables: vars}}
		return st, NewExecution(mustGraph(t, raw), st, &dirStub{}, time.Now()).WithDuty(duty).Start(context.Background())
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
	// 单选：一个值班表的主、备值班人。
	st, err := start(map[string]any{"schedule": "sch-a"}, "init")
	if err != nil || !slices.Equal(pending(st), []string{"primary", "backup"}) {
		t.Fatalf("single schedule: assignees = %v, err %v; want [primary backup]", pending(st), err)
	}
	// 多选：各值班表的值班人取并集（去重）；发起人本人剔除。
	st, err = start(map[string]any{"schedule": []any{"sch-a", "sch-b"}}, "backup")
	if err != nil || !slices.Equal(pending(st), []string{"primary", "other"}) {
		t.Fatalf("two schedules: assignees = %v, err %v; want [primary other]", pending(st), err)
	}
	// 字段没填 / 选的值班表没人值班：解析为空，缺省拦住而不是跳过。
	for name, vars := range map[string]map[string]any{"field empty": {}, "nobody on duty": {"schedule": "sch-x"}} {
		_, err := start(vars, "init")
		wantNoAssignee(t, err, `"a"`, "must not be skipped")
		_ = name
	}
	// 定义校验：规则必须给出字段码。
	g, err := ParseGraph([]byte(`{"nodes":[{"id":"s","type":"start"},
		{"id":"a","type":"userTask","assignee":{"rules":[{"kind":"formOncall"}]}},{"id":"e","type":"end"}],
		"edges":[{"id":"e1","source":"s","target":"a"},{"id":"e2","source":"a","target":"e"}],"settings":{"admins":["boss"]}}`))
	if err != nil {
		t.Fatal(err)
	}
	if issues := g.Validate(); !slices.ContainsFunc(issues, func(i Issue) bool { return i.Code == "ASSIGNEE_RULE_INVALID" }) {
		t.Fatalf("a formOncall rule without a field: issues = %+v; want ASSIGNEE_RULE_INVALID", issues)
	}
	if issues := mustGraph(t, raw).Validate(); len(issues) > 0 {
		t.Fatalf("a valid formOncall rule: issues = %+v", issues)
	}
}
