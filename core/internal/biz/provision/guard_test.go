package biz

import (
	"encoding/json"
	"fmt"
	"testing"

	pc "github.com/lanyulei/reborn/backend/kit/provisioncontract"
)

const guardStackID = "0193a000-0000-7000-8000-000000000001"

func guardLimits() GuardLimits {
	return GuardLimits{BlastCount: 5, BlastPercent: 30, WarnResources: 200, MaxResources: 500, DeletionGuardAttrs: []string{"deletion_protection"}}
}

func tagged(extra string) json.RawMessage {
	return json.RawMessage(fmt.Sprintf(`{"tags":{"%s":"%s"}%s}`, pc.TagStack, guardStackID, extra))
}

func change(action, addr, typ string, after json.RawMessage) pc.ResourceChange {
	return pc.ResourceChange{Address: addr, Type: typ, Provider: "registry.opentofu.org/hashicorp/x", Action: action, After: after}
}

// hasFinding 结论里有没有某一条（level + rule + address）。
func hasFinding(res GuardResult, level, rule, address string) bool {
	for _, f := range res.Findings {
		if f.Level == level && f.Rule == rule && f.Address == address {
			return true
		}
	}
	return false
}

func manyChanges(action string, n int) []pc.ResourceChange {
	out := make([]pc.ResourceChange, 0, n)
	for i := range n {
		var after json.RawMessage
		if action != pc.ActionDelete {
			after = tagged("")
		}
		out = append(out, change(action, fmt.Sprintf("x_thing.a[%d]", i), "x_thing", after))
	}
	return out
}

func TestGuard(t *testing.T) {
	protected := map[string]struct{}{"x_db": {}}
	type want struct {
		blocked, elevated, permitUsed bool
		// findings 必须出现的发现；absent 不得出现的规则。
		findings [][3]string
		absent   []string
	}
	cases := []struct {
		name string
		in   GuardInput
		want want
	}{
		{
			name: "plain create and update pass",
			in: GuardInput{Changes: &pc.ChangeSet{Resources: []pc.ResourceChange{
				change(pc.ActionCreate, "x_vm.a", "x_vm", tagged("")), change(pc.ActionUpdate, "x_vm.b", "x_vm", tagged("")),
			}}},
			want: want{absent: []string{pc.RuleProtectedDestroy, pc.RuleMissingTag, pc.RuleBlastRadius, pc.RuleStackSize}},
		},
		{
			name: "rule1 destroy protect blocks every delete and replace",
			in: GuardInput{
				Stack: GuardStack{DestroyProtect: true},
				Changes: &pc.ChangeSet{Resources: []pc.ResourceChange{
					change(pc.ActionDelete, "x_vm.a", "x_vm", nil), change(pc.ActionReplace, "x_vm.b", "x_vm", tagged("")),
				}},
				// 许可也救不了「禁止销毁」。
				Permit: &GuardPermit{Targets: []pc.PermitTarget{{Address: "x_vm.a"}, {Address: "x_vm.b"}}},
			},
			want: want{blocked: true, findings: [][3]string{
				{pc.GuardBlock, pc.RuleDestroyProtect, "x_vm.a"}, {pc.GuardBlock, pc.RuleDestroyProtect, "x_vm.b"},
			}},
		},
		{
			name: "rule1 stateful type needs a permit",
			in:   GuardInput{Changes: &pc.ChangeSet{Resources: []pc.ResourceChange{change(pc.ActionDelete, "x_db.main", "x_db", nil)}}},
			want: want{blocked: true, findings: [][3]string{{pc.GuardBlock, pc.RuleProtectedDestroy, "x_db.main"}}},
		},
		{
			name: "rule1 non-stateful type in a non-production stack needs no permit",
			in:   GuardInput{Changes: &pc.ChangeSet{Resources: []pc.ResourceChange{change(pc.ActionDelete, "x_vm.a", "x_vm", nil)}}},
			want: want{absent: []string{pc.RuleProtectedDestroy}},
		},
		{
			name: "rule1 production protects every resource",
			in: GuardInput{
				Stack:   GuardStack{Production: true},
				Changes: &pc.ChangeSet{Resources: []pc.ResourceChange{change(pc.ActionReplace, "x_vm.a", "x_vm", tagged(""))}},
			},
			want: want{blocked: true, findings: [][3]string{{pc.GuardBlock, pc.RuleProtectedDestroy, "x_vm.a"}}},
		},
		{
			name: "rule1+7 permit with matching address and external id lets it through, elevated",
			in: GuardInput{
				Changes: &pc.ChangeSet{Resources: []pc.ResourceChange{
					{Address: "x_db.main", Type: "x_db", Action: pc.ActionDelete, ExternalID: "db-1"},
				}},
				Permit: &GuardPermit{Targets: []pc.PermitTarget{{Address: "x_db.main", ExternalID: "db-1"}}},
			},
			want: want{elevated: true, permitUsed: true, findings: [][3]string{{pc.GuardElevated, pc.RuleProtectedDestroy, ""}}},
		},
		{
			name: "rule1 permit names a different cloud resource at the same address",
			in: GuardInput{
				Changes: &pc.ChangeSet{Resources: []pc.ResourceChange{
					{Address: "x_db.main", Type: "x_db", Action: pc.ActionDelete, ExternalID: "db-2"},
				}},
				Permit: &GuardPermit{Targets: []pc.PermitTarget{{Address: "x_db.main", ExternalID: "db-1"}}},
			},
			want: want{blocked: true, findings: [][3]string{{pc.GuardBlock, pc.RuleProtectedDestroy, "x_db.main"}}},
		},
		{
			name: "rule1 permit covers one of two protected destroys: blocked and permit not consumed",
			in: GuardInput{
				Changes: &pc.ChangeSet{Resources: []pc.ResourceChange{
					change(pc.ActionDelete, "x_db.a", "x_db", nil), change(pc.ActionDelete, "x_db.b", "x_db", nil),
				}},
				Permit: &GuardPermit{Targets: []pc.PermitTarget{{Address: "x_db.a"}}},
			},
			want: want{blocked: true, findings: [][3]string{{pc.GuardBlock, pc.RuleProtectedDestroy, "x_db.b"}}},
		},
		{
			name: "rule1 a whole-stack permit does not cover a partial destroy",
			in: GuardInput{
				Changes: &pc.ChangeSet{Resources: []pc.ResourceChange{change(pc.ActionDelete, "x_db.a", "x_db", nil)}},
				Permit:  &GuardPermit{WholeStack: true},
			},
			want: want{blocked: true, findings: [][3]string{{pc.GuardBlock, pc.RuleProtectedDestroy, "x_db.a"}}},
		},
		{
			name: "rule1 whole-stack destroy without a whole-stack permit, even with nothing protected",
			in: GuardInput{
				Destroy: true,
				Changes: &pc.ChangeSet{Resources: []pc.ResourceChange{change(pc.ActionDelete, "x_vm.a", "x_vm", nil)}},
				Permit:  &GuardPermit{Targets: []pc.PermitTarget{{Address: "x_vm.a"}}},
			},
			want: want{blocked: true, elevated: true, findings: [][3]string{{pc.GuardBlock, pc.RuleProtectedDestroy, ""}}},
		},
		{
			name: "rule1+7 whole-stack destroy with a whole-stack permit",
			in: GuardInput{
				Destroy: true, Stack: GuardStack{Production: true, ResourceCount: 2},
				Changes: &pc.ChangeSet{Resources: []pc.ResourceChange{
					change(pc.ActionDelete, "x_vm.a", "x_vm", nil), change(pc.ActionDelete, "x_db.a", "x_db", nil),
				}},
				Permit: &GuardPermit{WholeStack: true},
			},
			want: want{elevated: true, permitUsed: true, findings: [][3]string{{pc.GuardElevated, pc.RuleProtectedDestroy, ""}}},
		},
		{
			name: "rule1 whole-stack destroy with destroy protect on",
			in: GuardInput{
				Destroy: true, Stack: GuardStack{DestroyProtect: true},
				Changes: &pc.ChangeSet{Resources: []pc.ResourceChange{change(pc.ActionDelete, "x_vm.a", "x_vm", nil)}},
				Permit:  &GuardPermit{WholeStack: true},
			},
			want: want{blocked: true, elevated: true, findings: [][3]string{{pc.GuardBlock, pc.RuleDestroyProtect, ""}}},
		},
		{
			name: "rule2 blast radius by count",
			in:   GuardInput{Stack: GuardStack{ResourceCount: 100}, Changes: &pc.ChangeSet{Resources: manyChanges(pc.ActionDelete, 6)}},
			want: want{elevated: true, findings: [][3]string{{pc.GuardElevated, pc.RuleBlastRadius, ""}}},
		},
		{
			name: "rule2 exactly at the count threshold is not elevated",
			in:   GuardInput{Stack: GuardStack{ResourceCount: 100}, Changes: &pc.ChangeSet{Resources: manyChanges(pc.ActionReplace, 5)}},
			want: want{absent: []string{pc.RuleBlastRadius}},
		},
		{
			name: "rule2 blast radius by percent once the stack has 10 resources",
			in:   GuardInput{Stack: GuardStack{ResourceCount: 10}, Changes: &pc.ChangeSet{Resources: manyChanges(pc.ActionDelete, 4)}},
			want: want{elevated: true, findings: [][3]string{{pc.GuardElevated, pc.RuleBlastRadius, ""}}},
		},
		{
			name: "rule2 percent is ignored for small stacks",
			in:   GuardInput{Stack: GuardStack{ResourceCount: 9}, Changes: &pc.ChangeSet{Resources: manyChanges(pc.ActionDelete, 4)}},
			want: want{absent: []string{pc.RuleBlastRadius}},
		},
		{
			name: "rule3 exceeding the hard limit with creates blocks",
			in:   GuardInput{Stack: GuardStack{ResourceCount: 499}, Changes: &pc.ChangeSet{Resources: manyChanges(pc.ActionCreate, 2)}},
			want: want{blocked: true, findings: [][3]string{{pc.GuardBlock, pc.RuleStackSize, ""}}},
		},
		{
			name: "rule3 above the advisory size warns",
			in:   GuardInput{Stack: GuardStack{ResourceCount: 200}, Changes: &pc.ChangeSet{Resources: manyChanges(pc.ActionCreate, 1)}},
			want: want{findings: [][3]string{{pc.GuardWarn, pc.RuleStackSize, ""}}},
		},
		{
			name: "rule3 an oversized stack that only shrinks is not blocked",
			in:   GuardInput{Stack: GuardStack{ResourceCount: 600}, Changes: &pc.ChangeSet{Resources: manyChanges(pc.ActionDelete, 1)}},
			want: want{findings: [][3]string{{pc.GuardWarn, pc.RuleStackSize, ""}}},
		},
		{
			name: "rule4 tags object without the stack tag blocks",
			in: GuardInput{Changes: &pc.ChangeSet{Resources: []pc.ResourceChange{
				change(pc.ActionCreate, "x_vm.a", "x_vm", json.RawMessage(`{"tags":{"team":"a"}}`)),
			}}},
			want: want{blocked: true, findings: [][3]string{{pc.GuardBlock, pc.RuleMissingTag, "x_vm.a"}}},
		},
		{
			name: "rule4 stack tag with another stack's id blocks",
			in: GuardInput{Changes: &pc.ChangeSet{Resources: []pc.ResourceChange{
				change(pc.ActionUpdate, "x_vm.a", "x_vm", json.RawMessage(`{"tags":{"`+pc.TagStack+`":"someone-else"}}`)),
			}}},
			want: want{blocked: true, findings: [][3]string{{pc.GuardBlock, pc.RuleMissingTag, "x_vm.a"}}},
		},
		{
			name: "rule4 resources without tags, with null tags, or with tags known after apply are skipped",
			in: GuardInput{Changes: &pc.ChangeSet{Resources: []pc.ResourceChange{
				change(pc.ActionCreate, "x_rule.a", "x_rule", json.RawMessage(`{"name":"a"}`)),
				change(pc.ActionCreate, "x_rule.b", "x_rule", json.RawMessage(`{"tags":null}`)),
				{Address: "x_rule.c", Type: "x_rule", Action: pc.ActionCreate, After: json.RawMessage(`{"tags":{}}`), Unknown: []string{"tags"}},
				change(pc.ActionDelete, "x_rule.d", "x_rule", nil),
			}}},
			want: want{absent: []string{pc.RuleMissingTag}},
		},
		{
			name: "rule5 stateful create with deletion protection off warns outside production",
			in: GuardInput{Changes: &pc.ChangeSet{Resources: []pc.ResourceChange{
				change(pc.ActionCreate, "x_db.a", "x_db", tagged(`,"deletion_protection":false`)),
			}}},
			want: want{findings: [][3]string{{pc.GuardWarn, pc.RuleDeletionGuard, "x_db.a"}}},
		},
		{
			name: "rule5 blocks in production",
			in: GuardInput{
				Stack: GuardStack{Production: true},
				Changes: &pc.ChangeSet{Resources: []pc.ResourceChange{
					change(pc.ActionCreate, "x_db.a", "x_db", tagged(`,"deletion_protection":false`)),
				}},
			},
			want: want{blocked: true, findings: [][3]string{{pc.GuardBlock, pc.RuleDeletionGuard, "x_db.a"}}},
		},
		{
			name: "rule5 protection on, attribute absent, or a non-stateful type is fine",
			in: GuardInput{
				Stack: GuardStack{Production: true},
				Changes: &pc.ChangeSet{Resources: []pc.ResourceChange{
					change(pc.ActionCreate, "x_db.a", "x_db", tagged(`,"deletion_protection":true`)),
					change(pc.ActionCreate, "x_db.b", "x_db", tagged("")),
					change(pc.ActionCreate, "x_vm.a", "x_vm", tagged(`,"deletion_protection":false`)),
				}},
			},
			want: want{absent: []string{pc.RuleDeletionGuard}},
		},
		{
			name: "rule6 upgrade-only revision that changes resources warns",
			in: GuardInput{Upgrade: true, Changes: &pc.ChangeSet{Resources: []pc.ResourceChange{
				change(pc.ActionUpdate, "x_vm.a", "x_vm", tagged("")),
			}}},
			want: want{findings: [][3]string{{pc.GuardWarn, pc.RuleUpgradeChanges, ""}}},
		},
		{
			name: "rule6 upgrade-only revision without changes is silent",
			in:   GuardInput{Upgrade: true, Changes: &pc.ChangeSet{}},
			want: want{absent: []string{pc.RuleUpgradeChanges}},
		},
		{
			name: "rule7 an unused candidate permit does not elevate",
			in: GuardInput{
				Changes: &pc.ChangeSet{Resources: []pc.ResourceChange{change(pc.ActionCreate, "x_vm.a", "x_vm", tagged(""))}},
				Permit:  &GuardPermit{Targets: []pc.PermitTarget{{Address: "x_db.main"}}},
			},
			want: want{absent: []string{pc.RuleProtectedDestroy}},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			in := tc.in
			in.Stack.ID = guardStackID
			in.Protected = protected
			in.Limits = guardLimits()
			res := Guard(in)
			if res.Blocked != tc.want.blocked || res.Elevated != tc.want.elevated || res.PermitUsed != tc.want.permitUsed {
				t.Fatalf("Guard() blocked=%v elevated=%v permitUsed=%v, want %v %v %v; findings=%+v",
					res.Blocked, res.Elevated, res.PermitUsed, tc.want.blocked, tc.want.elevated, tc.want.permitUsed, res.Findings)
			}
			for _, f := range tc.want.findings {
				if !hasFinding(res, f[0], f[1], f[2]) {
					t.Errorf("missing finding %v in %+v", f, res.Findings)
				}
			}
			for _, rule := range tc.want.absent {
				for _, f := range res.Findings {
					if f.Rule == rule {
						t.Errorf("unexpected finding %+v", f)
					}
				}
			}
		})
	}
}

// 守卫没有绕过的参数：同一份输入里把任何一个「放行」因素拿掉，受保护资源的销毁必然被拦截。
func TestGuard_NoBypassWithoutPermit(t *testing.T) {
	for _, action := range []string{pc.ActionDelete, pc.ActionReplace} {
		for _, production := range []bool{true, false} {
			res := Guard(GuardInput{
				Stack:     GuardStack{ID: guardStackID, Production: production},
				Changes:   &pc.ChangeSet{Resources: []pc.ResourceChange{change(action, "x_db.main", "x_db", tagged(""))}},
				Protected: map[string]struct{}{"x_db": {}}, Limits: guardLimits(),
			})
			if !res.Blocked || res.PermitUsed {
				t.Errorf("action=%s production=%v: blocked=%v permitUsed=%v, want blocked without permit", action, production, res.Blocked, res.PermitUsed)
			}
		}
	}
}

func TestGuard_NilChangeSet(t *testing.T) {
	res := Guard(GuardInput{Stack: GuardStack{ID: guardStackID}, Limits: guardLimits()})
	if res.Blocked || res.Elevated || len(res.Findings) != 0 {
		t.Fatalf("Guard(nil changes) = %+v, want no findings", res)
	}
}

// 只改地址（moved）：不查标签、不算销毁、不算「升级引出了变更」；销毁许可按原地址比对。
func TestGuard_Moves(t *testing.T) {
	move := pc.ResourceChange{Address: "x_db.new", Type: "x_db", Action: pc.ActionMove, PreviousAddress: "x_db.old"}
	res := Guard(GuardInput{
		Stack:   GuardStack{ID: guardStackID, Production: true, DestroyProtect: true, ResourceCount: 3},
		Changes: &pc.ChangeSet{Resources: []pc.ResourceChange{move}}, Upgrade: true,
		Protected: map[string]struct{}{"x_db": {}}, Taggable: map[string]struct{}{"x_db": {}}, Limits: guardLimits(),
	})
	if res.Blocked || res.Elevated || len(res.Findings) != 0 {
		t.Fatalf("a pure move must pass the guard untouched, got %+v", res)
	}

	// 改地址的同时销毁：许可里写的是状态里的原地址。
	gone := pc.ResourceChange{Address: "x_db.new", Type: "x_db", Action: pc.ActionDelete, PreviousAddress: "x_db.old", ExternalID: "db-1"}
	in := GuardInput{
		Stack:     GuardStack{ID: guardStackID, Production: true, ResourceCount: 3},
		Changes:   &pc.ChangeSet{Resources: []pc.ResourceChange{gone}},
		Protected: map[string]struct{}{"x_db": {}}, Limits: guardLimits(),
		Permit: &GuardPermit{Targets: []pc.PermitTarget{{Address: "x_db.old", ExternalID: "db-1"}}},
	}
	if res := Guard(in); res.Blocked || !res.PermitUsed {
		t.Fatalf("a permit for the previous address must cover the destroy, got %+v", res)
	}
	in.Permit = &GuardPermit{Targets: []pc.PermitTarget{{Address: "x_db.new", ExternalID: "db-1"}}}
	if res := Guard(in); !res.Blocked {
		t.Fatalf("a permit for an address that is not in the state must not cover the destroy, got %+v", res)
	}
}
