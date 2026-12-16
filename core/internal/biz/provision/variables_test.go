package biz

import (
	"encoding/json"
	"errors"
	"slices"
	"testing"

	pc "github.com/lanyulei/reborn/backend/kit/provisioncontract"
)

func rawMap(kv ...string) map[string]json.RawMessage {
	out := make(map[string]json.RawMessage, len(kv)/2)
	for i := 0; i+1 < len(kv); i += 2 {
		out[kv[i]] = json.RawMessage(kv[i+1])
	}
	return out
}

func TestCheckVariables(t *testing.T) {
	defs := []pc.Variable{
		{Name: "name", Type: pc.VarString, Required: true},
		{Name: "zone", Type: pc.VarString, Immutable: true},
		{Name: "size", Type: pc.VarNumber, Options: []pc.VarOption{{Value: json.RawMessage(`1`)}, {Value: json.RawMessage(`2`)}}},
		{Name: "password", Type: pc.VarString, Sensitive: true, Required: true},
		{Name: "token", Type: pc.VarString, Sensitive: true},
		{Name: "vpc_id", Type: pc.VarString, Required: true},
	}
	prev := &Revision{Variables: rawMap("name", `"a"`, "zone", `"z1"`), SecretNames: []string{"password"}}
	cases := []struct {
		name        string
		in          varsInput
		ok          bool
		wantSecrets []string
		wantCarry   bool
	}{
		{
			name: "first revision", ok: true, wantSecrets: []string{"password"},
			in: varsInput{Values: rawMap("name", `"a"`, "zone", `"z1"`, "size", `2`), Secrets: rawMap("password", `"p"`), RefVars: []string{"vpc_id"}},
		},
		{name: "undefined variable", in: varsInput{Values: rawMap("name", `"a"`, "nope", `1`), Secrets: rawMap("password", `"p"`), RefVars: []string{"vpc_id"}}},
		{name: "sensitive given as a normal variable", in: varsInput{Values: rawMap("name", `"a"`, "password", `"p"`), RefVars: []string{"vpc_id"}}},
		{name: "normal given as a sensitive variable", in: varsInput{Values: rawMap("name", `"a"`), Secrets: rawMap("password", `"p"`, "zone", `"z"`), RefVars: []string{"vpc_id"}}},
		{name: "wrong type", in: varsInput{Values: rawMap("name", `1`), Secrets: rawMap("password", `"p"`), RefVars: []string{"vpc_id"}}},
		{name: "not one of the options", in: varsInput{Values: rawMap("name", `"a"`, "size", `3`), Secrets: rawMap("password", `"p"`), RefVars: []string{"vpc_id"}}},
		{name: "required missing", in: varsInput{Values: rawMap("zone", `"z1"`), Secrets: rawMap("password", `"p"`), RefVars: []string{"vpc_id"}}},
		{name: "required sensitive missing", in: varsInput{Values: rawMap("name", `"a"`), RefVars: []string{"vpc_id"}}},
		{name: "required satisfied only by a reference: reference missing", in: varsInput{Values: rawMap("name", `"a"`), Secrets: rawMap("password", `"p"`)}},
		{
			name: "secrets carried over when none are given", ok: true, wantSecrets: []string{"password"}, wantCarry: true,
			in: varsInput{Values: rawMap("name", `"b"`, "zone", `"z1"`), RefVars: []string{"vpc_id"}, Prev: prev, StackStatus: pc.StackSynced},
		},
		{
			name: "changing one secret requires all of them again", ok: true, wantSecrets: []string{"password", "token"},
			in: varsInput{Values: rawMap("name", `"a"`, "zone", `"z1"`), Secrets: rawMap("password", `"p2"`, "token", `"t"`), RefVars: []string{"vpc_id"}, Prev: prev, StackStatus: pc.StackSynced},
		},
		{
			name: "adding a secret without re-entering the existing one",
			in:   varsInput{Values: rawMap("name", `"a"`, "zone", `"z1"`), Secrets: rawMap("token", `"t"`), RefVars: []string{"vpc_id"}, Prev: prev, StackStatus: pc.StackSynced},
		},
		{
			name: "immutable changed after the stack has resources",
			in:   varsInput{Values: rawMap("name", `"a"`, "zone", `"z2"`), RefVars: []string{"vpc_id"}, Prev: prev, StackStatus: pc.StackSynced},
		},
		{
			name: "immutable removed after the stack has resources",
			in:   varsInput{Values: rawMap("name", `"a"`), RefVars: []string{"vpc_id"}, Prev: prev, StackStatus: pc.StackSynced},
		},
		{
			name: "immutable may change while the stack is still empty", ok: true, wantSecrets: []string{"password"}, wantCarry: true,
			in: varsInput{Values: rawMap("name", `"a"`, "zone", `"z2"`), RefVars: []string{"vpc_id"}, Prev: prev, StackStatus: pc.StackEmpty},
		},
		{
			name: "immutable unchanged apart from JSON whitespace", ok: true, wantSecrets: []string{"password"}, wantCarry: true,
			in: varsInput{Values: rawMap("name", `"a"`, "zone", ` "z1" `), RefVars: []string{"vpc_id"}, Prev: prev, StackStatus: pc.StackSynced},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tc.in.Defs = defs
			got, err := checkVariables(tc.in)
			if !tc.ok {
				if !errors.Is(err, ErrVariablesInvalid) {
					t.Fatalf("checkVariables() = %v, want ErrVariablesInvalid", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("checkVariables() error = %v", err)
			}
			if !slices.Equal(got.SecretNames, tc.wantSecrets) || got.Carry != tc.wantCarry {
				t.Fatalf("secrets = %v carry = %v, want %v %v", got.SecretNames, got.Carry, tc.wantSecrets, tc.wantCarry)
			}
		})
	}
}

// 上一个修订的敏感变量在新模板版本里已不是敏感变量：不能悄悄沿用，必须全部重新填写。
func TestCheckVariables_CarryAcrossIncompatibleVersion(t *testing.T) {
	defs := []pc.Variable{{Name: "password", Type: pc.VarString}, {Name: "key", Type: pc.VarString, Sensitive: true}}
	_, err := checkVariables(varsInput{Defs: defs, Prev: &Revision{SecretNames: []string{"password"}}, StackStatus: pc.StackSynced})
	if !errors.Is(err, ErrVariablesInvalid) {
		t.Fatalf("checkVariables() = %v, want ErrVariablesInvalid", err)
	}
	// 新版本根本没有敏感变量：旧密文作废，不算错。
	got, err := checkVariables(varsInput{Defs: defs[:1], Prev: &Revision{SecretNames: []string{"password"}}, StackStatus: pc.StackEmpty})
	if err != nil || got.Carry || len(got.SecretNames) != 0 {
		t.Fatalf("checkVariables() = %+v, %v; want no secrets and no carry", got, err)
	}
}

func TestSameValues(t *testing.T) {
	if !sameValues(rawMap("a", `{"x":1,"y":2}`), rawMap("a", `{ "y": 2, "x": 1 }`)) {
		t.Error("key order and whitespace must not matter")
	}
	if sameValues(rawMap("a", `1`), rawMap("a", `2`)) || sameValues(rawMap("a", `1`), rawMap("b", `1`)) || sameValues(rawMap("a", `1`), nil) {
		t.Error("different maps reported equal")
	}
}

func TestCheckReferences(t *testing.T) {
	defs := []pc.Variable{{Name: "vpc_id", Type: pc.VarString}, {Name: "subnet", Type: pc.VarString}, {Name: "pw", Type: pc.VarString, Sensitive: true}}
	ref := func(v, src, out string) Reference { return Reference{Variable: v, SourceStackID: src, Output: out} }
	many := make([]Reference, maxReferences+1)
	cases := []struct {
		name   string
		values map[string]json.RawMessage
		refs   []Reference
		ok     bool
	}{
		{"none", nil, nil, true},
		{"ok", nil, []Reference{ref("vpc_id", "lower", "id"), ref("subnet", "lower", "subnet")}, true},
		{"undefined variable", nil, []Reference{ref("nope", "lower", "id")}, false},
		{"sensitive variable", nil, []Reference{ref("pw", "lower", "id")}, false},
		{"self reference", nil, []Reference{ref("vpc_id", "self", "id")}, false},
		{"no output name", nil, []Reference{ref("vpc_id", "lower", "")}, false},
		{"set directly and referenced", rawMap("vpc_id", `"x"`), []Reference{ref("vpc_id", "lower", "id")}, false},
		{"referenced twice", nil, []Reference{ref("vpc_id", "lower", "id"), ref("vpc_id", "other", "id")}, false},
		{"too many", nil, many, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := checkReferences("self", defs, tc.values, tc.refs)
			if tc.ok != (err == nil) || (err != nil && !errors.Is(err, ErrReferenceInvalid)) {
				t.Fatalf("checkReferences() = %v, want ok=%v", err, tc.ok)
			}
		})
	}
}

func TestReachable(t *testing.T) {
	graph := map[string][]string{"b": {"c"}, "c": {"d", "e"}, "e": {"b"}, "x": {"a"}}
	calls := 0
	edges := func(ids []string) (map[string][]string, error) {
		calls++
		out := map[string][]string{}
		for _, id := range ids {
			out[id] = graph[id]
		}
		return out, nil
	}
	cases := []struct {
		target  string
		sources []string
		want    bool
	}{
		{"a", []string{"b"}, false}, // a → b → c → d/e → b：环在别处，回不到 a
		{"a", []string{"x"}, true},  // a → x → a
		{"d", []string{"b"}, true},  // 多跳
		{"a", []string{"a"}, true},  // 直接指向自己
		{"a", nil, false},
		{"a", []string{"zz"}, false},
	}
	for _, tc := range cases {
		got, err := reachable(tc.target, tc.sources, edges)
		if err != nil || got != tc.want {
			t.Errorf("reachable(%s, %v) = %v, %v; want %v", tc.target, tc.sources, got, err, tc.want)
		}
	}
	if calls == 0 {
		t.Fatal("edges never consulted")
	}
	boom := errors.New("boom")
	if _, err := reachable("a", []string{"b"}, func([]string) (map[string][]string, error) { return nil, boom }); !errors.Is(err, boom) {
		t.Fatalf("reachable() error = %v, want boom", err)
	}
}

func TestSnapshotAndStaleReference(t *testing.T) {
	outputs := map[string]pc.StateOutput{
		"id":     {Value: json.RawMessage(`{"b":2,"a":1}`)},
		"secret": {Sensitive: true},
	}
	r := Reference{Variable: "vpc_id", SourceStackID: "lower", Output: "id"}
	snap, err := snapshotReference(r, 7, outputs)
	if err != nil {
		t.Fatalf("snapshotReference() error = %v", err)
	}
	want, _ := pc.OutputDigest(json.RawMessage(`{"a":1,"b":2}`))
	if snap.StateSerial != 7 || snap.Digest != want || snap.Variable != "vpc_id" || snap.Output != "id" {
		t.Fatalf("snapshot = %+v, want serial 7 digest %s", snap, want)
	}
	if _, err := snapshotReference(Reference{Variable: "v", Output: "nope"}, 7, outputs); !errors.Is(err, ErrReferenceInvalid) {
		t.Errorf("missing output: %v", err)
	}
	if _, err := snapshotReference(Reference{Variable: "v", Output: "secret"}, 7, outputs); !errors.Is(err, ErrReferenceInvalid) {
		t.Errorf("sensitive output: %v", err)
	}

	if staleReference(snap, 7, outputs) {
		t.Error("unchanged reference reported stale")
	}
	// 键序、空白变化不算变化。
	if staleReference(snap, 7, map[string]pc.StateOutput{"id": {Value: json.RawMessage(`{ "a": 1, "b": 2 }`)}}) {
		t.Error("re-encoded value reported stale")
	}
	for name, tc := range map[string]struct {
		serial  int64
		outputs map[string]pc.StateOutput
	}{
		"serial moved":     {8, outputs},
		"value changed":    {7, map[string]pc.StateOutput{"id": {Value: json.RawMessage(`{"a":1,"b":3}`)}}},
		"output gone":      {7, map[string]pc.StateOutput{}},
		"became sensitive": {7, map[string]pc.StateOutput{"id": {Sensitive: true}}},
	} {
		if !staleReference(snap, tc.serial, tc.outputs) {
			t.Errorf("%s: not reported stale", name)
		}
	}
}
