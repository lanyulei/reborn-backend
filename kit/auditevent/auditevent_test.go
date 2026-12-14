package auditevent

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/lanyulei/reborn/backend/kit/operator"
	"github.com/lanyulei/reborn/backend/kit/txrun"
)

var testModule = MustModule("demo", "示例",
	[]Object{{Type: "thing", Name: "东西"}},
	[]Action{{Code: "create", Name: "新建"}, {Code: "member.add", Name: "加成员"}})

type captureTx struct {
	sql  string
	args []any
	err  error
}

func (c *captureTx) Exec(_ context.Context, sql string, args ...any) (int64, error) {
	c.sql, c.args = sql, args
	return 1, c.err
}

func (c *captureTx) QueryRow(context.Context, string, ...any) txrun.Row { return nil }

type manager struct {
	tx  *captureTx
	err error
}

func (m manager) WithinTx(_ context.Context, fn func(tx txrun.Tx) error) error {
	if m.err != nil {
		return m.err
	}
	return fn(m.tx)
}

func TestNewModuleValidates(t *testing.T) {
	t.Parallel()
	objects := []Object{{Type: "thing", Name: "东西"}}
	actions := []Action{{Code: "create", Name: "新建"}}
	cases := map[string]struct {
		code, name string
		objects    []Object
		actions    []Action
	}{
		"bad module code":  {"Demo", "示例", objects, actions},
		"empty name":       {"demo", " ", objects, actions},
		"no objects":       {"demo", "示例", nil, actions},
		"no actions":       {"demo", "示例", objects, nil},
		"bad object type":  {"demo", "示例", []Object{{Type: "a.b", Name: "x"}}, actions},
		"unnamed object":   {"demo", "示例", []Object{{Type: "a"}}, actions},
		"duplicate object": {"demo", "示例", []Object{{Type: "a", Name: "x"}, {Type: "a", Name: "y"}}, actions},
		"bad action":       {"demo", "示例", objects, []Action{{Code: "Create", Name: "x"}}},
		"duplicate action": {"demo", "示例", objects, []Action{{Code: "a", Name: "x"}, {Code: "a", Name: "y"}}},
	}
	for name, c := range cases {
		if _, err := NewModule(c.code, c.name, c.objects, c.actions); err == nil {
			t.Errorf("%s: want error", name)
		}
	}
	m, err := NewModule("demo", "示例", objects, actions)
	if err != nil {
		t.Fatalf("valid module: %v", err)
	}
	// 声明是只读的：改入参或返回值都不影响模块。
	objects[0].Type = "changed"
	m.Objects()[0].Name = "changed"
	m.Actions()[0].Name = "changed"
	if !m.Knows("thing", "create") || m.Objects()[0].Name != "东西" || m.Actions()[0].Name != "新建" {
		t.Fatalf("module mutated through its inputs or accessors: %+v %+v", m.Objects(), m.Actions())
	}
	if m.Knows("thing", "delete") || m.Knows("other", "create") {
		t.Fatal("Knows must require both object type and action to be declared")
	}
}

func TestMustModulePanicsOnInvalid(t *testing.T) {
	t.Parallel()
	defer func() {
		if recover() == nil {
			t.Fatal("want panic")
		}
	}()
	MustModule("", "x", nil, nil)
}

func TestRecordFillsActorFromContext(t *testing.T) {
	t.Parallel()
	const uid = "018f0000-0000-7000-8000-000000000001"
	ctx := operator.WithRequestID(operator.WithActor(operator.WithID(context.Background(), uid),
		operator.Actor{Name: "alice", IP: "10.0.0.1"}), "req-1")
	tx := &captureTx{}
	err := testModule.Record(ctx, tx, Entry{
		ObjectType: "thing", ObjectID: "t1", ObjectName: "名字", Scope: "s1", Action: "create", Summary: "建了一个",
		Detail: map[string]any{"after": map[string]any{"name": "名字"}},
	})
	if err != nil {
		t.Fatalf("Record: %v", err)
	}
	if !strings.Contains(tx.sql, "INSERT INTO audit_event") || len(tx.args) != 13 {
		t.Fatalf("sql = %q, %d args", tx.sql, len(tx.args))
	}
	want := []any{"demo", "thing", "t1", "名字", "s1", "create", "建了一个", `{"after":{"name":"名字"}}`, uid, "alice", "10.0.0.1", "req-1"}
	for i, w := range want {
		if tx.args[i+1] != w {
			t.Errorf("arg %d = %#v, want %#v", i+1, tx.args[i+1], w)
		}
	}
}

func TestRecordExplicitActorOverridesAndBackgroundIsNull(t *testing.T) {
	t.Parallel()
	tx := &captureTx{}
	if err := testModule.Record(context.Background(), tx, Entry{ObjectType: "thing", ObjectID: "t1", Action: "create"}); err != nil {
		t.Fatalf("Record: %v", err)
	}
	if tx.args[8] != "{}" || tx.args[9] != nil || tx.args[10] != "" || tx.args[12] != "" {
		t.Fatalf("background entry args = %#v", tx.args[8:])
	}
	// 不是 UUID 的操作人标识进不了 uuid 列：当作名字留下。
	if err := testModule.Record(context.Background(), tx, Entry{
		ObjectType: "thing", ObjectID: "t1", Action: "create", OperatorID: "sync-job", ClientIP: "1.2.3.4", RequestID: "task-9",
	}); err != nil {
		t.Fatalf("Record: %v", err)
	}
	if tx.args[9] != nil || tx.args[10] != "sync-job" || tx.args[11] != "1.2.3.4" || tx.args[12] != "task-9" {
		t.Fatalf("explicit actor args = %#v", tx.args[9:])
	}
}

func TestRecordRejectsIncompleteEntryAndZeroModule(t *testing.T) {
	t.Parallel()
	tx := &captureTx{}
	for _, e := range []Entry{{ObjectID: "x", Action: "create"}, {ObjectType: "thing", Action: "create"}, {ObjectType: "thing", ObjectID: "x"}} {
		if err := testModule.Record(context.Background(), tx, e); !errors.Is(err, ErrInvalidEntry) {
			t.Errorf("entry %+v: err = %v, want ErrInvalidEntry", e, err)
		}
	}
	if err := (Module{}).Record(context.Background(), tx, Entry{ObjectType: "thing", ObjectID: "x", Action: "create"}); err == nil {
		t.Fatal("zero Module must be rejected")
	}
	if tx.sql != "" {
		t.Fatal("nothing may be executed for a rejected entry")
	}
}

// 声明里漏掉的对象类型 / 动作只影响筛选项，记录本身照写。
func TestRecordUndeclaredActionStillWritten(t *testing.T) {
	t.Parallel()
	tx := &captureTx{}
	if err := testModule.Record(context.Background(), tx, Entry{ObjectType: "thing", ObjectID: "x", Action: "undeclared"}); err != nil {
		t.Fatalf("Record: %v", err)
	}
	if tx.args[6] != "undeclared" {
		t.Fatalf("action arg = %#v", tx.args[6])
	}
}

func TestRecordSanitizesTextAndDetail(t *testing.T) {
	t.Parallel()
	tx := &captureTx{}
	long := strings.Repeat("长", 600)
	err := testModule.Record(context.Background(), tx, Entry{
		ObjectType: "thing", ObjectID: "a\x00b", ObjectName: "bad\xffname", Action: "create", Summary: long,
		Detail: map[string]any{
			"password": "p@ss", "api_key": "k", "definition_key": "flow_a", "note": "x\x00y", "big": int64(9007199254740993),
			"nested": []any{map[string]any{"client_secret": "s", "name": "n"}},
			"empty":  map[string]any{"token": nil},
		},
	})
	if err != nil {
		t.Fatalf("Record: %v", err)
	}
	if tx.args[3] != "ab" || tx.args[4] != "badname" {
		t.Fatalf("object id / name = %#v / %#v", tx.args[3], tx.args[4])
	}
	if got := tx.args[7].(string); len([]rune(got)) != maxSummary {
		t.Fatalf("summary length = %d runes, want %d", len([]rune(got)), maxSummary)
	}
	detail := tx.args[8].(string)
	if strings.Contains(detail, "p@ss") || strings.Contains(detail, `\u0000`) || !strings.Contains(detail, "9007199254740993") {
		t.Fatalf("detail not scrubbed: %s", detail)
	}
	var got map[string]any
	if err := json.Unmarshal([]byte(detail), &got); err != nil {
		t.Fatalf("detail is not JSON: %v", err)
	}
	nested := got["nested"].([]any)[0].(map[string]any)
	if got["password"] != masked || got["api_key"] != masked || nested["client_secret"] != masked {
		t.Fatalf("secrets not masked: %s", detail)
	}
	if got["definition_key"] != "flow_a" || nested["name"] != "n" || got["note"] != "xy" {
		t.Fatalf("non-secret values changed: %s", detail)
	}
	if v, ok := got["empty"].(map[string]any)["token"]; !ok || v != nil {
		t.Fatalf("null secret must stay null (nothing to hide): %s", detail)
	}
}

func TestRecordDetailLimits(t *testing.T) {
	t.Parallel()
	tx := &captureTx{}
	entry := Entry{ObjectType: "thing", ObjectID: "x", Action: "create", Detail: map[string]any{"blob": strings.Repeat("x", maxDetailBytes)}}
	if err := testModule.Record(context.Background(), tx, entry); err != nil {
		t.Fatalf("Record: %v", err)
	}
	if got := tx.args[8].(string); !strings.HasPrefix(got, `{"_truncated":true,"_size":`) {
		t.Fatalf("oversized detail = %.60s", got)
	}
	entry.Detail = []string{"not", "an", "object"}
	if err := testModule.Record(context.Background(), tx, entry); err == nil {
		t.Fatal("non-object detail must be rejected")
	}
	entry.Detail = func() {}
	if err := testModule.Record(context.Background(), tx, entry); err == nil {
		t.Fatal("unencodable detail must be rejected")
	}
	var nilMap map[string]any
	entry.Detail = nilMap
	if err := testModule.Record(context.Background(), tx, entry); err != nil || tx.args[8] != "{}" {
		t.Fatalf("nil map detail: err = %v, detail = %#v", err, tx.args[8])
	}
}

func TestRecordWrapsExecError(t *testing.T) {
	t.Parallel()
	boom := errors.New("boom")
	err := testModule.Record(context.Background(), &captureTx{err: boom}, Entry{ObjectType: "thing", ObjectID: "x", Action: "create"})
	if !errors.Is(err, boom) {
		t.Fatalf("err = %v", err)
	}
}

func TestRecordDetached(t *testing.T) {
	t.Parallel()
	tx := &captureTx{}
	ctx, cancel := context.WithCancel(context.Background())
	cancel() // 请求已取消：业务已经提交，记录照写
	testModule.RecordDetached(ctx, manager{tx: tx}, Entry{ObjectType: "thing", ObjectID: "x", Action: "create"})
	if tx.sql == "" {
		t.Fatal("detached record must be written even when the request context is cancelled")
	}
	// 写失败只记日志，不 panic、不上抛。
	testModule.RecordDetached(context.Background(), manager{err: errors.New("down")}, Entry{ObjectType: "thing", ObjectID: "x", Action: "create"})
	testModule.RecordDetached(context.Background(), manager{tx: &captureTx{}}, Entry{})
}

func TestDiff(t *testing.T) {
	t.Parallel()
	if d, changed := Diff(nil, nil); changed || d != nil {
		t.Fatalf("Diff(nil, nil) = %v, %v", d, changed)
	}
	if d, changed := Diff(nil, map[string]any{"a": 1}); !changed || d["after"].(map[string]any)["a"] != 1 || d["before"] != nil {
		t.Fatalf("create diff = %v", d)
	}
	if d, changed := Diff(map[string]any{"a": 1}, nil); !changed || d["before"].(map[string]any)["a"] != 1 || d["after"] != nil {
		t.Fatalf("delete diff = %v", d)
	}
	same := map[string]any{"a": 1, "tags": []string{"x"}}
	if d, changed := Diff(same, map[string]any{"a": float64(1), "tags": []any{"x"}}); changed {
		t.Fatalf("values that encode the same must be equal, got %v", d)
	}
	d, changed := Diff(map[string]any{"a": 1, "b": "x", "gone": true}, map[string]any{"a": 1, "b": "y", "new": 2})
	if !changed {
		t.Fatal("want changed")
	}
	before, after := d["before"].(map[string]any), d["after"].(map[string]any)
	if len(before) != 3 || len(after) != 3 || before["b"] != "x" || after["b"] != "y" ||
		before["gone"] != true || after["gone"] != nil || before["new"] != nil || after["new"] != 2 {
		t.Fatalf("diff = %v", d)
	}
	if _, ok := before["a"]; ok {
		t.Fatal("unchanged key must not appear")
	}
}

func TestSecretField(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"password", "Token", "api_key", "db_password", "webhook_secret", "kubeconfig", "refresh_token"} {
		if !SecretField(name) {
			t.Errorf("%s must be secret", name)
		}
	}
	for _, name := range []string{"definition_key", "workflow_key", "credential_id", "token_prefix", "name", "keyword"} {
		if SecretField(name) {
			t.Errorf("%s must not be secret", name)
		}
	}
}
