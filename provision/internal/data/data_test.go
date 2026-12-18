package data

import (
	"go/ast"
	"go/parser"
	"go/token"
	"slices"
	"strconv"
	"testing"

	"github.com/lanyulei/reborn/backend/kit/kitconf"
	"github.com/lanyulei/reborn/backend/kit/provisioncontract"
	"github.com/lanyulei/reborn/backend/provision/internal/conf"
)

func TestNewCipherRequiresMasterKeyForEngine(t *testing.T) {
	engine, runner := conf.Roles{conf.RoleEngine: {}}, conf.Roles{conf.RoleRunner: {}}
	if _, err := NewCipher(engine, nil); err == nil {
		t.Fatal("the engine role must not start without a master key")
	}
	if _, err := NewCipher(engine, &conf.Notify{Master: &kitconf.Master{}}); err == nil {
		t.Fatal("an empty master key must be refused for the engine role")
	}
	// 执行节点不持有主密钥。
	if c, err := NewCipher(runner, nil); err != nil || c == nil {
		t.Fatalf("runner role: %v %v", c, err)
	}
	c, err := NewCipher(engine, &conf.Notify{Master: &kitconf.Master{Key: "unit-test-master-key-0123456789abcdef"}})
	if err != nil {
		t.Fatal(err)
	}
	sealed, err := c.Seal("secret")
	if err != nil || string(sealed) == "secret" {
		t.Fatalf("seal: %q %v", sealed, err)
	}
	if plain, err := c.Open(sealed); err != nil || plain != "secret" {
		t.Fatalf("open: %q %v", plain, err)
	}
	if _, err := c.Open([]byte("garbage")); err == nil {
		t.Fatal("garbage must not open")
	}
}

func TestNewDataWithoutEngineRole(t *testing.T) {
	d, cleanup, err := NewData(conf.Roles{conf.RoleRunner: {}}, nil)
	if err != nil || d.Pool != nil {
		t.Fatalf("a runner-only process must not connect to the database: %v %v", d, err)
	}
	cleanup()
	if err := d.Ping(); err != nil {
		t.Fatalf("ping without a pool: %v", err)
	}
}

func TestSQLHelpers(t *testing.T) {
	if got := quote("it's"); got != "'it''s'" {
		t.Fatalf("quote = %s", got)
	}
	if got := runKinds(provisioncontract.RunWritesState); !slices.Equal(got, []string{provisioncontract.RunApply, provisioncontract.RunSync, provisioncontract.RunDetach}) {
		t.Fatalf("state-writing kinds = %v", got)
	}
	if got := runKinds(provisioncontract.RunWritesCloud); len(got) != 1 || got[0] != provisioncontract.RunApply {
		t.Fatalf("cloud-writing kinds = %v", got)
	}
	if got := runKinds(func(string) bool { return false }); got == nil || len(got) != 0 {
		t.Fatalf("no kinds must be an empty (non-nil) array argument: %#v", got)
	}
}

// TestAllRunKindsMatchContract 本包列的运行类型与契约一致：读契约源码里的字符串常量，凡是 ValidRunKind 认的
// 都必须在 allRunKinds 里，反之亦然。契约新增运行类型而这里没跟上时在此失败（漏掉的类型会让「哪些类型会写状态」
// 这类数组实参悄悄少一项）。
func TestAllRunKindsMatchContract(t *testing.T) {
	file, err := parser.ParseFile(token.NewFileSet(), "../../../kit/provisioncontract/contract.go", nil, 0)
	if err != nil {
		t.Fatalf("parse the contract source: %v", err)
	}
	var want []string
	ast.Inspect(file, func(n ast.Node) bool {
		spec, ok := n.(*ast.ValueSpec)
		if !ok {
			return true
		}
		for _, v := range spec.Values {
			lit, ok := v.(*ast.BasicLit)
			if !ok || lit.Kind != token.STRING {
				continue
			}
			if s, err := strconv.Unquote(lit.Value); err == nil && provisioncontract.ValidRunKind(s) && !slices.Contains(want, s) {
				want = append(want, s)
			}
		}
		return true
	})
	got := slices.Clone(allRunKinds)
	slices.Sort(got)
	slices.Sort(want)
	if len(want) == 0 || !slices.Equal(got, want) {
		t.Fatalf("allRunKinds = %v, the contract declares %v", got, want)
	}
	for _, k := range allRunKinds {
		if !provisioncontract.ValidRunKind(k) {
			t.Fatalf("%q is not a run kind of the contract", k)
		}
	}
}
