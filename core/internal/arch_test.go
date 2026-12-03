package internal

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// maxSourceLines 单个手写源文件的行数上限。超过的文件要按功能块拆开（同包、纯移动），
// 不要把上限调高：2026-12 整理时 14 个文件超过 1000 行，读与改都要先翻很久。
const maxSourceLines = 1200

// oversizedAllow 暂时豁免的文件（相对 internal/ 的路径）。只减不增。
var oversizedAllow = map[string]bool{}

// TestNoOversizedSourceFiles 手写的非测试源文件不得超过 maxSourceLines 行（生成的代码不算）。
func TestNoOversizedSourceFiles(t *testing.T) {
	t.Parallel()
	var bad []string
	err := filepath.WalkDir(".", func(path string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") ||
			strings.HasSuffix(path, ".pb.go") || strings.HasSuffix(path, "_gen.go") || oversizedAllow[filepath.ToSlash(path)] {
			return err
		}
		raw, err := os.ReadFile(path) //nolint:gosec // 测试只读仓库内由 WalkDir 枚举出的源文件
		if err != nil {
			return err
		}
		if n := strings.Count(string(raw), "\n"); n > maxSourceLines {
			bad = append(bad, path+" ("+itoa(n)+" lines)")
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(bad) > 0 {
		t.Fatalf("source files over %d lines (split them by section, same package):\n  %s", maxSourceLines, strings.Join(bad, "\n  "))
	}
}

// sharedDomains 基础设施性质的业务域：任何域都可以直接依赖（通知写入、附件）。
var sharedDomains = map[string]bool{"notify": true, "file": true}

// allowedDomainImports 既有的域间直接依赖（消费域 → 提供域）。只减不增：新的跨域需求走顶层 biz
// 组合根里的窄接口与适配器（见 AGENTS.md），不要让两个域直接 import。
var allowedDomainImports = map[string][]string{
	// AI 网关域只依赖 system（操作码换算；令牌 / 授权 / 账号经窄接口由组合根适配）。
	"aiplane": {"system"},
	"ticket":  {"workflow"},
}

// TestBizDomainsStayIndependent internal/biz/<域> 之间不得互相 import（共享域与白名单除外）。
// 域之间越缠越紧，core 就越拆不动、改一个域越容易牵动别的域。
func TestBizDomainsStayIndependent(t *testing.T) {
	t.Parallel()
	const prefix = "github.com/lanyulei/reborn/backend/core/internal/biz/"
	domains, err := os.ReadDir("biz")
	if err != nil {
		t.Fatal(err)
	}
	fset := token.NewFileSet()
	var bad []string
	for _, d := range domains {
		if !d.IsDir() {
			continue
		}
		files, _ := filepath.Glob(filepath.Join("biz", d.Name(), "*.go"))
		for _, f := range files {
			if strings.HasSuffix(f, "_test.go") {
				continue
			}
			af, err := parser.ParseFile(fset, f, nil, parser.ImportsOnly)
			if err != nil {
				t.Fatal(err)
			}
			for _, imp := range af.Imports {
				path := strings.Trim(imp.Path.Value, `"`)
				if !strings.HasPrefix(path, prefix) {
					continue
				}
				target := strings.SplitN(strings.TrimPrefix(path, prefix), "/", 2)[0]
				if target == d.Name() || sharedDomains[target] || slices.Contains(allowedDomainImports[d.Name()], target) {
					continue
				}
				bad = append(bad, f+" imports biz/"+target)
			}
		}
	}
	if len(bad) > 0 {
		t.Fatalf("business domains must not import each other directly:\n  %s", strings.Join(bad, "\n  "))
	}
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var b []byte
	for ; n > 0; n /= 10 {
		b = append([]byte{byte('0' + n%10)}, b...)
	}
	return string(b)
}

// maxCtorParams 构造函数（New* / Provide*）的参数个数上限。超过的改收依赖结构体（见 AGENTS.md 第 15 节与
// internal/pkg/deps）：加依赖只加字段，签名与各处调用不动。
const maxCtorParams = 6

// TestConstructorsTakeDepsStructs 业务层的构造函数参数不得超过 maxCtorParams 个。
func TestConstructorsTakeDepsStructs(t *testing.T) {
	t.Parallel()
	fset := token.NewFileSet()
	var bad []string
	err := filepath.WalkDir("biz", func(path string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return err
		}
		af, err := parser.ParseFile(fset, path, nil, 0)
		if err != nil {
			return err
		}
		for _, decl := range af.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok || fn.Recv != nil || (!strings.HasPrefix(fn.Name.Name, "New") && !strings.HasPrefix(fn.Name.Name, "Provide")) {
				continue
			}
			n := 0
			for _, p := range fn.Type.Params.List {
				n += max(len(p.Names), 1)
			}
			if n > maxCtorParams {
				bad = append(bad, path+": "+fn.Name.Name+" ("+itoa(n)+" params)")
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(bad) > 0 {
		t.Fatalf("constructors with more than %d parameters (take a Deps struct instead):\n  %s", maxCtorParams, strings.Join(bad, "\n  "))
	}
}
