package events

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// eventsImportPath 本包的 import 路径。
const eventsImportPath = "github.com/lanyulei/reborn/backend/core/internal/biz/notify/events"

// coreRoot core 模块根目录（相对本包）。
const coreRoot = "../../../.."

// rawAdapterAllow 允许调用 Raw / RawJSON 的文件（相对 core 根目录）：只有「载荷本身就是任意的」入口。
// 只减不增：业务事件一律在本包定义载荷 struct。
var rawAdapterAllow = map[string]bool{
	// 容器平台发件箱转发：内容体由数据面按 kit/k8scontract 的结构写入，core 原样转发。
	"internal/biz/k8s/dispatch.go": true,
}

// rawAdapterTestDirs 这些目录下的测试文件可以用 Raw / RawJSON（NotificationWriter 自身的校验 / 去重 / 租户隔离用例）。
var rawAdapterTestDirs = []string{"internal/biz/notify/", "internal/data/notify/"}

// TestRawAdaptersOnlyInAllowedFiles 全仓 Raw / RawJSON 的调用点只能出现在白名单里。
func TestRawAdaptersOnlyInAllowedFiles(t *testing.T) {
	t.Parallel()
	fset := token.NewFileSet()
	var bad []string
	checked := 0
	err := filepath.WalkDir(coreRoot, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if name := d.Name(); name == "node_modules" || name == ".git" || name == "frontend" {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(path, ".go") {
			return nil
		}
		af, err := parser.ParseFile(fset, path, nil, 0)
		if err != nil {
			return err
		}
		local := ""
		for _, imp := range af.Imports {
			if strings.Trim(imp.Path.Value, `"`) != eventsImportPath {
				continue
			}
			local = "events"
			if imp.Name != nil {
				local = imp.Name.Name
			}
		}
		if local == "" || local == "." || local == "_" {
			return nil
		}
		rel, _ := filepath.Rel(coreRoot, path)
		rel = filepath.ToSlash(rel)
		ast.Inspect(af, func(n ast.Node) bool {
			call, ok := n.(*ast.CallExpr)
			if !ok {
				return true
			}
			sel, ok := call.Fun.(*ast.SelectorExpr)
			if !ok || (sel.Sel.Name != "Raw" && sel.Sel.Name != "RawJSON") {
				return true
			}
			if id, ok := sel.X.(*ast.Ident); !ok || id.Name != local {
				return true
			}
			checked++
			if !rawAdapterAllowed(rel) {
				bad = append(bad, rel+": "+local+"."+sel.Sel.Name)
			}
			return true
		})
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if checked == 0 {
		t.Fatal("expected to find at least one Raw/RawJSON call (k8s dispatch)")
	}
	if len(bad) > 0 {
		t.Fatalf("events.Raw / events.RawJSON may only be used by the allow-listed entry points; define a payload struct in biz/notify/events instead:\n  %s",
			strings.Join(bad, "\n  "))
	}
}

func rawAdapterAllowed(rel string) bool {
	if rawAdapterAllow[rel] {
		return true
	}
	if !strings.HasSuffix(rel, "_test.go") {
		return false
	}
	for _, dir := range rawAdapterTestDirs {
		if strings.HasPrefix(rel, dir) {
			return true
		}
	}
	return false
}

// TestNoRawMapPayloadsLeft 本包之外不再有 NotifyEvent 入参用 json.Marshal(map[string]any{...}) 拼载荷的写法
// （编译期已由 Notice.Payload 的类型把关；这里只确认 Notice 的 Payload 字段类型没有被放宽回 []byte / map）。
func TestNoRawMapPayloadsLeft(t *testing.T) {
	t.Parallel()
	raw, err := os.ReadFile(filepath.Join(coreRoot, "internal", "biz", "notify", "notification.go"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(raw), "Payload events.Payload") {
		t.Fatal("biznotify.Notice.Payload must stay typed as events.Payload")
	}
}
