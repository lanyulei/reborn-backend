package biz

import (
	"bytes"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	bizaudit "github.com/lanyulei/reborn/backend/core/internal/biz/audit"
)

// 模块清单本身合法：模块码不重复（NewEventUsecase 会核对）。
func TestAuditModulesAreValid(t *testing.T) {
	t.Parallel()
	uc, err := bizaudit.NewEventUsecase(nil, NewAuditModules())
	if err != nil {
		t.Fatalf("audit modules: %v", err)
	}
	if len(uc.Modules()) != len(NewAuditModules()) {
		t.Fatalf("modules = %d, want %d", len(uc.Modules()), len(NewAuditModules()))
	}
}

// 每个声明了模块（auditevent.MustModule）的 biz 包都要登记进 NewAuditModules：漏登记的模块照样能写记录，
// 但审计中心的筛选项里没有它、对象类型与动作也只能显示成码。
func TestAuditModulesCoverDeclarations(t *testing.T) {
	t.Parallel()
	registry, err := os.ReadFile("audit_modules.go")
	if err != nil {
		t.Fatalf("read audit_modules.go: %v", err)
	}
	declared := 0
	err = filepath.WalkDir(".", func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return err
		}
		raw, err := os.ReadFile(path) //nolint:gosec // 测试只读仓库内由 WalkDir 枚举出的源文件
		if err != nil {
			return err
		}
		n := bytes.Count(raw, []byte("auditevent.MustModule("))
		if n == 0 {
			return nil
		}
		if n > 1 {
			t.Errorf("%s declares %d audit modules; one package declares one module", path, n)
		}
		declared += n
		pkg := filepath.Base(filepath.Dir(path))
		if !bytes.Contains(registry, []byte("biz"+pkg+".AuditModule()")) {
			t.Errorf("%s declares an audit module but biz%s.AuditModule() is not listed in NewAuditModules", path, pkg)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("walk biz: %v", err)
	}
	if declared != len(NewAuditModules()) {
		t.Fatalf("%d audit modules declared under internal/biz, %d listed in NewAuditModules", declared, len(NewAuditModules()))
	}
}
