package service

import (
	"strings"
	"testing"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/system"
	"github.com/lanyulei/reborn/backend/core/internal/pkg/opcode"
)

// 权限目录（菜单 / 元素 → 接口）引用的每个名字都必须是注册表里可授权的 rpc：拼错的名字会让 ListPermissionCatalog
// 返回 "!/..." 的占位码，前端勾选后 SetRolePermissions 整单 400。
func TestPermissionCatalogNamesAreRegistered(t *testing.T) {
	t.Parallel()
	check := func(where, name string) {
		t.Helper()
		e, ok := opcode.Lookup(name)
		if !ok {
			t.Errorf("%s references unknown operation %q", where, name)
			return
		}
		if !e.Authorizable() {
			t.Errorf("%s references %q which is anonymous / self-service and cannot be granted", where, name)
		}
		if code := biz.OperationCode(name); strings.HasPrefix(code, "!") {
			t.Errorf("%s: OperationCode(%q) = %q", where, name, code)
		}
	}
	for _, m := range biz.Catalog() {
		for _, op := range m.DefaultOps {
			check("menu "+m.Code, op)
		}
		for _, el := range m.Elements {
			for _, op := range el.Ops {
				check("element "+el.Code, op)
			}
		}
	}
}
