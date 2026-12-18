package service

import (
	"os"
	"regexp"
	"strings"
	"testing"

	v1 "github.com/lanyulei/reborn/backend/core/api/system/v1"
	biz "github.com/lanyulei/reborn/backend/core/internal/biz/system"
	"github.com/lanyulei/reborn/backend/core/internal/pkg/opcode"
)

// presetRolesMigration 预置角色的迁移（授权由权限目录生成后写成 SQL；生成脚本不入库）。
const presetRolesMigration = "../../../migrations/0143_system_preset_roles.up.sql"

// presetFollowUpMigrations 0143 之后给预置角色补授权的迁移（同样的 ('角色编码', 'menu|element|api', '码') 行格式）：
// 目录里新加了页面进页面即调用的读接口时，0143 不能改，补一个这样的迁移并登记在这里。
var presetFollowUpMigrations = []string{
	"../../../migrations/0182_system_preset_cmdb_read_ops.up.sql",
	"../../../migrations/0185_system_preset_provision.up.sql",
	"../../../migrations/0188_system_preset_provision_projects.up.sql",
	"../../../migrations/0193_system_preset_provision_state_restore.up.sql",
	"../../../migrations/0195_system_preset_provision_drift.up.sql",
	"../../../migrations/0196_system_preset_k8s_cluster_check.up.sql",
	"../../../migrations/0202_system_preset_provision_phase3.up.sql",
	"../../../migrations/0203_system_preset_provision_account_verify.up.sql",
}

var (
	// presetGrantRow 授权行：('角色编码', 'menu|element|api', '码')。
	presetGrantRow = regexp.MustCompile(`\('(builtin_[a-z_]+)', '(menu|element|api)', '([^']+)'\)`)
	// presetRoleRow 角色行：('主键', '名称', '编码', 状态, builtin)。
	presetRoleRow = regexp.MustCompile(`\('([0-9a-f-]{36})', '([^']+)', '(builtin_[a-z_]+)', (\d), (true|false)\)`)
)

// presetReadLikePosts 只读档位里允许出现的、用 POST 承载的读接口（与生成脚本的清单一致）。
var presetReadLikePosts = map[string]bool{"k8s.stream.watch_resources": true}

type presetGrant struct{ role, kind, code string }

// presetRenamedCodes 迁移 0143 之后被后续迁移改写的菜单 / 元素码（旧码 → 新码）。迁移文件不可改，
// 0143 里仍是旧码；这里按改写后的结果核对。目前只有 0147（审计页面的码归到 audit 名下）。
var presetRenamedCodes = map[string]string{
	"system.operation_log": "audit.operation_log",
	"system.login_log":     "audit.login_log",
	"cmdb.audit":           "audit.cmdb",
	"k8s.audit":            "audit.k8s",
	"k8s.audit.replay":     "audit.k8s.replay",
}

func loadPresetRoleGrants(t *testing.T) (roles map[string]bool, grants []presetGrant) {
	t.Helper()
	raw, err := os.ReadFile(presetRolesMigration)
	if err != nil {
		t.Fatalf("read migration: %v", err)
	}
	roles = map[string]bool{}
	for _, m := range presetRoleRow.FindAllStringSubmatch(string(raw), -1) {
		// builtin 列的含义是「新建用户自动绑定且不可解绑」：预置的岗位角色绝不能带这个标记。
		if m[5] != "false" {
			t.Errorf("preset role %s must not set the builtin column (it would be bound to every new user)", m[3])
		}
		if !roleCodePattern.MatchString(m[3]) {
			t.Errorf("preset role code %q does not match the role code rule", m[3])
		}
		roles[m[3]] = true
	}
	for _, m := range presetGrantRow.FindAllStringSubmatch(string(raw), -1) {
		code := m[3]
		if renamed, ok := presetRenamedCodes[code]; ok && m[2] != "api" {
			code = renamed
		}
		grants = append(grants, presetGrant{role: m[1], kind: m[2], code: code})
	}
	for _, file := range presetFollowUpMigrations {
		extra, err := os.ReadFile(file) //nolint:gosec // G304：路径来自本文件里写死的仓库内迁移清单，不是外部输入
		if err != nil {
			t.Fatalf("read migration: %v", err)
		}
		for _, m := range presetGrantRow.FindAllStringSubmatch(string(extra), -1) {
			if !roles[m[1]] {
				t.Errorf("%s grants %s to %q, which 0143 does not define", file, m[3], m[1])
			}
			grants = append(grants, presetGrant{role: m[1], kind: m[2], code: m[3]})
		}
	}
	return roles, grants
}

// roleCodePattern 与 api/system/v1/role.proto 里角色编码的校验规则一致。
var roleCodePattern = regexp.MustCompile(`^[a-z0-9_]{2,64}$`)

// 迁移 0143 引用的每个码都必须还在：菜单 / 元素码在权限目录里，接口码是注册表里可授权的权限码。
// 权限码一经发布不可改（改码 = 新权限要配迁移）；有人改了码或删了页面，这里失败，提醒同时处理预置角色。
func TestPresetRolesMigrationCodesAreRegistered(t *testing.T) {
	t.Parallel()
	roles, grants := loadPresetRoleGrants(t)
	for _, want := range []string{"builtin_viewer", "builtin_ops", "builtin_developer", "builtin_oncall"} {
		if !roles[want] {
			t.Errorf("preset role %s is missing from the migration", want)
		}
	}
	if len(roles) != 4 || len(grants) < 500 {
		t.Fatalf("parsed %d roles and %d grant rows; the migration format changed and this test no longer reads it", len(roles), len(grants))
	}
	apis := map[string]map[string]bool{}
	for _, g := range grants {
		if !roles[g.role] {
			t.Errorf("grant row for unknown role %s", g.role)
		}
		switch g.kind {
		case "menu":
			if err := biz.ValidateGrantCodes([]string{g.code}, nil); err != nil {
				t.Errorf("%s: menu %q is not in the permission catalog", g.role, g.code)
			}
		case "element":
			if err := biz.ValidateGrantCodes(nil, []string{g.code}); err != nil {
				t.Errorf("%s: element %q is not in the permission catalog", g.role, g.code)
			}
		case "api":
			e, ok := opcode.ByCode(g.code)
			if !ok || !e.Authorizable() {
				t.Errorf("%s: api %q is not an authorizable permission code in the registry", g.role, g.code)
			}
			if apis[g.role] == nil {
				apis[g.role] = map[string]bool{}
			}
			apis[g.role][g.code] = true
		}
	}

	// 每个被授予的页面，它进页面即调用的读接口都在授权里（否则页面可见却打不开）。
	menus := map[string]biz.MenuSpec{}
	for _, m := range biz.Catalog() {
		menus[m.Code] = m
	}
	for _, g := range grants {
		if g.kind != "menu" {
			continue
		}
		for _, name := range menus[g.code].DefaultOps {
			e, _ := opcode.Lookup(name)
			if presetReadOnly(e) && !apis[g.role][e.Code] {
				t.Errorf("%s: menu %s is granted but its default read operation %s is not", g.role, g.code, e.Code)
			}
		}
	}
}

// presetReadOnly 读接口：GET 或标了 read_only（或清单里的读型 POST），且响应不带明文凭据。
func presetReadOnly(e opcode.Entry) bool {
	method, _ := opcode.HTTPRoute(e.Method)
	read := method == "GET" || opcode.Flag(e.Method, v1.E_ReadOnly) || presetReadLikePosts[e.Code]
	return read && !opcode.Flag(e.Method, v1.E_SecretResponse)
}

// 权限边界：只读访客没有任何写接口与带明文凭据的接口；四个角色都碰不到账号 / 角色 / 系统配置 / 插件的管理接口。
func TestPresetRolesMigrationBoundaries(t *testing.T) {
	t.Parallel()
	_, grants := loadPresetRoleGrants(t)
	adminOnly := regexp.MustCompile(`^(system\.(user|role|config|login_log|operation_log|status)\.|plugin\.)`)
	// 业务页面要用到的两个 system 域只读接口（部门树、角色列表），不算管理接口。
	allowed := map[string]bool{"system.dept.list_depts": true, "system.role.list_roles": true}
	for _, g := range grants {
		if g.kind != "api" {
			continue
		}
		e, ok := opcode.ByCode(g.code)
		if !ok {
			continue // 另一个用例已报
		}
		if g.role == "builtin_viewer" && !presetReadOnly(e) {
			t.Errorf("builtin_viewer must be read-only but is granted %s", g.code)
		}
		if (adminOnly.MatchString(g.code) || strings.HasPrefix(g.code, "system.")) && !allowed[g.code] {
			t.Errorf("%s is granted the administration operation %s", g.role, g.code)
		}
	}
}
