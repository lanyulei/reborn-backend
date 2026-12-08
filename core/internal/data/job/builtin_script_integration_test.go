//go:build integration

package data

import (
	"context"
	"strings"
	"testing"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/job"
	"github.com/lanyulei/reborn/backend/core/migrations"
)

// 内置脚本的迁移文件。用例自己重放（幂等），因为夹具会清空脚本表。
const (
	builtinScriptsUp   = "0145_job_builtin_scripts.up.sql"
	builtinScriptsDown = "0145_job_builtin_scripts.down.sql"
)

// noNames 不解析显示名的 biz.Directory（迁移预置的行没有修改人）。
type noNames struct{}

func (noNames) UserNames(context.Context, []string) (map[string]string, error) {
	return map[string]string{}, nil
}

func (e *env) applyMigration(name string) {
	e.t.Helper()
	sql, err := migrations.FS.ReadFile(name)
	if err != nil {
		e.t.Fatal(err)
	}
	if _, err := e.pool.Exec(context.Background(), string(sql)); err != nil {
		e.t.Fatalf("apply %s: %v", name, err)
	}
}

func (e *env) liveScripts() int {
	e.t.Helper()
	var n int
	if err := e.pool.QueryRow(context.Background(), "SELECT count(*) FROM job_script WHERE delete_time IS NULL").Scan(&n); err != nil {
		e.t.Fatal(err)
	}
	return n
}

// 内置脚本：迁移预置 7 个 builtin_ 脚本，重复执行不重复建；脚本库用例能列出并读到完整内容（正文的校验、
// 只读性与高危规则核对在 biz 层的 TestBuiltinScripts_*）。改过的、删掉的不会被再次预置覆盖；回退只删没被动过的。
func TestIntegration_BuiltinScripts(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	for range 2 {
		e.applyMigration(builtinScriptsUp)
	}
	uc := biz.NewScriptUsecase(e.scripts, noNames{})
	items, total, err := uc.List(ctx, biz.ScriptFilter{Keyword: "builtin_"}, 1, 20)
	if err != nil || total != 7 || len(items) != 7 {
		t.Fatalf("List built-in scripts = %d items, total %d, err %v", len(items), total, err)
	}
	for _, it := range items {
		got, err := uc.Get(ctx, it.ID)
		if err != nil {
			t.Fatalf("Get %s: %v", it.Name, err)
		}
		switch {
		case !strings.HasPrefix(got.Name, "builtin_"):
			t.Errorf("%s: built-in scripts must carry the builtin_ prefix", got.Name)
		case got.Interpreter != "bash" || got.Version != 1:
			t.Errorf("%s: interpreter %q version %d", got.Name, got.Interpreter, got.Version)
		case !strings.HasPrefix(got.Content, "#!/bin/bash\n") || int(got.Size) != len(got.Content):
			t.Errorf("%s: content %d bytes, size %d", got.Name, len(got.Content), got.Size)
		case got.Description == "" || got.UpdateUser != "":
			t.Errorf("%s: description %q update_user %q", got.Name, got.Description, got.UpdateUser)
		}
	}

	// 管理员改过一个、删掉一个：回退只删剩下 5 个没动过的；再次预置不覆盖改过的，也不把删掉的建回来。
	edited, err := uc.Get(ctx, items[0].ID)
	if err != nil {
		t.Fatal(err)
	}
	edited.Description = "改过的说明"
	if _, err := uc.Update(ctx, "", edited, edited.Version); err != nil {
		t.Fatal(err)
	}
	if err := uc.Delete(ctx, "", items[1].ID); err != nil {
		t.Fatal(err)
	}
	e.applyMigration(builtinScriptsDown)
	if n := e.liveScripts(); n != 1 {
		t.Fatalf("after down: %d live scripts, want only the edited one", n)
	}
	e.applyMigration(builtinScriptsUp)
	if n := e.liveScripts(); n != 6 {
		t.Fatalf("after re-apply: %d live scripts, want 6 (the deleted one stays deleted)", n)
	}
	if got, err := uc.Get(ctx, edited.ID); err != nil || got.Description != "改过的说明" || got.Version != 2 {
		t.Fatalf("after re-apply: edited script = %+v, %v", got, err)
	}
	// 用户自建了同名脚本时不预置（按名字让位）。
	if _, err := e.pool.Exec(ctx, "TRUNCATE TABLE job_script"); err != nil {
		t.Fatal(err)
	}
	if _, err := uc.Create(ctx, "", &biz.Script{Name: "builtin_disk_usage", Interpreter: "sh", Content: "df -h\n"}); err != nil {
		t.Fatal(err)
	}
	e.applyMigration(builtinScriptsUp)
	if n := e.liveScripts(); n != 7 {
		t.Fatalf("with a user-made namesake: %d live scripts, want 7", n)
	}
	var interpreter string
	if err := e.pool.QueryRow(ctx, "SELECT interpreter FROM job_script WHERE name = 'builtin_disk_usage' AND delete_time IS NULL").Scan(&interpreter); err != nil || interpreter != "sh" {
		t.Fatalf("user-made namesake was replaced: interpreter %q, %v", interpreter, err)
	}
	// 回退不碰用户自建的同名脚本。
	e.applyMigration(builtinScriptsDown)
	if n := e.liveScripts(); n != 1 {
		t.Fatalf("after down with a user-made namesake: %d live scripts, want 1", n)
	}
	// 收尾：把测试库放回刚预置的状态（不留下上面那个自建的同名脚本）。
	if _, err := e.pool.Exec(ctx, "TRUNCATE TABLE job_script"); err != nil {
		t.Fatal(err)
	}
	e.applyMigration(builtinScriptsUp)
	if n := e.liveScripts(); n != 7 {
		t.Fatalf("final re-apply: %d live scripts, want 7", n)
	}
}
