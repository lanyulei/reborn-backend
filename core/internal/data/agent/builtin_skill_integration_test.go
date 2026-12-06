//go:build integration

package data

import (
	"context"
	"strings"
	"testing"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/agent"
	"github.com/lanyulei/reborn/backend/core/migrations"
)

// builtinSkillsMigration 内置技能库的迁移文件；用例自己重放它（幂等），因为同包其它用例会清空技能表。
const builtinSkillsMigration = "0123_agent_builtin_skills.up.sql"

// 内置技能库：迁移预置 6 个启用的 builtin_ 技能，重复执行不重复建；每个都带正文、建议工具、模块与结构化结论 schema，
// 仓储能按启用过滤列出并读到完整定义。
func TestIntegration_BuiltinSkills(t *testing.T) {
	d := newIntegrationAgentData(t)
	ctx := context.Background()
	sql, err := migrations.FS.ReadFile(builtinSkillsMigration)
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if _, err := d.Pool.Exec(ctx, string(sql)); err != nil {
			t.Fatalf("apply %s: %v", builtinSkillsMigration, err)
		}
	}
	repo := NewSkillRepo(d)
	enabled := true
	items, total, err := repo.List(ctx, biz.SkillFilter{Keyword: "builtin_", Enabled: &enabled}, 1, 20)
	if err != nil || total != 6 || len(items) != 6 {
		t.Fatalf("List builtin skills = %d items, total %d, err %v", len(items), total, err)
	}
	for _, it := range items {
		got, err := repo.Get(ctx, it.ID)
		if err != nil {
			t.Fatalf("Get %s: %v", it.Name, err)
		}
		switch {
		case !strings.HasPrefix(got.Name, "builtin_"):
			t.Errorf("%s: builtin skills must carry the builtin_ prefix", got.Name)
		case got.Source != biz.SkillSourceManual:
			t.Errorf("%s: source = %q", got.Name, got.Source)
		case got.Version != 1 || !got.Enabled:
			t.Errorf("%s: version %d enabled %v", got.Name, got.Version, got.Enabled)
		case !strings.Contains(got.Body, "## 步骤") || !strings.Contains(got.Body, "## 不要做的事"):
			t.Errorf("%s: body must contain the 步骤 and 不要做的事 sections", got.Name)
		case len(got.Tools) == 0 || len(got.Modules) == 0 || len(got.OutputSchema) == 0:
			t.Errorf("%s: tools %d modules %d schema %d bytes", got.Name, len(got.Tools), len(got.Modules), len(got.OutputSchema))
		case got.CreateUser != "":
			t.Errorf("%s: migration rows have no create_user, got %q", got.Name, got.CreateUser)
		}
		for _, tool := range got.Tools {
			if !strings.Contains(tool, "Service_") {
				t.Errorf("%s: tool %q is not a <Service>_<Method> name", got.Name, tool)
			}
		}
	}
}
