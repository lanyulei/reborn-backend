package service

import (
	"regexp"
	"testing"

	"github.com/lanyulei/reborn/backend/core/migrations"
)

// builtinAgentsMigration 内置智能体的迁移（工具白名单写在 tools 列的 JSON 数组里）。
const builtinAgentsMigration = "0144_agent_builtin_agents.up.sql"

// builtinToolName 迁移原文里的工具名：JSON 字符串形式的 <Service>_<Method>。
var builtinToolName = regexp.MustCompile(`"([A-Z][A-Za-z0-9]*Service_[A-Za-z0-9]+)"`)

// 内置智能体白名单里的每个工具都在工具目录里（接口改名 / 下线 / 被标成不作为工具时这里先报错，而不是等到
// 管理员保存定义时才被拒绝），并且都是读工具——内置智能体是只读的，白名单里不该混进写接口。
func TestBuiltinAgents_ToolsAreReadToolsInCatalog(t *testing.T) {
	raw, err := migrations.FS.ReadFile(builtinAgentsMigration)
	if err != nil {
		t.Fatal(err)
	}
	catalog, err := NewToolCatalog()
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	for _, m := range builtinToolName.FindAllStringSubmatch(string(raw), -1) {
		name := m[1]
		if seen[name] {
			continue
		}
		seen[name] = true
		spec := catalog.Find(name)
		switch {
		case spec == nil:
			t.Errorf("tool %q is not in the tool catalog", name)
		case spec.Write:
			t.Errorf("tool %q is a write tool; built-in agents are read-only", name)
		}
	}
	if len(seen) < 20 {
		t.Fatalf("found only %d tool names in %s: the migration layout changed, update this test", len(seen), builtinAgentsMigration)
	}
}
