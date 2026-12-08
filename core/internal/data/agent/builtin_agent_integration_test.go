//go:build integration

package data

import (
	"context"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"testing"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/agent"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	"github.com/lanyulei/reborn/backend/core/migrations"
	"github.com/lanyulei/reborn/backend/kit/aicontract"

	"github.com/jackc/pgx/v5"
)

// 内置智能体的迁移文件与固定标识。用例自己重放迁移（幂等），因为同包其它用例会清空定义表。
const (
	builtinAgentsUp      = "0144_agent_builtin_agents.up.sql"
	builtinAgentsDown    = "0144_agent_builtin_agents.down.sql"
	builtinAgentAccount  = "018f3e1a-5b10-7000-8000-000000000001"
	builtinAgentUsername = "builtin_agent"
)

// builtinNamePattern 内置数据的标识：builtin_ 前缀 + 小写字母与下划线。
var builtinNamePattern = regexp.MustCompile(`^builtin_[a-z]+(_[a-z]+)*$`)

// sqlAccounts 直接读用户表的 biz.AccountSource（线上由 system 域的用户用例适配，判定口径相同：
// 不存在或已删除 = nil，status 1 = 可用）。
type sqlAccounts struct{ d *basedata.Data }

func (a sqlAccounts) Describe(ctx context.Context, id string) (*biz.AccountInfo, error) {
	var (
		info   biz.AccountInfo
		status int
	)
	err := a.d.Pool.QueryRow(ctx, `SELECT username, nickname, status, is_admin FROM "system_user" WHERE id = $1 AND delete_time IS NULL`, id).
		Scan(&info.Username, &info.Nickname, &status, &info.IsAdmin)
	if err == pgx.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	info.Enabled = status == 1
	return &info, nil
}

func applyMigration(t *testing.T, d *basedata.Data, name string) {
	t.Helper()
	sql, err := migrations.FS.ReadFile(name)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := d.Pool.Exec(context.Background(), string(sql)); err != nil {
		t.Fatalf("apply %s: %v", name, err)
	}
}

func countRows(t *testing.T, d *basedata.Data, query string, args ...any) int {
	t.Helper()
	var n int
	if err := d.Pool.QueryRow(context.Background(), query, args...).Scan(&n); err != nil {
		t.Fatalf("%s: %v", query, err)
	}
	return n
}

// 内置智能体：迁移预置 4 个停用的 builtin_ 智能体和一个不能登录、没有角色的专用账号；重复执行不重复建。
// 每个定义、每个触发器都按接口的同一套校验过一遍（校验不过或被规整改写都算失败），并核对「启用之前什么都不会跑」：
// 停用、只读、没有自动放行、只有手动触发器。回退只删没被动过的行。
func TestIntegration_BuiltinAgents(t *testing.T) {
	d := newIntegrationAgentData(t)
	ctx := context.Background()
	if _, err := d.Pool.Exec(ctx, "TRUNCATE TABLE agent_followup, agent_run, agent_trigger, agent_definition CASCADE"); err != nil {
		t.Fatalf("truncate: %v", err)
	}
	// 技能表被夹具清空了：把内置技能放回去，核对智能体引用的技能确实存在。
	applyMigration(t, d, builtinSkillsMigration)
	for range 2 {
		applyMigration(t, d, builtinAgentsUp)
	}

	// 专用账号：可用、非超管、口令列不是合法哈希（登录校验对非法串一律判不匹配）、没有任何角色。
	var (
		password string
		status   int
		isAdmin  bool
	)
	if err := d.Pool.QueryRow(ctx, `SELECT password, status, is_admin FROM "system_user" WHERE id = $1 AND username = $2 AND delete_time IS NULL`,
		builtinAgentAccount, builtinAgentUsername).Scan(&password, &status, &isAdmin); err != nil {
		t.Fatalf("built-in agent account: %v", err)
	}
	if status != 1 || isAdmin || strings.HasPrefix(password, "$") {
		t.Fatalf("account status %d admin %v password %q: must be enabled, non-admin, with an unusable password", status, isAdmin, password)
	}
	if n := countRows(t, d, "SELECT count(*) FROM system_user_role WHERE user_id = $1", builtinAgentAccount); n != 0 {
		t.Fatalf("account has %d roles, want none", n)
	}

	defs, triggers := NewDefinitionRepo(d), NewTriggerRepo(d)
	defUC, err := biz.NewDefinitionUsecase(&biz.DefinitionDeps{Repo: defs, Accounts: sqlAccounts{d}})
	if err != nil {
		t.Fatal(err)
	}
	trigUC, err := biz.NewTriggerUsecase(&biz.TriggerDeps{Repo: triggers, Runs: NewRunRepo(d), Defs: defs})
	if err != nil {
		t.Fatal(err)
	}
	skills := NewSkillRepo(d)
	enabled := true
	known, _, err := skills.List(ctx, biz.SkillFilter{Keyword: "builtin_", Enabled: &enabled}, 1, 50)
	if err != nil {
		t.Fatal(err)
	}
	skillNames := make([]string, 0, len(known))
	for _, s := range known {
		skillNames = append(skillNames, s.Name)
	}

	items, total, err := defs.List(ctx, biz.DefinitionFilter{Keyword: "builtin_"}, 1, 20)
	if err != nil || total != 4 || len(items) != 4 {
		t.Fatalf("List built-in agents = %d items, total %d, err %v", len(items), total, err)
	}
	for _, it := range items {
		before, err := defs.Get(ctx, it.ID)
		if err != nil {
			t.Fatalf("Get %s: %v", it.Name, err)
		}
		switch {
		case !builtinNamePattern.MatchString(before.Name):
			t.Errorf("%s: built-in agent names are builtin_ + letters and underscores", before.Name)
		case before.Enabled:
			t.Errorf("%s: built-in agents must be seeded disabled", before.Name)
		case before.UserID != builtinAgentAccount:
			t.Errorf("%s: user_id = %s", before.Name, before.UserID)
		case before.WritePolicy != aicontract.WritePolicyDeny || len(before.AutoTools) != 0:
			t.Errorf("%s: write_policy %q auto_tools %v, want read-only", before.Name, before.WritePolicy, before.AutoTools)
		case len(before.Tools) == 0 || !before.RestrictSkills() || len(before.Skills) == 0 || len(before.MCPServers) != 0:
			t.Errorf("%s: tools %d skills %v mcp %v: want explicit whitelists and no MCP", before.Name, len(before.Tools), before.Skills, before.MCPServers)
		case before.PostResult || before.MaxFollowups != 0 || len(before.NotifyUserIDs) != 0 || before.DailyTokenBudget <= 0:
			t.Errorf("%s: post_result %v followups %d notify %v budget %d", before.Name, before.PostResult, before.MaxFollowups, before.NotifyUserIDs, before.DailyTokenBudget)
		case strings.TrimSpace(before.Instructions) == "" || strings.Contains(before.Instructions, "**"):
			t.Errorf("%s: instructions must be non-empty and free of bold marks", before.Name)
		case before.CreateUser != "" || before.UpdateUser != "":
			t.Errorf("%s: migration rows have no create_user / update_user", before.Name)
		}
		for _, s := range before.Skills {
			if !slices.Contains(skillNames, s) {
				t.Errorf("%s: skill %q is not an enabled built-in skill", before.Name, s)
			}
		}

		// 把整份定义原样交回更新用例：走真实的规整与校验（名字格式、清单上限、策略、步数 / 时限范围、机器账号）。
		// 报错 = 接口会拒绝这份定义；行被改写 = 预置内容不是规整后的形态（如清单没排序）。
		upd := biz.DefinitionUpdate{
			Title: &before.Title, Description: &before.Description, Instructions: &before.Instructions, UserID: &before.UserID,
			Tools: &before.Tools, Skills: &before.Skills, MCPServers: &before.MCPServers, WritePolicy: &before.WritePolicy,
			MaxSteps: &before.MaxSteps, RunTimeoutSeconds: &before.RunTimeoutSeconds, DailyTokenBudget: &before.DailyTokenBudget,
			AutoTools: &before.AutoTools, NotifyUserIDs: &before.NotifyUserIDs, NotifyEvents: &before.NotifyEvents,
			MaxFollowups: &before.MaxFollowups, PostResult: &before.PostResult, StrongSteps: &before.StrongSteps,
		}
		after, err := defUC.Update(ctx, before.ID, upd)
		if err != nil {
			t.Errorf("%s: rejected by the definition validation: %v", before.Name, err)
			continue
		}
		if !reflect.DeepEqual(before, after) {
			t.Errorf("%s: validation rewrote the seeded definition:\n before %+v\n after  %+v", before.Name, before, after)
		}

		// 触发器：只有一个手动触发器（缺省提示）；同样过一遍触发器的校验。
		if len(before.Triggers) != 1 || before.Triggers[0].Kind != biz.TriggerManual || strings.TrimSpace(before.Triggers[0].Prompt) == "" {
			t.Errorf("%s: triggers = %+v, want exactly one manual trigger with a prompt", before.Name, before.Triggers)
			continue
		}
		tr := before.Triggers[0]
		got, err := trigUC.Update(ctx, tr.ID, biz.TriggerUpdate{Name: &tr.Name, Prompt: &tr.Prompt})
		if err != nil {
			t.Errorf("%s: trigger rejected by validation: %v", before.Name, err)
		} else if !got.UpdateTime.Equal(tr.UpdateTime) || got.NextTime != nil {
			t.Errorf("%s: trigger validation rewrote the seeded trigger: %+v", before.Name, got)
		}
		// 启用前手动运行也发不出去。
		if prompt, err := triggers.ManualPrompt(ctx, before.ID); err != nil || prompt != tr.Prompt {
			t.Errorf("%s: ManualPrompt = %q, %v", before.Name, prompt, err)
		}
	}
	if n := countRows(t, d, "SELECT count(*) FROM agent_trigger WHERE kind <> 'manual'"); n != 0 {
		t.Fatalf("%d automatic triggers seeded, want none", n)
	}
	if n := countRows(t, d, "SELECT count(*) FROM agent_run"); n != 0 {
		t.Fatalf("%d runs exist after seeding, want none", n)
	}

	// 回退只删没被动过的：改过标题的那个连同它的触发器、以及它绑定的账号都留下。
	edited, title := items[0], "改过的标题"
	if _, err := defUC.Update(ctx, edited.ID, biz.DefinitionUpdate{Title: &title}); err != nil {
		t.Fatal(err)
	}
	applyMigration(t, d, builtinAgentsDown)
	if n := countRows(t, d, "SELECT count(*) FROM agent_definition"); n != 1 {
		t.Fatalf("after down: %d definitions left, want only the edited one", n)
	}
	if n := countRows(t, d, "SELECT count(*) FROM agent_trigger WHERE agent_id = $1", edited.ID); n != 1 {
		t.Fatalf("after down: edited agent has %d triggers, want 1", n)
	}
	if n := countRows(t, d, `SELECT count(*) FROM "system_user" WHERE id = $1`, builtinAgentAccount); n != 1 {
		t.Fatalf("after down: account must stay while an agent still uses it")
	}
	// 再装一次不会把改过的覆盖回去，也不会重复建。
	applyMigration(t, d, builtinAgentsUp)
	if got, err := defs.Get(ctx, edited.ID); err != nil || got.Title != title {
		t.Fatalf("after re-apply: edited agent = %+v, %v", got, err)
	}
	if n := countRows(t, d, "SELECT count(*) FROM agent_definition"); n != 4 {
		t.Fatalf("after re-apply: %d definitions, want 4", n)
	}
	// 软删后同名重建的（管理员自己的版本）不会被迁移顶掉：固定 ID 还在（已删除），不再重建。
	if err := defs.SoftDelete(ctx, items[1].ID); err != nil {
		t.Fatal(err)
	}
	applyMigration(t, d, builtinAgentsUp)
	if n := countRows(t, d, "SELECT count(*) FROM agent_definition WHERE delete_time IS NULL"); n != 3 {
		t.Fatalf("after delete + re-apply: %d live definitions, want 3 (a deleted built-in agent stays deleted)", n)
	}

	// 全部清掉后回退：账号没人用了，一并删除；再装回来，库回到刚预置的状态。
	if _, err := d.Pool.Exec(ctx, "TRUNCATE TABLE agent_followup, agent_run, agent_trigger, agent_definition CASCADE"); err != nil {
		t.Fatalf("truncate: %v", err)
	}
	applyMigration(t, d, builtinAgentsDown)
	if n := countRows(t, d, `SELECT count(*) FROM "system_user" WHERE id = $1`, builtinAgentAccount); n != 0 {
		t.Fatalf("after down with no agents left: account must be removed")
	}
	applyMigration(t, d, builtinAgentsUp)
	if n := countRows(t, d, "SELECT count(*) FROM agent_definition WHERE delete_time IS NULL AND NOT enabled"); n != 4 {
		t.Fatalf("final re-apply: %d disabled definitions, want 4", n)
	}
}
