package biz

import (
	"context"
	"errors"
	"testing"

	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
)

// memMaskRules 内存里的脱敏规则仓储（物理删除；内置规则在语句里拦住）。
type memMaskRules struct {
	MaskRuleRepo
	rows map[string]*MaskRule
}

func (m *memMaskRules) Count(context.Context) (int64, error) { return int64(len(m.rows)), nil }

func (m *memMaskRules) Get(_ context.Context, id string) (*MaskRule, error) {
	r, ok := m.rows[id]
	if !ok {
		return nil, ErrNotFound
	}
	cp := *r
	return &cp, nil
}

func (m *memMaskRules) Create(_ context.Context, rule *MaskRule, _ string) error {
	if m.rows == nil {
		m.rows = map[string]*MaskRule{}
	}
	cp := *rule
	cp.Version = 1
	m.rows[rule.ID] = &cp
	return nil
}

func (m *memMaskRules) Update(_ context.Context, rule *MaskRule, _ string) error {
	cur, ok := m.rows[rule.ID]
	if !ok {
		return ErrNotFound
	}
	if cur.Version != rule.Version {
		return ErrVersionConflict
	}
	cp := *rule
	cp.Builtin, cp.Version = cur.Builtin, cur.Version+1
	m.rows[rule.ID] = &cp
	return nil
}

func (m *memMaskRules) Delete(_ context.Context, id string) error {
	if r, ok := m.rows[id]; !ok || r.Builtin {
		return ErrNotFound
	}
	delete(m.rows, id)
	return nil
}

func maskTestRule(name string) *MaskRule {
	return &MaskRule{MaskRule: tc.MaskRule{Name: name, Pattern: `\d{11}`, Mode: tc.MaskModeReplace, Enabled: true}}
}

// 脱敏规则用例：内置规则只有启用状态可改、不可删；自定义规则作用的数据源须存在；总数不超过 tc.MaxMaskRules；
// 编辑恒做乐观锁校验。
func TestMaskUsecase(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	caller := Caller{UserID: gwUser}
	repo := &memMaskRules{rows: map[string]*MaskRule{
		"builtin": {MaskRule: tc.MaskRule{ID: "builtin", Name: "JWT", Pattern: `eyJ[A-Za-z0-9_-]+`, Mode: tc.MaskModeReplace, Enabled: true}, Builtin: true, Version: 1},
	}}
	uc := NewMaskUsecase(repo, ruleTestDir{}, ruleTestDatasources{ds: ruleTestDatasource()}, nil)

	// 内置规则：传什么内容都不生效，只有 enabled 跟着变；删除是 400。
	toggled, err := uc.Update(ctx, caller, &MaskRule{MaskRule: tc.MaskRule{ID: "builtin", Name: "renamed", Pattern: `x+`, Mode: tc.MaskModeKeep, KeepHead: 2, Enabled: false}, Version: 1})
	if err != nil {
		t.Fatalf("toggle builtin: %v", err)
	}
	if toggled.Enabled || toggled.Name != "JWT" || toggled.Pattern != `eyJ[A-Za-z0-9_-]+` || toggled.Mode != tc.MaskModeReplace || !toggled.Builtin || toggled.Version != 2 {
		t.Fatalf("builtin rule content must stay: %+v", toggled)
	}
	if err := uc.Delete(ctx, caller, "builtin"); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("delete builtin: err = %v, want ErrInvalidArgument", err)
	}
	if _, ok := repo.rows["builtin"]; !ok {
		t.Fatal("builtin rule was deleted")
	}

	// 自定义规则：作用的数据源不存在是 400，存在的放行；新建恒为非内置。
	missing := maskTestRule("phone")
	missing.DatasourceIDs = []string{"0198a2b0-0000-7000-8000-00000000d999"}
	if _, err := uc.Create(ctx, caller, missing); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("unknown datasource: err = %v, want ErrInvalidArgument", err)
	}
	custom := maskTestRule("phone")
	custom.DatasourceIDs, custom.Builtin = []string{ruleTestDS}, true
	created, err := uc.Create(ctx, caller, custom)
	if err != nil || created.Builtin || created.Version != 1 || len(created.DatasourceIDs) != 1 {
		t.Fatalf("create: %+v %v", created, err)
	}
	// 编辑：乐观锁；数据源同样校验；内容替换生效。
	edit := maskTestRule("phone-2")
	edit.ID, edit.Version, edit.DatasourceIDs = created.ID, 0, []string{"0198a2b0-0000-7000-8000-00000000d999"}
	if _, err := uc.Update(ctx, caller, edit); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("edit with unknown datasource: err = %v, want ErrInvalidArgument", err)
	}
	edit.DatasourceIDs = nil
	if _, err := uc.Update(ctx, caller, edit); !errors.Is(err, ErrVersionConflict) {
		t.Fatalf("stale version: err = %v, want ErrVersionConflict", err)
	}
	edit.Version = 1
	updated, err := uc.Update(ctx, caller, edit)
	if err != nil || updated.Name != "phone-2" || updated.Version != 2 || updated.Builtin || len(updated.DatasourceIDs) != 0 {
		t.Fatalf("update: %+v %v", updated, err)
	}
	if err := uc.Delete(ctx, caller, created.ID); err != nil {
		t.Fatalf("delete custom: %v", err)
	}
	if err := uc.Delete(ctx, caller, created.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("delete twice: err = %v, want ErrNotFound", err)
	}

	// 总数上限：内置的也算在内。
	for i := len(repo.rows); i < tc.MaxMaskRules; i++ {
		repo.rows[string(rune('a'+i%26))+string(rune('a'+i/26))] = &MaskRule{MaskRule: tc.MaskRule{Name: "r"}, Version: 1}
	}
	if _, err := uc.Create(ctx, caller, maskTestRule("one-too-many")); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("over the cap: err = %v, want ErrInvalidArgument", err)
	}
}
