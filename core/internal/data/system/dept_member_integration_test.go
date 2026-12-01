//go:build integration

package data

import (
	"context"
	"slices"
	"testing"

	bizsystem "github.com/lanyulei/reborn/backend/core/internal/biz/system"
)

// 部门成员查询（流程引擎的部门成员规则用）：只算未删除部门里启用且未删除的用户；一个人属于多个部门只算
// 一次；含下级时取整棵子树；按 ID 排序并受条数上限约束；部门不存在或已删除返回空。
func TestIntegration_DeptMemberIDs(t *testing.T) {
	d := newIntegrationData(t)
	ctx := context.Background()
	const (
		ops, sre, dba, gone, other = "018f3e1a-0d20-7000-8000-000000000001", "018f3e1a-0d20-7000-8000-000000000002",
			"018f3e1a-0d20-7000-8000-000000000003", "018f3e1a-0d20-7000-8000-000000000004", "018f3e1a-0d20-7000-8000-000000000005"
		amy, bob, cat, off, del, eve = "018f3e1a-0a20-7000-8000-000000000001", "018f3e1a-0a20-7000-8000-000000000002",
			"018f3e1a-0a20-7000-8000-000000000003", "018f3e1a-0a20-7000-8000-000000000004", "018f3e1a-0a20-7000-8000-000000000005",
			"018f3e1a-0a20-7000-8000-000000000006"
		hash = "$argon2id$v=19$m=65536,t=3,p=4$c2FsdHNhbHRzYWx0c2FsdA$c2FsdHNhbHRzYWx0c2FsdA"
	)
	for _, q := range []string{
		`INSERT INTO "system_user" (id, username, password, nickname, status) VALUES
			('` + amy + `', 'dm_amy', '` + hash + `', 'amy', 1), ('` + bob + `', 'dm_bob', '` + hash + `', 'bob', 1),
			('` + cat + `', 'dm_cat', '` + hash + `', 'cat', 1), ('` + off + `', 'dm_off', '` + hash + `', '停用', 4),
			('` + eve + `', 'dm_eve', '` + hash + `', 'eve', 1)`,
		`INSERT INTO "system_user" (id, username, password, nickname, status, delete_time) VALUES ('` + del + `', 'dm_del', '` + hash + `', '已删除', 1, now())`,
		`INSERT INTO system_dept (id, parent_id, path, name) VALUES
			('` + ops + `', NULL, '/` + ops + `/', '运维部'),
			('` + sre + `', '` + ops + `', '/` + ops + `/` + sre + `/', 'SRE 组'),
			('` + dba + `', '` + sre + `', '/` + ops + `/` + sre + `/` + dba + `/', 'DBA 小组'),
			('` + other + `', NULL, '/` + other + `/', '研发部')`,
		`INSERT INTO system_dept (id, parent_id, path, name, delete_time) VALUES ('` + gone + `', '` + ops + `', '/` + ops + `/` + gone + `/', '已撤销的组', now())`,
		`INSERT INTO system_user_dept (id, user_id, dept_id, is_primary) VALUES
			(gen_random_uuid(), '` + amy + `', '` + ops + `', true),
			(gen_random_uuid(), '` + off + `', '` + ops + `', true),
			(gen_random_uuid(), '` + del + `', '` + ops + `', true),
			(gen_random_uuid(), '` + bob + `', '` + sre + `', true),
			(gen_random_uuid(), '` + bob + `', '` + ops + `', false),
			(gen_random_uuid(), '` + cat + `', '` + dba + `', true),
			(gen_random_uuid(), '` + eve + `', '` + gone + `', true),
			(gen_random_uuid(), '` + eve + `', '` + other + `', false)`,
	} {
		if _, err := d.Pool.Exec(ctx, q); err != nil {
			t.Fatalf("seed: %v\n%s", err, q)
		}
	}
	repo := NewDirectoryRepo(d)
	dir := bizsystem.NewDirectoryUsecase(repo, NewUserRepo(d), NewDeptRepo(d))
	for name, c := range map[string]struct {
		dept string
		sub  bool
		want []string
	}{
		"own members only":                     {ops, false, []string{amy, bob}},
		"with the whole subtree":               {ops, true, []string{amy, bob, cat}},
		"a middle department with its subtree": {sre, true, []string{bob, cat}},
		"a leaf":                               {dba, false, []string{cat}},
		"a deleted department":                 {gone, true, nil},
		"an unrelated department":              {other, true, []string{eve}},
		"a department that does not exist":     {"018f3e1a-0d20-7000-8000-00000000ffff", true, nil},
	} {
		got, err := dir.DeptMemberIDs(ctx, c.dept, c.sub)
		if err != nil || !slices.Equal(got, c.want) {
			t.Errorf("%s: DeptMemberIDs() = %v, err %v; want %v", name, got, err, c.want)
		}
	}
	// 标识大小写不敏感；不是 UUID 的按不存在处理（不报错）。
	if got, err := dir.DeptMemberIDs(ctx, "018F3E1A-0D20-7000-8000-000000000003", false); err != nil || !slices.Equal(got, []string{cat}) {
		t.Fatalf("DeptMemberIDs(upper-case id) = %v, %v", got, err)
	}
	if got, err := dir.DeptMemberIDs(ctx, "not-a-uuid", true); err != nil || len(got) != 0 {
		t.Fatalf("DeptMemberIDs(not a uuid) = %v, %v", got, err)
	}
	// 条数上限。
	if got, err := repo.ListDeptMemberIDs(ctx, ops, true, 2); err != nil || !slices.Equal(got, []string{amy, bob}) {
		t.Fatalf("ListDeptMemberIDs(limit 2) = %v, %v", got, err)
	}
}
