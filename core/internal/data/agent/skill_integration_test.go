//go:build integration

package data

import (
	"context"
	"errors"
	"testing"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/agent"
	"github.com/lanyulei/reborn/backend/core/internal/conf"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	"github.com/lanyulei/reborn/backend/kit/dbx/dbtest"
	"github.com/lanyulei/reborn/backend/kit/kitconf"
	"github.com/lanyulei/reborn/backend/kit/operator"
)

const testOperatorID = "018f3e1a-0000-7000-8000-0000000000aa"

// newIntegrationAgentData 真实连接池并清空技能表（库名须含 test，见 kit/dbx/dbtest）。
func newIntegrationAgentData(t *testing.T) *basedata.Data {
	t.Helper()
	d, cleanup, err := basedata.NewData(&conf.Data{Database: &kitconf.Database{Source: dbtest.DSN(t)}})
	if err != nil {
		t.Fatalf("NewData() error = %v", err)
	}
	t.Cleanup(cleanup)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if _, err := d.Pool.Exec(ctx, "TRUNCATE TABLE agent_skill"); err != nil {
		t.Fatalf("truncate: %v", err)
	}
	return d
}

// 技能仓储：新建（审计列）、重名、锁行更新（版本只按标记 +1）、列表过滤、软删后不可见且名字可复用。
func TestIntegration_SkillRepo(t *testing.T) {
	d := newIntegrationAgentData(t)
	repo := NewSkillRepo(d)
	ctx := operator.WithID(context.Background(), testOperatorID)

	s := &biz.Skill{ID: "018f3e1a-0000-7000-8000-000000000001", Name: "disk_full", Title: "磁盘", Description: "d", Body: "b", Tools: []string{"A", "B"}, Enabled: true}
	if err := repo.Create(ctx, s); err != nil {
		t.Fatal(err)
	}
	if err := repo.Create(ctx, &biz.Skill{ID: "018f3e1a-0000-7000-8000-000000000002", Name: "disk_full", Title: "x", Body: "b"}); !errors.Is(err, biz.ErrSkillNameExists) {
		t.Fatalf("duplicate error = %v", err)
	}
	got, err := repo.Get(ctx, s.ID)
	if err != nil || got.Version != 1 || got.CreateUser != testOperatorID || got.Body != "b" || len(got.Tools) != 2 {
		t.Fatalf("Get = %+v, %v", got, err)
	}
	err = repo.Mutate(ctx, s.ID, func(current *biz.Skill) (*biz.SkillMutation, error) {
		next := *current
		next.Body = "b2"
		return &biz.SkillMutation{Next: &next, BumpVersion: true}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	err = repo.Mutate(ctx, s.ID, func(current *biz.Skill) (*biz.SkillMutation, error) {
		next := *current
		next.Title = "磁盘2"
		return &biz.SkillMutation{Next: &next}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	got, err = repo.Get(ctx, s.ID)
	if err != nil || got.Version != 2 || got.Body != "b2" || got.Title != "磁盘2" {
		t.Fatalf("after mutate = %+v, %v", got, err)
	}
	enabled := true
	items, total, err := repo.List(ctx, biz.SkillFilter{Keyword: "disk", Enabled: &enabled}, 1, 10)
	if err != nil || total != 1 || items[0].Body != "" || items[0].Name != "disk_full" {
		t.Fatalf("List = %+v, %d, %v", items, total, err)
	}
	if err := repo.SoftDelete(ctx, s.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.Get(ctx, s.ID); !errors.Is(err, biz.ErrSkillNotFound) {
		t.Fatalf("deleted Get error = %v", err)
	}
	if err := repo.SoftDelete(ctx, s.ID); !errors.Is(err, biz.ErrSkillNotFound) {
		t.Fatalf("double delete error = %v", err)
	}
	// 软删后名字可以复用（部分唯一索引）。
	if err := repo.Create(ctx, &biz.Skill{ID: "018f3e1a-0000-7000-8000-000000000003", Name: "disk_full", Title: "x", Body: "b"}); err != nil {
		t.Fatalf("reuse deleted name: %v", err)
	}
	if err := repo.Mutate(ctx, s.ID, func(*biz.Skill) (*biz.SkillMutation, error) { return nil, nil }); !errors.Is(err, biz.ErrSkillNotFound) {
		t.Fatalf("mutate deleted error = %v", err)
	}
}
