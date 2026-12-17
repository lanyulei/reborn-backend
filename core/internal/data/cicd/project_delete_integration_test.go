//go:build integration

package data

import (
	"context"
	"errors"
	"testing"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cicd"
	"github.com/lanyulei/reborn/backend/core/internal/conf"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	"github.com/lanyulei/reborn/backend/kit/dbx/dbtest"
	"github.com/lanyulei/reborn/backend/kit/idgen"
	"github.com/lanyulei/reborn/backend/kit/kitconf"
	"github.com/lanyulei/reborn/backend/kit/txrun"
)

// fakeUsage 别的域在本项目下的占用（如资源编排的资源栈）的桩：报 inUse 个，并记下调用时 ctx 是否带着
// 删除事务的句柄；callErr 非空时报错。
type fakeUsage struct {
	inUse    int64
	callErr  error
	calledIn bool
}

func (f *fakeUsage) CountInProject(ctx context.Context, _ string) (int64, error) {
	f.calledIn = txrun.FromContext(ctx) != nil
	if f.callErr != nil {
		return 0, f.callErr
	}
	return f.inUse, nil
}

// 删除交付项目：别的域在本项目下还有占用时拒绝、项目原样保留；没有占用才软删。占用检查在删除事务里跑
// （ctx 带着事务句柄），检查出错时同样不删。
func TestIntegration_ProjectDeleteChecksExternalUsage(t *testing.T) {
	d, cleanup, err := basedata.NewData(&conf.Data{Database: &kitconf.Database{Source: dbtest.DSN(t)}})
	if err != nil {
		t.Fatalf("NewData() error = %v", err)
	}
	t.Cleanup(cleanup)
	ctx := context.Background()
	actor := "018f3e1a-0f00-7000-8000-0000000000c1"
	suffix, err := idgen.NewID()
	if err != nil {
		t.Fatal(err)
	}
	var ids []string
	clear := func() {
		for _, id := range ids {
			if _, err := d.Pool.Exec(ctx, "DELETE FROM cicd_project WHERE id = $1", id); err != nil {
				t.Errorf("cleanup: %v", err)
			}
		}
	}
	clear()
	t.Cleanup(clear)
	repo := NewProjectRepo(d)
	newProject := func(name string) *biz.Project {
		id, err := idgen.NewID()
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id)
		p := &biz.Project{
			ID: id, Name: "it-" + name + "-" + suffix, Code: "it-" + name + "-" + suffix[:8],
			MaxConcurrent: 1, RetentionDays: 1, RetentionDaysMR: 1,
		}
		if err := repo.Create(ctx, p, actor); err != nil {
			t.Fatalf("create project %s: %v", name, err)
		}
		return p
	}
	deleted := func(id string) bool {
		var gone bool
		if err := d.Pool.QueryRow(ctx, "SELECT delete_time IS NOT NULL FROM cicd_project WHERE id = $1", id).Scan(&gone); err != nil {
			t.Fatalf("query project: %v", err)
		}
		return gone
	}

	used := newProject("used")
	inUse := &fakeUsage{inUse: 2}
	if err := repo.Delete(ctx, used.ID, actor, inUse); !errors.Is(err, biz.ErrProjectInUse) || deleted(used.ID) {
		t.Fatalf("delete with external usage: err = %v, deleted = %v, want ErrProjectInUse and kept", err, deleted(used.ID))
	}
	if !inUse.calledIn {
		t.Error("the external usage check must run inside the delete transaction")
	}

	broken := newProject("broken")
	if err := repo.Delete(ctx, broken.ID, actor, &fakeUsage{callErr: errors.New("usage check unavailable")}); err == nil || deleted(broken.ID) {
		t.Fatalf("delete with a failing usage check: err = %v, deleted = %v, want an error and kept", err, deleted(broken.ID))
	}

	free := newProject("free")
	if err := repo.Delete(ctx, free.ID, actor, &fakeUsage{}); err != nil || !deleted(free.ID) {
		t.Fatalf("delete without external usage: err = %v, deleted = %v", err, deleted(free.ID))
	}
	// 归属项目时加的共享锁：已删除的项目按不存在返回，没删除的能锁上（锁随事务结束释放）。
	tx, err := d.Pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	locked := newProject("locked")
	if err := repo.LockAlive(ctx, basedata.TxOf(tx), locked.ID); err != nil {
		t.Fatalf("LockAlive on an existing project: %v", err)
	}
	if err := repo.LockAlive(ctx, basedata.TxOf(tx), free.ID); !errors.Is(err, biz.ErrProjectNotFound) {
		t.Fatalf("LockAlive on a deleted project: %v, want ErrProjectNotFound", err)
	}
}
