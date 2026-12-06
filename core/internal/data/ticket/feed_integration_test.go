//go:build integration

package data

import (
	"context"
	"testing"
	"time"

	"github.com/lanyulei/reborn/backend/core/internal/conf"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	"github.com/lanyulei/reborn/backend/kit/dbx/dbtest"
	"github.com/lanyulei/reborn/backend/kit/kitconf"
)

// 新建工单的键集翻页：(提单时间, ID) 严格在游标之后，按该序升序、限量；游标 ID 为空取该时刻起的全部。
func TestIntegration_TicketCreatedAfter(t *testing.T) {
	d, cleanup, err := basedata.NewData(&conf.Data{Database: &kitconf.Database{Source: dbtest.DSN(t)}})
	if err != nil {
		t.Fatalf("NewData() error = %v", err)
	}
	t.Cleanup(cleanup)
	ctx := context.Background()
	repo := NewTicketRepo(d)
	// 查询本身合法、空表返回空：种子数据依赖模板与流程，这里用一个遥远的将来做游标只验证语义的两端。
	future := time.Now().Add(100 * 365 * 24 * time.Hour)
	items, err := repo.CreatedAfter(ctx, future, "", 10)
	if err != nil || len(items) != 0 {
		t.Fatalf("after the far future = %d items, %v", len(items), err)
	}
	all, err := repo.CreatedAfter(ctx, time.Unix(0, 0), "", 5)
	if err != nil || len(all) > 5 {
		t.Fatalf("from the epoch = %d items, %v", len(all), err)
	}
	for i := 1; i < len(all); i++ {
		prev, cur := all[i-1], all[i]
		if cur.CreateTime.Before(prev.CreateTime) || (cur.CreateTime.Equal(prev.CreateTime) && cur.ID <= prev.ID) {
			t.Fatalf("items must be ordered by (create_time, id): %v %s then %v %s", prev.CreateTime, prev.ID, cur.CreateTime, cur.ID)
		}
	}
	if len(all) > 0 {
		rest, err := repo.CreatedAfter(ctx, all[0].CreateTime, all[0].ID, 5)
		if err != nil {
			t.Fatal(err)
		}
		for _, it := range rest {
			if it.ID == all[0].ID {
				t.Fatal("the cursor row itself must be excluded")
			}
		}
	}
}
