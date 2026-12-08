//go:build integration

package statusfacts

import (
	"context"
	"slices"
	"testing"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/system"
	"github.com/lanyulei/reborn/backend/core/internal/conf"
	"github.com/lanyulei/reborn/backend/core/internal/data"
	datacmdb "github.com/lanyulei/reborn/backend/core/internal/data/cmdb"
	datak8s "github.com/lanyulei/reborn/backend/core/internal/data/k8s"
	dataknowledge "github.com/lanyulei/reborn/backend/core/internal/data/knowledge"
	datamonitor "github.com/lanyulei/reborn/backend/core/internal/data/monitor"
	datanotify "github.com/lanyulei/reborn/backend/core/internal/data/notify"
	dataoncall "github.com/lanyulei/reborn/backend/core/internal/data/oncall"
	datasystem "github.com/lanyulei/reborn/backend/core/internal/data/system"
	"github.com/lanyulei/reborn/backend/kit/dbx/dbtest"
	"github.com/lanyulei/reborn/backend/kit/kitconf"
)

// 状态页的每条事实都对着真实的表结构跑得通（表名 / 列名 / 参数类型写错在这里失败，而不是上线后静默变成
// 「未知」），并且用例层约定的键一个不少、一个不多。只读（不清表），可以与别的包并行跑在同一个库上。
// 前提：测试库已应用全部迁移。
func TestIntegration_StatusFacts(t *testing.T) {
	d, cleanup, err := data.NewData(&conf.Data{Database: &kitconf.Database{Source: dbtest.DSN(t)}})
	if err != nil {
		t.Fatalf("NewData() error = %v", err)
	}
	t.Cleanup(cleanup)
	repo, err := data.NewStatusFactsRepo(d, Collect(Deps{
		System:    datasystem.NewStatusFacts(),
		Notify:    datanotify.NewStatusFacts(),
		Monitor:   datamonitor.NewStatusFacts(),
		K8s:       datak8s.NewStatusFacts(),
		Cmdb:      datacmdb.NewStatusFacts(),
		Oncall:    dataoncall.NewStatusFacts(),
		Knowledge: dataknowledge.NewStatusFacts(),
	}))
	if err != nil {
		t.Fatalf("NewStatusFactsRepo() error = %v", err)
	}
	want := biz.StatusFactKeys()
	slices.Sort(want)
	got := repo.Keys()
	slices.Sort(got)
	if !slices.Equal(got, want) {
		t.Fatalf("registered fact keys = %v, want exactly biz.StatusFactKeys() = %v", got, want)
	}
	facts, err := repo.StatusFacts(context.Background())
	if err != nil {
		t.Fatalf("StatusFacts() error = %v", err)
	}
	for _, key := range want {
		if _, ok := facts[key]; !ok {
			t.Errorf("StatusFacts() has no value for %q", key)
		}
	}
}
