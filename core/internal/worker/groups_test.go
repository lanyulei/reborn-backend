package worker

import (
	"log/slog"
	"slices"
	"testing"

	"github.com/lanyulei/reborn/backend/core/internal/conf"

	"github.com/go-kratos/kratos/v3/transport"
)

type fakeSet struct{ n int }

func (f fakeSet) Servers() []transport.Server { return make([]transport.Server, f.n) }

// 分组选择：留空 = 全部；环境变量优先于配置；不认识的名字报错；未启用的分组一个循环都不起。
func TestGroups(t *testing.T) {
	logger := slog.New(slog.DiscardHandler)
	t.Setenv(LoopsEnv, "")
	g, err := NewGroups(&conf.Server{}, logger)
	if err != nil || !slices.Equal(g.List(), GroupNames) {
		t.Fatalf("NewGroups(empty) = %v, %v; want every group", g.List(), err)
	}
	g, err = NewGroups(&conf.Server{Loops: []string{"Incident", " knowledge "}}, logger)
	if err != nil || !slices.Equal(g.List(), []string{GroupKnowledge, GroupIncident}) {
		t.Fatalf("NewGroups(conf) = %v, %v", g.List(), err)
	}
	t.Setenv(LoopsEnv, "monitor")
	if g, err = NewGroups(&conf.Server{Loops: []string{"incident"}}, logger); err != nil || !slices.Equal(g.List(), []string{GroupMonitor}) {
		t.Fatalf("NewGroups(env over conf) = %v, %v", g.List(), err)
	}
	t.Setenv(LoopsEnv, "monitr")
	if _, err := NewGroups(&conf.Server{}, logger); err == nil {
		t.Fatal("an unknown group name must fail the startup")
	}
	t.Setenv(LoopsEnv, "")
	sel := Groups{GroupIncident: {}}
	if n := len(sel.Servers(Named{GroupIncident, fakeSet{2}}, Named{GroupMonitor, fakeSet{5}})); n != 2 {
		t.Fatalf("Servers() started %d loops, want only the enabled group's 2", n)
	}
}
