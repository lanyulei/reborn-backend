package biz

import (
	"context"
	"testing"

	"github.com/lanyulei/reborn/backend/core/internal/conf"
)

// newSelfMonitor 构造被测用例；url 为空串表示未配置。
func newSelfMonitor(t *testing.T, url string) *SelfMonitorUsecase {
	t.Helper()
	uc, err := NewSelfMonitorUsecase(newStubDatasourceRepo(), &conf.Monitor{SelfDatasourceUrl: url})
	if err != nil {
		t.Fatalf("NewSelfMonitorUsecase: %v", err)
	}
	return uc
}

func TestSelfMonitorUnconfigured(t *testing.T) {
	uc := newSelfMonitor(t, "")
	n, err := uc.Run(context.Background())
	if n != 0 || err != nil {
		t.Fatalf("Run = %d, %v; want 0, nil", n, err)
	}
}

func TestSelfMonitorInvalidURL(t *testing.T) {
	for _, raw := range []string{"not-a-url", "ftp://prometheus:9090", "http://"} {
		if _, err := NewSelfMonitorUsecase(newStubDatasourceRepo(), &conf.Monitor{SelfDatasourceUrl: raw}); err == nil {
			t.Fatalf("url %q: want error", raw)
		}
	}
}

func TestSelfMonitorCreatesOnce(t *testing.T) {
	uc := newSelfMonitor(t, "http://prometheus:9090")
	ctx := context.Background()
	for want := 1; want >= 0; want-- {
		n, err := uc.Run(ctx)
		if err != nil {
			t.Fatalf("Run: %v", err)
		}
		if n != want {
			t.Fatalf("Run = %d; want %d（第二次起应幂等空转）", n, want)
		}
	}
}

func TestSelfMonitorRowShape(t *testing.T) {
	repo := newStubDatasourceRepo()
	uc, err := NewSelfMonitorUsecase(repo, &conf.Monitor{SelfDatasourceUrl: " http://prometheus:9090 "})
	if err != nil {
		t.Fatalf("NewSelfMonitorUsecase: %v", err)
	}
	if _, err := uc.Run(context.Background()); err != nil {
		t.Fatalf("Run: %v", err)
	}
	d, ok := repo.byID[SelfMonitorDatasourceID]
	if !ok {
		t.Fatal("内置数据源未被登记")
	}
	if d.ID != SelfMonitorDatasourceID || d.Name != selfMonitorDatasourceName || d.Type != "prometheus" {
		t.Fatalf("row = %+v", d)
	}
	if d.URL != "http://prometheus:9090" {
		t.Fatalf("url 应去掉首尾空白再落库，got %q", d.URL)
	}
	if !d.Enabled || d.TimeoutMS != 10000 {
		t.Fatalf("enabled / timeout 应与页面新建的缺省一致，got %v %d", d.Enabled, d.TimeoutMS)
	}
}

func TestSelfMonitorNameTaken(t *testing.T) {
	repo := newStubDatasourceRepo()
	repo.nameTaken = true
	uc, err := NewSelfMonitorUsecase(repo, &conf.Monitor{SelfDatasourceUrl: "http://prometheus:9090"})
	if err != nil {
		t.Fatalf("NewSelfMonitorUsecase: %v", err)
	}
	// 名称被用户自建的同名数据源占用：按已存在跳过，不报错。
	n, err := uc.Run(context.Background())
	if n != 0 || err != nil {
		t.Fatalf("Run = %d, %v; want 0, nil", n, err)
	}
	if len(repo.byID) != 0 {
		t.Fatalf("不应写入任何行，got %d", len(repo.byID))
	}
}

// stubDatasourceRepo 只覆盖 EnsureSelfMonitor 所需的最小面（其余方法嵌入接口，调用即 panic，测试不触达）。
type stubDatasourceRepo struct {
	DatasourceRepo
	byID      map[string]*Datasource
	nameTaken bool
}

func newStubDatasourceRepo() *stubDatasourceRepo {
	return &stubDatasourceRepo{byID: map[string]*Datasource{}}
}

func (s *stubDatasourceRepo) EnsureSelfMonitor(_ context.Context, d *Datasource) (bool, error) {
	if _, ok := s.byID[d.ID]; ok || s.nameTaken {
		return false, nil
	}
	cp := *d
	s.byID[d.ID] = &cp
	return true, nil
}
