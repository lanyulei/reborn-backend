package biz

import (
	"context"
	"errors"
	"testing"
	"time"
)

type fakePerms struct {
	read  bool
	err   error
	calls int
}

func (p *fakePerms) CanReadIncidents(context.Context, string) (bool, error) {
	p.calls++
	return p.read, p.err
}

// panicIncidents 被读到就失败：没有读权限时不应该碰故障数据。
type panicIncidents struct{ IncidentReader }

func (panicIncidents) Get(context.Context, string) (*Incident, error) {
	panic("incident data read without the read permission")
}

// 助手的页内上下文不经过故障接口的授权中间件：没有「查询故障详情」权限的人拿不到故障内容，
// 且与故障不存在同样回 404。
func TestDescribeContext_RequiresReadPermission(t *testing.T) {
	perms := &fakePerms{}
	uc := &IncidentUsecase{d: &CoreDeps{Perms: perms, Incidents: panicIncidents{}}, now: time.Now}
	if _, _, err := uc.DescribeContext(context.Background(), "u1", ContextType, "i1"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("DescribeContext() without the read permission: error = %v, want ErrNotFound", err)
	}
	if perms.calls != 1 {
		t.Fatalf("permission checks = %d, want 1", perms.calls)
	}
	boom := errors.New("authz down")
	perms.err = boom
	if _, _, err := uc.DescribeContext(context.Background(), "u1", ContextType, "i1"); !errors.Is(err, boom) {
		t.Fatalf("DescribeContext() when the permission check fails: error = %v, want it returned", err)
	}
	if _, _, err := uc.DescribeContext(context.Background(), "u1", "other", "i1"); !errors.Is(err, ErrInvalid) {
		t.Fatalf("DescribeContext() with another type: error = %v, want ErrInvalid", err)
	}
}
