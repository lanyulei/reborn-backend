package biz

import (
	"context"
	"errors"
	"testing"
)

// fakeManaged 资源编排受管标记的桩：按外部标识给出归属。
type fakeManaged struct {
	refs  map[string]*ManagedRef
	calls []string
	err   error
}

func (f *fakeManaged) ManagedBy(_ context.Context, userID, externalID, sourceID string) (*ManagedRef, error) {
	f.calls = append(f.calls, userID+"|"+externalID+"|"+sourceID)
	if f.err != nil {
		return nil, f.err
	}
	return f.refs[externalID], nil
}

// 受管标记只对云采集托管的资源去问；受管的资源不能在资源管理里删除，不受管的照常。
func TestManagedMarker(t *testing.T) {
	ctx := context.Background()
	f := newCIFixture()
	managed := &fakeManaged{refs: map[string]*ManagedRef{"i-h1": {StackID: "s1", StackName: "web", Address: "x_vm.a"}}}
	uc := f.usecase()
	uc.managed = managed
	host := f.seedHost()
	app := f.seedApp("prod")

	ref, err := uc.ManagedBy(ctx, "u1", host)
	if err != nil || ref == nil || ref.StackName != "web" || managed.calls[0] != "u1|i-h1|"+testIDRoot {
		t.Fatalf("ManagedBy(host) = %+v, %v, calls %v", ref, err, managed.calls)
	}
	// 人工维护的资源没有外部标识：不去问。
	managed.calls = nil
	if ref, err := uc.ManagedBy(ctx, "u1", app); err != nil || ref != nil || len(managed.calls) != 0 {
		t.Fatalf("ManagedBy(manual) = %+v, %v, calls %v", ref, err, managed.calls)
	}

	if err := uc.Delete(ctx, Actor{UserID: "u1"}, host.ID); !errors.Is(err, ErrCIInUse) {
		t.Fatalf("delete a managed resource: %v, want ErrCIInUse", err)
	}
	if got, err := f.cis.Get(ctx, host.ID); err != nil || got == nil {
		t.Fatalf("the managed resource must still be there: %v", err)
	}
	// 查询失败时不放行删除。
	managed.err = errors.New("boom")
	if err := uc.Delete(ctx, Actor{UserID: "u1"}, host.ID); err == nil {
		t.Fatal("delete must fail when the managed marker cannot be read")
	}
	// 不再受管（栈已销毁 / 资源已移出状态）后可以删除；没有对接资源编排时同样。
	managed.err, managed.refs = nil, map[string]*ManagedRef{}
	if err := uc.checkManaged(ctx, host); err != nil {
		t.Fatalf("an unmanaged resource must pass the guard: %v", err)
	}
	uc.managed = nil
	if err := uc.checkManaged(ctx, host); err != nil {
		t.Fatalf("no port, no guard: %v", err)
	}
	if ref, err := uc.ManagedBy(ctx, "u1", host); err != nil || ref != nil {
		t.Fatalf("ManagedBy without the port = %+v, %v", ref, err)
	}
}
