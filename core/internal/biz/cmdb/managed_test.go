package biz

import (
	"context"
	"errors"
	"strings"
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

// 受管资源由栈声明的内容不在资源管理里手改：改名、人工退役被拒；环境、负责人与人工字段照常能改。
func TestManagedEditGuard(t *testing.T) {
	ctx := context.Background()
	f := newCIFixture()
	managed := &fakeManaged{refs: map[string]*ManagedRef{"i-h1": {StackID: "s1"}}}
	uc := f.usecase()
	uc.managed = managed
	host := f.seedHost()
	actor, all := Actor{UserID: "u1"}, Scope{Unrestricted: true}

	name := "renamed"
	if _, err := uc.Update(ctx, actor, all, host.ID, host.Version, CIUpdate{Name: &name}); !errors.Is(err, ErrCIInvalid) {
		t.Fatalf("rename a managed resource: %v, want ErrCIInvalid", err)
	}
	if _, err := uc.Transition(ctx, actor, all, host.ID, host.Version, CIStatusRetired); !errors.Is(err, ErrCIInUse) {
		t.Fatalf("retire a managed resource: %v, want ErrCIInUse", err)
	}
	if _, err := uc.Unclaim(ctx, actor, host.ID); !errors.Is(err, ErrCIInUse) {
		t.Fatalf("detach a managed resource from collection: %v, want ErrCIInUse", err)
	}
	if got, err := f.cis.Get(ctx, host.ID); err != nil || !strings.HasPrefix(got.Source, "sync:") || got.ExternalID == "" {
		t.Fatalf("a managed resource must stay collection-managed: %+v %v", got, err)
	}
	// 同名保存不算改名；人工维护的字段照常。
	same := host.Name
	got, err := uc.Update(ctx, actor, all, host.ID, host.Version, CIUpdate{Name: &same, Attrs: map[string]any{"owner_note": "kept by hand"}})
	if err != nil || got.Attrs["owner_note"] != "kept by hand" {
		t.Fatalf("manual fields of a managed resource stay editable: %+v, %v", got, err)
	}
	// 查询失败时不放行改名。
	managed.err = errors.New("boom")
	if _, err := uc.Update(ctx, actor, all, host.ID, got.Version, CIUpdate{Name: &name}); err == nil {
		t.Fatal("rename must fail when the managed marker cannot be read")
	}
	// 不再受管之后可以改名（解除同步同理；这条成功路径由数据层的集成测试覆盖）。
	managed.err, managed.refs = nil, map[string]*ManagedRef{}
	if got, err := uc.Update(ctx, actor, all, host.ID, got.Version, CIUpdate{Name: &name}); err != nil || got.Name != name {
		t.Fatalf("rename an unmanaged resource: %+v, %v", got, err)
	}
}

// 退役会级联到下游：下游里有栈管着的资源时，人工发起的退役整次被拒、谁都不动；同步来源的退役与下游不受管时照常。
func TestManagedCascadeRetireGuard(t *testing.T) {
	ctx := context.Background()
	build := func(t *testing.T, managedDownstream bool) (*CIUsecase, *memCIRepo) {
		t.Helper()
		g := newRetireTestGraph()
		g.addType("runs", "switch", "host", OnDeleteCascadeRetire, 0)
		g.ci("sw", "switch", "sw", CIStatusActive, "prod")
		g.ci("h1", "host", "h1", CIStatusActive, "prod")
		g.edge("runs", "sw", "h1")
		cis := newMemCIRepo()
		for _, id := range []string{"sw", "h1"} {
			// 只有云采集来的资源才可能是受管的。
			ci := g.cis[id]
			ci.Source, ci.ExternalID = "sync:"+testIDRoot, "i-"+id
			cis.seed(ci)
		}
		uc := NewCIUsecase(CIDeps{
			Fields:    &memFieldRepo{},
			RelTypes:  &retireRelTypeRepo{g: g},
			Cis:       cis,
			Relations: &retireRelationRepo{g: g},
			History:   &memHistoryRepo{store: cis},
		})
		refs := map[string]*ManagedRef{}
		if managedDownstream {
			refs["i-h1"] = &ManagedRef{StackID: "s1"}
		}
		uc.managed = &fakeManaged{refs: refs}
		return uc, cis
	}
	status := func(t *testing.T, cis *memCIRepo, id string) string {
		t.Helper()
		ci, err := cis.Get(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		return ci.Status
	}

	uc, cis := build(t, true)
	sw, _ := cis.Get(ctx, "sw")
	if _, err := uc.Transition(ctx, Actor{UserID: "u1"}, Scope{Unrestricted: true}, sw.ID, sw.Version, CIStatusRetired); !errors.Is(err, ErrCIInUse) {
		t.Fatalf("retire a resource whose cascaded downstream is managed: %v, want ErrCIInUse", err)
	}
	if status(t, cis, "sw") != CIStatusActive || status(t, cis, "h1") != CIStatusActive {
		t.Fatal("a refused retire must leave the root and the downstream resource untouched")
	}
	// 同步来源的退役（采集发现资源消失）不受限。
	if _, err := uc.Transition(ctx, Actor{UserID: "system", Source: "sync"}, Scope{Unrestricted: true}, sw.ID, sw.Version, CIStatusRetired); err != nil {
		t.Fatalf("a retire raised by collection must pass: %v", err)
	}
	if status(t, cis, "sw") != CIStatusRetired || status(t, cis, "h1") != CIStatusRetired {
		t.Fatal("the cascaded retire must have retired both")
	}

	uc, cis = build(t, false)
	sw, _ = cis.Get(ctx, "sw")
	if _, err := uc.Transition(ctx, Actor{UserID: "u1"}, Scope{Unrestricted: true}, sw.ID, sw.Version, CIStatusRetired); err != nil ||
		status(t, cis, "h1") != CIStatusRetired {
		t.Fatalf("retire with an unmanaged downstream: %v (downstream %s)", err, status(t, cis, "h1"))
	}
}
