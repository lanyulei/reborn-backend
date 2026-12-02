package biz

import (
	"context"
	"errors"
	"testing"
	"time"
)

// refGuardedCIs 带「被谁引用」统计能力的资源仓储桩：counts 是目标资源 ID → 引用它的资源数。
type refGuardedCIs struct {
	*memCIRepo
	counts map[string]int64
	asked  []string
}

func (r *refGuardedCIs) CountReferencing(_ context.Context, model, code, target string) (int64, error) {
	r.asked = append(r.asked, model+"."+code)
	return r.counts[target], nil
}

// 删除资源：别的资源的引用字段还指着它时拒绝（ErrCIInUse），不留悬挂引用；没有引用照常删。
// 仓储不具备统计能力时不做这项检查（内存桩）。
func TestDeleteCI_RefusesWhenReferenced(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newCIFixture()
	app := &CI{ID: "018f3e1a-0000-7000-8000-00000000a001", ModelCode: "app", Name: "pay", Status: CIStatusActive, Attrs: map[string]any{"name": "pay"}}
	f.cis.items[app.ID] = app
	cis := &refGuardedCIs{memCIRepo: f.cis, counts: map[string]int64{app.ID: 2}}
	models := &guardedModelRepo{memModelRepo: &memModelRepo{models: map[string]*Model{
		"host": {Code: "host", Status: ModelStatusEnabled}, "app": {Code: "app", Status: ModelStatusEnabled},
	}}, refs: []string{"host.app"}}
	relationUC := NewRelationUsecase(f.repoTypes, cis, f.rels.scopedRepo(), f.fields)
	uc := NewCIUsecase(CIDeps{
		Models:     models,
		Fields:     f.fields,
		RelTypes:   f.types,
		Cis:        cis,
		Relations:  f.rels.scopedRepo(),
		History:    &memHistoryRepo{store: f.cis},
		RelationUC: relationUC,
	})

	err := uc.Delete(ctx, Actor{UserID: "u1"}, app.ID)
	if !errors.Is(err, ErrCIInUse) {
		t.Fatalf("Delete(referenced) error = %v, want ErrCIInUse", err)
	}
	if len(cis.asked) != 1 || cis.asked[0] != "host.app" {
		t.Fatalf("checked fields = %v, want the host.app reference field", cis.asked)
	}
	if _, err := f.cis.Get(ctx, app.ID); err != nil {
		t.Fatal("a referenced resource must not be deleted")
	}
	cis.counts[app.ID] = 0
	if err := uc.Delete(ctx, Actor{UserID: "u1"}, app.ID); err != nil {
		t.Fatalf("Delete(unreferenced) error = %v", err)
	}
}

func (r *refGuardedCIs) SoftDelete(_ context.Context, id string, _ time.Time, _ *History) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.items, id)
	return nil
}
