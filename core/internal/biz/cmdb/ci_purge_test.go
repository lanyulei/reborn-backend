package biz

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

// binCIs 带回收站的资源仓储桩：deleted 里的资源只能经 GetDeleted 取到；Purge 记录收到的历史。
type binCIs struct {
	*refGuardedCIs
	deleted map[string]*CI
	purged  []*History
}

func (r *binCIs) GetDeleted(_ context.Context, id string) (*CI, error) {
	ci, ok := r.deleted[id]
	if !ok {
		return nil, ErrCINotFound
	}
	cp := *ci
	return &cp, nil
}

func (r *binCIs) Purge(_ context.Context, id string, h *History) error {
	if _, ok := r.deleted[id]; !ok {
		return ErrCINotFound
	}
	delete(r.deleted, id)
	r.purged = append(r.purged, h)
	return nil
}

// 彻底删除：只接受回收站里的资源（在册资源按不存在拒绝、不触达仓储的删除）；仍被引用字段指着时拒绝；
// 成功时同一次仓储调用带上 purge 历史，其中只有基本信息——属性值（含敏感字段）一个都不带。
func TestPurgeCI(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newCIFixture()
	live := f.seedHost()
	gone := &CI{
		ID: testIDApp, ModelCode: "host", Name: "old-host", Status: CIStatusRetired, Env: "prod", Owner: "u9", Tags: []string{"web"},
		Source: SourceManual, ExternalID: "i-old", Version: 3, Attrs: map[string]any{"ip": "10.0.0.9", "secret": "s3cr3t-value"},
	}
	cis := &binCIs{
		refGuardedCIs: &refGuardedCIs{memCIRepo: f.cis, counts: map[string]int64{}},
		deleted:       map[string]*CI{gone.ID: gone},
	}
	models := &guardedModelRepo{memModelRepo: &memModelRepo{models: map[string]*Model{
		"host": {Code: "host", Status: ModelStatusEnabled}, "app": {Code: "app", Status: ModelStatusEnabled},
	}}, refs: []string{"app.host"}}
	uc := NewCIUsecase(CIDeps{
		Models: models, Fields: f.fields, RelTypes: f.types, Cis: cis, Relations: f.rels.scopedRepo(),
		History: &memHistoryRepo{store: f.cis}, RelationUC: NewRelationUsecase(f.repoTypes, cis, f.rels.scopedRepo(), f.fields),
	})
	actor := Actor{UserID: "u1", RequestID: "req-1"}

	// 在册资源不在回收站：拒绝，且仍在册。
	if err := uc.Purge(ctx, actor, live.ID); !errors.Is(err, ErrCINotFound) {
		t.Fatalf("Purge(live) error = %v, want ErrCINotFound", err)
	}
	if _, err := f.cis.Get(ctx, live.ID); err != nil || len(cis.purged) != 0 {
		t.Fatalf("a live resource must not be purged: get err = %v, purged = %d", err, len(cis.purged))
	}

	// 仍被引用：拒绝，留在回收站。
	cis.counts[gone.ID] = 1
	if err := uc.Purge(ctx, actor, gone.ID); !errors.Is(err, ErrCIInUse) {
		t.Fatalf("Purge(referenced) error = %v, want ErrCIInUse", err)
	}
	if _, ok := cis.deleted[gone.ID]; !ok || len(cis.purged) != 0 {
		t.Fatal("a referenced resource must stay in the recycle bin")
	}

	cis.counts[gone.ID] = 0
	if err := uc.Purge(ctx, actor, gone.ID); err != nil {
		t.Fatalf("Purge error = %v", err)
	}
	if len(cis.purged) != 1 {
		t.Fatalf("purge histories = %d, want 1", len(cis.purged))
	}
	h := cis.purged[0]
	if h.Action != ActionPurge || h.CIID != gone.ID || h.Operator != "u1" || h.RequestID != "req-1" {
		t.Fatalf("purge history = %+v", h)
	}
	before, _ := h.Diff["before"].(map[string]any)
	if h.Diff["modelCode"] != "host" || h.Diff["env"] != "prod" || before["name"] != "old-host" || before["externalId"] != "i-old" {
		t.Fatalf("purge diff = %v", h.Diff)
	}
	raw, err := json.Marshal(h.Diff)
	if err != nil {
		t.Fatal(err)
	}
	if _, has := before["attrs"]; has || strings.Contains(string(raw), "s3cr3t-value") || strings.Contains(string(raw), "10.0.0.9") {
		t.Fatalf("purge history must not carry attribute values: %s", raw)
	}
	// 已彻底删除：再来一次按不存在处理。
	if err := uc.Purge(ctx, actor, gone.ID); !errors.Is(err, ErrCINotFound) {
		t.Fatalf("Purge(again) error = %v, want ErrCINotFound", err)
	}
}
