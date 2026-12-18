package biz

import (
	"context"
	"slices"
	"testing"

	"github.com/lanyulei/reborn/backend/kit/cmdbcontract"
)

// runPushed 用一批快照跑一次推送型（或 provider 指定的按快照同步的）采集源的同步，返回各类型对账时是否跳过消失判定。
func runPushed(t *testing.T, provider, config string, batch *PushBatch) map[string]bool {
	t.Helper()
	store := newFakeStore()
	store.source = &Source{ID: "src-1", Provider: provider, Config: []byte(config), GracePeriodSeconds: 60}
	store.task = &Task{ID: "t1", SourceID: "src-1"}
	// 库里两类都还有这个采集源的资源：保护生效时它们不该被判消失。
	store.active = map[string]bool{cmdbcontract.ModelCloudHost: true, cmdbcontract.ModelPhysicalServer: true}
	uc := newWorker(store).WithPushes(&fakePushes{batch: batch})
	if _, err := uc.RunOnce(context.Background(), "w"); err != nil {
		t.Fatal(err)
	}
	if len(store.finished) != 1 || store.finished[0].status != cmdbcontract.TaskSucceeded {
		t.Fatalf("finished = %+v", store.finished)
	}
	out := map[string]bool{}
	for _, p := range store.reconcile {
		out[p.ModelCode] = p.SkipDisappear
	}
	return out
}

const pushTwoModels = `{"models":["cloud_host","physical_server"]}`

func fullSnapshot(payload string, authoritative ...string) *PushSnapshot {
	return &PushSnapshot{ID: "p", Mode: cmdbcontract.PushModeFull, Payload: []byte(payload), AuthoritativeModels: authoritative}
}

// 权威空集：推送方声明了权威范围的空全量快照，对声明覆盖的类型做消失判定；没声明的类型照旧受空集保护。
func TestWorker_AuthoritativeEmptySnapshotChecksDisappearance(t *testing.T) {
	t.Parallel()
	skip := runPushed(t, cmdbcontract.ProviderPush, pushTwoModels,
		&PushBatch{Snapshots: []*PushSnapshot{fullSnapshot(`[]`, cmdbcontract.ModelCloudHost)}})
	if len(skip) != 2 || skip[cmdbcontract.ModelCloudHost] || !skip[cmdbcontract.ModelPhysicalServer] {
		t.Fatalf("SkipDisappear by model = %v, want only cloud_host checked", skip)
	}
}

// 不带声明的空全量快照：整次受空集保护（现有行为不变）。
func TestWorker_UndeclaredEmptySnapshotStaysProtected(t *testing.T) {
	t.Parallel()
	skip := runPushed(t, cmdbcontract.ProviderPush, pushTwoModels, &PushBatch{Snapshots: []*PushSnapshot{fullSnapshot(`[]`)}})
	if len(skip) != 2 || !skip[cmdbcontract.ModelCloudHost] || !skip[cmdbcontract.ModelPhysicalServer] {
		t.Fatalf("SkipDisappear by model = %v, want all protected", skip)
	}
}

// 某一类清零而别的类型还有数据：声明覆盖的类型越过按类型的空集保护，没声明时照旧保护。
func TestWorker_AuthoritativeModelWithoutRows(t *testing.T) {
	t.Parallel()
	const payload = `[{"model_code":"physical_server","external_id":"h1","name":"h1"}]`
	skip := runPushed(t, cmdbcontract.ProviderPush, pushTwoModels,
		&PushBatch{Snapshots: []*PushSnapshot{fullSnapshot(payload, cmdbcontract.ModelCloudHost, cmdbcontract.ModelPhysicalServer)}})
	if skip[cmdbcontract.ModelCloudHost] || skip[cmdbcontract.ModelPhysicalServer] {
		t.Fatalf("declared: SkipDisappear by model = %v, want none skipped", skip)
	}
	skip = runPushed(t, cmdbcontract.ProviderPush, pushTwoModels, &PushBatch{Snapshots: []*PushSnapshot{fullSnapshot(payload)}})
	if !skip[cmdbcontract.ModelCloudHost] || skip[cmdbcontract.ModelPhysicalServer] {
		t.Fatalf("undeclared: SkipDisappear by model = %v, want cloud_host protected", skip)
	}
}

// 声明里不在采集源登记范围内的类型被忽略：既不让范围外的类型进入对账，也不影响范围内未声明类型的保护。
func TestWorker_AuthoritativeModelsOutsideRegistrationIgnored(t *testing.T) {
	t.Parallel()
	skip := runPushed(t, cmdbcontract.ProviderPush, `{"models":["cloud_host"]}`,
		&PushBatch{Snapshots: []*PushSnapshot{fullSnapshot(`[]`, cmdbcontract.ModelPhysicalServer)}})
	if len(skip) != 1 || !skip[cmdbcontract.ModelCloudHost] {
		t.Fatalf("SkipDisappear by model = %v, want only cloud_host reconciled and protected", skip)
	}
}

// 类型停用 / 不存在时即使在权威范围里也保护：资源是入暂存前被丢弃的，不是推送方说它们没了。
func TestWorker_AuthoritativeDisabledModelStaysProtected(t *testing.T) {
	t.Parallel()
	skip := runPushed(t, cmdbcontract.ProviderPush, `{"models":["cloud_host","retired_model"]}`,
		&PushBatch{Snapshots: []*PushSnapshot{fullSnapshot(`[]`, cmdbcontract.ModelCloudHost, "retired_model")}})
	if skip[cmdbcontract.ModelCloudHost] || !skip["retired_model"] {
		t.Fatalf("SkipDisappear by model = %v, want the disabled model protected", skip)
	}
}

// 只有增量的批不做消失判定，哪怕快照行上带着声明。
func TestWorker_AuthoritativeIgnoredForMergeBatch(t *testing.T) {
	t.Parallel()
	merge := &PushSnapshot{
		ID: "m", Mode: cmdbcontract.PushModeMerge, Payload: []byte(`[{"model_code":"cloud_host","external_id":"i-1","name":"i-1"}]`),
		AuthoritativeModels: []string{cmdbcontract.ModelCloudHost, cmdbcontract.ModelPhysicalServer},
	}
	skip := runPushed(t, cmdbcontract.ProviderPush, pushTwoModels, &PushBatch{Snapshots: []*PushSnapshot{merge}, Partial: true})
	if !skip[cmdbcontract.ModelCloudHost] || !skip[cmdbcontract.ModelPhysicalServer] {
		t.Fatalf("SkipDisappear by model = %v, want all skipped for a merge batch", skip)
	}
}

// 权威范围只对推送型采集源有效：容器平台的快照（同一条消费路径）带了声明也照旧受空集保护。
func TestWorker_AuthoritativeOnlyForPushProvider(t *testing.T) {
	t.Parallel()
	models := cmdbcontract.ProviderModels(cmdbcontract.ProviderContainer)
	if len(models) == 0 {
		t.Fatal("container provider must write some models")
	}
	skip := runPushed(t, cmdbcontract.ProviderContainer, `{}`, &PushBatch{Snapshots: []*PushSnapshot{fullSnapshot(`[]`, models...)}})
	for _, m := range models {
		if !skip[m] {
			t.Fatalf("SkipDisappear by model = %v, want %s protected for a non-push source", skip, m)
		}
	}
}

// 主动采集的提供方不经过快照：采集器即使向 sink 声明权威也只有 pushCollector 会调用；这里锁住 pushCollector
// 对声明的取舍（去重、只取登记范围内的、克隆）。
func TestAuthoritativeModels(t *testing.T) {
	t.Parallel()
	push := &Source{ID: "s", Provider: cmdbcontract.ProviderPush}
	registered := []string{"a", "b"}
	declared := []string{"b", "x", "b", "a"}
	batch := &PushBatch{Snapshots: []*PushSnapshot{{Mode: cmdbcontract.PushModeFull, AuthoritativeModels: declared}}}
	got := authoritativeModels(push, batch, registered)
	if !slices.Equal(got, []string{"b", "a"}) {
		t.Fatalf("authoritativeModels = %v", got)
	}
	got[0] = "mutated"
	if declared[0] != "b" {
		t.Fatal("authoritativeModels must not alias the snapshot's slice")
	}
	for name, c := range map[string]struct {
		src   *Source
		batch *PushBatch
	}{
		"not push":   {&Source{Provider: cmdbcontract.ProviderContainer}, batch},
		"partial":    {push, &PushBatch{Snapshots: batch.Snapshots, Partial: true}},
		"empty":      {push, &PushBatch{}},
		"merge head": {push, &PushBatch{Snapshots: []*PushSnapshot{{Mode: cmdbcontract.PushModeMerge, AuthoritativeModels: declared}}}},
		"undeclared": {push, &PushBatch{Snapshots: []*PushSnapshot{{Mode: cmdbcontract.PushModeFull}}}},
	} {
		if got := authoritativeModels(c.src, c.batch, registered); got != nil {
			t.Errorf("%s: authoritativeModels = %v, want nil", name, got)
		}
	}
}
