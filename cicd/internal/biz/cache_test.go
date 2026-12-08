package biz

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
)

type memCacheRepo struct {
	rows map[string]*CacheEntry // key_hash → entry
	// event 运行事件原文；空 = 发布运行（受保护作用域）。
	event string
	// appID 运行绑定的应用（event 非空时用）。
	appID string
}

func (m *memCacheRepo) Project(context.Context, string, string, string) (*CacheAccess, error) {
	if m.event != "" {
		return &CacheAccess{ProjectID: "p1", QuotaMiB: 1024, Trigger: cc.TriggerPush, Event: []byte(m.event), AppID: m.appID, HasApp: true, DefaultBranch: "main"}, nil
	}
	return &CacheAccess{ProjectID: "p1", QuotaMiB: 1024, Trigger: cc.TriggerRelease}, nil
}

func (m *memCacheRepo) Lookup(_ context.Context, _, keyHash string) (*CacheEntry, error) {
	if e, ok := m.rows[keyHash]; ok {
		cp := *e
		return &cp, nil
	}
	return nil, ErrNotFound
}

func (m *memCacheRepo) LookupPrefix(_ context.Context, _, prefix string) (*CacheEntry, error) {
	var best *CacheEntry
	for _, e := range m.rows {
		if strings.HasPrefix(e.Key, prefix) && (best == nil || e.LastUsed.After(best.LastUsed)) {
			best = e
		}
	}
	if best == nil {
		return nil, ErrNotFound
	}
	cp := *best
	return &cp, nil
}

func (m *memCacheRepo) Touch(context.Context, string, string) error { return nil }
func (m *memCacheRepo) Reserve(context.Context, string, string, string, int64, string) ([]string, error) {
	return nil, nil
}

func (m *memCacheRepo) Stale(context.Context, time.Duration, int) ([]CacheEntry, error) {
	return nil, nil
}

func (m *memCacheRepo) Delete(_ context.Context, _, keyHash string) error {
	delete(m.rows, keyHash)
	return nil
}

func (m *memCacheRepo) put(blobs *memBlobs, key string, body []byte, lastUsed time.Time) {
	m.putScoped(blobs, cacheScopeProtected, key, body, lastUsed)
}

func (m *memCacheRepo) putScoped(blobs *memBlobs, scope, key string, body []byte, lastUsed time.Time) {
	key = scope + cacheScopeSep + key
	h := cacheKeyHash(key)
	m.rows[h] = &CacheEntry{ProjectID: "p1", KeyHash: h, Key: key, Bytes: int64(len(body)), Sha256: shaOf(body), LastUsed: lastUsed}
	blobs.objects[cacheObjectKey("p1", h)] = body
}

// TestCacheGetRestoreKeys 精确键优先；未命中时按备选前缀顺序取最近使用的条目，并报告实际命中的键；对象丢失的条目跳过。
func TestCacheGetRestoreKeys(t *testing.T) {
	repo := &memCacheRepo{rows: map[string]*CacheEntry{}}
	blobs := &memBlobs{objects: map[string][]byte{}}
	now := time.Now()
	repo.put(blobs, "go-aaa", []byte("old"), now.Add(-2*time.Hour))
	repo.put(blobs, "go-bbb", []byte("newer"), now.Add(-time.Hour))
	repo.put(blobs, "node-zzz", []byte("node"), now)
	uc := NewCacheUsecase(repo, blobs, nopObserver{}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	r := &Runner{ID: "r1"}
	job := "01a24a9f-5ae6-78dd-b538-b28012b4c277"

	rc, _, _, matched, err := uc.Get(context.Background(), r, job, "lease", "go-aaa", []string{"go-"})
	if err != nil || rc == nil || matched != "go-aaa" {
		t.Fatalf("exact key must win: matched=%q err=%v", matched, err)
	}
	_ = rc.Close()

	rc, _, _, matched, err = uc.Get(context.Background(), r, job, "lease", "go-ccc", []string{"java-", "go-"})
	if err != nil || rc == nil || matched != "go-bbb" {
		t.Fatalf("prefix fallback must pick the most recently used go- entry: matched=%q err=%v", matched, err)
	}
	raw, _ := io.ReadAll(rc)
	_ = rc.Close()
	if !bytes.Equal(raw, []byte("newer")) {
		t.Fatalf("body = %q", raw)
	}

	// 对象丢失的条目被跳过并删掉。
	delete(blobs.objects, cacheObjectKey("p1", cacheKeyHash(cacheScopeProtected+cacheScopeSep+"go-bbb")))
	rc, _, _, matched, err = uc.Get(context.Background(), r, job, "lease", "go-ccc", []string{"go-"})
	if err != nil || rc == nil || matched != "go-aaa" {
		t.Fatalf("orphan entry must be skipped: matched=%q err=%v", matched, err)
	}
	_ = rc.Close()
	if _, ok := repo.rows[cacheKeyHash(cacheScopeProtected+cacheScopeSep+"go-bbb")]; ok {
		t.Fatal("orphan entry must be deleted")
	}

	rc, _, _, _, err = uc.Get(context.Background(), r, job, "lease", "go-ccc", []string{"rust-"})
	if err != nil || rc != nil {
		t.Fatalf("miss expected, rc=%v err=%v", rc, err)
	}
	_, _, _, _, err = uc.Get(context.Background(), r, job, "lease", "k", []string{"a", "b", "c", "d", "e", "f"})
	if !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("more than %d restore keys must be rejected, err=%v", cc.MaxCacheRestoreKeys, err)
	}
}

// TestCacheScopeIsolation 受保护运行不恢复其它作用域的条目（含备选前缀与历史无作用域条目）；合并请求运行能读受保护作用域，
// 自己作用域的条目优先。
func TestCacheScopeIsolation(t *testing.T) {
	const mrEvent = `{"branch":"feat","mr":{"iid":7,"source_branch":"feat","target_branch":"main"}}`
	repo := &memCacheRepo{rows: map[string]*CacheEntry{}}
	blobs := &memBlobs{objects: map[string][]byte{}}
	now := time.Now()
	mrScope, read := cacheScopes(&CacheAccess{Trigger: cc.TriggerPush, Event: []byte(mrEvent), AppID: "app-1", HasApp: true, DefaultBranch: "main"})
	if mrScope == cacheScopeProtected || len(read) != 2 || read[0] != mrScope || read[1] != cacheScopeProtected {
		t.Fatalf("mr scopes = %q %q", mrScope, read)
	}
	// 同项目另一个应用的同号合并请求是另一个作用域；受保护作用域跨应用共享。
	otherScope, _ := cacheScopes(&CacheAccess{Trigger: cc.TriggerPush, Event: []byte(mrEvent), AppID: "app-2", HasApp: true, DefaultBranch: "main"})
	if otherScope == mrScope || otherScope == cacheScopeProtected {
		t.Fatalf("another app's mr must get its own scope: %q vs %q", otherScope, mrScope)
	}
	repo.putScoped(blobs, mrScope, "go-evil", []byte("evil"), now)
	h := cacheKeyHash("go-legacy")
	repo.rows[h] = &CacheEntry{ProjectID: "p1", KeyHash: h, Key: "go-legacy", Bytes: 1, Sha256: shaOf([]byte("x")), LastUsed: now}
	blobs.objects[cacheObjectKey("p1", h)] = []byte("x")
	repo.put(blobs, "go-main", []byte("main"), now.Add(-time.Hour))
	uc := NewCacheUsecase(repo, blobs, nopObserver{}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	r := &Runner{ID: "r1"}
	job := "01a24a9f-5ae6-78dd-b538-b28012b4c277"

	for _, key := range []string{"go-evil", "go-legacy", "go-x"} {
		rc, _, _, matched, err := uc.Get(context.Background(), r, job, "lease", key, []string{"go-"})
		if err != nil || rc == nil || matched != "go-main" {
			t.Fatalf("protected run, key %q: matched=%q err=%v", key, matched, err)
		}
		_ = rc.Close()
	}
	// 另一个应用的同号合并请求读不到 app-1 作用域里的条目，只能落到受保护作用域。
	repo.event, repo.appID = mrEvent, "app-2"
	rc, _, _, matched, err := uc.Get(context.Background(), r, job, "lease", "go-evil", []string{"go-"})
	if err != nil || rc == nil || matched != "go-main" {
		t.Fatalf("another app's mr run must not read app-1's scope: matched=%q err=%v", matched, err)
	}
	_ = rc.Close()
	repo.appID = "app-1"
	rc, _, _, matched, err = uc.Get(context.Background(), r, job, "lease", "go-x", []string{"go-"})
	if err != nil || rc == nil || matched != "go-evil" {
		t.Fatalf("mr run must prefer its own scope: matched=%q err=%v", matched, err)
	}
	_ = rc.Close()
	rc, _, _, matched, err = uc.Get(context.Background(), r, job, "lease", "go-main", nil)
	if err != nil || rc == nil || matched != "go-main" {
		t.Fatalf("mr run must read the protected scope: matched=%q err=%v", matched, err)
	}
	_ = rc.Close()
}
