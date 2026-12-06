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
}

func (m *memCacheRepo) Project(context.Context, string, string, string) (string, int32, error) {
	return "p1", 1024, nil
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
	delete(blobs.objects, cacheObjectKey("p1", cacheKeyHash("go-bbb")))
	rc, _, _, matched, err = uc.Get(context.Background(), r, job, "lease", "go-ccc", []string{"go-"})
	if err != nil || rc == nil || matched != "go-aaa" {
		t.Fatalf("orphan entry must be skipped: matched=%q err=%v", matched, err)
	}
	_ = rc.Close()
	if _, ok := repo.rows[cacheKeyHash("go-bbb")]; ok {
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
