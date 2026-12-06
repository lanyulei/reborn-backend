package biz

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
	"github.com/lanyulei/reborn/backend/kit/storage"
)

// 制品用例的内存桩：仓储按 run/name 存行，对象存储按键存字节；只为验证版本化对象键与额度预检的顺序。

type memArtifactRepo struct {
	rows map[string]*Artifact
}

func (m *memArtifactRepo) Scope(context.Context, string, string, string) (string, string, string, error) {
	return "proj", "run", "build", nil
}

func (m *memArtifactRepo) Lookup(_ context.Context, runID, name string) (*Artifact, error) {
	if a, ok := m.rows[runID+"/"+name]; ok {
		cp := *a
		return &cp, nil
	}
	return nil, ErrNotFound
}

func (m *memArtifactRepo) Others(_ context.Context, runID, name string) (int, error) {
	n := 0
	for k := range m.rows {
		if strings.HasPrefix(k, runID+"/") && k != runID+"/"+name {
			n++
		}
	}
	return n, nil
}

func (m *memArtifactRepo) Reserve(ctx context.Context, a *Artifact, _ time.Duration) error {
	if n, _ := m.Others(ctx, a.RunID, a.Name); n >= cc.MaxArtifactsPerRun {
		return ErrArtifactQuota
	}
	cp := *a
	m.rows[a.RunID+"/"+a.Name] = &cp
	return nil
}

func (m *memArtifactRepo) Expired(context.Context, int) ([]Artifact, error) { return nil, nil }
func (m *memArtifactRepo) Postpone(context.Context, string, string, time.Duration) error {
	return nil
}

func (m *memArtifactRepo) Delete(_ context.Context, runID, name string) error {
	delete(m.rows, runID+"/"+name)
	return nil
}

type memBlobs struct {
	objects map[string][]byte
	puts    int
}

func (b *memBlobs) PutStream(_ context.Context, key string, size int64, r io.Reader) error {
	b.puts++
	raw, err := io.ReadAll(io.LimitReader(r, size))
	if err != nil {
		return err
	}
	if int64(len(raw)) != size {
		return io.ErrUnexpectedEOF
	}
	b.objects[key] = raw
	return nil
}

func (b *memBlobs) GetStream(_ context.Context, key string) (io.ReadCloser, int64, error) {
	raw, ok := b.objects[key]
	if !ok {
		return nil, 0, storage.ErrObjectNotFound
	}
	return io.NopCloser(bytes.NewReader(raw)), int64(len(raw)), nil
}

func (b *memBlobs) Delete(_ context.Context, key string) error {
	delete(b.objects, key)
	return nil
}

type nopObserver struct{}

func (nopObserver) ObserveCall(context.Context, string, string) {}
func (nopObserver) AddJobs(context.Context, string, int)        {}

func shaOf(raw []byte) string {
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

// TestArtifactPutVersionedKeys 同名覆盖写到新的 sha 键、行改指后旧对象才删；Get 按行里的 sha 取；额度在上传前预检，不收 body。
func TestArtifactPutVersionedKeys(t *testing.T) {
	repo := &memArtifactRepo{rows: map[string]*Artifact{}}
	blobs := &memBlobs{objects: map[string][]byte{}}
	uc := NewArtifactUsecase(repo, blobs, nopObserver{}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	ctx, rn, job := context.Background(), &Runner{ID: "r1"}, "01a2490d-31cf-7c06-b524-f9bf52165ffb"

	v1, v2 := []byte("version-one"), []byte("version-two!")
	if err := uc.Put(ctx, rn, job, "lease", "dist", int64(len(v1)), shaOf(v1), 1, bytes.NewReader(v1)); err != nil {
		t.Fatal(err)
	}
	k1 := artifactObjectKey("proj", "run", "dist", shaOf(v1))
	if _, ok := blobs.objects[k1]; !ok {
		t.Fatalf("object must live under the sha key; have %v", blobs.objects)
	}
	// 覆盖：声明 sha 与内容不符 → 新键被删、旧版本与行都还在。
	if err := uc.Put(ctx, rn, job, "lease", "dist", int64(len(v2)), shaOf(v1), 1, bytes.NewReader(v2)); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("sha mismatch must be rejected: %v", err)
	}
	if _, ok := blobs.objects[k1]; !ok || len(blobs.objects) != 1 {
		t.Fatalf("a failed overwrite must not touch the previous object: %v", blobs.objects)
	}
	if a, _ := repo.Lookup(ctx, "run", "dist"); a == nil || a.Sha256 != shaOf(v1) {
		t.Fatalf("row must still point at v1: %+v", a)
	}
	// 成功覆盖：行指向 v2，v1 的对象被删。
	if err := uc.Put(ctx, rn, job, "lease", "dist", int64(len(v2)), shaOf(v2), 1, bytes.NewReader(v2)); err != nil {
		t.Fatal(err)
	}
	k2 := artifactObjectKey("proj", "run", "dist", shaOf(v2))
	if _, ok := blobs.objects[k1]; ok {
		t.Fatal("superseded object must be deleted")
	}
	if _, ok := blobs.objects[k2]; !ok {
		t.Fatal("new object must be kept")
	}
	rc, size, sha, err := uc.Get(ctx, rn, job, "lease", "dist")
	if err != nil || rc == nil || size != int64(len(v2)) || sha != shaOf(v2) {
		t.Fatalf("get: rc=%v size=%d sha=%s err=%v", rc, size, sha, err)
	}
	if raw, _ := io.ReadAll(rc); !bytes.Equal(raw, v2) {
		t.Fatalf("get content: %q", raw)
	}
	_ = rc.Close()
	// 额度预检：加上 dist 已满 MaxArtifactsPerRun 个时，新名字直接 413、不碰对象存储。
	for i := 0; i < cc.MaxArtifactsPerRun-1; i++ {
		repo.rows["run/other-"+string(rune('a'+i%26))+string(rune('a'+i/26))] = &Artifact{RunID: "run", Name: "x", Sha256: shaOf(v1)}
	}
	puts := blobs.puts
	if err := uc.Put(ctx, rn, job, "lease", "fresh", int64(len(v1)), shaOf(v1), 1, bytes.NewReader(v1)); !errors.Is(err, ErrArtifactQuota) {
		t.Fatalf("quota must be enforced before upload: %v", err)
	}
	if blobs.puts != puts {
		t.Fatal("quota pre-check must happen before PutStream")
	}
	// 同名覆盖不占新额度。
	if err := uc.Put(ctx, rn, job, "lease", "dist", int64(len(v1)), shaOf(v1), 1, bytes.NewReader(v1)); err != nil {
		t.Fatalf("overwrite under quota: %v", err)
	}
}
