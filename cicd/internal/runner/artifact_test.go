package runner

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"testing"

	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
)

// fakeArtifactEngine 只实现制品接口的引擎桩：按名字存归档（与引擎同样校验 sha256）。
type fakeArtifactEngine struct {
	engine
	store map[string][]byte
}

func (f *fakeArtifactEngine) ArtifactPut(_ context.Context, _, _, name string, size int64, sha string, _ int, body io.Reader) error {
	raw, err := io.ReadAll(body)
	if err != nil {
		return err
	}
	sum := sha256.Sum256(raw)
	if int64(len(raw)) != size || hex.EncodeToString(sum[:]) != sha {
		return &artifactError{code: 400, msg: "sha256 mismatch"}
	}
	f.store[name] = raw
	return nil
}

func (f *fakeArtifactEngine) ArtifactGet(_ context.Context, _, _, name string) (io.ReadCloser, int64, string, bool, error) {
	raw, ok := f.store[name]
	if !ok {
		return nil, 0, "", false, nil
	}
	sum := sha256.Sum256(raw)
	return io.NopCloser(bytes.NewReader(raw)), int64(len(raw)), hex.EncodeToString(sum[:]), true, nil
}

func artifactTestJob(t *testing.T, eng engine, workDir string) *job {
	t.Helper()
	cfg := &Config{WorkDir: workDir, DefaultImage: "alpine:3.20", PullPolicy: "always", Docker: "docker"}
	task := &cc.Task{JobID: "01a2490d-31cf-7c06-b524-f9bf52165ffb", RunID: "01a2490d-31e4-722e-befb-52a27b641560", LeaseToken: "lease", Job: cc.JobSpec{Name: "a", Steps: []cc.StepSpec{{Run: "true"}}}}
	j, err := newJob(cfg, eng, slog.New(slog.NewTextHandler(io.Discard, nil)), task, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(j.dir, metaDir), 0o755); err != nil {
		t.Fatal(err)
	}
	return j
}

// TestArtifactRoundTrip upload-artifact 打包上传 → download-artifact 解到另一个目录；越出 paths 的内容不收录，缺失的制品让步骤失败。
func TestArtifactRoundTrip(t *testing.T) {
	eng := &fakeArtifactEngine{store: map[string][]byte{}}
	up := artifactTestJob(t, eng, t.TempDir())
	if err := os.MkdirAll(filepath.Join(up.dir, "out", "sub"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(up.dir, "out", "hello.txt"), []byte("hello\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(up.dir, "out", "sub", "x"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(up.dir, "other.txt"), []byte("no"), 0o644); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if code, _, err := up.uploadArtifact(ctx, 1, &cc.StepSpec{With: map[string]string{"name": "dist", "paths": "out/"}}); err != nil || code != 0 {
		t.Fatalf("upload: code=%d err=%v", code, err)
	}
	if _, _, err := up.uploadArtifact(ctx, 1, &cc.StepSpec{With: map[string]string{"name": "bad name", "paths": "out"}}); err == nil {
		t.Fatal("invalid artifact name must fail")
	}
	if _, _, err := up.uploadArtifact(ctx, 1, &cc.StepSpec{With: map[string]string{"name": "empty", "paths": "missing/"}}); err == nil {
		t.Fatal("no matching files must fail")
	}

	down := artifactTestJob(t, eng, t.TempDir())
	if code, _, err := down.downloadArtifact(ctx, 1, &cc.StepSpec{With: map[string]string{"name": "dist"}}); err != nil || code != 0 {
		t.Fatalf("download: code=%d err=%v", code, err)
	}
	if raw, err := os.ReadFile(filepath.Join(down.dir, "out", "hello.txt")); err != nil || string(raw) != "hello\n" {
		t.Fatalf("hello.txt: %q %v", raw, err)
	}
	if _, err := os.Stat(filepath.Join(down.dir, "other.txt")); !os.IsNotExist(err) {
		t.Fatal("files outside paths must not be packed")
	}
	// 解到子目录：归档内相对路径不变。
	if code, _, err := down.downloadArtifact(ctx, 2, &cc.StepSpec{With: map[string]string{"name": "dist", "path": "restored/here"}}); err != nil || code != 0 {
		t.Fatalf("download into dir: code=%d err=%v", code, err)
	}
	if raw, err := os.ReadFile(filepath.Join(down.dir, "restored", "here", "out", "sub", "x")); err != nil || string(raw) != "x" {
		t.Fatalf("restored/here/out/sub/x: %q %v", raw, err)
	}
	if _, _, err := down.downloadArtifact(ctx, 3, &cc.StepSpec{With: map[string]string{"name": "dist", "path": "../escape"}}); err == nil {
		t.Fatal("path outside the workspace must fail")
	}
	if code, _, err := down.downloadArtifact(ctx, 4, &cc.StepSpec{With: map[string]string{"name": "nope"}}); err == nil || code == 0 {
		t.Fatal("missing artifact must fail the step")
	}
}
