package biz

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"sort"
	"strings"
	"testing"
)

// chartTreeClient 只实现 packChartDir 用到的两个方法的假代码源：files 为 <目录>/<相对路径> → 内容。
type chartTreeClient struct {
	SCMClient
	files map[string]string
}

func (c chartTreeClient) ListTree(_ context.Context, _, _, dir string) ([]TreeEntry, error) {
	seen := map[string]bool{}
	var out []TreeEntry
	found := false
	for p := range c.files {
		if !strings.HasPrefix(p, dir+"/") {
			continue
		}
		found = true
		rest := strings.TrimPrefix(p, dir+"/")
		name, _, isDir := strings.Cut(rest, "/")
		if seen[name] {
			continue
		}
		seen[name] = true
		out = append(out, TreeEntry{Name: name, Dir: isDir})
	}
	if !found {
		return nil, ErrFileNotFound
	}
	return out, nil
}

func (c chartTreeClient) GetFile(_ context.Context, _, _, p string) ([]byte, error) {
	data, ok := c.files[p]
	if !ok {
		return nil, ErrFileNotFound
	}
	return []byte(data), nil
}

func tarNames(t *testing.T, archive []byte) []string {
	t.Helper()
	gr, err := gzip.NewReader(bytes.NewReader(archive))
	if err != nil {
		t.Fatal(err)
	}
	tr := tar.NewReader(gr)
	var names []string
	for {
		h, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if h.Mode != 0o644 || h.Typeflag != tar.TypeReg {
			t.Fatalf("%s: mode %o type %v", h.Name, h.Mode, h.Typeflag)
		}
		names = append(names, h.Name)
	}
	return names
}

func TestPackChartDir(t *testing.T) {
	ctx := context.Background()
	good := map[string]string{
		"deploy/chart/Chart.yaml":                "apiVersion: v2\nname: demo\nversion: 0.1.0\n",
		"deploy/chart/values.yaml":               "replicas: 1\n",
		"deploy/chart/templates/deployment.yaml": "kind: Deployment\n",
		"deploy/chart/templates/_helpers.tpl":    "{{ define \"x\" }}{{ end }}",
		"deploy/chart/charts/redis-1.0.0.tgz":    "binary",
		"deploy/chart/.helmignore":               "*.md",
		"deploy/chart/.git/HEAD":                 "ref",
	}
	t.Run("happy path", func(t *testing.T) {
		archive, err := packChartDir(ctx, chartTreeClient{files: good}, "g/p", "abc", "deploy/chart")
		if err != nil {
			t.Fatal(err)
		}
		names := tarNames(t, archive)
		want := []string{"chart/Chart.yaml", "chart/charts/redis-1.0.0.tgz", "chart/templates/_helpers.tpl", "chart/templates/deployment.yaml", "chart/values.yaml"}
		if !sort.StringsAreSorted(names) || strings.Join(names, ",") != strings.Join(want, ",") {
			t.Fatalf("entries = %v, want %v", names, want)
		}
		again, err := packChartDir(ctx, chartTreeClient{files: good}, "g/p", "abc", "deploy/chart/")
		if err != nil || !bytes.Equal(again, archive) {
			t.Fatalf("packing must be deterministic (err=%v, equal=%v)", err, bytes.Equal(again, archive))
		}
	})

	many := map[string]string{"c/Chart.yaml": "name: c\n"}
	for i := 0; i < maxChartFiles; i++ {
		many[fmt.Sprintf("c/templates/f%03d.yaml", i)] = "x"
	}
	deep := map[string]string{"c/Chart.yaml": "name: c\n", "c/" + strings.Repeat("d/", maxChartDepth+1) + "f.yaml": "x"}
	cases := []struct {
		name  string
		files map[string]string
		dir   string
		want  string
	}{
		{"missing Chart.yaml", map[string]string{"c/values.yaml": "a: 1\n"}, "c", "has no Chart.yaml"},
		{"missing directory", good, "deploy/other", "cannot list chart directory deploy/other"},
		{"too many files", many, "c", "more than 200 files"},
		{"size cap", map[string]string{"c/Chart.yaml": "name: c\n", "c/big.bin": strings.Repeat("x", maxChartBytes)}, "c", "exceeds 2 MiB"},
		{"unsafe name", map[string]string{"c/Chart.yaml": "name: c\n", "c/x..y": "x"}, "c", "unsafe name"},
		{"too deep", deep, "c", "nested deeper than"},
		{"empty dir", good, "/", "must name a directory"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := packChartDir(ctx, chartTreeClient{files: tc.files}, "g/p", "abc", tc.dir)
			if err == nil || !errorsIs(err, ErrReleaseInvalid) {
				t.Fatalf("err = %v, want ErrReleaseInvalid", err)
			}
			if !strings.Contains(Message(err), tc.want) {
				t.Fatalf("message %q does not contain %q", Message(err), tc.want)
			}
		})
	}
}
