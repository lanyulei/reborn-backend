package biz

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"fmt"
	"path"
	"sort"
	"strings"
	"time"

	kc "github.com/lanyulei/reborn/backend/kit/k8scontract"
)

// 代码仓库里的 Chart 目录打包成 Chart 包时的上限。包随发布请求内联送到 k8s 数据面，也随变更计划一起封存落库，
// 所以总大小与 k8s 契约里内联包的上限一致；文件数与目录深度防止对着一棵大树逐个文件去读。
const (
	maxChartDepth = 8
	maxChartFiles = 200
	maxChartBytes = kc.MaxHelmChartArchiveBytes
)

// chartMTime 包里每个条目的固定修改时间：同一提交打出的包字节一致，变更单固定的摘要才可比对。
var chartMTime = time.Unix(0, 0).UTC()

// packChartDir 把仓库 dir 目录（ref 对应的提交）打成 Helm 能加载的 gzip tar：条目以目录的基名为前缀
// （Helm 要求 <chart 名>/Chart.yaml），按路径排序、固定时间与 0644 权限，所以结果只随内容变化。
// 以 "." 开头的条目跳过（.git / .helmignore 等）；条目名含 ".." 或 "/" 的拒绝；charts/*.tgz 这类已打包的子 Chart 原样收入。
// 目录须含 Chart.yaml。错误为 ErrReleaseInvalid 并带出问题的路径。
func packChartDir(ctx context.Context, client SCMClient, repo, ref, dir string) ([]byte, error) {
	dir = strings.Trim(strings.TrimSpace(dir), "/")
	if dir == "" || dir == "." {
		return nil, detail(ErrReleaseInvalid, "chart_path must name a directory inside the repository")
	}
	base := path.Base(dir)
	var (
		buf   bytes.Buffer
		gw    = gzip.NewWriter(&buf)
		tw    = tar.NewWriter(gw)
		files int
		total int
		hasMD bool
	)
	var walk func(rel string, depth int) error
	walk = func(rel string, depth int) error {
		if depth > maxChartDepth {
			return detail(ErrReleaseInvalid, "chart directory %s/%s is nested deeper than %d levels", dir, rel, maxChartDepth)
		}
		full := dir
		if rel != "" {
			full = dir + "/" + rel
		}
		entries, err := client.ListTree(ctx, repo, ref, full)
		if err != nil {
			return detail(ErrReleaseInvalid, "cannot list chart directory %s: %s", full, Message(err))
		}
		sort.Slice(entries, func(i, j int) bool { return entries[i].Name < entries[j].Name })
		for _, e := range entries {
			if err := ctx.Err(); err != nil {
				return err
			}
			name := e.Name
			switch {
			case name == "" || strings.HasPrefix(name, "."):
				continue
			case strings.Contains(name, "..") || strings.Contains(name, "/") || strings.Contains(name, "\\"):
				return detail(ErrReleaseInvalid, "chart directory %s has an entry with an unsafe name: %q", full, name)
			}
			child := name
			if rel != "" {
				child = rel + "/" + name
			}
			if e.Dir {
				if err := walk(child, depth+1); err != nil {
					return err
				}
				continue
			}
			if files++; files > maxChartFiles {
				return detail(ErrReleaseInvalid, "chart directory %s has more than %d files", dir, maxChartFiles)
			}
			data, err := client.GetFile(ctx, repo, ref, dir+"/"+child)
			if err != nil {
				return detail(ErrReleaseInvalid, "cannot read %s/%s: %s", dir, child, Message(err))
			}
			if total += len(data); total > maxChartBytes {
				return detail(ErrReleaseInvalid, "chart directory %s exceeds %d MiB", dir, maxChartBytes>>20)
			}
			if rel == "" && name == "Chart.yaml" {
				hasMD = true
			}
			hdr := &tar.Header{Typeflag: tar.TypeReg, Name: base + "/" + child, Size: int64(len(data)), Mode: 0o644, ModTime: chartMTime, Format: tar.FormatPAX}
			if err := tw.WriteHeader(hdr); err != nil {
				return fmt.Errorf("pack chart %s: %w", child, err)
			}
			if _, err := tw.Write(data); err != nil {
				return fmt.Errorf("pack chart %s: %w", child, err)
			}
		}
		return nil
	}
	if err := walk("", 0); err != nil {
		return nil, err
	}
	if !hasMD {
		return nil, detail(ErrReleaseInvalid, "chart directory %s has no Chart.yaml", dir)
	}
	if err := tw.Close(); err != nil {
		return nil, fmt.Errorf("pack chart: %w", err)
	}
	if err := gw.Close(); err != nil {
		return nil, fmt.Errorf("pack chart: %w", err)
	}
	if buf.Len() > maxChartBytes {
		return nil, detail(ErrReleaseInvalid, "chart directory %s exceeds %d MiB", dir, maxChartBytes>>20)
	}
	return buf.Bytes(), nil
}

// chartDirOf 绑定里的 chart_path 在仓库里的实际目录：应用在单仓多应用（Subdir）里时补上子目录前缀（同 renderManifests）。
func chartDirOf(app *Application, chartPath string) string {
	dir := strings.Trim(strings.TrimSpace(chartPath), "/")
	if app.Subdir != "" && !strings.HasPrefix(dir, app.Subdir+"/") {
		dir = app.Subdir + "/" + dir
	}
	return dir
}

// chartSource 内联 Chart 包的来源说明（进 k8s 审计）：repo:<仓库>@<提交或分支>:<目录>。
func chartSource(repo, ref, dir string) string {
	return "repo:" + repo + "@" + ref + ":" + dir
}

// repoChart 打包仓库里的 Chart 目录并算出 HelmRequest 的 Chart 部分（Archive + Source）。ref 优先用版本的提交，
// 没有提交（如手工登记的版本）退回应用的默认分支。
func repoChart(ctx context.Context, integration *IntegrationUsecase, app *Application, version *Version, chartPath string) ([]byte, string, error) {
	_, client, err := integration.Client(ctx, app.ScmSourceID)
	if err != nil {
		return nil, "", err
	}
	ref := version.CommitSHA
	if ref == "" {
		ref = app.DefaultBranch
	}
	dir := chartDirOf(app, chartPath)
	archive, err := packChartDir(ctx, client, app.Repo, ref, dir)
	if err != nil {
		return nil, "", err
	}
	return archive, chartSource(app.Repo, ref, dir), nil
}
