package runner

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
)

// ---------------------------------------------------------------------------
// upload-artifact / download-artifact：同一运行的作业之间传文件。归档的打包 / 解包复用依赖缓存的实现（含符号链接与越界防护），
// 暂存目录也复用 cacheStagingDir（工作区之外、随作业清理）。与缓存不同，制品的取 / 存失败都让步骤失败：它是作业间的契约，
// 不是加速手段。
// ---------------------------------------------------------------------------

// errArtifactTooLarge 归档超过制品上限。
var errArtifactTooLarge = fmt.Errorf("制品归档超过 %d 字节", cc.MaxArtifactBytes)

// artifactName 校验 with.name。
func artifactName(st *cc.StepSpec, what string) (string, error) {
	name := strings.TrimSpace(st.With["name"])
	if name == "" {
		return "", fmt.Errorf("%s 需要 with.name", what)
	}
	if !cc.ValidArtifactName(name) {
		return "", fmt.Errorf("制品名 %q 不合法：字母或数字开头，只含字母、数字、点、下划线、连字符，至多 %d 个字符", name, cc.MaxArtifactNameLen)
	}
	return name, nil
}

// uploadArtifact 内置步骤 upload-artifact：with.name（必填）、with.paths（必填；换行或逗号分隔的工作区相对路径）。
// 步骤时即打包上传（后续作业要用），同名覆盖。
func (j *job) uploadArtifact(ctx context.Context, stepNo int32, st *cc.StepSpec) (int, *cc.Reports, error) {
	name, err := artifactName(st, cc.BuiltinUploadArtifact)
	if err != nil {
		return 1, nil, err
	}
	if strings.TrimSpace(st.With["paths"]) == "" {
		return 1, nil, fmt.Errorf("%s 需要 with.paths", cc.BuiltinUploadArtifact)
	}
	paths, err := j.cachePaths(st.With["paths"])
	if err != nil {
		return 1, nil, err
	}
	endGroup := j.group(ctx, stepNo, "上传制品 "+name)
	defer endGroup()
	staging := j.cacheStagingDir()
	if err := os.MkdirAll(staging, 0o700); err != nil {
		return 1, nil, fmt.Errorf("创建暂存目录失败：%w", err)
	}
	archive := filepath.Join(staging, fmt.Sprintf("artifact-%d.tar.gz", stepNo))
	defer func() { _ = os.Remove(archive) }()
	size, sha, n, err := j.packCache(ctx, paths, archive)
	if err != nil {
		return 1, nil, fmt.Errorf("打包制品失败：%w", err)
	}
	if n == 0 {
		return 1, nil, fmt.Errorf("with.paths 没有匹配到任何文件，没有可上传的内容")
	}
	if size > cc.MaxArtifactBytes {
		return 1, nil, errArtifactTooLarge
	}
	f, err := os.Open(archive)
	if err != nil {
		return 1, nil, err
	}
	defer func() { _ = f.Close() }()
	err = j.eng.ArtifactPut(ctx, j.task.JobID, j.task.LeaseToken, name, size, sha, n, f)
	switch {
	case errors.Is(err, errLeaseLost):
		j.interrupt(causeLeaseLost)
		return 1, nil, err
	case err != nil:
		return 1, nil, fmt.Errorf("上传制品 %s 失败：%w", name, err)
	}
	j.logf(ctx, stepNo, "制品 %s 已上传：%d 个条目，%d 字节（保留 %d 天）", name, n, size, cc.ArtifactRetentionDays)
	return 0, nil, nil
}

// downloadArtifact 内置步骤 download-artifact：with.name（必填）、with.path（可选；解到工作区内的该目录，缺省工作区根，
// 归档里的相对路径保持不变）。制品不存在（上游未上传或已过期）即失败。
func (j *job) downloadArtifact(ctx context.Context, stepNo int32, st *cc.StepSpec) (int, *cc.Reports, error) {
	name, err := artifactName(st, cc.BuiltinDownloadArtifact)
	if err != nil {
		return 1, nil, err
	}
	dest, err := j.cachePaths(firstNonEmpty(strings.TrimSpace(st.With["path"]), "."))
	if err != nil {
		return 1, nil, err
	}
	if len(dest) != 1 || strings.ContainsAny(st.With["path"], ",\n") {
		return 1, nil, fmt.Errorf("with.path 只能是一个目录")
	}
	prefix := dest[0]
	if prefix == "." {
		prefix = ""
	}
	endGroup := j.group(ctx, stepNo, "下载制品 "+name)
	defer endGroup()
	rc, size, sha, found, err := j.eng.ArtifactGet(ctx, j.task.JobID, j.task.LeaseToken, name)
	switch {
	case errors.Is(err, errLeaseLost):
		j.interrupt(causeLeaseLost)
		return 1, nil, err
	case err != nil:
		return 1, nil, fmt.Errorf("下载制品 %s 失败：%w", name, err)
	case !found:
		return 1, nil, fmt.Errorf("制品 %s 不存在：本次运行的前置作业没有以该名字上传过（检查 upload-artifact 的 with.name 与 needs），或已过保留期", name)
	}
	defer func() { _ = rc.Close() }()
	j.logf(ctx, stepNo, "制品 %s（%d 字节）解到 %s", name, size, firstNonEmpty(prefix, "工作区根"))
	n, skipped, err := j.extractArchive(ctx, rc, sha, dest, prefix)
	if skipped > 0 {
		j.logf(ctx, stepNo, "跳过 %d 个条目（硬链接、设备或越出工作区的符号链接）", skipped)
	}
	if err != nil {
		return 1, nil, fmt.Errorf("解包制品 %s 失败：%w", name, err)
	}
	j.logf(ctx, stepNo, "已解出 %d 个条目", n)
	return 0, nil, nil
}
