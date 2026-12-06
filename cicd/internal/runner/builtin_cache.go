package runner

import (
	"archive/tar"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"syscall"

	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
)

// 内置步骤 cache 与制品共用的归档打包 / 解包实现（符号链接、越界与元数据目录防护）。

// ---------------------------------------------------------------------------
// cache
// ---------------------------------------------------------------------------

// cacheStagingRoot 工作目录下打包缓存归档的暂存目录（<作业 ID>/ 一个）：在工作区之外，容器写不到。
const cacheStagingRoot = ".cache-staging"

// cacheMiss 一个未命中的缓存步骤：作业的步骤全部成功后把 paths 打包、按 key 上传。
type cacheMiss struct {
	key   string
	paths []string // 工作树相对路径（斜杠、已清理、已校验）
}

// hashRef 缓存键里由节点求值的 ${hash(<glob>[, <glob>...])}（引擎展开 ${VAR} 时原样保留）。
var hashRef = regexp.MustCompile(`\$\{hash\(([^(){}]*)\)\}`)

// errCacheTooLarge 归档超过单条上限。
var errCacheTooLarge = fmt.Errorf("归档超过 %d 字节", cc.MaxCacheEntryBytes)

// cacheStagingDir 本作业的缓存暂存目录（宿主机路径），cleanup 时删除。
func (j *job) cacheStagingDir() string {
	return filepath.Join(j.cfg.WorkDir, cacheStagingRoot, j.task.JobID)
}

// cacheRestore 内置步骤 cache 的恢复阶段。with.key（必填；${VAR} 已由引擎展开，${hash(glob, ...)} 在此求值）、
// with.paths（必填；换行或逗号分隔的工作区相对路径）、with.restore_keys（可选；换行或逗号分隔的备选前缀，同样可用
// ${hash()}，至多 MaxCacheRestoreKeys 个）：精确键未命中时引擎按顺序取每个前缀下最近使用的条目。
// 命中则把归档解到工作树；主键未命中（含按备选前缀命中、取不到、校验不过等软失败）记下来，作业成功后由 saveCaches
// 按主键打包上传。只有参数不合法与租约失效让步骤失败：缓存是加速手段，引擎暂时不可达不该让作业失败。
func (j *job) cacheRestore(ctx context.Context, stepNo int32, st *cc.StepSpec) (int, *cc.Reports, error) {
	key, err := j.expandCacheKey(strings.TrimSpace(st.With["key"]))
	if err != nil {
		return 1, nil, err
	}
	paths, err := j.cachePaths(st.With["paths"])
	if err != nil {
		return 1, nil, err
	}
	restoreKeys, err := j.expandRestoreKeys(st.With["restore_keys"], key)
	if err != nil {
		return 1, nil, err
	}
	endGroup := j.group(ctx, stepNo, "恢复缓存 "+key)
	defer endGroup()
	rc, size, sha, matched, hit, err := j.eng.CacheGet(ctx, j.task.JobID, j.task.LeaseToken, key, restoreKeys)
	switch {
	case errors.Is(err, errLeaseLost):
		j.interrupt(causeLeaseLost)
		return 1, nil, err
	case errors.Is(err, errCacheRejected):
		// 缓存已停用或项目配额用尽：保存也不会成功，不记未命中。
		j.logf(ctx, stepNo, "缓存不可用（已停用或超出配额），跳过 %s", key)
		return 0, nil, nil
	case err != nil:
		j.logf(ctx, stepNo, "取缓存 %s 失败，按未命中处理：%v", key, err)
	case hit:
		if matched == key {
			j.logf(ctx, stepNo, "缓存命中 %s（%d 字节）", key, size)
		} else {
			j.logf(ctx, stepNo, "缓存按备选前缀命中 %s（%d 字节）；主键 %s 未命中，作业成功后按主键保存", matched, size, key)
		}
		n, skipped, err := j.extractCache(ctx, rc, sha, paths)
		_ = rc.Close()
		if skipped > 0 {
			j.logf(ctx, stepNo, "跳过 %d 个条目（硬链接、设备或越出工作区的符号链接）", skipped)
		}
		if err == nil {
			j.logf(ctx, stepNo, "已恢复 %d 个条目", n)
			if matched == key {
				return 0, nil, nil
			}
		}
		if ctx.Err() != nil {
			return 1, nil, ctx.Err()
		}
		if err != nil {
			j.logf(ctx, stepNo, "恢复缓存 %s 失败，按未命中处理（已解出的部分留在工作区）：%v", matched, err)
		}
	default:
		j.logf(ctx, stepNo, "缓存未命中 %s", key)
	}
	for _, m := range j.cacheMisses {
		if m.key == key {
			return 0, nil, nil
		}
	}
	j.cacheMisses = append(j.cacheMisses, cacheMiss{key: key, paths: paths})
	return 0, nil, nil
}

// expandRestoreKeys 解析并求值 with.restore_keys：换行或逗号分隔，每项与主键同样展开 ${hash()}，去重、去掉与主键相同的项，
// 至多 MaxCacheRestoreKeys 个。
func (j *job) expandRestoreKeys(raw, key string) ([]string, error) {
	var out []string
	seen := map[string]struct{}{key: {}}
	for _, rk := range strings.FieldsFunc(raw, func(r rune) bool { return r == '\n' || r == ',' }) {
		if rk = strings.TrimSpace(rk); rk == "" {
			continue
		}
		expanded, err := j.expandCacheKey(rk)
		if err != nil {
			return nil, fmt.Errorf("restore_keys：%w", err)
		}
		if _, dup := seen[expanded]; dup {
			continue
		}
		seen[expanded] = struct{}{}
		out = append(out, expanded)
	}
	if len(out) > cc.MaxCacheRestoreKeys {
		return nil, fmt.Errorf("restore_keys 至多 %d 个", cc.MaxCacheRestoreKeys)
	}
	return out, nil
}

// expandCacheKey 求值键里的 ${hash(...)}：每个通配在工作树里匹配普通文件（排序后），对「相对路径 \0 内容」依次做
// sha256 取前 16 个十六进制字符；一个文件都没匹配到时为 nofiles。最终键须非空、不超过 MaxCacheKeyLen、只含可打印 ASCII
// （它进请求头、也进日志）。
func (j *job) expandCacheKey(key string) (string, error) {
	if key == "" {
		return "", fmt.Errorf("cache 需要 with.key")
	}
	var evalErr error
	expanded := hashRef.ReplaceAllStringFunc(key, func(ref string) string {
		if evalErr != nil {
			return ref
		}
		var patterns []string
		for _, p := range strings.Split(hashRef.FindStringSubmatch(ref)[1], ",") {
			if p = strings.TrimSpace(p); p != "" {
				patterns = append(patterns, filepath.ToSlash(p))
			}
		}
		if len(patterns) == 0 {
			evalErr = fmt.Errorf("缓存键 %s 里的 hash() 需要至少一个通配", key)
			return ref
		}
		sum, err := j.hashFiles(patterns)
		if err != nil {
			evalErr = fmt.Errorf("求值缓存键 %s 失败：%w", key, err)
			return ref
		}
		return sum
	})
	if evalErr != nil {
		return "", evalErr
	}
	if len(expanded) > cc.MaxCacheKeyLen {
		return "", fmt.Errorf("缓存键 %s 展开后超过 %d 个字符", key, cc.MaxCacheKeyLen)
	}
	for i := 0; i < len(expanded); i++ {
		if c := expanded[i]; c < ' ' || c >= 0x7f {
			return "", fmt.Errorf("缓存键 %s 展开后含有不可打印或非 ASCII 字符", key)
		}
	}
	return expanded, nil
}

// hashFiles 计算一组通配匹配到的文件的摘要（见 expandCacheKey）。
func (j *job) hashFiles(patterns []string) (string, error) {
	files := j.glob(patterns)
	if len(files) == 0 {
		return "nofiles", nil
	}
	sort.Strings(files)
	root := j.workTree()
	h := sha256.New()
	for _, f := range files {
		p, err := j.fileInTree(f)
		if err != nil {
			return "", err
		}
		rel, _ := filepath.Rel(root, f)
		_, _ = h.Write([]byte(filepath.ToSlash(rel)))
		_, _ = h.Write([]byte{0})
		if err := copyRegular(h, p); err != nil {
			return "", err
		}
	}
	return hex.EncodeToString(h.Sum(nil))[:16], nil
}

// copyRegular 把工作树里的普通文件内容写到 w：不跟随符号链接，打开后再按 fd 确认是普通文件。
func copyRegular(w io.Writer, p string) error {
	f, err := os.OpenFile(p, os.O_RDONLY|syscall.O_NOFOLLOW, 0)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	fi, err := f.Stat()
	if err != nil {
		return err
	}
	if !fi.Mode().IsRegular() {
		return fmt.Errorf("%q 不是普通文件", p)
	}
	_, err = io.Copy(w, f)
	return err
}

// cachePaths 解析 with.paths：换行或逗号分隔、相对工作树；拒绝绝对路径、~、.. 与元数据目录。返回去重后的斜杠路径。
func (j *job) cachePaths(raw string) ([]string, error) {
	var out []string
	seen := map[string]struct{}{}
	for _, p := range strings.FieldsFunc(raw, func(r rune) bool { return r == '\n' || r == ',' }) {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		if filepath.IsAbs(p) || strings.HasPrefix(p, "~") {
			return nil, fmt.Errorf("缓存路径 %q 必须是工作区内的相对路径", p)
		}
		clean := filepath.Clean(filepath.FromSlash(p))
		if clean == ".." || strings.HasPrefix(clean, ".."+string(filepath.Separator)) {
			return nil, fmt.Errorf("缓存路径 %q 越出工作区", p)
		}
		if _, err := j.resolveInTree(clean); err != nil {
			return nil, err
		}
		rel := filepath.ToSlash(clean)
		if j.isMetaPath(rel) {
			return nil, fmt.Errorf("缓存路径 %q 落在执行节点的元数据目录里", p)
		}
		if _, dup := seen[rel]; dup {
			continue
		}
		seen[rel] = struct{}{}
		out = append(out, rel)
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("cache 需要 with.paths")
	}
	return out, nil
}

// isMetaPath 报告工作树相对路径（斜杠）是否落在元数据目录里（只有应用在仓库根时元数据目录才在工作树内）。
func (j *job) isMetaPath(rel string) bool {
	if j.subdir() != "" {
		return false
	}
	return rel == metaDir || strings.HasPrefix(rel, metaDir+"/")
}

// underPaths 报告 rel 是否落在 paths 之下。
func underPaths(rel string, paths []string) bool {
	for _, p := range paths {
		if p == "." || rel == p || strings.HasPrefix(rel, p+"/") {
			return true
		}
	}
	return false
}

// cacheEntryPath 校验归档条目名：相对、Clean 后不含 ..、在工作树内、落在本步骤声明的 paths 之下、不在元数据目录里。
// 返回相对（斜杠）与绝对路径；根目录本身返回空 rel。
func (j *job) cacheEntryPath(name string, paths []string) (rel, abs string, err error) {
	name = strings.TrimSuffix(name, "/")
	if name == "" || strings.HasPrefix(name, "/") || filepath.IsAbs(name) {
		return "", "", fmt.Errorf("归档条目名 %q 不合法", name)
	}
	clean := filepath.Clean(filepath.FromSlash(name))
	if clean == "." {
		return "", "", nil
	}
	if clean == ".." || strings.HasPrefix(clean, ".."+string(filepath.Separator)) {
		return "", "", fmt.Errorf("归档条目 %q 越出工作区", name)
	}
	if abs, err = j.resolveInTree(clean); err != nil {
		return "", "", err
	}
	rel = filepath.ToSlash(clean)
	if j.isMetaPath(rel) {
		return "", "", fmt.Errorf("归档条目 %q 落在执行节点的元数据目录里", name)
	}
	if !underPaths(rel, paths) {
		return "", "", fmt.Errorf("归档条目 %q 不在本步骤声明的 paths 之下", name)
	}
	return rel, abs, nil
}

// extractCache 边校验摘要边把归档流解到工作树。条目名经 cacheEntryPath 校验；硬链接、设备等跳过；符号链接只在目标
// （从真实父目录解析）仍在工作树内时创建、且不覆盖已有条目；解出的总量与单文件都不超过 MaxCacheEntryBytes。
// 工作树是容器写过的：每个条目的父目录都解析符号链接确认仍在树内（确认过的目录本次解包不会再替换——只删文件、不删目录）。
// 目录 0777、文件 mode|0666（与检出一致，之后任意 uid 的容器都能写）。返回解出与跳过的条目数。
func (j *job) extractCache(ctx context.Context, body io.Reader, wantSha string, paths []string) (n, skipped int, err error) {
	return j.extractArchive(ctx, body, wantSha, paths, "")
}

// extractArchive extractCache 的实现；prefix 非空时（制品下载到指定目录）每个条目名前加上它，并以它作为允许范围。
func (j *job) extractArchive(ctx context.Context, body io.Reader, wantSha string, paths []string, prefix string) (n, skipped int, err error) {
	if prefix != "" {
		paths = []string{prefix}
	}
	root := j.workTree()
	realRoot, err := filepath.EvalSymlinks(root)
	if err != nil {
		return 0, 0, err
	}
	inRealTree := func(p string) bool {
		return p == realRoot || strings.HasPrefix(p, realRoot+string(filepath.Separator))
	}
	h := sha256.New()
	src := io.TeeReader(io.LimitReader(body, cc.MaxCacheEntryBytes+1), h)
	gz, err := gzip.NewReader(src)
	if err != nil {
		return 0, 0, fmt.Errorf("归档不是 gzip：%w", err)
	}
	tr := tar.NewReader(gz)
	verified := map[string]struct{}{}
	// dirOK 建好目录并确认它（解析符号链接后）仍在工作树内。
	dirOK := func(dir string) error {
		if _, ok := verified[dir]; ok {
			return nil
		}
		if err := os.MkdirAll(dir, 0o777); err != nil { //nolint:gosec // 工作区目录对容器任意 uid 可写
			return err
		}
		real, err := filepath.EvalSymlinks(dir)
		if err != nil {
			return err
		}
		if !inRealTree(real) {
			return fmt.Errorf("目录 %q 经符号链接越出工作区", dir)
		}
		verified[dir] = struct{}{}
		return nil
	}
	var total int64
	for {
		if err := ctx.Err(); err != nil {
			return n, skipped, err
		}
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return n, skipped, fmt.Errorf("读归档失败：%w", err)
		}
		name := hdr.Name
		if prefix != "" {
			name = prefix + "/" + strings.TrimPrefix(name, "./")
		}
		rel, abs, err := j.cacheEntryPath(name, paths)
		if err != nil {
			return n, skipped, err
		}
		if rel == "" {
			continue
		}
		switch hdr.Typeflag {
		case tar.TypeDir:
			if err := dirOK(abs); err != nil {
				return n, skipped, err
			}
		case tar.TypeReg:
			if hdr.Size < 0 || hdr.Size > cc.MaxCacheEntryBytes-total {
				return n, skipped, fmt.Errorf("归档解出的内容超过 %d 字节", cc.MaxCacheEntryBytes)
			}
			if err := dirOK(filepath.Dir(abs)); err != nil {
				return n, skipped, err
			}
			if err := removeNonDir(abs); err != nil {
				return n, skipped, err
			}
			perm := fs.FileMode(hdr.Mode&0o777) | 0o666 //nolint:gosec // 只取权限位
			f, err := os.OpenFile(abs, os.O_WRONLY|os.O_CREATE|os.O_EXCL|syscall.O_NOFOLLOW, perm)
			if err != nil {
				return n, skipped, err
			}
			written, err := io.Copy(f, tr)
			if cerr := f.Close(); err == nil {
				err = cerr
			}
			if err != nil {
				return n, skipped, err
			}
			if written != hdr.Size {
				return n, skipped, fmt.Errorf("归档条目 %s 的内容不完整", rel)
			}
			total += written
			// umask 会削掉 OpenFile 给的权限位，显式设一次。
			if err := os.Chmod(abs, perm); err != nil {
				return n, skipped, err
			}
		case tar.TypeSymlink:
			if err := dirOK(filepath.Dir(abs)); err != nil {
				return n, skipped, err
			}
			link := hdr.Linkname
			realDir, err := filepath.EvalSymlinks(filepath.Dir(abs))
			if err != nil {
				return n, skipped, err
			}
			if link == "" || filepath.IsAbs(link) || !inRealTree(filepath.Clean(filepath.Join(realDir, filepath.FromSlash(link)))) {
				skipped++
				continue
			}
			if _, err := os.Lstat(abs); err == nil {
				// 已有同名条目（可能是目录）：不覆盖，免得后面的条目经它写到别处。
				skipped++
				continue
			}
			if err := os.Symlink(link, abs); err != nil {
				return n, skipped, err
			}
		default:
			skipped++
			continue
		}
		n++
	}
	// 把流读完（gzip 尾部等），摘要才覆盖整个响应体。
	if _, err := io.Copy(io.Discard, src); err != nil {
		return n, skipped, err
	}
	if got := hex.EncodeToString(h.Sum(nil)); got != wantSha {
		return n, skipped, fmt.Errorf("归档摘要不符（引擎 %s，实际 %s）", wantSha, got)
	}
	// 解出的目录对容器里的非 root 用户也可写（含 MkdirAll 补出的中间目录）；只走确认过仍在树内的路径。
	for _, p := range paths {
		top := filepath.Join(root, filepath.FromSlash(p))
		if _, err := j.realInTree(top); err != nil {
			continue
		}
		_ = filepath.WalkDir(top, func(q string, d fs.DirEntry, err error) error {
			if err != nil || !d.IsDir() {
				return nil
			}
			if r, _ := filepath.Rel(root, q); j.isMetaPath(filepath.ToSlash(r)) {
				return fs.SkipDir
			}
			_ = os.Chmod(q, 0o777) //nolint:gosec // 工作区目录对容器任意 uid 可写
			return nil
		})
	}
	return n, skipped, nil
}

// removeNonDir 删掉路径上已有的非目录条目（文件或符号链接），给新文件让位。
func removeNonDir(p string) error {
	fi, err := os.Lstat(p)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if fi.IsDir() {
		return fmt.Errorf("%q 已是目录，不能用文件覆盖", p)
	}
	return os.Remove(p)
}

// saveCaches 作业的步骤全部成功后，把未命中的缓存逐个打包上传（作业级日志；除租约失效外都是软失败，只记日志）。
func (j *job) saveCaches(ctx context.Context) {
	if len(j.cacheMisses) == 0 {
		return
	}
	staging := j.cacheStagingDir()
	if err := os.MkdirAll(staging, 0o700); err != nil {
		j.logf(ctx, logStepJob, "创建缓存暂存目录失败，跳过保存缓存：%v", err)
		return
	}
	for i, m := range j.cacheMisses {
		if ctx.Err() != nil {
			return
		}
		endGroup := j.group(ctx, logStepJob, "保存缓存 "+m.key)
		archive := filepath.Join(staging, fmt.Sprintf("%d.tar.gz", i))
		err := j.saveCache(ctx, m, archive)
		_ = os.Remove(archive)
		switch {
		case err == nil:
		case errors.Is(err, errLeaseLost):
			endGroup()
			j.interrupt(causeLeaseLost)
			return
		case errors.Is(err, errCacheRejected):
			j.logf(ctx, logStepJob, "引擎拒绝保存缓存 %s（超过单条上限或项目配额）", m.key)
		default:
			j.logf(ctx, logStepJob, "保存缓存 %s 失败：%v", m.key, err)
		}
		endGroup()
	}
}

// saveCache 把一个未命中的缓存打包到 archive 并上传。
func (j *job) saveCache(ctx context.Context, m cacheMiss, archive string) error {
	size, sha, n, err := j.packCache(ctx, m.paths, archive)
	if err != nil {
		return err
	}
	if n == 0 {
		j.logf(ctx, logStepJob, "没有可保存的内容，跳过 %s", m.key)
		return nil
	}
	f, err := os.Open(archive)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	if err := j.eng.CachePut(ctx, j.task.JobID, j.task.LeaseToken, m.key, size, sha, f); err != nil {
		return err
	}
	j.logf(ctx, logStepJob, "缓存已保存 %s（%d 字节）", m.key, size)
	return nil
}

// limitedWriter 累计写入字节数，超过 limit 即报 errCacheTooLarge。
type limitedWriter struct {
	w     io.Writer
	n     int64
	limit int64
}

func (l *limitedWriter) Write(p []byte) (int, error) {
	if l.n+int64(len(p)) > l.limit {
		return 0, errCacheTooLarge
	}
	n, err := l.w.Write(p)
	l.n += int64(n)
	return n, err
}

// packCache 把 paths 打成 tar.gz 写到 archive（工作区之外），边写边算 sha256，超过单条上限即停。不存在或经符号链接
// 越出工作树的路径跳过（记一行日志）；目录递归、符号链接按链接收录（不跟随）、普通文件打开后按 fd 确认，其余类型跳过。
// 返回归档大小、摘要与条目数。
func (j *job) packCache(ctx context.Context, paths []string, archive string) (size int64, sha string, n int, err error) {
	f, err := os.OpenFile(archive, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return 0, "", 0, err
	}
	defer func() { _ = f.Close() }()
	h := sha256.New()
	lw := &limitedWriter{w: io.MultiWriter(f, h), limit: cc.MaxCacheEntryBytes}
	gz := gzip.NewWriter(lw)
	tw := tar.NewWriter(gz)
	root := j.workTree()
	for _, p := range paths {
		abs := filepath.Join(root, filepath.FromSlash(p))
		if _, err := os.Lstat(abs); errors.Is(err, fs.ErrNotExist) {
			j.logf(ctx, logStepJob, "路径 %s 不存在，跳过", p)
			continue
		}
		if _, err := j.realInTree(abs); err != nil {
			j.logf(ctx, logStepJob, "路径 %s 越出工作区，跳过：%v", p, err)
			continue
		}
		added, err := j.packTree(ctx, tw, root, abs)
		n += added
		if err != nil {
			return 0, "", n, err
		}
	}
	if err := tw.Close(); err != nil {
		return 0, "", n, err
	}
	if err := gz.Close(); err != nil {
		return 0, "", n, err
	}
	if err := f.Close(); err != nil {
		return 0, "", n, err
	}
	return lw.n, hex.EncodeToString(h.Sum(nil)), n, nil
}

// packTree 把 abs（文件、目录或符号链接）收进归档，条目名为相对工作树的斜杠路径；元数据目录跳过。返回收录的条目数。
func (j *job) packTree(ctx context.Context, tw *tar.Writer, root, abs string) (int, error) {
	n := 0
	err := filepath.WalkDir(abs, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		r, err := filepath.Rel(root, p)
		if err != nil {
			return err
		}
		rel := filepath.ToSlash(r)
		if rel == "." {
			return nil
		}
		if j.isMetaPath(rel) {
			if d.IsDir() {
				return fs.SkipDir
			}
			return nil
		}
		fi, err := d.Info()
		if err != nil {
			return err
		}
		switch {
		case fi.IsDir():
			hdr, err := tar.FileInfoHeader(fi, "")
			if err != nil {
				return err
			}
			hdr.Name = rel + "/"
			if err := tw.WriteHeader(hdr); err != nil {
				return err
			}
		case fi.Mode()&fs.ModeSymlink != 0:
			link, err := os.Readlink(p)
			if err != nil {
				return err
			}
			hdr, err := tar.FileInfoHeader(fi, link)
			if err != nil {
				return err
			}
			hdr.Name = rel
			if err := tw.WriteHeader(hdr); err != nil {
				return err
			}
		case fi.Mode().IsRegular():
			if err := packFile(tw, p, rel); err != nil {
				return err
			}
		default:
			return nil
		}
		n++
		return nil
	})
	return n, err
}

// packFile 把一个普通文件收进归档：不跟随符号链接，打开后按 fd 取大小与类型，头与内容取自同一次打开。
func packFile(tw *tar.Writer, p, rel string) error {
	f, err := os.OpenFile(p, os.O_RDONLY|syscall.O_NOFOLLOW, 0)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	fi, err := f.Stat()
	if err != nil {
		return err
	}
	if !fi.Mode().IsRegular() {
		return fmt.Errorf("%q 不是普通文件", p)
	}
	hdr, err := tar.FileInfoHeader(fi, "")
	if err != nil {
		return err
	}
	hdr.Name = rel
	if err := tw.WriteHeader(hdr); err != nil {
		return err
	}
	if _, err := io.CopyN(tw, f, fi.Size()); err != nil {
		return fmt.Errorf("读取 %s 失败：%w", rel, err)
	}
	return nil
}
