package sqlguard

import (
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"
)

// scanDirs 受守护的目录（相对于本包）：数据面服务的整个 data 层，以及 core 里与数据面共享表的域。
var scanDirs = []string{
	"../../notify/internal/data",
	"../../monitor/internal/data",
	"../../job/internal/data",
	"../../cmdb/internal/data",
	"../../k8s/internal/data",
	"../../ai/internal/data",
	"../../core/internal/data/job",
	"../../core/internal/data/cmdb",
	"../../core/internal/data/k8s",
	"../../core/internal/data/notify",
	"../../core/internal/data/monitor",
}

// literalPatterns 状态 / 类型列与裸字面量比较的写法。`\b` 让 last_status、relkind、inhibit_kind 这类带前缀的列名不命中。
var literalPatterns = []*regexp.Regexp{
	regexp.MustCompile(`(?i)\b(?:[a-z_]+\.)?(?:status|kind)\s*(?:=|<>|!=)\s*(?:\d+|'[a-z_]+')`),
	regexp.MustCompile(`(?i)\b(?:[a-z_]+\.)?(?:status|kind)\s+(?:NOT\s+)?IN\s*\(\s*(?:\d+|'[a-z_]+')`),
}

// allowed 白名单：文件（后缀匹配）+ 行内片段 → 理由。只收不是契约状态的列。
var allowed = []struct{ file, snippet, reason string }{
	{"notify/internal/data/event.go", "status = 1 AND email IS NOT NULL", "system_user.status：账号启用态，core 的域、无跨服务契约"},
	{"notify/internal/data/event.go", "u.status = 1", "system_user.status：账号启用态"},
	{"cmdb/internal/data/meta.go", "m.status = 1", "cmdb_model.status：资源类型启用态，core 的域、无跨服务契约"},
	{"core/internal/data/cmdb/ci.go", "status = 1 AND ($1 = ''", "system_user.status：账号启用态"},
}

func isAllowed(file, line string) bool {
	for _, a := range allowed {
		if strings.HasSuffix(filepath.ToSlash(file), a.file) && strings.Contains(line, a.snippet) {
			return true
		}
	}
	return false
}

// TestNoStatusLiteralsInDataLayers 扫描各 data 层的非测试源码（跳过以 // 起头的注释行与 Go 字符串之外的内容不做区分：
// SQL 片段都在字符串里，注释里出现同样写法也不该留着误导人）。
func TestNoStatusLiteralsInDataLayers(t *testing.T) {
	t.Parallel()
	scanned := 0
	var offenders []string
	for _, dir := range scanDirs {
		if _, err := os.Stat(dir); err != nil {
			t.Logf("skip %s: %v", dir, err)
			continue
		}
		err := filepath.WalkDir(dir, func(path string, d os.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if d.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
				return nil
			}
			scanned++
			src, err := os.ReadFile(path) //nolint:gosec // 路径来自 WalkDir 遍历本仓库源码目录，不是外部输入
			if err != nil {
				return err
			}
			for n, line := range strings.Split(string(src), "\n") {
				n++
				if strings.HasPrefix(strings.TrimSpace(line), "//") || strings.HasPrefix(strings.TrimSpace(line), "--") {
					continue
				}
				for _, re := range literalPatterns {
					if m := re.FindString(line); m != "" && !isAllowed(path, line) {
						offenders = append(offenders, path+":"+strconv.Itoa(n)+": "+strings.TrimSpace(m))
						break
					}
				}
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	if scanned == 0 {
		t.Skip("no data layers found next to kit (running outside the monorepo)")
	}
	for _, o := range offenders {
		t.Errorf("status literal in SQL, use the kit/*contract constant or SQL fragment instead: %s", o)
	}
}

// TestPatternsAndAllowlist 守护用的正则与白名单自身的行为。
func TestPatternsAndAllowlist(t *testing.T) {
	t.Parallel()
	hits := []string{
		"WHERE status = 2 AND attempts = $3",
		"status IN (1, 4) AND next_retry_time <= now()",
		"AND o.status IN (1, 2, 9) AND o.id <> e.id",
		"WHERE status NOT IN (1, 2, 9)",
		"ON CONFLICT (source_id) WHERE status IN ('pending', 'running')",
		"kind IN (1, 2) AND exec IS NOT NULL",
		"WHERE e.status <> 8 OR finish_time",
		"r.status IN ('succeeded', 'failed')",
	}
	misses := []string{
		"WHERE status = $1 AND lease_owner = $2",
		"status IN (" + "`+notifycontract.SQLDispatchClaimable+`" + ")",
		"last_status = 'never'",
		"relkind = 'r'",
		"inhibited = (inhibit_kind <> 0)",
		"publish_state = 1",
		"status = `+sqlDispatchSending+`",
	}
	match := func(s string) bool {
		for _, re := range literalPatterns {
			if re.MatchString(s) {
				return true
			}
		}
		return false
	}
	for _, s := range hits {
		if !match(s) {
			t.Errorf("must flag %q", s)
		}
	}
	for _, s := range misses {
		if match(s) {
			t.Errorf("must not flag %q", s)
		}
	}
	if !isAllowed("/x/notify/internal/data/event.go", "AND u.status = 1 AND") || isAllowed("/x/notify/internal/data/dispatch.go", "status = 2") {
		t.Fatal("allowlist must match by file suffix and snippet")
	}
}
