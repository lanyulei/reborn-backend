package netguard

import (
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"testing"
)

// bareClientPattern 裸出站构件：这些字面量出现在非测试代码里，就意味着有一条出站路径没有经过本包的策略。
var bareClientPattern = regexp.MustCompile(`\b(?:http\.Client|http\.Transport|net\.Dialer)\{|\bnet\.Dial(?:Timeout)?\(|\.DialTLS(?:Context)?\s*=`)

// dialerPattern 自建拨号器：哪怕文件 import 了本包，自建拨号器也会绕开策略。http.Transport 的 DialTLS /
// DialTLSContext 也算——设了它，https 目标就不经 DialContext（本包 Dialer.Transport 会接管预置的，服务代码不得自己再设）。
var dialerPattern = regexp.MustCompile(`\bnet\.Dialer\{|\bnet\.Dial(?:Timeout)?\(|\.DialTLS(?:Context)?\s*=|\bDialTLS(?:Context)?:`)

// bareClientAllowlist 允许裸构件的文件（相对 backend 根目录）与理由。只收平台内部地址（core ↔ 数据面、执行节点 →
// 引擎、Agent → 数据面、插件 unix socket）与纳管集群的 API Server（地址天然在私网，字面量在 core 保存时另查）。
// 面向用户 / 管理员可配置地址的出站一律不得加进来——改用 netguard.NewClient / Transport / NewDialer。
var bareClientAllowlist = map[string]string{
	"core/internal/server/k8s_gov.go":            "core → k8s 数据面（平台内部地址）",
	"core/internal/pkg/aiplane/client.go":        "core → ai 数据面（平台内部地址）",
	"core/internal/pkg/k8splane/client.go":       "core → k8s 数据面（平台内部地址）",
	"core/internal/pkg/cicdplane/client.go":      "core → 持续交付引擎（平台内部地址）",
	"core/internal/pkg/telemetryplane/client.go": "core → 日志链路数据面（平台内部地址）",
	"ai/internal/data/core/client.go":            "ai → core（平台内部地址）",
	"ai/internal/data/assistant/loopback.go":     "ai → core 工具回环（平台内部地址）",
	"job/internal/runner/client.go":              "执行节点 → 引擎（平台内部地址）",
	"cicd/internal/runner/client.go":             "持续交付执行节点 → 引擎（平台内部地址）",
	"provision/internal/runner/client.go":        "资源编排执行节点 → 引擎（平台内部地址）",
	"k8s/internal/agent/agent.go":                "Agent → k8s 数据面（平台内部地址）",
	"k8s/internal/data/kube/conn.go":             "纳管集群的 API Server：地址天然在私网，字面量由 core 的 biz/k8s 保存时判定",
	"k8s/internal/data/kube/shell.go":            "复用 conn.go 的集群传输层",
	"k8s/internal/data/kube/file.go":             "复用 conn.go 的集群传输层",
	"kit/plugin/host/process.go":                 "宿主 → 插件进程的 unix socket",
	"k8s/hack/scale/main.go":                     "压测工具，不随服务发布",
	"notify/examples/channel-plugin/main.go":     "插件示例，不随服务发布",
}

// skipDirs 不扫描的目录名。
var skipDirs = map[string]bool{".git": true, ".claude": true, "node_modules": true, "vendor": true, "testdata": true}

// TestNoBareOutboundClients 守护测试：全仓非测试代码里不得再出现没有经过本包策略的 http.Client / http.Transport /
// net.Dialer 字面量。import 了本包的文件允许构造 http.Client / http.Transport（它们把 Transport / DialContext 接到
// 本包上），但自建 net.Dialer 仍然不行。
func TestNoBareOutboundClients(t *testing.T) {
	t.Parallel()
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("runtime.Caller")
	}
	root := filepath.Clean(filepath.Join(filepath.Dir(file), "..", ".."))
	self := filepath.ToSlash(filepath.Join("kit", "netguard"))
	var offenders []string
	err := filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, _ := filepath.Rel(root, path)
		rel = filepath.ToSlash(rel)
		if d.IsDir() {
			if skipDirs[d.Name()] || rel == self {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(rel, ".go") || strings.HasSuffix(rel, "_test.go") {
			return nil
		}
		if _, ok := bareClientAllowlist[rel]; ok {
			return nil
		}
		src, err := os.ReadFile(path) //nolint:gosec // 守护测试按设计遍历仓库源码
		if err != nil {
			return err
		}
		text := string(src)
		guarded := strings.Contains(text, `"github.com/lanyulei/reborn/backend/kit/netguard"`)
		pattern := bareClientPattern
		if guarded {
			pattern = dialerPattern
		}
		if loc := pattern.FindStringIndex(text); loc != nil {
			line := 1 + strings.Count(text[:loc[0]], "\n")
			offenders = append(offenders, rel+":"+strconv.Itoa(line)+": "+text[loc[0]:loc[1]])
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, o := range offenders {
		t.Errorf("bare outbound client: %s — route it through kit/netguard (NewClient / Transport / NewDialer), or add it to bareClientAllowlist with a reason if the target is a platform-internal address", o)
	}
	for rel := range bareClientAllowlist {
		if _, err := os.Stat(filepath.Join(root, filepath.FromSlash(rel))); err != nil {
			t.Errorf("allowlist entry %s no longer exists; remove it", rel)
		}
	}
}
