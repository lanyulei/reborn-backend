package biz_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/lanyulei/reborn/backend/kit/pluginhost"
)

// TestProtoPatternsMatchContract proto 文件里的命名 / 文件名正则字面量必须与 kit/pluginhost
// 的正则一致（proto 无法引用 Go 常量，靠本测试守护）。SHA-256 在 proto 里只限长度：
// 接口接受大写十六进制，由用例层转小写后再按 pluginhost.SHA256Pattern 校验。
func TestProtoPatternsMatchContract(t *testing.T) {
	t.Parallel()
	dir := filepath.Join("..", "..", "..", "api", "plugin", "v1")
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	// proto 文本里反斜杠写两次。
	esc := func(s string) string { return strings.ReplaceAll(s, `\`, `\\`) }
	want := map[string]int{
		esc(pluginhost.NamePattern.String()):     0,
		esc(pluginhost.FileNamePattern.String()): 0,
	}
	for _, e := range entries {
		if !strings.HasSuffix(e.Name(), ".proto") {
			continue
		}
		raw, err := os.ReadFile(filepath.Join(dir, e.Name())) //nolint:gosec // 测试读取仓库内 proto 文件
		if err != nil {
			t.Fatal(err)
		}
		for _, line := range strings.Split(string(raw), "\n") {
			i := strings.Index(line, `pattern: "`)
			if i < 0 {
				continue
			}
			lit := line[i+len(`pattern: "`):]
			lit = lit[:strings.Index(lit, `"`)]
			if _, ok := want[lit]; !ok {
				t.Errorf("%s: proto pattern %q is not one of the pluginhost patterns", e.Name(), lit)
				continue
			}
			want[lit]++
		}
	}
	// 接口不接受手工录入的登记信息（包名 / 版本 / 文件名 / 摘要 / 插件清单只取自宿主发现的文件），
	// proto 里剩下：插件名 + 资源类型编码 2 处命名规则（PluginItem，出参与清单共用），
	// 登记已发现的文件 1 处文件名规则。
	if n := want[esc(pluginhost.NamePattern.String())]; n != 2 {
		t.Errorf("name pattern appears %d times in protos, want 2", n)
	}
	if n := want[esc(pluginhost.FileNamePattern.String())]; n != 1 {
		t.Errorf("file name pattern appears %d times in protos, want 1", n)
	}
}
