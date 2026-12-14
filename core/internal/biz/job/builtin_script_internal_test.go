package biz

import (
	"regexp"
	"strconv"
	"strings"
	"testing"

	"github.com/lanyulei/reborn/backend/core/migrations"
	jc "github.com/lanyulei/reborn/backend/kit/jobcontract"
)

// 内置脚本（迁移 0145 的 7 条、0181 的 1 条）与内置高危规则（迁移 0075）的原文。
const builtinRulesMigration = "0075_job_phase2.up.sql"

// builtinScriptsMigrations 各迁移文件及其内置脚本条数。
var builtinScriptsMigrations = []struct {
	file  string
	count int
}{
	{"0145_job_builtin_scripts.up.sql", 7},
	{"0181_job_builtin_script_cmdb_report.up.sql", 1},
}

// reportingScripts 允许向平台发 HTTP POST 的内置脚本（curl 是它唯一的「写」动作，仍不许改动主机）。
var reportingScripts = map[string]bool{"builtin_cmdb_report_host": true}

var (
	// builtinScriptPattern 迁移里一条内置脚本：固定 ID、名字、解释器、$script$ 包着的正文、说明。
	builtinScriptPattern = regexp.MustCompile(`(?s)SELECT '([0-9a-f-]{36})'::uuid, '([^']+)', '([^']+)',\n\$script\$(.*?)\$script\$,\n\s+'([^']*)'\n`)
	// builtinRulePattern 迁移里一条内置高危规则：('id', '名称', '正则', 动作, '说明')。
	builtinRulePattern = regexp.MustCompile(`(?m)^\('([0-9a-f-]{36})', '([^']+)', '([^']+)', ([123]), '[^']*'\)[,;]$`)
	// builtinScriptName 内置数据的标识：builtin_ 前缀 + 小写字母与下划线。
	builtinScriptName = regexp.MustCompile(`^builtin_[a-z]+(_[a-z]+)*$`)
	// mutatingCommand 会改动主机的命令：内置脚本只读，一条都不该出现（按整词匹配命令位置上的写法）。
	mutatingCommand = regexp.MustCompile(`(?m)(^|[;&|(]\s*|\s)(rm|mv|cp|dd|tee|kill|pkill|killall|chmod|chown|mkdir|touch|truncate|ln|install|yum|dnf|apt|apt-get|pip|curl|wget|sudo|crontab|useradd|userdel|passwd|mount|umount|sysctl -w|iptables|sed -i)\s`)
	// serviceMutation systemctl / service 的变更子命令。
	serviceMutation = regexp.MustCompile(`systemctl\s+(--\S+\s+)*(start|stop|restart|reload|enable|disable|mask|unmask|kill|daemon-reload|set-\w+|edit|isolate)\b`)
	// fileRedirect 输出重定向到 /dev/null 与文件描述符以外的地方。
	fileRedirect = regexp.MustCompile(`>>?\s*[^&\s/]|>>?\s*/(?:[^d]|d[^e]|de[^v])`)
)

type builtinScript struct {
	id, name, interpreter, content, description string
}

func loadBuiltinScripts(t *testing.T) []builtinScript {
	t.Helper()
	var out []builtinScript
	for _, mig := range builtinScriptsMigrations {
		raw, err := migrations.FS.ReadFile(mig.file)
		if err != nil {
			t.Fatal(err)
		}
		var parsed []builtinScript
		for _, m := range builtinScriptPattern.FindAllStringSubmatch(string(raw), -1) {
			parsed = append(parsed, builtinScript{id: m[1], name: m[2], interpreter: m[3], content: m[4], description: m[5]})
		}
		// 每条 INSERT 都得被上面的正则认出来：迁移改了写法而这里没跟上时直接报错，而不是悄悄少验几条。
		if inserts := strings.Count(string(raw), "INSERT INTO job_script"); len(parsed) != inserts || len(parsed) != mig.count {
			t.Fatalf("%s: parsed %d built-in scripts out of %d INSERTs, want %d", mig.file, len(parsed), inserts, mig.count)
		}
		out = append(out, parsed...)
	}
	return out
}

func loadBuiltinRiskRules(t *testing.T) []*RiskRule {
	t.Helper()
	raw, err := migrations.FS.ReadFile(builtinRulesMigration)
	if err != nil {
		t.Fatal(err)
	}
	var out []*RiskRule
	for _, m := range builtinRulePattern.FindAllStringSubmatch(string(raw), -1) {
		action, err := strconv.ParseInt(m[4], 10, 32)
		if err != nil {
			t.Fatal(err)
		}
		r := &RiskRule{ID: m[1], Name: m[2], Pattern: m[3], Action: int32(action), Enabled: true, Version: 1}
		if err := normalizeRule(r); err != nil {
			t.Fatalf("built-in risk rule %q: %v", r.Name, err)
		}
		out = append(out, r)
	}
	if len(out) != 6 {
		t.Fatalf("parsed %d built-in risk rules, want 6", len(out))
	}
	return out
}

// 每个内置脚本都过得了脚本库的保存校验（normalizeScript）与快速执行的内容校验（Adhoc.Validate），
// 不命中任何内置高危规则（否则一提交就被拦截或转审批），并且确实只读：没有改动主机的命令、
// 没有服务启停、没有写文件的重定向。
func TestBuiltinScripts_ValidReadOnlyAndRiskFree(t *testing.T) {
	rules := loadBuiltinRiskRules(t)
	names := map[string]bool{}
	for _, b := range loadBuiltinScripts(t) {
		s := &Script{ID: b.id, Name: b.name, Interpreter: b.interpreter, Content: b.content, Description: b.description}
		if err := normalizeScript(s); err != nil {
			t.Errorf("%s: rejected by the script validation: %v", b.name, err)
			continue
		}
		if s.Name != b.name || s.Content != b.content || s.Description != b.description {
			t.Errorf("%s: validation rewrote the seeded script (stray whitespace or CRLF)", b.name)
		}
		if !builtinScriptName.MatchString(b.name) || names[b.name] {
			t.Errorf("%s: built-in script names are unique, builtin_ + letters and underscores", b.name)
		}
		names[b.name] = true
		if b.interpreter != jc.InterpreterBash || !strings.HasPrefix(b.content, "#!/bin/bash\n") || !strings.HasSuffix(b.content, "\n") {
			t.Errorf("%s: interpreter %q; scripts are bash with a shebang and a trailing newline", b.name, b.interpreter)
		}
		if !strings.Contains(b.description, "只读") || !strings.Contains(b.content, "（只读）") || strings.Contains(b.description, "**") {
			t.Errorf("%s: description and header comment must state that the script is read-only", b.name)
		}
		adhoc := jc.Adhoc{Script: s.Content, Interpreter: s.Interpreter, ScriptID: s.ID, ScriptName: s.Name, ScriptVersion: 1}
		if err := adhoc.Validate(jc.KindScript); err != nil {
			t.Errorf("%s: rejected by the quick-execution validation: %v", b.name, err)
		}
		if hits := matchRisk(rules, s.Content+"\n"); len(hits) != 0 {
			t.Errorf("%s: hits built-in risk rule %q on %q", b.name, hits[0].Name, hits[0].Match)
		}
		code := stripShellComments(b.content)
		if reportingScripts[b.name] {
			// 上报脚本只许用 curl 向平台 POST；把它换掉后仍须不含任何改动主机的命令。
			if !strings.Contains(code, "curl ") {
				t.Errorf("%s: expected to report via curl", b.name)
			}
			code = strings.ReplaceAll(code, "curl ", "report ")
		}
		if m := mutatingCommand.FindString(code); m != "" {
			t.Errorf("%s: contains a host-modifying command %q", b.name, strings.TrimSpace(m))
		}
		if m := serviceMutation.FindString(code); m != "" {
			t.Errorf("%s: changes a service: %q", b.name, m)
		}
		// 2>&1、>&2、>/dev/null 之外的重定向都算写文件；/dev/tcp 的读写打开（3<>）是建连，不落盘。
		probe := strings.NewReplacer("3<>", "", "2>&1", "", ">&2", "", ">/dev/null", "", ">=", "", "-gt", "").Replace(code)
		if m := fileRedirect.FindString(probe); m != "" {
			t.Errorf("%s: redirects output to a file: %q", b.name, m)
		}
	}
}

// stripShellComments 去掉整行注释与双引号 / 单引号里的文字（提示语里的「>」「rm」不是命令）。只用于只读性检查，
// 内置脚本的写法简单（没有 here-doc、没有跨行字符串里再嵌引号），按行处理足够。
func stripShellComments(content string) string {
	var b strings.Builder
	for _, line := range strings.Split(content, "\n") {
		if strings.HasPrefix(strings.TrimSpace(line), "#") {
			continue
		}
		b.WriteString(quotedText.ReplaceAllStringFunc(line, func(q string) string {
			// 命令替换 $( … ) 里是代码，保留；纯文字整段丢掉。
			if strings.Contains(q, "$(") {
				return q
			}
			return `""`
		}))
		b.WriteByte('\n')
	}
	return b.String()
}

// quotedText 一段不跨行的引号文字。
var quotedText = regexp.MustCompile(`"[^"\n]*"|'[^'\n]*'`)

// 只读性检查本身得抓得住东西：这几行都必须被判为「会改主机」，否则上面的用例通过了也说明不了什么。
func TestBuiltinScripts_ReadOnlyProbeCatchesWrites(t *testing.T) {
	for _, line := range []string{
		"rm -f /tmp/x\n", "echo hi > /tmp/out\n", "df -h >> report.txt\n", "ps aux | tee /tmp/ps\n",
		"systemctl restart nginx\n", "systemctl --now disable nginx\n", "if true; then kill -9 1; fi\n", "sed -i s/a/b/ /etc/hosts\n",
	} {
		code := stripShellComments(line)
		probe := strings.NewReplacer("3<>", "", "2>&1", "", ">&2", "", ">/dev/null", "", ">=", "", "-gt", "").Replace(code)
		if mutatingCommand.FindString(code) == "" && serviceMutation.FindString(code) == "" && fileRedirect.FindString(probe) == "" {
			t.Errorf("read-only probe misses %q", line)
		}
	}
}
