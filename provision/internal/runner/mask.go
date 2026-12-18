package runner

import (
	"encoding/json"
	"regexp"
	"strings"
	"unicode/utf8"

	pc "github.com/lanyulei/reborn/backend/kit/provisioncontract"
	"github.com/lanyulei/reborn/backend/kit/secretmask"
)

// sensitiveText 变更集里敏感值的替身（契约常量的包内别名）。
const sensitiveText = pc.SensitiveText

// sensitiveKey 键名像凭据的属性（设计文档第 8 节：打码不只信 provider 的敏感标记，再按键名规则打一遍）。
// 只认「以这些词结尾」的键：db_password、client_secret、auth_token 命中；secret_name、token_ttl 不命中。
var sensitiveKey = regexp.MustCompile(`(?i)(^|[_\-.])(password|passwd|secret|token|private_key|secret_key|access_key)$`)

// taskSecrets 一个任务里全部需要掩码的值：注入执行器的每个环境变量取值（云凭据）、敏感变量的字符串取值、
// 领取令牌、节点的接入令牌及其密钥部分。用于日志与失败原因；变更集用 variableSecrets。
func taskSecrets(t *pc.Task, runnerToken string) []string {
	out := make([]string, 0, len(t.Env)+len(t.SensitiveVariables)+3)
	for _, v := range t.Env {
		out = append(out, v)
	}
	out = append(out, variableSecrets(t)...)
	out = append(out, t.LeaseToken, runnerToken)
	if _, secret, ok := pc.ParseRunnerToken(runnerToken); ok {
		out = append(out, secret)
	}
	return out
}

// variableSecrets 敏感变量的字符串取值（列表 / 映射取其中的字符串叶子）。它只取决于修订：计划类运行与执行类
// 运行用的是同一个修订，两次得到的集合相同——变更集的打码只能用这样的集合。环境变量取值（计划用只读凭据、
// 执行用写凭据或临时凭据）、领取令牌、转发口随机数每次运行都不同，拿它们给变更集打码，同一份计划文件两次
// 导出的变更集就可能不同，执行前的摘要核对永远过不了。
func variableSecrets(t *pc.Task) []string {
	var out []string
	for _, name := range t.SensitiveVariables {
		raw, ok := t.Variables[name]
		if !ok {
			continue
		}
		var v any // 敏感变量的取值形状不定（字符串 / 列表 / 映射），只在这里过一次取字符串叶子
		if json.Unmarshal(raw, &v) != nil {
			continue
		}
		out = stringLeaves(out, v)
	}
	return out
}

// stringLeaves 把 v 里的全部字符串叶子追加到 out。
func stringLeaves(out []string, v any) []string {
	switch x := v.(type) {
	case string:
		out = append(out, x)
	case []any:
		for _, e := range x {
			out = stringLeaves(out, e)
		}
	case map[string]any:
		for _, e := range x {
			out = stringLeaves(out, e)
		}
	}
	return out
}

// maskTree 把一棵 JSON 值树（json.Decoder + UseNumber 解出的形状）里的字符串过一遍掩码：键名像凭据的属性，
// 其下的非空字符串整个换成 sensitiveText；其余字符串里出现的敏感变量取值换成掩码替身。原地改写映射与列表，
// 返回改写后的值。结果只取决于输入与 m 的集合——计划时与执行前各算一次，必须逐字节相同，所以 m 只能由
// variableSecrets 构造。
func maskTree(v any, m *secretmask.Masker, underSensitiveKey bool) any {
	switch x := v.(type) {
	case string:
		if x == sensitiveText {
			return x
		}
		if underSensitiveKey && x != "" {
			return sensitiveText
		}
		return m.Mask(x)
	case []any:
		for i, e := range x {
			x[i] = maskTree(e, m, underSensitiveKey)
		}
	case map[string]any:
		for k, e := range x {
			x[k] = maskTree(e, m, underSensitiveKey || sensitiveKey.MatchString(k))
		}
	}
	return v
}

// truncate 把 s 截到至多 n 个字符（不把字符切成两半）。
func truncate(s string, n int) string {
	if len(s) <= n {
		return s // 字节数不超，字符数必不超
	}
	if utf8.RuneCountInString(s) <= n {
		return s
	}
	count := 0
	for i := range s {
		if count == n-1 {
			return s[:i] + "…"
		}
		count++
	}
	return s
}

// maskedError 失败原因：先掩码，再压成单段、截到契约上限。
func maskedError(m *secretmask.Masker, s string) string {
	return truncate(strings.TrimSpace(strings.ToValidUTF8(m.Mask(s), "�")), pc.MaxErrorLen)
}
