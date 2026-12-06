package biz

import (
	"math"
	"regexp"
	"sort"
	"strings"

	"github.com/go-kratos/kratos/v3/errors"
)

// ---------------------------------------------------------------------------
// secretscan：保存流水线定义与各层变量时拒绝明文凭据（设计 §3.3 / §7.1）。只做两类判定：
//   - 已知格式的令牌 / 私钥（前缀或结构唯一，误报率极低）；
//   - 「像凭据的键名 = 高熵长串」：键名含 password / secret / token / api_key 等，且值长且字符分布接近随机。
// 命中返回行号（YAML）或变量名，提示改用凭据。不做模糊猜测，宁可漏判也不拦合法配置。
// ---------------------------------------------------------------------------

// SecretHit 一处疑似明文凭据。
type SecretHit struct {
	// Line YAML 里的行号（从 1 起）；变量扫描为 0。
	Line int
	// Where 变量名 / 位置说明。
	Where string
	// Kind 命中的规则名。
	Kind string
}

// secretPatterns 已知格式的凭据。顺序即报告优先级。
var secretPatterns = []struct {
	kind string
	re   *regexp.Regexp
}{
	{"private key", regexp.MustCompile(`-----BEGIN (RSA |EC |DSA |OPENSSH |PGP )?PRIVATE KEY( BLOCK)?-----`)},
	{"aws access key", regexp.MustCompile(`\b(AKIA|ASIA)[0-9A-Z]{16}\b`)},
	{"github token", regexp.MustCompile(`\b(ghp|gho|ghu|ghs|ghr)_[A-Za-z0-9]{36,}\b|\bgithub_pat_[A-Za-z0-9_]{60,}\b`)},
	{"gitlab token", regexp.MustCompile(`\bglpat-[A-Za-z0-9_-]{20,}\b|\bglrt-[A-Za-z0-9_-]{20,}\b`)},
	{"slack token", regexp.MustCompile(`\bxox[baprs]-[A-Za-z0-9-]{10,}\b`)},
	{"google api key", regexp.MustCompile(`\bAIza[0-9A-Za-z_-]{35}\b`)},
	{"jwt", regexp.MustCompile(`\beyJ[A-Za-z0-9_-]{10,}\.eyJ[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}\b`)},
	{"basic auth in url", regexp.MustCompile(`\b[a-z][a-z0-9+.-]*://[^/\s:@]+:[^/\s@]{4,}@`)},
}

// secretKeyNames 像凭据的键名（小写比较，去掉分隔符）。
var secretKeyNames = regexp.MustCompile(`(?i)(^|[^a-z])(password|passwd|pwd|secret|token|api[_-]?key|access[_-]?key|private[_-]?key|credential|client[_-]?secret)([^a-z]|$)`)

// yamlAssign 识别 YAML / .env 风格的「键: 值」或「键=值」行（只取行内第一处）。
var yamlAssign = regexp.MustCompile(`^\s*-?\s*([A-Za-z_][A-Za-z0-9_.-]{0,63})\s*[:=]\s*['"]?([^'"#\s]{12,})['"]?\s*(#.*)?$`)

// placeholderValue 显然不是明文凭据的值：变量引用、占位、示例。
var placeholderValue = regexp.MustCompile(`^(\$\{?[A-Za-z_][A-Za-z0-9_]*\}?|\$\(|<[^>]+>|\*{3,}|x{4,}|changeme|your[_-]|example|placeholder|secret-name|dummy)`)

// ScanSecretsYAML 逐行扫描流水线定义；返回全部命中（按行号）。
func ScanSecretsYAML(src string) []SecretHit {
	var hits []SecretHit
	for i, line := range strings.Split(src, "\n") {
		if kind := matchKnownSecret(line); kind != "" {
			hits = append(hits, SecretHit{Line: i + 1, Kind: kind})
			continue
		}
		if m := yamlAssign.FindStringSubmatch(line); m != nil && looksLikeSecretValue(m[1], m[2]) {
			hits = append(hits, SecretHit{Line: i + 1, Where: m[1], Kind: "credential-like value"})
		}
	}
	return hits
}

// ScanSecretsVars 扫描变量表（键 → 值）；返回按变量名排序的命中。
func ScanSecretsVars(vars map[string]string) []SecretHit {
	var hits []SecretHit
	for k, v := range vars {
		if kind := matchKnownSecret(v); kind != "" {
			hits = append(hits, SecretHit{Where: k, Kind: kind})
		} else if looksLikeSecretValue(k, strings.TrimSpace(v)) {
			hits = append(hits, SecretHit{Where: k, Kind: "credential-like value"})
		}
	}
	sort.Slice(hits, func(i, j int) bool { return hits[i].Where < hits[j].Where })
	return hits
}

func matchKnownSecret(s string) string {
	for _, p := range secretPatterns {
		if p.re.MatchString(s) {
			return p.kind
		}
	}
	return ""
}

// looksLikeSecretValue 键名像凭据，且值像随机串（长度 ≥ 12、无空白、香农熵 ≥ 3.5 bit/字符、字符类别 ≥ 3）。
func looksLikeSecretValue(key, value string) bool {
	if !secretKeyNames.MatchString(key) {
		return false
	}
	if len(value) < 12 || len(value) > 512 || strings.ContainsAny(value, " \t") || placeholderValue.MatchString(strings.ToLower(value)) {
		return false
	}
	if strings.HasPrefix(value, "${") || strings.Contains(value, "${") {
		return false
	}
	return charClasses(value) >= 3 && shannon(value) >= 3.5
}

func charClasses(s string) int {
	var lower, upper, digit, other bool
	for _, r := range s {
		switch {
		case r >= 'a' && r <= 'z':
			lower = true
		case r >= 'A' && r <= 'Z':
			upper = true
		case r >= '0' && r <= '9':
			digit = true
		default:
			other = true
		}
	}
	n := 0
	for _, b := range []bool{lower, upper, digit, other} {
		if b {
			n++
		}
	}
	return n
}

func shannon(s string) float64 {
	if s == "" {
		return 0
	}
	freq := map[rune]int{}
	for _, r := range s {
		freq[r]++
	}
	total := float64(len([]rune(s)))
	h := 0.0
	for _, c := range freq {
		p := float64(c) / total
		h -= p * math.Log2(p)
	}
	return h
}

// secretHitError 把命中转成给用户看的错误。
func secretHitError(base *errors.Error, hits []SecretHit, what string) error {
	h := hits[0]
	switch {
	case h.Line > 0 && h.Where != "":
		return detail(base, "%s line %d: %q looks like a plaintext credential (%s); store it as a credential and reference it instead", what, h.Line, h.Where, h.Kind)
	case h.Line > 0:
		return detail(base, "%s line %d looks like a plaintext credential (%s); store it as a credential and reference it instead", what, h.Line, h.Kind)
	default:
		return detail(base, "%s %q looks like a plaintext credential (%s); store it as a credential and reference it instead", what, h.Where, h.Kind)
	}
}
