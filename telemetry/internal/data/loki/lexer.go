package loki

import (
	"strings"
	"unicode/utf8"

	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
)

// 原生 LogQL 的词法扫描与范围注入。这是安全关键代码：范围靠「往每个流选择器里追加匹配器」强制，
// 所以本文件对「哪里是字符串、哪里是流选择器」的判断必须与 Loki 的词法分析完全一致。做法是只接受
// Loki 词法的一个严格子集，凡是可能产生分歧的写法一律拒绝：
//
//   - 双引号字符串只接受合法的转义序列、不接受裸换行与控制字符（Loki 用 Go 的 text/scanner，
//     对不合法的转义「报错但继续扫描」，继续的方式与我们未必一致，干脆不收）；
//   - 反引号字符串原样到下一个反引号；
//   - # 注释到行尾；Go 风格的 // 与 /* */ 注释、单引号字符字面量 Loki 的扫描器也认，这里直接拒绝
//     （/ 与 ' 不在允许的字符集里）；
//   - 方括号（[5m]，Loki 对它是「原样读到 ]」）只出现在指标查询里，直接拒绝；
//   - 字符串之外只接受 ASCII 的标识符、数字与一小组运算符。
//
// 输出不是在原文上打补丁，而是从记号重新拼出来（注释被丢掉、空白归一成一个空格、记号的相邻关系保持原样），
// 所以注入的匹配器不可能落进注释或字符串里，后面再追加内容也不会被行尾注释吞掉。

type tokKind uint8

const (
	tokIdent tokKind = iota
	tokNumber
	tokString
	tokOp
)

// token 一个记号；text 是原文片段，pos / end 是它在原文里的字节区间。
type token struct {
	kind tokKind
	text string
	pos  int
	end  int
}

func (t token) is(op string) bool { return t.kind == tokOp && t.text == op }

func nativeErr(format string, args ...any) error {
	return tc.Errorf(tc.ReasonQueryInvalid, "native query: "+format, args...)
}

// twoCharOps 两个字符的运算符（先于单字符匹配）。
var twoCharOps = []string{"|=", "|~", "|>", "!=", "!~", "!>", "=~", "==", ">=", "<="}

// singleOps 允许出现在字符串之外的单字符运算符。没有 [ ] / * % ^ @ ' ; : 等：日志查询用不到。
const singleOps = "|=!~<>,().-+{}"

// scan 把原生查询切成记号。任何不在上述子集里的输入都返回 TELEMETRY_QUERY_INVALID。
func scan(q string) ([]token, error) {
	if !utf8.ValidString(q) {
		return nil, nativeErr("not valid UTF-8")
	}
	var toks []token
	for i := 0; i < len(q); {
		c := q[i]
		start := i
		switch {
		case c == ' ' || c == '\t' || c == '\n' || c == '\r':
			i++
			continue
		case c == '#':
			for i < len(q) && q[i] != '\n' {
				i++
			}
			continue
		case c == '"':
			end, err := scanQuoted(q, i)
			if err != nil {
				return nil, err
			}
			i = end
			toks = append(toks, token{tokString, q[start:i], start, i})
		case c == '`':
			j := strings.IndexByte(q[i+1:], '`')
			if j < 0 {
				return nil, nativeErr("unterminated raw string at offset %d", i)
			}
			i += j + 2
			if strings.IndexByte(q[start:i], 0) >= 0 {
				return nil, nativeErr("NUL character in a string at offset %d", start)
			}
			toks = append(toks, token{tokString, q[start:i], start, i})
		case isLetter(c):
			for i < len(q) && (isLetter(q[i]) || isDigit(q[i])) {
				i++
			}
			toks = append(toks, token{tokIdent, q[start:i], start, i})
		case isDigit(c):
			// 数字、时长（5m、1h30m）、字节数（10KB）：不解释，只要不含引号与括号即可。
			for i < len(q) && (isLetter(q[i]) || isDigit(q[i]) || q[i] == '.') {
				i++
			}
			toks = append(toks, token{tokNumber, q[start:i], start, i})
		default:
			op := ""
			for _, two := range twoCharOps {
				if strings.HasPrefix(q[i:], two) {
					op = two
					break
				}
			}
			if op == "" {
				if strings.IndexByte(singleOps, c) < 0 {
					return nil, nativeErr("unsupported character %q at offset %d (only log queries — a stream selector followed by a pipeline — are accepted)", rune(c), i)
				}
				op = q[i : i+1]
			}
			i += len(op)
			toks = append(toks, token{tokOp, op, start, i})
		}
	}
	return toks, nil
}

// scanQuoted 扫描从 q[i]（一个双引号）开始的字符串，返回结束位置（右引号之后）。
func scanQuoted(q string, i int) (int, error) {
	for j := i + 1; j < len(q); j++ {
		switch c := q[j]; {
		case c == '"':
			return j + 1, nil
		case c == '\\':
			n := escapeLen(q[j+1:])
			if n == 0 {
				return 0, nativeErr("invalid escape sequence in a string at offset %d", j)
			}
			j += n
		case c < 0x20 && c != '\t' || c == 0x7f:
			return 0, nativeErr("control character or line break inside a quoted string at offset %d (use a backquoted string for multi-line text)", j)
		}
	}
	return 0, nativeErr("unterminated string at offset %d", i)
}

// escapeLen 反斜杠之后一个合法转义序列的字节数；不合法返回 0。只收 Go 字符串字面量的转义。
func escapeLen(s string) int {
	if s == "" {
		return 0
	}
	digits := func(n int, hex bool) int {
		if len(s) < 1+n {
			return 0
		}
		for _, c := range []byte(s[1 : 1+n]) {
			ok := c >= '0' && c <= '7'
			if hex {
				ok = isDigit(c) || c >= 'a' && c <= 'f' || c >= 'A' && c <= 'F'
			}
			if !ok {
				return 0
			}
		}
		return 1 + n
	}
	switch c := s[0]; {
	case strings.IndexByte(`abfnrtv\"`, c) >= 0:
		return 1
	case c == 'x':
		return digits(2, true)
	case c == 'u':
		return digits(4, true)
	case c == 'U':
		return digits(8, true)
	case c >= '0' && c <= '7':
		if len(s) < 3 {
			return 0
		}
		// 三位八进制：复用 digits 校验后两位。
		if digits(2, false) == 0 {
			return 0
		}
		return 3
	}
	return 0
}

// nativeQuery 扫描过的原生查询。
type nativeQuery struct {
	// toks 去掉成对的外层括号之后的记号。
	toks []token
	// opens / closes 每个流选择器的左、右花括号在 toks 里的下标（一一对应，按出现顺序）。
	opens  []int
	closes []int
}

// parseNative 扫描原生查询并找出其中每一个流选择器。花括号在字符串之外只可能是流选择器，所以这里
// 不放过任何一个：每个 { 都必须配上 }，中间必须是合法的匹配器列表；嵌套、落单的花括号都拒绝。
// 它不判断查询是不是日志查询（见 checkLog）——注入对任何通过扫描的输入都覆盖全部选择器。
func parseNative(q string) (*nativeQuery, error) {
	toks, err := scan(q)
	if err != nil {
		return nil, err
	}
	// 成对的外层括号只是包装：({app="x"} |= "a") 与里面的写法等价，去掉后才能在末尾追加管道。
	for len(toks) >= 2 && toks[0].is("(") && toks[len(toks)-1].is(")") {
		toks = toks[1 : len(toks)-1]
	}
	if len(toks) == 0 {
		return nil, nativeErr("query is empty")
	}
	n := &nativeQuery{toks: toks}
	for i := 0; i < len(toks); i++ {
		switch {
		case toks[i].is("}"):
			return nil, nativeErr("unexpected } at offset %d", toks[i].pos)
		case toks[i].is("{"):
			end, err := selectorEnd(toks, i)
			if err != nil {
				return nil, err
			}
			n.opens = append(n.opens, i)
			n.closes = append(n.closes, end)
			i = end
		}
	}
	return n, nil
}

// selectorEnd toks[open] 是 {，返回与它配对的 } 的下标。中间必须是 name op "value" 以逗号分隔的列表（可以为空）。
func selectorEnd(toks []token, open int) (int, error) {
	bad := func(i int) (int, error) {
		if i >= len(toks) {
			return 0, nativeErr("stream selector opened at offset %d is not closed", toks[open].pos)
		}
		return 0, nativeErr("malformed stream selector near offset %d (expected label=\"value\" pairs separated by commas)", toks[i].pos)
	}
	i := open + 1
	if i < len(toks) && toks[i].is("}") {
		return i, nil
	}
	for {
		if i+2 >= len(toks) || toks[i].kind != tokIdent || toks[i+2].kind != tokString {
			return bad(min(i, len(toks)))
		}
		if op := toks[i+1]; !op.is("=") && !op.is("!=") && !op.is("=~") && !op.is("!~") {
			return bad(i + 1)
		}
		i += 3
		switch {
		case i < len(toks) && toks[i].is("}"):
			return i, nil
		case i < len(toks) && toks[i].is(","):
			i++
		default:
			return bad(i)
		}
	}
}

// pipelineStarts 管道各阶段可能的起始记号：| 开头的阶段，以及行过滤。
var pipelineStarts = []string{"|", "|=", "|~", "|>", "!=", "!~", "!>"}

// checkLog 判定这是一条日志查询：顶层表达式必须是「一个流选择器 + 管道」。指标查询（rate(…)、
// count_over_time(…)、sum by (…) (…)、二元运算、字面数值……）无论怎么写，要么不以流选择器开头，要么带第二个
// 选择器、方括号或非管道的后缀，都落不进这个形态。不靠关键字黑名单。
func (n *nativeQuery) checkLog() error {
	const hint = "only log queries are accepted: a stream selector followed by an optional pipeline, e.g. {app=\"api\"} |= \"error\" | json; metric queries (rate, count_over_time, sum by …) are not supported"
	if len(n.opens) == 0 || n.opens[0] != 0 {
		return nativeErr("%s", hint)
	}
	if len(n.opens) > 1 {
		return nativeErr("more than one stream selector; %s", hint)
	}
	rest := n.toks[n.closes[0]+1:]
	if len(rest) == 0 {
		return nil
	}
	starts := false
	for _, s := range pipelineStarts {
		starts = starts || rest[0].is(s)
	}
	if !starts {
		return nativeErr("unexpected %q after the stream selector; %s", rest[0].text, hint)
	}
	depth := 0
	for _, t := range rest {
		switch {
		case t.is("("):
			depth++
		case t.is(")"):
			if depth--; depth < 0 {
				return nativeErr("unbalanced parentheses at offset %d", t.pos)
			}
		}
	}
	if depth != 0 {
		return nativeErr("unbalanced parentheses")
	}
	return nil
}

// render 从记号重新拼出查询，并把 scope（匹配器列表的文本，可空）追加进每一个流选择器。
// 选择器里的匹配器是合取，所以用户自己写的同名匹配器（哪怕是反向的）只能让结果更少，不能绕开范围。
func (n *nativeQuery) render(scope string) string {
	return renderTokens(n.toks, n.opens, n.closes, scope)
}

// selector 第一个流选择器（连同注入的范围）的文本：标签取值接口的 query 参数用。
func (n *nativeQuery) selector(scope string) string {
	return renderTokens(n.toks[:n.closes[0]+1], n.opens[:1], n.closes[:1], scope)
}

func renderTokens(toks []token, opens, closes []int, scope string) string {
	var b strings.Builder
	next := 0
	for i, t := range toks {
		if next < len(closes) && closes[next] == i {
			if scope != "" {
				if closes[next] > opens[next]+1 {
					b.WriteString(", ")
				}
				b.WriteString(scope)
			}
			next++
		} else if i > 0 && toks[i-1].end < t.pos {
			// 原文里两个记号之间有空白或注释：归一成一个空格。原本紧挨着的保持紧挨着（如 --strict）。
			b.WriteByte(' ')
		}
		b.WriteString(t.text)
	}
	return b.String()
}

// compileNative 扫描并校验一条原生日志查询。
func compileNative(q string) (*nativeQuery, error) {
	n, err := parseNative(q)
	if err != nil {
		return nil, err
	}
	if err := n.checkLog(); err != nil {
		return nil, err
	}
	return n, nil
}
