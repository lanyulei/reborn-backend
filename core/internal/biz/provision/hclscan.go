package biz

import (
	"strings"
)

// 本文件是模板登记时的「尽力而为」文本扫描：识别 HCL 原生语法里的块结构，供静态检查找出禁用的写法。
//
// 它不是 HCL 解析器，已知的局限（因此节点在执行器的计划 JSON 上还要做一遍权威检查）：
//   - 只看 .tf 文件的原生语法；JSON 语法的配置（*.tf.json）在登记时直接拒绝，不在这里处理；
//   - 表达式不求值：module 的 source 必须是字符串字面量，写成表达式的一律拒绝；
//   - 字符串模板里的 ${ ... } 只按括号配对跳过，不解析里面的内容；
//   - heredoc 按「起始标记行到只含结束标记的行」跳过；
//   - 看不懂的结构（括号不配对、字符串未闭合）整份文件按不通过处理，不猜。

// hclBlock 扫描出的一个块：类型、标签、所在深度（顶层为 0）、父块类型链，以及块内直接的字符串属性。
type hclBlock struct {
	Type    string
	Labels  []string
	Parents []string
	// Attrs 块内直接出现的 `名字 = "字符串字面量"`；ExprAttrs 是取值不是字符串 / 布尔字面量的属性名；
	// Bools 是取值为布尔字面量（true / false）的属性。
	Attrs     map[string]string
	ExprAttrs map[string]bool
	Bools     map[string]bool
}

type hclTokKind int

const (
	tokIdent hclTokKind = iota
	tokString
	tokLBrace
	tokRBrace
	tokAssign
	tokNewline
	tokOther
)

type hclTok struct {
	kind hclTokKind
	text string
}

// hclSyntaxError 扫描器看不懂的结构。
type hclSyntaxError struct{ msg string }

func (e *hclSyntaxError) Error() string { return e.msg }

// hclTokens 把源码切成记号：跳过注释，字符串与 heredoc 各成一个记号（内容不再细分）。
func hclTokens(src string) ([]hclTok, error) {
	var out []hclTok
	i, n := 0, len(src)
	for i < n {
		c := src[i]
		switch {
		case c == '\n':
			out = append(out, hclTok{kind: tokNewline})
			i++
		case c == ' ' || c == '\t' || c == '\r':
			i++
		case c == '#' || (c == '/' && i+1 < n && src[i+1] == '/'):
			for i < n && src[i] != '\n' {
				i++
			}
		case c == '/' && i+1 < n && src[i+1] == '*':
			end := strings.Index(src[i+2:], "*/")
			if end < 0 {
				return nil, &hclSyntaxError{"unterminated block comment"}
			}
			i += end + 4
		case c == '"':
			text, next, err := hclString(src, i)
			if err != nil {
				return nil, err
			}
			out = append(out, hclTok{kind: tokString, text: text})
			i = next
		case c == '<' && i+1 < n && src[i+1] == '<':
			next, err := hclHeredoc(src, i)
			if err != nil {
				return nil, err
			}
			out = append(out, hclTok{kind: tokOther, text: "<<"})
			i = next
		case c == '{':
			out = append(out, hclTok{kind: tokLBrace})
			i++
		case c == '}':
			out = append(out, hclTok{kind: tokRBrace})
			i++
		case c == '=':
			// == / => / >= / <= / != 不是赋值。
			if i+1 < n && (src[i+1] == '=' || src[i+1] == '>') {
				out = append(out, hclTok{kind: tokOther, text: src[i : i+2]})
				i += 2
			} else if i > 0 && (src[i-1] == '!' || src[i-1] == '<' || src[i-1] == '>') {
				out = append(out, hclTok{kind: tokOther, text: "="})
				i++
			} else {
				out = append(out, hclTok{kind: tokAssign})
				i++
			}
		case isIdentStart(c):
			j := i + 1
			for j < n && isIdentPart(src[j]) {
				j++
			}
			out = append(out, hclTok{kind: tokIdent, text: src[i:j]})
			i = j
		default:
			out = append(out, hclTok{kind: tokOther, text: string(c)})
			i++
		}
	}
	return out, nil
}

func isIdentStart(c byte) bool {
	return c == '_' || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
}

func isIdentPart(c byte) bool {
	return isIdentStart(c) || c == '-' || (c >= '0' && c <= '9')
}

// hclString 读一个双引号字符串（start 指向开头的引号）：处理反斜杠转义，${ ... } / %{ ... } 按括号配对整体跳过
// （里面可以再有字符串）。返回去掉引号的原文与下一个位置。
func hclString(src string, start int) (string, int, error) {
	i, n := start+1, len(src)
	for i < n {
		switch c := src[i]; {
		case c == '\\':
			i += 2
		case c == '"':
			return src[start+1 : i], i + 1, nil
		case c == '\n':
			return "", 0, &hclSyntaxError{"unterminated string"}
		case (c == '$' || c == '%') && i+2 < n && src[i+1] == c && src[i+2] == '{':
			// $${ 与 %%{ 是字面量转义，不开启模板。
			i += 3
		case (c == '$' || c == '%') && i+1 < n && src[i+1] == '{':
			next, err := hclInterpolation(src, i+2)
			if err != nil {
				return "", 0, err
			}
			i = next
		default:
			i++
		}
	}
	return "", 0, &hclSyntaxError{"unterminated string"}
}

// hclInterpolation 跳过字符串模板里的一段 ${ ... }（i 指向 { 之后）：括号配对，里面的字符串递归跳过。
func hclInterpolation(src string, i int) (int, error) {
	depth, n := 1, len(src)
	for i < n {
		switch src[i] {
		case '{':
			depth++
			i++
		case '}':
			depth--
			i++
			if depth == 0 {
				return i, nil
			}
		case '"':
			_, next, err := hclString(src, i)
			if err != nil {
				return 0, err
			}
			i = next
		default:
			i++
		}
	}
	return 0, &hclSyntaxError{"unterminated template interpolation"}
}

// hclHeredoc 跳过一段 heredoc（start 指向 <<）：<<TAG 或 <<-TAG 到只含 TAG 的行。返回结束标记之后的位置。
func hclHeredoc(src string, start int) (int, error) {
	i, n := start+2, len(src)
	if i < n && src[i] == '-' {
		i++
	}
	j := i
	for j < n && isIdentPart(src[j]) {
		j++
	}
	if j == i {
		// 不是 heredoc（如移位运算，HCL 里没有；按普通符号处理）。
		return start + 2, nil
	}
	tag := src[i:j]
	nl := strings.IndexByte(src[j:], '\n')
	if nl < 0 {
		return 0, &hclSyntaxError{"unterminated heredoc"}
	}
	pos := j + nl + 1
	for pos <= n {
		end := strings.IndexByte(src[pos:], '\n')
		line := src[pos:]
		if end >= 0 {
			line = src[pos : pos+end]
		}
		if strings.TrimSpace(line) == tag {
			// 停在结束标记这一行的行尾（换行符留给外层产生 tokNewline）。
			return pos + len(line), nil
		}
		if end < 0 {
			break
		}
		pos += end + 1
	}
	return 0, &hclSyntaxError{"unterminated heredoc"}
}

// hclBlocks 扫描一份 .tf 源码里的全部块（任意深度）。
func hclBlocks(src string) ([]hclBlock, error) {
	toks, err := hclTokens(src)
	if err != nil {
		return nil, err
	}
	type frame struct {
		block int // 在 out 里的下标；-1 = 不是块（对象字面量、for 表达式等）
		typ   string
	}
	var (
		out   []hclBlock
		stack []frame
		line  []hclTok // 当前行自上一个 { } 或换行以来的记号
	)
	flushAttr := func() {
		// 一行 `ident = "字符串字面量"`（仅此三个记号）记为所在块的字符串属性；`ident = true / false` 记为布尔属性；
		// 其余 `ident = ...` 记为表达式属性。
		if len(stack) == 0 || len(line) < 2 || line[0].kind != tokIdent || line[1].kind != tokAssign {
			return
		}
		top := stack[len(stack)-1]
		if top.block < 0 {
			return
		}
		b := &out[top.block]
		switch {
		case len(line) == 3 && line[2].kind == tokString:
			b.Attrs[line[0].text] = line[2].text
		case len(line) == 3 && (line[2].text == "true" || line[2].text == "false"):
			b.Bools[line[0].text] = line[2].text == "true"
		default:
			b.ExprAttrs[line[0].text] = true
		}
	}
	for _, t := range toks {
		switch t.kind {
		case tokNewline:
			flushAttr()
			line = line[:0]
		case tokLBrace:
			f := frame{block: -1}
			if isBlockHeader(line) {
				b := hclBlock{Type: line[0].text, Attrs: map[string]string{}, ExprAttrs: map[string]bool{}, Bools: map[string]bool{}}
				for _, lt := range line[1:] {
					b.Labels = append(b.Labels, lt.text)
				}
				for _, pf := range stack {
					b.Parents = append(b.Parents, pf.typ)
				}
				out = append(out, b)
				f = frame{block: len(out) - 1, typ: b.Type}
			} else if len(stack) > 0 && len(line) >= 2 && line[0].kind == tokIdent && line[1].kind == tokAssign {
				// `name = { ... }`：对象取值，记为表达式属性。
				if top := stack[len(stack)-1]; top.block >= 0 {
					out[top.block].ExprAttrs[line[0].text] = true
				}
			}
			stack = append(stack, f)
			line = line[:0]
		case tokRBrace:
			flushAttr()
			if len(stack) == 0 {
				return nil, &hclSyntaxError{"unbalanced closing brace"}
			}
			stack = stack[:len(stack)-1]
			line = line[:0]
		default:
			line = append(line, t)
		}
	}
	if len(stack) != 0 {
		return nil, &hclSyntaxError{"unbalanced opening brace"}
	}
	return out, nil
}

// isBlockHeader 报告 { 之前的记号是否是块头：一个标识符后跟零到多个标签（字符串或标识符），中间没有赋值与运算符。
func isBlockHeader(line []hclTok) bool {
	if len(line) == 0 || line[0].kind != tokIdent {
		return false
	}
	for _, t := range line[1:] {
		if t.kind != tokString && t.kind != tokIdent {
			return false
		}
	}
	return true
}
