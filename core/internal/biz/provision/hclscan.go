package biz

import (
	"strings"
	"unicode/utf8"
)

// 本文件是模板登记时的「尽力而为」文本扫描：识别 HCL 原生语法里的块结构，供静态检查找出禁用的写法。
//
// 它不是 HCL 解析器，已知的局限（因此节点在执行器的计划 JSON 上还要做一遍权威检查）：
//   - 只看 .tf 文件的原生语法；JSON 语法的配置（*.tf.json）在登记时直接拒绝，不在这里处理；
//   - 表达式不求值：module 的 source 必须是字符串字面量，写成表达式的一律拒绝；
//   - 字符串模板里的 ${ ... } 只按括号配对跳过，不解析里面的内容；
//   - heredoc 按「起始标记行到只含结束标记的行」跳过；
//   - 看不懂的结构（括号不配对、字符串未闭合）整份文件按不通过处理，不猜。
//
// 扫描器与 HCL 对同一段文本的理解一旦不同，就能把真实代码藏进扫描器眼里的注释 / 字符串 / heredoc。所以凡是两边
// 可能理解不一致、这里又确定不了的写法，一律判为不合法（模板被拒绝），不放过：
//   - 字符串、注释、heredoc 正文之外出现非 ASCII 字节（HCL 的标识符允许 Unicode，这里只认 ASCII）；
//   - 文件开头的 UTF-8 BOM、不是合法 UTF-8 的字节、\t \n \r 之外的控制字符、后面不跟 \n 的 \r；
//   - `<<` / `<<-` 之后不是 ASCII 标识符，或标识符之后不是紧跟换行；
//   - heredoc 的结束标记带着多余的空白（`<<TAG` 的结束标记不顶格、任何一种的结束标记后面有空白），或结束标记
//     是文件最后一行且后面没有换行；heredoc 正文里的 ${ } / %{ } 没有在同一行闭合；
//   - 块头的带引号标签里有反斜杠、${ 或 %{（HCL 会解码转义，这里比较的是原文）；
//   - 字符串里不认识的反斜杠转义、`$$${` / `%%%{` 这种分不清转义与模板的写法；
//   - ${ } / %{ } 里出现换行、注释、heredoc 或非 ASCII 字节（HCL 在其中按表达式解析，这里只做括号配对）；
//   - 跨行的块注释 /* */ 与别的记号写在同一行（它算不算换行两边可能不一致）。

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

// utf8BOM 文件开头的 UTF-8 字节序标记。
const utf8BOM = "\xef\xbb\xbf"

// maxTemplateNesting 字符串模板里「插值套字符串」的嵌套层数上限（防递归过深）。
const maxTemplateNesting = 16

// hclPrecheck 整份源码的字节级检查（任何位置，含字符串与注释）：BOM、非法 UTF-8、控制字符、落单的 \r。
func hclPrecheck(src string) error {
	if strings.HasPrefix(src, utf8BOM) {
		return &hclSyntaxError{"the file starts with a UTF-8 byte order mark; save it without the BOM"}
	}
	if !utf8.ValidString(src) {
		return &hclSyntaxError{"the file is not valid UTF-8"}
	}
	for i := 0; i < len(src); i++ {
		switch c := src[i]; {
		case c == '\r' && (i+1 >= len(src) || src[i+1] != '\n'):
			return &hclSyntaxError{"carriage return without a line feed; use LF or CRLF line endings"}
		case (c < 0x20 && c != '\t' && c != '\n' && c != '\r') || c == 0x7f:
			return &hclSyntaxError{"control characters are not allowed (only tab and line breaks)"}
		}
	}
	return nil
}

// lineBlankFrom 报告 src 从 i 起到行尾（或文件尾）是否只有空白。
func lineBlankFrom(src string, i int) bool {
	for ; i < len(src) && src[i] != '\n'; i++ {
		if c := src[i]; c != ' ' && c != '\t' && c != '\r' {
			return false
		}
	}
	return true
}

// hclTokens 把源码切成记号：跳过注释，字符串与 heredoc 各成一个记号（内容不再细分）。与 HCL 可能理解不一致的
// 写法一律返回语法错误（见文件头的清单）。
func hclTokens(src string) ([]hclTok, error) {
	if err := hclPrecheck(src); err != nil {
		return nil, err
	}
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
		case c >= 0x80:
			return nil, &hclSyntaxError{"non-ASCII characters are only supported inside strings, comments and heredocs " +
				"(identifiers and attribute names must be ASCII)"}
		case c == '#' || (c == '/' && i+1 < n && src[i+1] == '/'):
			for i < n && src[i] != '\n' {
				i++
			}
		case c == '/' && i+1 < n && src[i+1] == '*':
			end := strings.Index(src[i+2:], "*/")
			if end < 0 {
				return nil, &hclSyntaxError{"unterminated block comment"}
			}
			next := i + end + 4
			// 跨行的块注释只许独占若干行：夹在一行记号中间时，它算不算换行两边可能理解不一致。
			if strings.IndexByte(src[i:next], '\n') >= 0 {
				alone := (len(out) == 0 || out[len(out)-1].kind == tokNewline) && lineBlankFrom(src, next)
				if !alone {
					return nil, &hclSyntaxError{"a multi-line block comment must not share a line with code; put it on its own lines"}
				}
			}
			i = next
		case c == '"':
			text, next, err := hclString(src, i, 0)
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

// hclEscapes 双引号字符串里 HCL 认识的反斜杠转义的第二个字符。
const hclEscapes = `nrt"\uU`

// hclString 读一个双引号字符串（start 指向开头的引号）：处理反斜杠转义，${ ... } / %{ ... } 按括号配对整体跳过
// （里面可以再有字符串；nest 是当前的嵌套层数）。返回去掉引号的原文与下一个位置。
func hclString(src string, start, nest int) (string, int, error) {
	if nest > maxTemplateNesting {
		return "", 0, &hclSyntaxError{"string templates are nested too deeply"}
	}
	i, n := start+1, len(src)
	for i < n {
		switch c := src[i]; {
		case c == '\\':
			if i+1 >= n || strings.IndexByte(hclEscapes, src[i+1]) < 0 {
				return "", 0, &hclSyntaxError{"unsupported escape sequence in a string"}
			}
			i += 2
		case c == '"':
			return src[start+1 : i], i + 1, nil
		case c == '\n':
			return "", 0, &hclSyntaxError{"unterminated string"}
		case (c == '$' || c == '%') && i+2 < n && src[i+1] == c && src[i+2] == '{':
			// $${ 与 %%{ 是字面量转义，不开启模板。再往前还有一个同样的字符（$$${）时分不清是「$ + 转义」还是
			// 「转义的 $ + 模板」，不猜。
			if src[i-1] == c {
				return "", 0, &hclSyntaxError{"ambiguous template escape (" + string(c) + string(c) + string(c) + "{)"}
			}
			i += 3
		case (c == '$' || c == '%') && i+1 < n && src[i+1] == '{':
			next, err := hclInterpolation(src, i+2, nest)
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

// hclInterpolation 跳过字符串模板里的一段 ${ ... } / %{ ... }（i 指向 { 之后）：括号配对，里面的字符串递归跳过。
// HCL 在其中按表达式解析（注释、heredoc、换行各有含义），这里只做括号配对，所以这些一律不接受：一段插值必须写在
// 一行里，只含 ASCII 的表达式与字符串。
func hclInterpolation(src string, i, nest int) (int, error) {
	depth, n := 1, len(src)
	for i < n {
		c := src[i]
		switch {
		case c == '\n':
			return 0, &hclSyntaxError{"a template interpolation (${ } or %{ }) must be written on one line"}
		case c >= 0x80:
			return 0, &hclSyntaxError{"non-ASCII characters inside a template interpolation are not supported"}
		case c == '#' || (c == '/' && i+1 < n && (src[i+1] == '/' || src[i+1] == '*')):
			return 0, &hclSyntaxError{"comments inside a template interpolation are not supported"}
		case c == '<' && i+1 < n && src[i+1] == '<':
			return 0, &hclSyntaxError{"heredocs inside a template interpolation are not supported"}
		case c == '{':
			depth++
			i++
		case c == '}':
			depth--
			i++
			if depth == 0 {
				return i, nil
			}
		case c == '"':
			_, next, err := hclString(src, i, nest+1)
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

// hclHeredocLine 检查 heredoc 正文的一行：${ } / %{ } 必须在本行闭合（跨行的插值里可以出现「看上去像结束标记」的
// 行，HCL 不把它当结束标记，这里分不出来）。正文里反斜杠不是转义。
func hclHeredocLine(line string) error {
	for i, n := 0, len(line); i < n; {
		c := line[i]
		switch {
		case (c == '$' || c == '%') && i+2 < n && line[i+1] == c && line[i+2] == '{':
			if i > 0 && line[i-1] == c {
				return &hclSyntaxError{"ambiguous template escape (" + string(c) + string(c) + string(c) + "{) in a heredoc"}
			}
			i += 3
		case (c == '$' || c == '%') && i+1 < n && line[i+1] == '{':
			next, err := hclInterpolation(line, i+2, 0)
			if err != nil {
				return &hclSyntaxError{"heredoc: " + err.Error()}
			}
			i = next
		default:
			i++
		}
	}
	return nil
}

// hclHeredoc 跳过一段 heredoc（start 指向 <<）。结束标记的判定与 HCL 的规则一致：`<<TAG` 的结束行去掉行尾的 \r 后
// 恰等于 TAG；`<<-TAG` 的结束行去掉前导空白后恰等于 TAG。「去掉首尾空白后等于 TAG、却不满足上面规则」的行两边可能
// 理解不一致（有的实现对两种写法都容忍空白），直接拒绝。返回结束标记之后的位置（停在行尾，换行符留给外层）。
func hclHeredoc(src string, start int) (int, error) {
	i, n := start+2, len(src)
	indented := false
	if i < n && src[i] == '-' {
		indented = true
		i++
	}
	if i >= n || !isIdentStart(src[i]) {
		// HCL 没有移位运算：<< 只能引出 heredoc。标记不是 ASCII 标识符（含直接跟非 ASCII 字节）的一律不接受。
		return 0, &hclSyntaxError{"'<<' must introduce a heredoc whose marker is an ASCII identifier"}
	}
	j := i + 1
	for j < n && isIdentPart(src[j]) {
		j++
	}
	tag := src[i:j]
	if j < n && src[j] == '\r' {
		j++
	}
	if j >= n || src[j] != '\n' {
		return 0, &hclSyntaxError{"the heredoc marker must be followed directly by a line break"}
	}
	for pos := j + 1; pos < n; {
		end := strings.IndexByte(src[pos:], '\n')
		if end < 0 {
			if strings.TrimSpace(src[pos:]) == tag {
				return 0, &hclSyntaxError{"the heredoc end marker must be followed by a line break"}
			}
			break
		}
		line := strings.TrimSuffix(src[pos:pos+end], "\r")
		switch {
		case line == tag, indented && strings.TrimLeft(line, " \t") == tag:
			return pos + len(line), nil
		case strings.TrimSpace(line) == tag:
			return 0, &hclSyntaxError{"ambiguous heredoc end marker: write it without trailing whitespace" +
				" (and without indentation unless the heredoc starts with <<-)"}
		}
		if err := hclHeredocLine(line); err != nil {
			return 0, err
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
					// HCL 解析块标签时会解码转义（"external" 就是 external），这里拿原文比较：带转义或模板的
					// 标签不接受（合法模板的块标签用不着）。
					if lt.kind == tokString && (strings.Contains(lt.text, `\`) || strings.Contains(lt.text, "${") || strings.Contains(lt.text, "%{")) {
						return nil, &hclSyntaxError{"block labels must be plain strings without escape sequences or templates (block " + b.Type + ")"}
					}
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
