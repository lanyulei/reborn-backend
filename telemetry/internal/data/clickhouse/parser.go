package clickhouse

import (
	"math"
	"strconv"
	"strings"

	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
)

// 原生查询：只接受一个过滤条件片段（WHERE 后面那部分），不接受整条 SQL。这里把片段解析成 AST；
// 语句由 sqlgen.go 从 AST 重新生成，字面量全部变成绑定参数——用户写的字符一个也不会进入最终的语句。
//
// 语法（关键字与函数名不分大小写）：
//
//	expr      := and { OR and }
//	and       := not { AND not }
//	not       := NOT not | predicate
//	predicate := operand [ cmp operand
//	                     | [NOT] LIKE operand | [NOT] ILIKE operand
//	                     | [NOT] IN "(" literal { "," literal } ")" ]
//	operand   := literal | column | column "[" string "]" | func "(" [ operand { "," operand } ] ")" | "(" expr ")"
//	cmp       := = | == | != | <> | < | <= | > | >=
//	literal   := 'string' | [-]number
//	column    := name | `name` | "name"          （必须是表里的列或标准字段键；[...] 只用于 Map 列）
//	func      := nativeFuncs 里的白名单函数
//
// 词法层面直接拒绝：分号、注释（-- /* #）、点号（库.表 引用）、花括号、算术运算符、字符串之外的非 ASCII 字符
// （含全角 / 弯引号）、未闭合的引号。任何语句关键字（SELECT、UNION、FROM……）作为裸词出现都拒绝，
// 子查询因此写不出来。

// 片段的边界。长度上限在契约里（tc.MaxNativeBytes），这里再守一次。
const (
	// maxNativeDepth 嵌套深度上限（括号、NOT、函数参数各算一层）。
	maxNativeDepth = 32
	// maxNativeNodes AST 节点数上限。
	maxNativeNodes = 512
	// maxNativeInList IN 列表的元素个数上限。
	maxNativeInList = 200
)

// nativeFunc 白名单函数：规范写法与参数个数范围。
type nativeFunc struct {
	name     string
	min, max int
}

// nativeFuncs 白名单函数（键是小写）。都是逐行求值、无副作用、不访问其它表的标量函数。
var nativeFuncs = func() map[string]nativeFunc {
	list := []nativeFunc{
		{"lower", 1, 1},
		{"upper", 1, 1},
		{"lowerUTF8", 1, 1},
		{"upperUTF8", 1, 1},
		{"length", 1, 1},
		{"lengthUTF8", 1, 1},
		{"empty", 1, 1},
		{"notEmpty", 1, 1},
		{"position", 2, 2},
		{"positionCaseInsensitive", 2, 2},
		{"match", 2, 2},
		{"startsWith", 2, 2},
		{"endsWith", 2, 2},
		{"has", 2, 2},
		{"mapContains", 2, 2},
		{"toString", 1, 1},
		{"toInt64OrZero", 1, 1},
		{"toFloat64OrZero", 1, 1},
		{"JSONExtractString", 2, 6},
		{"JSONHas", 2, 6},
	}
	m := make(map[string]nativeFunc, len(list))
	for _, f := range list {
		m[strings.ToLower(f.name)] = f
	}
	return m
}()

// NativeFunctions 原生片段里可用的函数名（规范写法）。
func NativeFunctions() []string {
	out := make([]string, 0, len(nativeFuncs))
	for _, f := range nativeFuncs {
		out = append(out, f.name)
	}
	return out
}

// nativeKeywords 片段语法自己用的关键字（小写）。
var nativeKeywords = map[string]bool{"and": true, "or": true, "not": true, "like": true, "ilike": true, "in": true}

// nativeForbidden 作为裸词出现就拒绝的词（小写）：语句与子句关键字，以及本语法不支持的表达式关键字。
// 真有同名的列时用反引号引用。
var nativeForbidden = func() map[string]bool {
	m := map[string]bool{}
	for _, w := range strings.Fields(`select from where union intersect except insert update delete drop alter create
		truncate join into having with limit offset order group by as distinct case when then else between is null
		exists settings prewhere`) {
		m[w] = true
	}
	return m
}()

// AST 节点。
type (
	node interface{ isNode() }
	// identNode 列引用（或标准字段键）。
	identNode struct{ name string }
	// indexNode Map 列的下标访问 col['key']。
	indexNode struct{ col, key string }
	// strNode 字符串字面量（已解转义）。
	strNode struct{ val string }
	// numNode 数字字面量：text 是规范化后的十进制文本，integer 表示能放进 Int64。
	numNode struct {
		text    string
		integer bool
	}
	// callNode 白名单函数调用（fn 是规范写法）。
	callNode struct {
		fn   string
		args []node
	}
	// cmpNode 比较（op 是规范写法：= != < <= > >=）。
	cmpNode struct {
		op   string
		l, r node
	}
	// likeNode [NOT] LIKE / ILIKE。
	likeNode struct {
		l, r   node
		negate bool
		noCase bool
	}
	// inNode [NOT] IN (字面量列表)。
	inNode struct {
		l      node
		list   []node
		negate bool
	}
	// logicNode AND / OR（op 是 "AND" 或 "OR"，items ≥ 2）。
	logicNode struct {
		op    string
		items []node
	}
	// notNode NOT x。
	notNode struct{ x node }
)

func (identNode) isNode() {}
func (indexNode) isNode() {}
func (strNode) isNode()   {}
func (numNode) isNode()   {}
func (callNode) isNode()  {}
func (cmpNode) isNode()   {}
func (likeNode) isNode()  {}
func (inNode) isNode()    {}
func (logicNode) isNode() {}
func (notNode) isNode()   {}

// nativeErr 片段不合法。pos 是出错处的字节偏移（从 0 起），帮用户定位；信息里不回显大段原文。
func nativeErr(pos int, format string, args ...any) error {
	return tc.Errorf(tc.ReasonQueryInvalid, "native filter is invalid at offset %d: "+format, append([]any{pos}, args...)...)
}

// ---------------------------------------------------------------------------
// 词法
// ---------------------------------------------------------------------------

type tokKind int

const (
	tokEOF    tokKind = iota
	tokWord           // 裸词：关键字、列名、函数名
	tokQuoted         // 反引号或双引号引用的列名
	tokString         // 字符串字面量（text 是解转义后的值）
	tokNumber         // 无符号数字
	tokOp             // 比较运算符或一元负号
	tokPunct          // ( ) [ ] ,
)

type token struct {
	kind tokKind
	text string
	pos  int
}

func isWordStart(c byte) bool { return c == '_' || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') }
func isDigit(c byte) bool     { return c >= '0' && c <= '9' }
func isWordChar(c byte) bool  { return isWordStart(c) || isDigit(c) }

// lexNative 把片段切成词。
func lexNative(src string) ([]token, error) {
	var toks []token
	for i := 0; i < len(src); {
		c := src[i]
		switch {
		case c == ' ' || c == '\t' || c == '\n' || c == '\r':
			i++
		case isWordStart(c):
			j := i + 1
			for j < len(src) && isWordChar(src[j]) {
				j++
			}
			toks = append(toks, token{tokWord, src[i:j], i})
			i = j
		case isDigit(c):
			j, err := lexNumber(src, i)
			if err != nil {
				return nil, err
			}
			toks = append(toks, token{tokNumber, src[i:j], i})
			i = j
		case c == '\'':
			val, j, err := lexString(src, i)
			if err != nil {
				return nil, err
			}
			toks = append(toks, token{tokString, val, i})
			i = j
		case c == '`' || c == '"':
			j := strings.IndexByte(src[i+1:], c)
			if j < 0 {
				return nil, nativeErr(i, "unterminated quoted identifier")
			}
			name := src[i+1 : i+1+j]
			if !validColumn(name) {
				return nil, nativeErr(i, "quoted identifier is not a valid column name")
			}
			toks = append(toks, token{tokQuoted, name, i})
			i += j + 2
		case c == '(' || c == ')' || c == '[' || c == ']' || c == ',':
			toks = append(toks, token{tokPunct, string(c), i})
			i++
		case c == '=':
			toks = append(toks, token{tokOp, "=", i})
			i++
			if i < len(src) && src[i] == '=' {
				i++
			}
		case c == '!':
			if i+1 >= len(src) || src[i+1] != '=' {
				return nil, nativeErr(i, "unexpected character %q", string(c))
			}
			toks = append(toks, token{tokOp, "!=", i})
			i += 2
		case c == '<':
			op := "<"
			if i+1 < len(src) && src[i+1] == '=' {
				op = "<="
			} else if i+1 < len(src) && src[i+1] == '>' {
				op = "!="
			}
			toks = append(toks, token{tokOp, op, i})
			i++
			if op != "<" {
				i++
			}
		case c == '>':
			op := ">"
			if i+1 < len(src) && src[i+1] == '=' {
				op = ">="
				i++
			}
			toks = append(toks, token{tokOp, op, i})
			i++
		case c == '-':
			if i+1 < len(src) && src[i+1] == '-' {
				return nil, nativeErr(i, "comments are not allowed")
			}
			toks = append(toks, token{tokOp, "-", i})
			i++
		case c == ';':
			return nil, nativeErr(i, "only a single filter expression is accepted, not statements")
		case c == '/' || c == '#':
			return nil, nativeErr(i, "comments and arithmetic are not allowed")
		case c >= 0x80:
			return nil, nativeErr(i, "non-ASCII characters are only allowed inside string literals")
		default:
			return nil, nativeErr(i, "unexpected character %q", string(c))
		}
	}
	return append(toks, token{tokEOF, "", len(src)}), nil
}

// lexNumber 读一个无符号十进制数：digits [ . digits ] [ e [+-] digits ]。后面紧跟字母或下划线（0x1F、1abc）不接受。
func lexNumber(src string, i int) (int, error) {
	j := i
	digits := func() bool {
		start := j
		for j < len(src) && isDigit(src[j]) {
			j++
		}
		return j > start
	}
	digits()
	if j < len(src) && src[j] == '.' {
		j++
		if !digits() {
			return 0, nativeErr(i, "malformed number")
		}
	}
	if j < len(src) && (src[j] == 'e' || src[j] == 'E') {
		j++
		if j < len(src) && (src[j] == '+' || src[j] == '-') {
			j++
		}
		if !digits() {
			return 0, nativeErr(i, "malformed number")
		}
	}
	if j < len(src) && (isWordChar(src[j]) || src[j] == '.') {
		return 0, nativeErr(i, "malformed number")
	}
	return j, nil
}

// lexString 读一个单引号字符串，返回解转义后的值与结束位置。转义按 ClickHouse 的口径：” 是一个引号；
// \\ \' \" \n \t \r \0 \b \f \a \v \xHH 是对应字符；其它 \c 原样保留反斜杠（LIKE 模式里的 \% \_ 因此不变）。
// 解出来的值只会作为绑定参数发出去，这里怎么解都不影响安全，只影响与用户预期是否一致。
func lexString(src string, i int) (string, int, error) {
	var b strings.Builder
	for j := i + 1; j < len(src); j++ {
		c := src[j]
		switch c {
		case '\'':
			if j+1 < len(src) && src[j+1] == '\'' {
				b.WriteByte('\'')
				j++
				continue
			}
			return b.String(), j + 1, nil
		case '\\':
			if j+1 >= len(src) {
				return "", 0, nativeErr(i, "unterminated string literal")
			}
			j++
			switch e := src[j]; e {
			case '\\', '\'', '"':
				b.WriteByte(e)
			case 'n':
				b.WriteByte('\n')
			case 't':
				b.WriteByte('\t')
			case 'r':
				b.WriteByte('\r')
			case '0':
				b.WriteByte(0)
			case 'b':
				b.WriteByte('\b')
			case 'f':
				b.WriteByte('\f')
			case 'a':
				b.WriteByte('\a')
			case 'v':
				b.WriteByte('\v')
			case 'x':
				if j+2 < len(src) {
					if v, err := strconv.ParseUint(src[j+1:j+3], 16, 8); err == nil {
						b.WriteByte(byte(v))
						j += 2
						continue
					}
				}
				b.WriteString(`\x`)
			default:
				b.WriteByte('\\')
				b.WriteByte(e)
			}
		default:
			b.WriteByte(c)
		}
	}
	return "", 0, nativeErr(i, "unterminated string literal")
}

// ---------------------------------------------------------------------------
// 语法
// ---------------------------------------------------------------------------

type nativeParser struct {
	toks  []token
	i     int
	nodes int
}

// parseNative 把过滤条件片段解析成 AST。空白片段、超长片段都不合法。
func parseNative(src string) (node, error) {
	if len(src) > tc.MaxNativeBytes {
		return nil, tc.Errorf(tc.ReasonQueryInvalid, "native filter exceeds %d bytes", tc.MaxNativeBytes)
	}
	toks, err := lexNative(src)
	if err != nil {
		return nil, err
	}
	p := &nativeParser{toks: toks}
	if p.peek().kind == tokEOF {
		return nil, tc.Errorf(tc.ReasonQueryInvalid, "native filter is empty")
	}
	n, err := p.parseOr(0)
	if err != nil {
		return nil, err
	}
	if t := p.peek(); t.kind != tokEOF {
		return nil, nativeErr(t.pos, "unexpected %s; only one filter expression is accepted", describe(t))
	}
	return n, nil
}

func describe(t token) string {
	switch t.kind {
	case tokEOF:
		return "end of input"
	case tokString:
		return "string literal"
	case tokNumber:
		return "number"
	}
	return strconv.Quote(t.text)
}

func (p *nativeParser) peek() token { return p.toks[p.i] }

func (p *nativeParser) next() token {
	t := p.toks[p.i]
	if t.kind != tokEOF {
		p.i++
	}
	return t
}

// keyword 当前词是否关键字 kw（小写）；是就吃掉。
func (p *nativeParser) keyword(kw string) bool {
	if t := p.peek(); t.kind == tokWord && strings.EqualFold(t.text, kw) {
		p.i++
		return true
	}
	return false
}

func (p *nativeParser) punct(s string) bool {
	if t := p.peek(); t.kind == tokPunct && t.text == s {
		p.i++
		return true
	}
	return false
}

func (p *nativeParser) expectPunct(s string) error {
	if !p.punct(s) {
		t := p.peek()
		return nativeErr(t.pos, "expected %q, found %s", s, describe(t))
	}
	return nil
}

// enter 进入一层嵌套 / 新建一个节点前的把关。
func (p *nativeParser) enter(depth int) error {
	if depth > maxNativeDepth {
		return nativeErr(p.peek().pos, "expression is nested deeper than %d levels", maxNativeDepth)
	}
	if p.nodes++; p.nodes > maxNativeNodes {
		return nativeErr(p.peek().pos, "expression has more than %d terms", maxNativeNodes)
	}
	return nil
}

func (p *nativeParser) parseOr(depth int) (node, error) {
	return p.parseLogic(depth, "or", "OR", p.parseAnd)
}

func (p *nativeParser) parseAnd(depth int) (node, error) {
	return p.parseLogic(depth, "and", "AND", p.parseNot)
}

func (p *nativeParser) parseLogic(depth int, kw, op string, sub func(int) (node, error)) (node, error) {
	first, err := sub(depth)
	if err != nil {
		return nil, err
	}
	items := []node{first}
	for p.keyword(kw) {
		n, err := sub(depth)
		if err != nil {
			return nil, err
		}
		items = append(items, n)
	}
	if len(items) == 1 {
		return first, nil
	}
	if err := p.enter(depth); err != nil {
		return nil, err
	}
	return logicNode{op: op, items: items}, nil
}

func (p *nativeParser) parseNot(depth int) (node, error) {
	if p.keyword("not") {
		if err := p.enter(depth + 1); err != nil {
			return nil, err
		}
		x, err := p.parseNot(depth + 1)
		if err != nil {
			return nil, err
		}
		return notNode{x: x}, nil
	}
	return p.parsePredicate(depth)
}

func (p *nativeParser) parsePredicate(depth int) (node, error) {
	left, err := p.parseOperand(depth)
	if err != nil {
		return nil, err
	}
	if t := p.peek(); t.kind == tokOp && t.text != "-" {
		p.i++
		right, err := p.parseOperand(depth)
		if err != nil {
			return nil, err
		}
		return cmpNode{op: t.text, l: left, r: right}, nil
	}
	save := p.i
	negate := p.keyword("not")
	switch {
	case p.keyword("like"), p.keyword("ilike"):
		noCase := strings.EqualFold(p.toks[p.i-1].text, "ilike")
		right, err := p.parseOperand(depth)
		if err != nil {
			return nil, err
		}
		return likeNode{l: left, r: right, negate: negate, noCase: noCase}, nil
	case p.keyword("in"):
		list, err := p.parseInList()
		if err != nil {
			return nil, err
		}
		return inNode{l: left, list: list, negate: negate}, nil
	}
	if negate {
		p.i = save
		t := p.peek()
		return nil, nativeErr(t.pos, "NOT here must be followed by LIKE, ILIKE or IN")
	}
	return left, nil
}

// parseInList IN 后面的字面量列表。只接受字面量：IN (SELECT …) 这种子查询在这里就走不通。
func (p *nativeParser) parseInList() ([]node, error) {
	if err := p.expectPunct("("); err != nil {
		return nil, err
	}
	var list []node
	for {
		lit, ok, err := p.parseLiteral()
		if err != nil {
			return nil, err
		}
		if !ok {
			t := p.peek()
			return nil, nativeErr(t.pos, "IN accepts a list of literals only, found %s", describe(t))
		}
		if list = append(list, lit); len(list) > maxNativeInList {
			return nil, nativeErr(p.peek().pos, "IN list has more than %d values", maxNativeInList)
		}
		if p.nodes++; p.nodes > maxNativeNodes {
			return nil, nativeErr(p.peek().pos, "expression has more than %d terms", maxNativeNodes)
		}
		if p.punct(",") {
			continue
		}
		return list, p.expectPunct(")")
	}
}

// parseLiteral 当前位置是字面量就读出来（ok=true）。
func (p *nativeParser) parseLiteral() (node, bool, error) {
	t := p.peek()
	switch {
	case t.kind == tokString:
		p.i++
		return strNode{val: t.text}, true, nil
	case t.kind == tokNumber:
		p.i++
		n, err := numberNode(t, false)
		return n, err == nil, err
	case t.kind == tokOp && t.text == "-":
		if nt := p.toks[p.i+1]; nt.kind == tokNumber {
			p.i += 2
			n, err := numberNode(nt, true)
			return n, err == nil, err
		}
		return nil, false, nativeErr(t.pos, "arithmetic is not supported; '-' may only precede a number")
	}
	return nil, false, nil
}

// numberNode 把数字词变成节点：能放进 Int64 的整数按整数，其余按有限的浮点数。
func numberNode(t token, negative bool) (node, error) {
	text := t.text
	if negative {
		text = "-" + text
	}
	if !strings.ContainsAny(text, ".eE") {
		if v, err := strconv.ParseInt(text, 10, 64); err == nil {
			return numNode{text: strconv.FormatInt(v, 10), integer: true}, nil
		}
	}
	f, err := strconv.ParseFloat(text, 64)
	if err != nil || math.IsInf(f, 0) || math.IsNaN(f) {
		return nil, nativeErr(t.pos, "number is out of range")
	}
	return numNode{text: strconv.FormatFloat(f, 'g', -1, 64)}, nil
}

func (p *nativeParser) parseOperand(depth int) (node, error) {
	if err := p.enter(depth); err != nil {
		return nil, err
	}
	if lit, ok, err := p.parseLiteral(); err != nil || ok {
		return lit, err
	}
	t := p.next()
	switch {
	case t.kind == tokPunct && t.text == "(":
		n, err := p.parseOr(depth + 1)
		if err != nil {
			return nil, err
		}
		return n, p.expectPunct(")")
	case t.kind == tokQuoted:
		return p.parseColumn(t)
	case t.kind == tokWord:
		lower := strings.ToLower(t.text)
		if p.peek().kind == tokPunct && p.peek().text == "(" {
			return p.parseCall(t, lower, depth)
		}
		if nativeKeywords[lower] || nativeForbidden[lower] {
			return nil, nativeErr(t.pos, "keyword %s is not allowed here", strings.ToUpper(t.text))
		}
		return p.parseColumn(t)
	}
	return nil, nativeErr(t.pos, "expected a column, literal or function, found %s", describe(t))
}

// parseColumn 列引用，后面可以跟一个 ['键']。
func (p *nativeParser) parseColumn(t token) (node, error) {
	if !p.punct("[") {
		return identNode{name: t.text}, nil
	}
	key := p.next()
	if key.kind != tokString {
		return nil, nativeErr(key.pos, "a map subscript must be a string literal")
	}
	return indexNode{col: t.text, key: key.text}, p.expectPunct("]")
}

// parseCall 白名单函数调用。函数名不分大小写，生成时用规范写法。
func (p *nativeParser) parseCall(t token, lower string, depth int) (node, error) {
	fn, ok := nativeFuncs[lower]
	if !ok {
		if nativeKeywords[lower] || nativeForbidden[lower] {
			return nil, nativeErr(t.pos, "keyword %s is not allowed here", strings.ToUpper(t.text))
		}
		return nil, nativeErr(t.pos, "function %q is not allowed", t.text)
	}
	p.i++ // "("
	var args []node
	for !p.punct(")") {
		if len(args) > 0 {
			if err := p.expectPunct(","); err != nil {
				return nil, err
			}
		}
		arg, err := p.parseOperand(depth + 1)
		if err != nil {
			return nil, err
		}
		args = append(args, arg)
	}
	if len(args) < fn.min || len(args) > fn.max {
		return nil, nativeErr(t.pos, "function %s takes %d-%d arguments", fn.name, fn.min, fn.max)
	}
	return callNode{fn: fn.name, args: args}, nil
}
