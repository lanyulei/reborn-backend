package cicdcontract

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
)

// ---------------------------------------------------------------------------
// 表达式：if / 并发组等处的极小表达式语言（不引入模板语言）。
//
//	expr    := or
//	or      := and ( '||' and )*
//	and     := unary ( '&&' unary )*
//	unary   := '!' unary | cmp
//	cmp     := primary ( ('==' | '!=' | '<' | '<=' | '>' | '>=') primary )?
//	primary := literal | path | call | '(' expr ')'
//	path    := ident ( '.' ident )*            event / ref / branch / tag / sha / inputs.x / vars.x
//	                                            顶层变量名不区分大小写（event 与 EVENT 等价）；inputs.x / vars.x 的 x 按原样匹配
//	call    := always() | failure() | success() | contains(a, b) | startsWith(a, b) | endsWith(a, b)
//	literal := 'str' | "str" | number | true | false | null
//
// 值只有四种：字符串、数字、布尔、null。比较只在同类型之间进行（否则为假）；真值判定：非空字符串、
// 非零数字、true。always() / failure() / success() 看上下文的 Upstream（前置作业的整体结果），
// 为空（编译期）时视为真——它们只决定 RunOn，由 DAG 结算在运行时判定。
// ---------------------------------------------------------------------------

// ErrExprInvalid 表达式不合法；具体位置以 %w 包装。
var ErrExprInvalid = errors.New("invalid expression")

// ExprContext 求值上下文。
type ExprContext struct {
	// Values 顶层变量：event / ref / branch / tag / sha / actor / pipeline / app 等。
	Values map[string]string
	// Inputs 手动触发的输入值（已按输入项规整）。
	Inputs map[string]any
	// Vars 变量（流水线 / 项目 / 应用级合并后）。
	Vars map[string]string
	// Upstream 前置作业的整体结果：success / failure / cancelled；空 = 未知（编译期）。
	Upstream string
}

// Eval 求值并取真值。空表达式为真。
func Eval(expr string, ctx *ExprContext) (bool, error) {
	if strings.TrimSpace(expr) == "" {
		return true, nil
	}
	p := &exprParser{toks: nil, ctx: ctx}
	if err := p.lex(expr); err != nil {
		return false, err
	}
	v, err := p.parseOr()
	if err != nil {
		return false, err
	}
	if p.peek().kind != tkEOF {
		return false, fmt.Errorf("%w: unexpected %q", ErrExprInvalid, p.peek().text)
	}
	return truthy(v), nil
}

// CheckExpr 只校验语法（用空上下文求值一遍；未知变量视为 null，不报错）。
func CheckExpr(expr string) error {
	_, err := Eval(expr, &ExprContext{})
	return err
}

// RunOnOf 由 if 表达式推出相对前置作业的运行条件：含 failure() → failure；含 always() → always；否则 success。
func RunOnOf(expr string) string {
	compact := strings.ReplaceAll(expr, " ", "")
	switch {
	case strings.Contains(compact, "failure()"):
		return RunOnFailure
	case strings.Contains(compact, "always()"):
		return RunOnAlways
	}
	return RunOnSuccess
}

// ReferencesNeeds 报告表达式是否引用了 needs.*（P1 不支持在 if 里引用前置作业的输出，编译期拒绝）。
func ReferencesNeeds(expr string) bool {
	return strings.Contains(expr, "needs.")
}

type tokKind int

const (
	tkEOF tokKind = iota
	tkIdent
	tkString
	tkNumber
	tkOp
	tkLParen
	tkRParen
	tkComma
)

type token struct {
	kind tokKind
	text string
}

type exprParser struct {
	toks []token
	pos  int
	ctx  *ExprContext
}

func (p *exprParser) lex(s string) error {
	if len(s) > 1024 {
		return fmt.Errorf("%w: expression too long", ErrExprInvalid)
	}
	i := 0
	for i < len(s) {
		c := s[i]
		switch {
		case c == ' ' || c == '\t' || c == '\n' || c == '\r':
			i++
		case c == '(':
			p.toks = append(p.toks, token{tkLParen, "("})
			i++
		case c == ')':
			p.toks = append(p.toks, token{tkRParen, ")"})
			i++
		case c == ',':
			p.toks = append(p.toks, token{tkComma, ","})
			i++
		case c == '\'' || c == '"':
			j := i + 1
			var b strings.Builder
			for j < len(s) && s[j] != c {
				if s[j] == '\\' && j+1 < len(s) {
					j++
				}
				b.WriteByte(s[j])
				j++
			}
			if j >= len(s) {
				return fmt.Errorf("%w: unterminated string", ErrExprInvalid)
			}
			p.toks = append(p.toks, token{tkString, b.String()})
			i = j + 1
		case c >= '0' && c <= '9':
			j := i
			for j < len(s) && (s[j] >= '0' && s[j] <= '9' || s[j] == '.') {
				j++
			}
			p.toks = append(p.toks, token{tkNumber, s[i:j]})
			i = j
		case isIdentStart(c):
			j := i
			for j < len(s) && (isIdentStart(s[j]) || s[j] >= '0' && s[j] <= '9' || s[j] == '.' || s[j] == '-') {
				j++
			}
			p.toks = append(p.toks, token{tkIdent, s[i:j]})
			i = j
		default:
			two := ""
			if i+1 < len(s) {
				two = s[i : i+2]
			}
			switch {
			case two == "==" || two == "!=" || two == "<=" || two == ">=" || two == "&&" || two == "||":
				p.toks = append(p.toks, token{tkOp, two})
				i += 2
			case c == '<' || c == '>' || c == '!':
				p.toks = append(p.toks, token{tkOp, string(c)})
				i++
			default:
				return fmt.Errorf("%w: unexpected character %q", ErrExprInvalid, string(c))
			}
		}
	}
	p.toks = append(p.toks, token{tkEOF, ""})
	return nil
}

func isIdentStart(c byte) bool {
	return c == '_' || c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z'
}

func (p *exprParser) peek() token { return p.toks[p.pos] }

func (p *exprParser) next() token {
	t := p.toks[p.pos]
	if t.kind != tkEOF {
		p.pos++
	}
	return t
}

func (p *exprParser) parseOr() (any, error) {
	left, err := p.parseAnd()
	if err != nil {
		return nil, err
	}
	for p.peek().kind == tkOp && p.peek().text == "||" {
		p.next()
		right, err := p.parseAnd()
		if err != nil {
			return nil, err
		}
		left = truthy(left) || truthy(right)
	}
	return left, nil
}

func (p *exprParser) parseAnd() (any, error) {
	left, err := p.parseUnary()
	if err != nil {
		return nil, err
	}
	for p.peek().kind == tkOp && p.peek().text == "&&" {
		p.next()
		right, err := p.parseUnary()
		if err != nil {
			return nil, err
		}
		left = truthy(left) && truthy(right)
	}
	return left, nil
}

func (p *exprParser) parseUnary() (any, error) {
	if p.peek().kind == tkOp && p.peek().text == "!" {
		p.next()
		v, err := p.parseUnary()
		if err != nil {
			return nil, err
		}
		return !truthy(v), nil
	}
	return p.parseCmp()
}

func (p *exprParser) parseCmp() (any, error) {
	left, err := p.parsePrimary()
	if err != nil {
		return nil, err
	}
	t := p.peek()
	if t.kind != tkOp || t.text == "&&" || t.text == "||" || t.text == "!" {
		return left, nil
	}
	p.next()
	right, err := p.parsePrimary()
	if err != nil {
		return nil, err
	}
	return compare(t.text, left, right), nil
}

func (p *exprParser) parsePrimary() (any, error) {
	t := p.next()
	switch t.kind {
	case tkString:
		return t.text, nil
	case tkNumber:
		f, err := strconv.ParseFloat(t.text, 64)
		if err != nil {
			return nil, fmt.Errorf("%w: bad number %q", ErrExprInvalid, t.text)
		}
		return f, nil
	case tkLParen:
		v, err := p.parseOr()
		if err != nil {
			return nil, err
		}
		if p.next().kind != tkRParen {
			return nil, fmt.Errorf("%w: missing )", ErrExprInvalid)
		}
		return v, nil
	case tkIdent:
		switch t.text {
		case "true":
			return true, nil
		case "false":
			return false, nil
		case "null":
			return nil, nil
		}
		if p.peek().kind == tkLParen {
			return p.parseCall(t.text)
		}
		return p.lookup(t.text), nil
	}
	return nil, fmt.Errorf("%w: unexpected %q", ErrExprInvalid, t.text)
}

func (p *exprParser) parseCall(name string) (any, error) {
	p.next() // (
	var args []any
	for p.peek().kind != tkRParen {
		v, err := p.parseOr()
		if err != nil {
			return nil, err
		}
		args = append(args, v)
		if p.peek().kind == tkComma {
			p.next()
			continue
		}
		if p.peek().kind != tkRParen {
			return nil, fmt.Errorf("%w: missing ) after arguments of %s", ErrExprInvalid, name)
		}
	}
	p.next() // )
	switch name {
	case "always":
		return true, nil
	case "success":
		return p.ctx.Upstream == "" || p.ctx.Upstream == "success", nil
	case "failure":
		return p.ctx.Upstream == "" || p.ctx.Upstream == "failure", nil
	case "cancelled":
		return p.ctx.Upstream == "cancelled", nil
	case "contains", "startsWith", "endsWith":
		if len(args) != 2 {
			return nil, fmt.Errorf("%w: %s takes two arguments", ErrExprInvalid, name)
		}
		a, b := str(args[0]), str(args[1])
		switch name {
		case "contains":
			return strings.Contains(a, b), nil
		case "startsWith":
			return strings.HasPrefix(a, b), nil
		default:
			return strings.HasSuffix(a, b), nil
		}
	}
	return nil, fmt.Errorf("%w: unknown function %s", ErrExprInvalid, name)
}

// lookup 解析路径：inputs.x → 输入；vars.x → 变量；其余为顶层变量（名字不区分大小写）。未知为 null。
func (p *exprParser) lookup(path string) any {
	if p.ctx == nil {
		return nil
	}
	head, rest, hasRest := strings.Cut(path, ".")
	switch head {
	case "inputs":
		if !hasRest || p.ctx.Inputs == nil {
			return nil
		}
		v, ok := p.ctx.Inputs[rest]
		if !ok {
			return nil
		}
		return v
	case "vars", "env":
		if !hasRest || p.ctx.Vars == nil {
			return nil
		}
		v, ok := p.ctx.Vars[rest]
		if !ok {
			return nil
		}
		return v
	}
	if hasRest {
		return nil
	}
	if p.ctx.Values == nil {
		return nil
	}
	// 顶层变量名不区分大小写：系统变量以大写登记（EVENT / BRANCH …），表达式里习惯写小写（event / branch）。
	// 先按原样找，找不到再按全大写找——只有这两步，结果是确定的。
	v, ok := p.ctx.Values[head]
	if !ok {
		v, ok = p.ctx.Values[strings.ToUpper(head)]
	}
	if !ok {
		return nil
	}
	return v
}

func truthy(v any) bool {
	switch x := v.(type) {
	case nil:
		return false
	case bool:
		return x
	case string:
		return x != ""
	case float64:
		return x != 0
	case int, int32, int64:
		return fmt.Sprint(x) != "0"
	}
	return true
}

func str(v any) string {
	switch x := v.(type) {
	case nil:
		return ""
	case string:
		return x
	case bool:
		if x {
			return "true"
		}
		return "false"
	case float64:
		return strconv.FormatFloat(x, 'f', -1, 64)
	}
	return fmt.Sprint(v)
}

func compare(op string, a, b any) bool {
	// 数字与字符串形式的数字可以比较（输入项的 int 类型经 JSON 可能是 float64 或字符串）。
	if fa, fb, ok := numbers(a, b); ok {
		switch op {
		case "==":
			return fa == fb
		case "!=":
			return fa != fb
		case "<":
			return fa < fb
		case "<=":
			return fa <= fb
		case ">":
			return fa > fb
		case ">=":
			return fa >= fb
		}
		return false
	}
	if ba, ok1 := a.(bool); ok1 {
		if bb, ok2 := b.(bool); ok2 {
			switch op {
			case "==":
				return ba == bb
			case "!=":
				return ba != bb
			}
			return false
		}
	}
	if a == nil || b == nil {
		switch op {
		case "==":
			return a == nil && b == nil
		case "!=":
			return a != nil || b != nil
		}
		return false
	}
	sa, sb := str(a), str(b)
	switch op {
	case "==":
		return sa == sb
	case "!=":
		return sa != sb
	case "<":
		return sa < sb
	case "<=":
		return sa <= sb
	case ">":
		return sa > sb
	case ">=":
		return sa >= sb
	}
	return false
}

func numbers(a, b any) (float64, float64, bool) {
	fa, ok1 := toNumber(a)
	fb, ok2 := toNumber(b)
	// 两边都是数字，或一边数字一边数字形式的字符串。
	_, aIsStr := a.(string)
	_, bIsStr := b.(string)
	if ok1 && ok2 && (!aIsStr || !bIsStr) {
		return fa, fb, true
	}
	return 0, 0, false
}

func toNumber(v any) (float64, bool) {
	switch x := v.(type) {
	case float64:
		return x, true
	case int:
		return float64(x), true
	case int32:
		return float64(x), true
	case int64:
		return float64(x), true
	case string:
		f, err := strconv.ParseFloat(x, 64)
		return f, err == nil
	}
	return 0, false
}

// Expand 展开字符串里的 ${NAME} 变量引用（镜像标签、并发组、with 参数等）；未知变量展开为空串。
// 只做一层、不递归，变量值里的 ${...} 不再展开。
func Expand(s string, vars map[string]string) string {
	if !strings.Contains(s, "${") {
		return s
	}
	var b strings.Builder
	for {
		i := strings.Index(s, "${")
		if i < 0 {
			b.WriteString(s)
			return b.String()
		}
		j := strings.Index(s[i:], "}")
		if j < 0 {
			b.WriteString(s)
			return b.String()
		}
		b.WriteString(s[:i])
		name := s[i+2 : i+j]
		if v, ok := vars[name]; ok {
			b.WriteString(v)
		} else if strings.Contains(name, "(") {
			// 函数形式的引用（如缓存键里的 ${hash(go.sum)}）由执行节点在工作区里求值：原样保留，不当作未定义变量清空。
			b.WriteString(s[i : i+j+1])
		}
		s = s[i+j+1:]
	}
}
