package notifycontract

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	htmltemplate "html/template"
	"io"
	"text/template"
	"text/template/parse"
)

// 用户可写模板的沙箱（通知模板的写入校验 / 预览 / 管道渲染，以及智能体触发器的提示模板共用这一套）。
//
// text/template 没有步数上限、没有 ctx 入口，执行成本要靠三层一起兜住：
//  1. 解析期（CheckSandbox）拒绝会让执行成本脱离「模板长度 × 载荷大小」的结构：define / template / block
//     （递归与逐层倍增）、嵌套 range、可流进 range 的大数字面量、对数据对象的带参方法调用、过长的单个动作；
//  2. 函数层（SandboxFuncs）覆盖会拼接实参的内建函数，单次调用的结果不得超过 MaxTemplateValueBytes——
//     `{{$a = printf "%s%s" $a $a}}` 这类自拼接不产生输出，输出上限拦不住；
//  3. 执行期（ExecuteSandboxed）在每个动作之前经 Writer 检查取消与截止时刻，并限制输出总长：超限即报错，
//     Execute 当场返回，渲染协程真正停下而不是在超时之后继续跑完。

// MaxTemplateValueBytes 模板里单次函数调用结果的上限（与渲染输出上限同量级）。
const MaxTemplateValueBytes = 64 << 10

// maxPrintfWidth printf 的宽度 / 精度上限：fmt 允许到 10^6，一个动词就能分配 1MB。
const maxPrintfWidth = 256

var (
	// ErrTemplateDefine 模板里出现了 define / template / block。
	ErrTemplateDefine = errors.New("define / template / block are not allowed in a template")
	// ErrTemplateValueTooLarge 模板里一次函数调用的结果超过 MaxTemplateValueBytes。
	ErrTemplateValueTooLarge = errors.New("a value built inside the template is too large")
	// ErrTemplateOutputTooLarge 渲染输出超过上限。
	ErrTemplateOutputTooLarge = errors.New("template output is too large")
	// ErrTemplateTimeout 渲染超过时间上限或被取消。
	ErrTemplateTimeout = errors.New("template render timed out")
)

// CheckSandbox 解析期规则：trees 传模板及其全部关联模板的解析树（TextTrees / HTMLTrees）。
func CheckSandbox(trees []*parse.Tree) error {
	// 关联模板多于一棵即出现了 define / block；template 调用另查（调用自身不需要 define）。
	if len(trees) > 1 {
		return ErrTemplateDefine
	}
	for _, t := range trees {
		if t != nil && hasTemplateCall(t.Root) {
			return ErrTemplateDefine
		}
	}
	for _, t := range trees {
		if t == nil {
			continue
		}
		if err := checkPipes(t.Root); err != nil {
			return err
		}
	}
	return CheckRangeNesting(trees)
}

// maxActionCommands 单个动作（一对 {{ }}）里的命令总数上限，括号里的子管道一并计入（因此也限制了嵌套深度）。
// 执行期的检查点在动作之间：一个动作内部的长管道 / 深嵌套（`{{.Payload.big|upper|lower|…}}` 几千段）中途停不下来，
// 只能在解析期限制它的规模。
const maxActionCommands = 16

var (
	// ErrTemplateMethodCall 模板里对数据对象的字段 / 变量链做了带实参的调用。
	ErrTemplateMethodCall = errors.New("calling a method with arguments is not allowed in a template; use the template functions")
	// ErrTemplateActionTooLong 单个动作里的命令太多。
	ErrTemplateActionTooLong = fmt.Errorf("an action may contain at most %d commands", maxActionCommands)
)

// checkPipes 遍历节点树里的全部管道（动作、if / with / range 的条件）逐个过 checkPipe。
func checkPipes(n parse.Node) error {
	branch := func(b *parse.BranchNode) error {
		if err := checkPipe(b.Pipe); err != nil {
			return err
		}
		if err := checkPipes(b.List); err != nil {
			return err
		}
		return checkPipes(b.ElseList)
	}
	switch x := n.(type) {
	case *parse.ListNode:
		if x == nil {
			return nil
		}
		for _, child := range x.Nodes {
			if err := checkPipes(child); err != nil {
				return err
			}
		}
	case *parse.ActionNode:
		return checkPipe(x.Pipe)
	case *parse.IfNode:
		return branch(&x.BranchNode)
	case *parse.WithNode:
		return branch(&x.BranchNode)
	case *parse.RangeNode:
		return branch(&x.BranchNode)
	}
	return nil
}

// checkPipe 一个动作的管道：命令总数不超过 maxActionCommands，且不得对字段 / 变量链做带实参的调用。
//
// 后一条针对数据对象上的方法：上下文里有 time.Time（EventTime 等），模板可以直接写 `.EventTime.Format $layout`——
// 布局串里的数字在某些时刻会被格式化成更长的数字串，把结果再当布局套几十层就是指数膨胀，而且绕过了函数层的
// 限长。字段 / 变量链出现在命令首位且带实参（显式实参，或处在管道的非首段——上一段的结果会作为末位实参传入）
// 只可能是方法调用，一律拒绝；格式化时间用 fmtTime。不带实参的字段访问与无参方法不受影响。
func checkPipe(p *parse.PipeNode) error {
	if n := 0; countCommands(p, &n) > maxActionCommands {
		return ErrTemplateActionTooLong
	}
	return checkMethodCalls(p)
}

func countCommands(p *parse.PipeNode, n *int) int {
	if p == nil {
		return *n
	}
	for _, cmd := range p.Cmds {
		*n++
		for _, arg := range cmd.Args {
			if sub, ok := arg.(*parse.PipeNode); ok {
				countCommands(sub, n)
			}
		}
	}
	return *n
}

func checkMethodCalls(p *parse.PipeNode) error {
	if p == nil {
		return nil
	}
	for i, cmd := range p.Cmds {
		if len(cmd.Args) == 0 {
			continue
		}
		switch cmd.Args[0].(type) {
		case *parse.FieldNode, *parse.ChainNode, *parse.VariableNode:
			if i > 0 || len(cmd.Args) > 1 {
				return ErrTemplateMethodCall
			}
		}
		for _, arg := range cmd.Args {
			if sub, ok := arg.(*parse.PipeNode); ok {
				if err := checkMethodCalls(sub); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func hasTemplateCall(n parse.Node) bool {
	switch x := n.(type) {
	case *parse.ListNode:
		if x == nil {
			return false
		}
		for _, child := range x.Nodes {
			if hasTemplateCall(child) {
				return true
			}
		}
	case *parse.IfNode:
		return hasTemplateCall(x.List) || hasTemplateCall(x.ElseList)
	case *parse.WithNode:
		return hasTemplateCall(x.List) || hasTemplateCall(x.ElseList)
	case *parse.RangeNode:
		return hasTemplateCall(x.List) || hasTemplateCall(x.ElseList)
	case *parse.TemplateNode:
		return true
	}
	return false
}

// instrument 在每个非文本节点之前插入一个空文本节点。执行空文本节点就是一次零字节的 Write：没有输出的动作
// （变量赋值、空的 range 循环体）也因此在每一步经过 Writer，取消与截止时刻才拦得住它们。
func instrument(trees []*parse.Tree) {
	for _, t := range trees {
		if t != nil {
			instrumentList(t.Root)
		}
	}
}

func instrumentList(l *parse.ListNode) {
	if l == nil {
		return
	}
	nodes := make([]parse.Node, 0, 2*len(l.Nodes)+1)
	for _, n := range l.Nodes {
		switch x := n.(type) {
		case *parse.TextNode:
		case *parse.IfNode:
			instrumentList(x.List)
			instrumentList(x.ElseList)
		case *parse.WithNode:
			instrumentList(x.List)
			instrumentList(x.ElseList)
		case *parse.RangeNode:
			instrumentList(x.List)
			instrumentList(x.ElseList)
		}
		if n.Type() != parse.NodeText {
			nodes = append(nodes, &parse.TextNode{NodeType: parse.NodeText, Pos: n.Position(), Text: []byte{}})
		}
		nodes = append(nodes, n)
	}
	// 循环体末尾也放一个：`{{range ...}}{{continue}}{{end}}` 之外，空循环体本身没有任何节点。
	if len(l.Nodes) == 0 {
		nodes = append(nodes, &parse.TextNode{NodeType: parse.NodeText, Pos: l.Pos, Text: []byte{}})
	}
	l.Nodes = nodes
}

// ParseSandboxedText 解析一段 text 模板并套上沙箱：funcs 之上叠加 SandboxFuncs，过 CheckSandbox，
// 再插入执行期检查点。missingKey 为 text/template 的 missingkey 选项值（zero / error）。
// 返回的模板只应经 ExecuteSandboxed 执行。
func ParseSandboxedText(name, text, missingKey string, funcs map[string]any) (*template.Template, error) {
	t, err := template.New(name).Funcs(funcs).Funcs(SandboxFuncs()).Option("missingkey=" + missingKey).Parse(text)
	if err != nil {
		return nil, err
	}
	trees := TextTrees(t)
	if err := CheckSandbox(trees); err != nil {
		return nil, err
	}
	instrument(trees)
	return t, nil
}

// ParseSandboxedHTML ParseSandboxedText 的 html/template 版本（上下文感知转义）。
func ParseSandboxedHTML(name, text, missingKey string, funcs map[string]any) (*htmltemplate.Template, error) {
	t, err := htmltemplate.New(name).Funcs(funcs).Funcs(SandboxFuncs()).Option("missingkey=" + missingKey).Parse(text)
	if err != nil {
		return nil, err
	}
	trees := HTMLTrees(t)
	if err := CheckSandbox(trees); err != nil {
		return nil, err
	}
	instrument(trees)
	return t, nil
}

// TemplateExecutor text/template 与 html/template 的共同执行入口。
type TemplateExecutor interface {
	Execute(w io.Writer, data any) error
}

// ExecuteSandboxed 执行经 ParseSandboxed* 解析的模板：输出至多 maxBytes，ctx 取消或到期即中止。
// 超限返回 ErrTemplateOutputTooLarge / ErrTemplateTimeout（errors.Is 可判），其余为模板自身的执行错误。
func ExecuteSandboxed(ctx context.Context, t TemplateExecutor, data any, maxBytes int) (string, error) {
	w := &sandboxWriter{ctx: ctx, max: maxBytes}
	if err := t.Execute(w, data); err != nil {
		// 模板引擎把 Writer 的错误包了一层（有的路径不保留错误链）：以 Writer 记下的原因为准。
		if w.err != nil {
			return "", w.err
		}
		if ctx.Err() != nil {
			return "", ErrTemplateTimeout
		}
		return "", err
	}
	return w.buf.String(), nil
}

// sandboxWriter 超过输出上限或 ctx 结束即报错；首个错误记在 err 里。
type sandboxWriter struct {
	ctx context.Context // 模板执行没有 ctx 入口，只能经 Writer 传递取消
	buf bytes.Buffer
	max int
	err error
}

func (w *sandboxWriter) Write(p []byte) (int, error) {
	if w.err == nil {
		switch {
		case w.ctx.Err() != nil:
			w.err = ErrTemplateTimeout
		case w.buf.Len()+len(p) > w.max:
			w.err = ErrTemplateOutputTooLarge
		}
	}
	if w.err != nil {
		return 0, w.err
	}
	return w.buf.Write(p)
}

// SandboxFuncs 覆盖 text/template 里会拼接实参的内建函数（printf / print / println / html / js / urlquery）：
// 语义不变，结果不得超过 MaxTemplateValueBytes。ParseSandboxed* 总会叠加这一组。
func SandboxFuncs() map[string]any {
	capped := func(f func(args ...any) string) func(args ...any) (string, error) {
		return func(args ...any) (string, error) {
			if len(args) > maxSandboxArgs {
				return "", errTooManyArgs
			}
			return capValue(f(args...), MaxTemplateValueBytes)
		}
	}
	return map[string]any{
		"printf":   sandboxPrintf,
		"print":    capped(fmt.Sprint),
		"println":  capped(fmt.Sprintln),
		"html":     capped(template.HTMLEscaper),
		"js":       capped(template.JSEscaper),
		"urlquery": capped(template.URLQueryEscaper),
	}
}

// maxSandboxArgs 拼接类函数一次调用的实参个数上限：每个实参都可以是整份载荷，个数不封顶时一次调用的
// 中间结果是「实参个数 × 载荷大小」。
const maxSandboxArgs = 16

var errTooManyArgs = fmt.Errorf("too many arguments (at most %d)", maxSandboxArgs)

func capValue(s string, limit int) (string, error) {
	if len(s) > limit {
		return "", ErrTemplateValueTooLarge
	}
	return s, nil
}

// sandboxPrintf 即 fmt.Sprintf，但格式串不得用 `*`（宽度取自实参）、显式参数索引 `[n]`（同一个实参反复展开）
// 或超过 maxPrintfWidth 的宽度 / 精度：这三样能让一次调用的输出与格式串长度脱钩。
func sandboxPrintf(format string, args ...any) (string, error) {
	if len(args) > maxSandboxArgs {
		return "", errTooManyArgs
	}
	if err := checkPrintfFormat(format); err != nil {
		return "", err
	}
	return capValue(fmt.Sprintf(format, args...), MaxTemplateValueBytes)
}

func checkPrintfFormat(format string) error {
	for i := 0; i < len(format); i++ {
		if format[i] != '%' {
			continue
		}
		n := 0
	verb:
		for i++; i < len(format); i++ {
			switch c := format[i]; {
			case c == '*':
				return errors.New("printf: '*' width is not allowed")
			case c == '[':
				return errors.New("printf: explicit argument indexes are not allowed")
			case c >= '0' && c <= '9':
				if n = n*10 + int(c-'0'); n > maxPrintfWidth {
					return errors.New("printf: width or precision too large")
				}
			case c == '.':
				n = 0
			case c == '+' || c == '-' || c == '#' || c == ' ':
			default:
				break verb
			}
		}
	}
	return nil
}
