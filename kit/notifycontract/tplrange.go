package notifycontract

import (
	"errors"
	htmltemplate "html/template"
	"text/template"
	"text/template/parse"
)

// ErrNestedRange 模板里出现了嵌套的 range。
var ErrNestedRange = errors.New("nested range is not allowed in a template")

// CheckRangeNesting 拒绝嵌套的 range，core 的模板写入校验与管道的模板解析共用这一条规则。
//
// text/template 对 range 的迭代次数没有上限：嵌套 k 层、每层 n 个元素就是 n^k 次迭代，一段几百字节的
// 模板配上几十个键的载荷，就能让渲染 goroutine 指数级空转——既不产出输出（输出上限拦不住），也只在
// 写出时才响应取消，超时返回后 goroutine 仍在占满 CPU。只允许不嵌套的 range（此时迭代次数以载荷
// 大小为界）。trees 传模板及其全部关联模板（define）的解析树，见 TextTrees / HTMLTrees。
func CheckRangeNesting(trees []*parse.Tree) error {
	for _, t := range trees {
		if t != nil && hasNestedRange(t.Root, 0) {
			return ErrNestedRange
		}
	}
	for _, t := range trees {
		if t != nil && hasUnboundedCount(t.Root) {
			return ErrRangeCount
		}
	}
	return nil
}

// ErrRangeCount 模板里出现了可以被 range 当作迭代次数的大数字面量。
var ErrRangeCount = errors.New("a number this large cannot be used where a template may iterate over it")

// maxRangeLiteral 可以流进 range 的数字字面量上限。
const maxRangeLiteral = 1000

// hasUnboundedCount 报告模板里是否有「可能被 range 当作迭代次数」的大数字面量。
//
// range 可以对整数迭代（`{{range 9000000000000000000}}{{end}}`）：不嵌套、没有输出、不响应取消，一次渲染
// 就能长期占满一个核。模板里整数的来源只有三种：上下文的整型字段（聚合条数等，以数据为界）、len（以载荷
// 大小为界）、字面量——只有字面量没有上界。字面量能流进 range 的路径是：直接写在 range 的管道里，或者先
// 绑定到变量 / 当前对象（变量声明与赋值、with、template 调用的实参）再 range。这几处的数字字面量不得超过
// maxRangeLiteral；比较、截断长度这类普通实参不受限。
func hasUnboundedCount(n parse.Node) bool {
	switch x := n.(type) {
	case *parse.ListNode:
		if x == nil {
			return false
		}
		for _, child := range x.Nodes {
			if hasUnboundedCount(child) {
				return true
			}
		}
	case *parse.ActionNode:
		return x.Pipe != nil && len(x.Pipe.Decl) > 0 && pipeHasBigNumber(x.Pipe)
	case *parse.IfNode:
		return branchHasUnboundedCount(&x.BranchNode, false)
	case *parse.WithNode:
		return branchHasUnboundedCount(&x.BranchNode, true)
	case *parse.RangeNode:
		return branchHasUnboundedCount(&x.BranchNode, true)
	case *parse.TemplateNode:
		return pipeHasBigNumber(x.Pipe)
	}
	return false
}

// branchHasUnboundedCount 检查分支节点：binds 为真时（range / with）它的管道本身就受限。
func branchHasUnboundedCount(b *parse.BranchNode, binds bool) bool {
	if b.Pipe != nil && (binds || len(b.Pipe.Decl) > 0) && pipeHasBigNumber(b.Pipe) {
		return true
	}
	return hasUnboundedCount(b.List) || hasUnboundedCount(b.ElseList)
}

// pipeHasBigNumber 报告管道（含括号里的子管道）里是否有超过 maxRangeLiteral 的数字字面量。
func pipeHasBigNumber(p *parse.PipeNode) bool {
	if p == nil {
		return false
	}
	for _, cmd := range p.Cmds {
		for _, arg := range cmd.Args {
			switch a := arg.(type) {
			case *parse.NumberNode:
				if bigNumber(a) {
					return true
				}
			case *parse.PipeNode:
				if pipeHasBigNumber(a) {
					return true
				}
			}
		}
	}
	return false
}

func bigNumber(n *parse.NumberNode) bool {
	switch {
	case n.IsInt && (n.Int64 > maxRangeLiteral || n.Int64 < -maxRangeLiteral):
		return true
	case n.IsUint && n.Uint64 > maxRangeLiteral:
		return true
	case n.IsFloat && (n.Float64 > maxRangeLiteral || n.Float64 < -maxRangeLiteral):
		return true
	}
	return false
}

// TextTrees 返回 text 模板及其全部关联模板的解析树。
func TextTrees(t *template.Template) []*parse.Tree {
	if t == nil {
		return nil
	}
	associated := t.Templates()
	out := make([]*parse.Tree, 0, len(associated))
	for _, at := range associated {
		out = append(out, at.Tree)
	}
	return out
}

// HTMLTrees 返回 html 模板及其全部关联模板的解析树。
func HTMLTrees(t *htmltemplate.Template) []*parse.Tree {
	if t == nil {
		return nil
	}
	associated := t.Templates()
	out := make([]*parse.Tree, 0, len(associated))
	for _, at := range associated {
		out = append(out, at.Tree)
	}
	return out
}

// hasNestedRange 报告节点树里是否出现嵌套的 range：depth 是外层已经进入的 range 层数。
func hasNestedRange(n parse.Node, depth int) bool {
	switch x := n.(type) {
	case *parse.ListNode:
		if x == nil {
			return false
		}
		for _, child := range x.Nodes {
			if hasNestedRange(child, depth) {
				return true
			}
		}
	case *parse.IfNode:
		return branchHasNestedRange(&x.BranchNode, depth)
	case *parse.WithNode:
		return branchHasNestedRange(&x.BranchNode, depth)
	case *parse.RangeNode:
		return depth >= 1 || branchHasNestedRange(&x.BranchNode, depth+1)
	}
	return false
}

// branchHasNestedRange 检查分支节点的主分支与 else 分支（都可能为空）。
func branchHasNestedRange(b *parse.BranchNode, depth int) bool {
	return hasNestedRange(b.List, depth) || hasNestedRange(b.ElseList, depth)
}
