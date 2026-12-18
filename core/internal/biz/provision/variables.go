package biz

import (
	"bytes"
	"encoding/json"
	"maps"
	"slices"

	pc "github.com/lanyulei/reborn/backend/kit/provisioncontract"
)

// maxReferences 一个栈的跨栈引用条数上限；maxReferenceWalk 成环检查至多走过的栈数。
const (
	maxReferences    = 50
	maxReferenceWalk = 2000
)

// varsInput 一次变量校验的输入。
type varsInput struct {
	// Defs 模板版本的变量定义。
	Defs []pc.Variable
	// Values 非敏感变量；Secrets 本次给出的敏感变量（空 = 沿用上一个修订的）。
	Values, Secrets map[string]json.RawMessage
	// RefVars 由跨栈引用供值的变量名。
	RefVars []string
	// Prev 上一个修订（新建栈为 nil）；StackStatus 栈当前的稳定状态。
	Prev        *Revision
	StackStatus string
}

// varsResult 校验通过后的规范化结果。
type varsResult struct {
	// Values 规范化（键有序、紧凑）后的非敏感变量。
	Values map[string]json.RawMessage
	// SecretNames 这个修订里已取值的敏感变量名（升序）。
	SecretNames []string
	// Carry 敏感变量的密文原样沿用上一个修订（此时本次没有给出任何敏感变量）。
	Carry bool
}

func varsInvalid(format string, args ...any) error {
	return detail(ErrVariablesInvalid, format, args...)
}

// checkVariables 按模板版本的变量定义校验一组取值（纯函数）。规则：
//   - 未定义的变量名拒绝；平台注入的 platform_tags 不能由用户给；
//   - 敏感变量只能放在 Secrets，非敏感变量只能放在 Values；取值类型与定义一致，有候选项的须在候选项内，
//     有取值规则（长度 / 格式 / 范围 / 项数）的须合规则——规则在契约里（pc.CheckVarRule），与前端表单同一份；
//   - 必填变量须由 Values、敏感变量（本次给出或沿用）或跨栈引用之一供值；被显隐联动藏起来的变量
//     （pc.VisibleVariables：按本次提交的非敏感取值判定）不要求必填。藏起来的变量若提交了取值，照常校验并保留：
//     联动只决定表单上显不显示、要不要填，不是取值的开关——取值照样传给执行器；
//   - 敏感变量的沿用：本次一个都没给 = 原样沿用上一个修订的密文；只要给了任何一个，上一个修订里已取值、在新版本里
//     仍是敏感变量的名字必须全部重新给出（控制面只加密、不能解密，无法只替换其中一个）。上一个修订里的敏感变量在
//     新版本里已不是敏感变量时不能沿用：新版本还有敏感变量就要求全部重给，没有则丢弃；
//   - 栈已不是空栈时，不可变的变量不得改变（与上一个修订逐个比较）。
func checkVariables(in varsInput) (varsResult, error) {
	defs := make(map[string]*pc.Variable, len(in.Defs))
	anySensitive := false
	for i := range in.Defs {
		defs[in.Defs[i].Name] = &in.Defs[i]
		anySensitive = anySensitive || in.Defs[i].Sensitive
	}
	out := varsResult{Values: make(map[string]json.RawMessage, len(in.Values))}
	for name, raw := range in.Values {
		def, ok := defs[name]
		switch {
		case !ok:
			return varsResult{}, varsInvalid("variable %q is not defined by the template version", name)
		case def.Sensitive:
			return varsResult{}, varsInvalid("variable %q is sensitive and must be supplied as a sensitive variable", name)
		}
		if err := checkVarValue(def.Type, raw); err != nil {
			return varsResult{}, varsInvalid("variable %q: %s", name, err.Error())
		}
		if len(def.Options) > 0 && !inOptions(def.Options, raw) {
			return varsResult{}, varsInvalid("variable %q: value is not one of the options", name)
		}
		if err := checkVarRule(def, raw); err != nil {
			return varsResult{}, varsInvalid("%s", err.Error())
		}
		out.Values[name] = canonical(raw)
	}
	for name, raw := range in.Secrets {
		def, ok := defs[name]
		switch {
		case !ok:
			return varsResult{}, varsInvalid("variable %q is not defined by the template version", name)
		case !def.Sensitive:
			return varsResult{}, varsInvalid("variable %q is not sensitive and must be supplied as a normal variable", name)
		}
		if err := checkVarValue(def.Type, raw); err != nil {
			return varsResult{}, varsInvalid("sensitive variable %q: %s", name, err.Error())
		}
	}

	// 敏感变量：本次给出的，或沿用上一个修订的。
	var prevSecrets []string
	if in.Prev != nil {
		prevSecrets = in.Prev.SecretNames
	}
	prevAllValid := true
	for _, name := range prevSecrets {
		if def, ok := defs[name]; !ok || !def.Sensitive {
			prevAllValid = false
		}
	}
	// 显隐联动按本次的非敏感取值算（联动条件只能引用非敏感变量的取值）。
	visible := pc.VisibleVariables(in.Defs, out.Values)
	switch {
	case len(in.Secrets) > 0:
		for _, name := range prevSecrets {
			def, ok := defs[name]
			if !ok || !def.Sensitive {
				continue
			}
			if !visible[name] {
				// 之前保存过、此刻被联动隐藏的敏感变量：表单上看不到，不要求重填，随这次整组替换丢弃；
				// 之后又显示出来时按必填规则重新要求填写。
				continue
			}
			if _, given := in.Secrets[name]; !given {
				return varsResult{}, varsInvalid("sensitive variable %q is already set and must be supplied again: "+
					"when any sensitive variable changes, all of them have to be re-entered", name)
			}
		}
		out.SecretNames = slices.Sorted(maps.Keys(in.Secrets))
	case len(prevSecrets) == 0:
		// 没有可沿用的，也没有新给的。
	case prevAllValid:
		out.SecretNames = slices.Clone(prevSecrets)
		out.Carry = true
	case anySensitive:
		return varsResult{}, varsInvalid("the sensitive variables of this template version differ from the previous revision; re-enter all sensitive variables")
	}

	supplied := make(map[string]struct{}, len(out.Values)+len(out.SecretNames)+len(in.RefVars))
	for name := range out.Values {
		supplied[name] = struct{}{}
	}
	for _, name := range out.SecretNames {
		supplied[name] = struct{}{}
	}
	for _, name := range in.RefVars {
		supplied[name] = struct{}{}
	}
	for i := range in.Defs {
		def := &in.Defs[i]
		if _, ok := supplied[def.Name]; def.Required && !ok && visible[def.Name] {
			return varsResult{}, varsInvalid("variable %q is required", def.Name)
		}
		if def.Immutable && in.Prev != nil && in.StackStatus != pc.StackEmpty {
			if !bytes.Equal(canonical(in.Prev.Variables[def.Name]), canonical(out.Values[def.Name])) {
				return varsResult{}, varsInvalid("variable %q is immutable once the stack has resources", def.Name)
			}
		}
	}
	return out, nil
}

// checkVarRule 按变量的取值规则校验一个取值（类型已核对过）。规则本身在契约里；这里只多守一处：数字超出
// float64 能表示的范围（如 1e999）时契约按「无法比较」放行，有上下限的变量不能因此绕过范围。
func checkVarRule(def *pc.Variable, raw json.RawMessage) error {
	r := def.Rule
	if r == nil {
		return nil
	}
	if def.Type == pc.VarNumber && (r.Min != nil || r.Max != nil) {
		if _, err := json.Number(bytes.TrimSpace(raw)).Float64(); err != nil {
			return varValueError("variable \"" + def.Name + "\": is outside the allowed range")
		}
	}
	return pc.CheckVarRule(def, raw)
}

// sameValues 两组非敏感变量是否相同（按规范化后的 JSON 比较）。
func sameValues(a, b map[string]json.RawMessage) bool {
	if len(a) != len(b) {
		return false
	}
	for name, av := range a {
		bv, ok := b[name]
		if !ok || !bytes.Equal(canonical(av), canonical(bv)) {
			return false
		}
	}
	return true
}

func refInvalid(format string, args ...any) error {
	return detail(ErrReferenceInvalid, format, args...)
}

// checkReferences 跨栈引用自身的形状（纯函数）：条数、变量不重复、须是模板版本里定义的非敏感变量、不能同时在
// values 里取值、不能引用自己。下层栈与输出是否存在、是否成环由用例在读库后判定。
func checkReferences(stackID string, defs []pc.Variable, values map[string]json.RawMessage, refs []Reference) error {
	if len(refs) > maxReferences {
		return refInvalid("at most %d references per stack", maxReferences)
	}
	byName := make(map[string]*pc.Variable, len(defs))
	for i := range defs {
		byName[defs[i].Name] = &defs[i]
	}
	seen := make(map[string]struct{}, len(refs))
	for _, r := range refs {
		def, ok := byName[r.Variable]
		switch {
		case !ok:
			return refInvalid("variable %q is not defined by the template version", r.Variable)
		case def.Sensitive:
			return refInvalid("variable %q is sensitive and cannot take a referenced output", r.Variable)
		case r.SourceStackID == stackID:
			return refInvalid("a stack cannot reference itself")
		case r.Output == "":
			return refInvalid("reference for variable %q has no output name", r.Variable)
		}
		if _, set := values[r.Variable]; set {
			return refInvalid("variable %q is both set directly and referenced", r.Variable)
		}
		if _, dup := seen[r.Variable]; dup {
			return refInvalid("variable %q is referenced more than once", r.Variable)
		}
		seen[r.Variable] = struct{}{}
	}
	return nil
}

// reachable 从 sources 出发沿「引用了谁」的边能否走到 target：能走到即「target 再去引用 sources」会成环。
// edges 一次取一批栈各自引用的下层栈。走过的栈数超过上限按成环处理（宁可拒绝）。
func reachable(target string, sources []string, edges func(ids []string) (map[string][]string, error)) (bool, error) {
	visited := map[string]struct{}{}
	frontier := slices.Clone(sources)
	for len(frontier) > 0 {
		var batch []string
		for _, id := range frontier {
			if id == target {
				return true, nil
			}
			if _, ok := visited[id]; ok {
				continue
			}
			visited[id] = struct{}{}
			batch = append(batch, id)
		}
		if len(visited) > maxReferenceWalk {
			return true, nil
		}
		if len(batch) == 0 {
			return false, nil
		}
		next, err := edges(batch)
		if err != nil {
			return false, err
		}
		frontier = frontier[:0]
		for _, id := range batch {
			frontier = append(frontier, next[id]...)
		}
	}
	return false, nil
}

// snapshotReference 取一条引用当前的快照；输出不存在或敏感返回错误。
func snapshotReference(r Reference, serial int64, outputs map[string]pc.StateOutput) (pc.ReferenceSnapshot, error) {
	out, ok := outputs[r.Output]
	switch {
	case !ok:
		return pc.ReferenceSnapshot{}, refInvalid("output %q does not exist in the current state of the referenced stack", r.Output)
	case out.Sensitive:
		return pc.ReferenceSnapshot{}, refInvalid("output %q of the referenced stack is sensitive and cannot be referenced", r.Output)
	}
	// 摘要算法只在契约里有一份（pc.OutputDigest）：引擎派发前用同一个函数核对。
	digest, err := pc.OutputDigest(out.Value)
	if err != nil {
		return pc.ReferenceSnapshot{}, refInvalid("output %q of the referenced stack has no value", r.Output)
	}
	return pc.ReferenceSnapshot{
		Variable: r.Variable, SourceStackID: r.SourceStackID, Output: r.Output, StateSerial: serial, Digest: digest,
	}, nil
}

// staleReference 修订里固化的一条引用与下层栈当前值是否已不一致。
func staleReference(snap pc.ReferenceSnapshot, serial int64, outputs map[string]pc.StateOutput) bool {
	out, ok := outputs[snap.Output]
	if !ok || out.Sensitive || serial != snap.StateSerial {
		return true
	}
	digest, err := pc.OutputDigest(out.Value)
	return err != nil || digest != snap.Digest
}

// freshReferences refs 里还没有登记过的引用：与已登记的任一条相比，变量、下层栈、输出名有任何一个不同就是新的。
// 引用方向只对它们判定——已登记的引用原样保留时不拒绝（之后调整了模板分层，或规则是后来才强制的），
// 否则这样的栈连配置都保存不了。
func freshReferences(registered, refs []Reference) []Reference {
	fresh := make([]Reference, 0, len(refs))
	for _, r := range refs {
		known := slices.ContainsFunc(registered, func(b Reference) bool {
			return b.Variable == r.Variable && b.SourceStackID == r.SourceStackID && b.Output == r.Output
		})
		if !known {
			fresh = append(fresh, r)
		}
	}
	return fresh
}

// referenceAllowed 跨栈引用的方向（设计 4.1：上层栈只能引用下层的输出）。from 是引用方模板的分层，to 是被引用方
// 模板的分层：网络基础层 < 数据层 < 计算层，只能从高往低引用。「其它」层或没有分层的栈不限制（只拦自引用与成环）。
// 只在新建、修改引用时判定：已登记的引用不受之后调整分层影响。
func referenceAllowed(from, to string) bool {
	rank := func(layer string) (int, bool) {
		switch layer {
		case pc.LayerNetwork:
			return 1, true
		case pc.LayerData:
			return 2, true
		case pc.LayerCompute:
			return 3, true
		}
		return 0, false
	}
	source, ok := rank(from)
	if !ok {
		return true
	}
	target, ok := rank(to)
	return !ok || target < source
}
