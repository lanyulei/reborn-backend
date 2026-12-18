package biz

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/lanyulei/reborn/backend/kit/auditevent"
	"github.com/lanyulei/reborn/backend/kit/idgen"
	pc "github.com/lanyulei/reborn/backend/kit/provisioncontract"
	"github.com/lanyulei/reborn/backend/kit/txrun"
	"github.com/lanyulei/reborn/backend/kit/workq"
)

// 采纳带外变更（设计 7.4）：状态跟随实际之外，还要把实际值写回声明，否则下一次计划又会把它改回去。
//
// 写回只认一种形状：根模块里的资源、被改的顶层属性在模板里整个取自一个变量（`size = var.size`）。节点随差异一起
// 上报每个资源声明了哪些属性、各由哪个变量赋值（ResourceChange.Config）；核对落账时据此为每条属性差异项算出
// 「采纳时要写回的变量取值」（adopt_values）与「为什么写不回去」（adopt_blocker）。写不回去的采纳照样进行——
// 状态跟随实际——只是声明不动，页面按 adopt_blocker 明确告知下一次计划会怎样。
//
// 申请时把栈上全部待处理属性差异项的变量取值合并（同一个变量被两处要求不同取值的不写回，记在申请里），批准时
// 按那时的漂移项重算一次，状态同步成功落账时以栈此刻最新的修订为底生成新修订并把栈的当前修订指过去（哪些变量
// 最终没有写回见 adoptOverlay）。

// adoptDefs 一次核对落账时算写回取值所需的声明：模板版本的变量定义与由跨栈引用供值的变量。
type adoptDefs struct {
	defs    map[string]*pc.Variable
	refVars map[string]struct{}
}

// adoptDefsFor 读出 run 所用修订的变量定义；只在差异里有可能写回的项时才读（省掉没差异的核对的两次查询）。
func (k *Kernel) adoptDefsFor(ctx context.Context, s *Stack, run *Run, drift *pc.ChangeSet) (*adoptDefs, error) {
	if drift == nil || run.RevisionID == "" || !slices.ContainsFunc(drift.Resources, func(rc pc.ResourceChange) bool {
		return rc.Action == pc.ActionUpdate && rc.ConfigKnown
	}) {
		return nil, nil
	}
	rev, err := k.Revisions.Get(ctx, run.RevisionID)
	if err != nil {
		return nil, err
	}
	version, err := k.Versions.Get(ctx, rev.TemplateVersionID)
	if err != nil {
		return nil, err
	}
	refs, err := k.References.List(ctx, s.ID)
	if err != nil {
		return nil, err
	}
	out := &adoptDefs{defs: make(map[string]*pc.Variable, len(version.Variables)), refVars: make(map[string]struct{}, len(refs))}
	for i := range version.Variables {
		out.defs[version.Variables[i].Name] = &version.Variables[i]
	}
	for _, r := range refs {
		out.refVars[r.Variable] = struct{}{}
	}
	return out, nil
}

// maxVariableValueLen 写回的变量取值的长度上限，与接口对变量取值的上限一致（proto 的 max_len 65536）。写回的值来自
// 节点上报的实际值，不经过接口校验，这里自己守住。
const maxVariableValueLen = 64 << 10

// adoptPlan 一条属性差异在采纳时要写回的变量取值，以及写不回去的原因（空 = 全部能写回，或没有要写的）。
// attrs 是被改的顶层属性；d 为 nil = 没有读出声明（节点旧版本、或差异里没有根模块的资源）。
func adoptPlan(rc *pc.ResourceChange, attrs []string, d *adoptDefs) (map[string]json.RawMessage, string) {
	switch {
	case rc.Action == pc.ActionDelete:
		return nil, "资源已被带外删除：采纳只把它从状态里移除，模板仍声明它，下一次计划会重建"
	case rc.Action != pc.ActionUpdate || len(attrs) == 0:
		return nil, ""
	case !rc.ConfigKnown || d == nil:
		return nil, "资源不在模板的根模块里（在子模块里，或模板已不再声明它），实际值无法写回变量"
	}
	var after map[string]json.RawMessage
	if json.Unmarshal(rc.After, &after) != nil {
		return nil, "读不出实际值"
	}
	values := map[string]json.RawMessage{}
	for _, attr := range attrs {
		variable, declared := rc.ConfigVariable(attr)
		if !declared {
			// 模板没有声明这个属性（provider 算出来的、或只存在于实际里）：状态跟随实际即可。
			continue
		}
		if variable == "" {
			return nil, fmt.Sprintf("属性 %s 在模板里写死（字面量或表达式），不是整个取自一个变量", attr)
		}
		def := d.defs[variable]
		raw, present := after[attr]
		switch {
		case def == nil:
			return nil, fmt.Sprintf("变量 %s 不在模板版本的变量定义里", variable)
		case def.Sensitive:
			return nil, fmt.Sprintf("变量 %s 是敏感变量，实际值不能写回", variable)
		case def.Immutable:
			return nil, fmt.Sprintf("变量 %s 不可修改", variable)
		case hasRefVar(d, variable):
			return nil, fmt.Sprintf("变量 %s 由跨栈引用供值", variable)
		case !present || bytes.Equal(bytes.TrimSpace(raw), []byte("null")):
			return nil, fmt.Sprintf("属性 %s 的实际值为空", attr)
		case containsSensitive(raw):
			return nil, fmt.Sprintf("属性 %s 的实际值已打码", attr)
		case len(raw) > maxVariableValueLen:
			return nil, fmt.Sprintf("属性 %s 的实际值太长（超过 %d 字节）", attr, maxVariableValueLen)
		}
		if err := checkVarValue(def.Type, raw); err != nil {
			return nil, fmt.Sprintf("属性 %s 的实际值不合变量 %s 的类型：%s", attr, variable, err.Error())
		}
		if len(def.Options) > 0 && !inOptions(def.Options, raw) {
			return nil, fmt.Sprintf("属性 %s 的实际值不在变量 %s 的候选项内", attr, variable)
		}
		// 写回的值不经过表单，取值规则在这里守住：不合规则的不写回（否则保存出来的修订连它自己的规则都过不了）。
		if err := checkVarRule(def, raw); err != nil {
			return nil, fmt.Sprintf("属性 %s 的实际值不合变量 %s 的取值规则", attr, variable)
		}
		val := json.RawMessage(canonical(raw))
		if prev, ok := values[variable]; ok && !bytes.Equal(prev, val) {
			return nil, fmt.Sprintf("变量 %s 被两个属性要求写回不同的值", variable)
		}
		values[variable] = val
	}
	if len(values) == 0 {
		return nil, ""
	}
	return values, ""
}

func hasRefVar(d *adoptDefs, name string) bool {
	_, ok := d.refVars[name]
	return ok
}

// containsSensitive 一个 JSON 值里是否出现节点的敏感替身（字符串本身，或列表 / 对象里的任一位置）。
func containsSensitive(raw json.RawMessage) bool {
	var v any // 只为了遍历；取值的形状在 checkVarValue 里另行判定
	if json.Unmarshal(raw, &v) != nil {
		return false
	}
	var walk func(any) bool
	walk = func(x any) bool {
		switch t := x.(type) {
		case string:
			return t == pc.SensitiveText
		case []any:
			return slices.ContainsFunc(t, walk)
		case map[string]any:
			for _, item := range t {
				if walk(item) {
					return true
				}
			}
		}
		return false
	}
	return walk(v)
}

// adoptMerge 一组待处理属性差异项合起来要写回的变量取值。同一个变量被不同的项要求不同的取值时两边都不写回，
// 名字记在 conflicts 里（升序）。
func adoptMerge(items []*Drift) (values map[string]json.RawMessage, conflicts []string) {
	values = map[string]json.RawMessage{}
	bad := map[string]struct{}{}
	for _, d := range items {
		if d.Status != pc.DriftOpen || d.Kind != pc.DriftAttribute {
			continue
		}
		for name, val := range d.AdoptValues {
			c := json.RawMessage(canonical(val))
			if prev, ok := values[name]; ok && !bytes.Equal(prev, c) {
				bad[name] = struct{}{}
				continue
			}
			values[name] = c
		}
	}
	for name := range bad {
		delete(values, name)
	}
	return values, slices.Sorted(maps.Keys(bad))
}

// adoptVariables 栈上此刻全部待处理属性差异项合起来要写回的变量取值（申请与批准时各算一次）。
func (k *Kernel) adoptVariables(ctx context.Context, s *Stack) (map[string]json.RawMessage, []string, error) {
	ids, err := k.Drifts.OpenIDs(ctx, s.ID, pc.DriftAttribute, maxDriftItems)
	if err != nil {
		return nil, nil, err
	}
	items, err := k.Drifts.ByIDs(ctx, s.ID, ids)
	if err != nil {
		return nil, nil, err
	}
	values, conflicts := adoptMerge(items)
	return values, conflicts, nil
}

// adoptFreshness 批准采纳时，栈的最近一次核对不得早于这么久之前：取定时核对的周期，至少一小时。
func (k *Kernel) adoptFreshness() time.Duration {
	return max(k.Config.CheckInterval, time.Hour)
}

// adoptFresh 批准采纳之前确认核对结果够新（调用方已持有栈行锁）。要写回的变量取值是最近一次核对读到的实际值，
// 而状态同步读的是同步那一刻的云上——核对之后云上又变了，新修订里的变量就与状态对不上。彻底解决要节点在同步时
// 上报实际值；这里先把窗口收窄：核对早于 adoptFreshness 的要求先重新核对。时间差取本机时钟与数据库写下的核对
// 时间相减，各实例时钟有几秒偏差不影响以小时计的判定。
func (k *Kernel) adoptFresh(s *Stack) error {
	limit := k.adoptFreshness()
	if s.LastCheckTime != nil && time.Since(*s.LastCheckTime) <= limit {
		return nil
	}
	return detail(ErrDriftState, "the last check of this stack is older than %s; run a check first so the adoption writes back current values, then approve again", limit)
}

// adoptOverlay 采纳落账时实际写回哪些变量：以栈此刻最新的修订为底（批准之后有人保存过配置时，不丢他的改动），叠上
// 申请里要写回的取值。返回叠加后的全部取值、其中由这次写回的（变量 → 取值），以及没有写回的变量名（升序）。
// 不写回的两类：
//   - 批准之后有人给这个变量保存过别的取值（最新修订与同步所用修订上的取值不同）：以他保存的为准，下一份计划会把
//     云上改成那样；
//   - 最新修订的模板版本里已经没有这个变量，或它变成了敏感变量 / 不可修改变量。
//
// synced 是同步所用的修订（批准时的当前修订）；为 nil 时没法判断谁改过，只按模板版本过滤。
func adoptOverlay(latest, synced *Revision, defs []pc.Variable, values map[string]json.RawMessage) (all, written map[string]json.RawMessage, skipped []string) {
	all = maps.Clone(latest.Variables)
	if all == nil {
		all = map[string]json.RawMessage{}
	}
	written = map[string]json.RawMessage{}
	byName := make(map[string]*pc.Variable, len(defs))
	for i := range defs {
		byName[defs[i].Name] = &defs[i]
	}
	for _, name := range slices.Sorted(maps.Keys(values)) {
		def, ok := byName[name]
		val := canonical(values[name])
		switch {
		case !ok || def.Sensitive || def.Immutable:
			skipped = append(skipped, name)
			continue
		case bytes.Equal(canonical(latest.Variables[name]), val):
			// 已经是这个取值（有人手工写回过）：算作写回，不必再改。
		case synced != nil && !bytes.Equal(canonical(latest.Variables[name]), canonical(synced.Variables[name])):
			skipped = append(skipped, name)
			continue
		}
		written[name] = val
		all[name] = val
	}
	return all, written, skipped
}

// adoptRevision 采纳完成（状态同步成功落账，与落账同一事务、栈行已锁）：以栈此刻最新的修订为底，把申请里的变量取值
// 写成一个新修订（见 adoptOverlay）。返回新修订、实际写回的取值与没有写回的变量名。
// 取值不合模板版本的定义（必填缺失等）返回 ErrVariablesInvalid / ErrInvalid，由调用方记成申请失败（状态已跟随实际，
// 声明要人再保存）。跨栈引用的快照原样沿用底修订的——它们与取值无关。取值与底修订完全一样时不建修订，返回 nil。
func (k *Kernel) adoptRevision(ctx context.Context, tx txrun.Tx, s *Stack, run *Run, r *Resolution) (*Revision, map[string]json.RawMessage, []string, error) {
	if len(r.Variables) == 0 {
		return nil, nil, nil, nil
	}
	base, err := k.Revisions.Latest(ctx, s.ID)
	if err != nil {
		return nil, nil, nil, err
	}
	// 同步所用的修订：批准时的当前修订。栈的修订不会被删除，取不到按没有处理（只按模板版本过滤）。
	synced, err := k.Revisions.Get(ctx, run.RevisionID)
	if err != nil && !kerrIs(err, ErrNotFound) {
		return nil, nil, nil, err
	}
	version, err := k.Versions.Get(ctx, base.TemplateVersionID)
	if err != nil {
		return nil, nil, nil, err
	}
	refs, err := k.References.List(ctx, s.ID)
	if err != nil {
		return nil, nil, nil, err
	}
	values, written, skipped := adoptOverlay(base, synced, version.Variables, r.Variables)
	if len(written) == 0 {
		return nil, written, skipped, nil
	}
	if err := checkReferences(s.ID, version.Variables, values, refs); err != nil {
		return nil, nil, nil, err
	}
	vars, err := checkVariables(varsInput{Defs: version.Variables, Values: values, RefVars: refVars(refs), Prev: base, StackStatus: s.Status})
	if err != nil {
		return nil, nil, nil, err
	}
	if sameValues(base.Variables, vars.Values) {
		return nil, written, skipped, nil
	}
	revID, err := idgen.NewID()
	if err != nil {
		return nil, nil, nil, err
	}
	rev := &Revision{
		ID: revID, StackID: s.ID, TemplateVersionID: base.TemplateVersionID, Variables: vars.Values,
		SecretNames: vars.SecretNames, Refs: base.Refs, Note: workq.Truncate("采纳带外变更："+r.Reason, maxNoteBytes),
	}
	carryFrom := ""
	if vars.Carry {
		carryFrom = base.ID
	}
	if err := k.Revisions.Create(ctx, tx, rev, nil, carryFrom, r.ReviewUser); err != nil {
		return nil, nil, nil, err
	}
	return rev, written, skipped, k.record(ctx, tx, auditevent.Entry{
		ObjectType: objStack, ObjectID: s.ID, ObjectName: s.Name, Action: actSaveRevision,
		Summary: "采纳带外变更：写回变量",
		Detail: map[string]any{
			"revision_id": revID, "seq": rev.Seq, "base_revision_id": base.ID, "resolution_id": r.ID,
			"variables": slices.Sorted(maps.Keys(written)), "skipped_variables": skipped, "source": "system",
		},
	})
}
