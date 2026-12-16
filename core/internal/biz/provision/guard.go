package biz

import (
	"bytes"
	"encoding/json"
	"fmt"
	"slices"

	pc "github.com/lanyulei/reborn/backend/kit/provisioncontract"
)

// GuardStack 计划守卫看到的栈。
type GuardStack struct {
	ID                         string
	Production, DestroyProtect bool
	// ResourceCount 栈当前状态里的资源数。
	ResourceCount int32
}

// GuardPermit 候选的销毁许可：栈上最新的一张已批准、未过期、纪元一致的许可。
type GuardPermit struct {
	WholeStack bool
	Targets    []pc.PermitTarget
}

// GuardLimits 计划守卫的阈值。
type GuardLimits struct {
	BlastCount, BlastPercent, WarnResources, MaxResources int32
	DeletionGuardAttrs                                    []string
}

// blastMinResources 栈内资源不少于这么多时才按比例判定爆炸半径。
const blastMinResources = 10

// GuardInput 计划守卫的输入。
type GuardInput struct {
	Stack   GuardStack
	Changes *pc.ChangeSet
	// Destroy 整栈销毁的计划；Upgrade 修订只升级了模板版本而变量未变。
	Destroy, Upgrade bool
	// Protected 有状态资源类型：平台内置清单与模板版本登记的并集。
	Protected map[string]struct{}
	// Permit 候选的销毁许可；nil = 没有。
	Permit *GuardPermit
	Limits GuardLimits
}

// GuardResult 计划守卫的结论。
type GuardResult struct {
	Findings []pc.GuardFinding
	// Blocked 有拦截级的发现：计划不能提交审批。Elevated 需要更高一级的第二个批准人。
	Blocked, Elevated bool
	// PermitUsed 计划靠候选许可才得以放行（计划未被拦截时才为真）：落账时把许可标为已使用。
	PermitUsed bool
}

// Guard 计划守卫：对中性变更集的纯判定，没有任何 IO，也没有绕过的参数。规则：
//
//  1. 销毁与替换：栈开着「禁止销毁」→ 拦截。否则受保护的资源（生产环境栈里的全部资源，或类型在有状态清单里）
//     必须被许可覆盖——整栈许可且本计划是整栈销毁，或许可里有同地址的条目（条目带云上标识时还要与变更前的标识
//     相同）——否则拦截并指出地址。整栈销毁的计划另外恒要求一张整栈许可，栈里没有受保护资源也一样。
//  2. 爆炸半径：销毁 + 替换的条数超过 BlastCount，或栈内资源不少于 10 个且超过 BlastPercent% → 升级审批。
//  3. 栈大小：执行后的资源数 = 当前 + 新增 − 销毁。有新增且超过 MaxResources → 拦截；否则超过 WarnResources → 提示。
//  4. 标签：新增 / 修改 / 替换的资源，变化后的属性里顶层 tags 是对象时必须带栈标签且等于栈 ID，否则拦截；
//     tags 要到执行后才知道、为 null 或不存在的跳过。
//  5. 删除保护：新增类型在有状态清单里的资源，删除保护属性明确为 false → 生产环境拦截，其余提示。
//  6. 只升级模板版本的修订引出了资源变更 → 提示。
//  7. 整栈销毁，或用到了销毁许可 → 升级审批。
func Guard(in GuardInput) GuardResult {
	var res GuardResult
	add := func(level, rule, address, detail string) {
		res.Findings = append(res.Findings, pc.GuardFinding{Level: level, Rule: rule, Address: address, Detail: detail})
		switch level {
		case pc.GuardBlock:
			res.Blocked = true
		case pc.GuardElevated:
			res.Elevated = true
		}
	}
	counts := in.Changes.Counts()
	permitUsed := false

	// 1. 销毁与替换。
	if in.Destroy {
		switch {
		case in.Stack.DestroyProtect:
			add(pc.GuardBlock, pc.RuleDestroyProtect, "", "栈开着「禁止销毁」，不能整栈销毁")
		case in.Permit == nil || !in.Permit.WholeStack:
			add(pc.GuardBlock, pc.RuleProtectedDestroy, "", "整栈销毁需要一张已批准的整栈销毁许可")
		default:
			permitUsed = true
		}
	}
	if in.Changes != nil {
		for i := range in.Changes.Resources {
			r := &in.Changes.Resources[i]
			if !pc.ActionDestroys(r.Action) {
				continue
			}
			if in.Stack.DestroyProtect {
				add(pc.GuardBlock, pc.RuleDestroyProtect, r.Address, "栈开着「禁止销毁」："+actionText(r.Action))
				continue
			}
			_, stateful := in.Protected[r.Type]
			if !in.Stack.Production && !stateful {
				continue
			}
			if permitCovers(in.Permit, in.Destroy, r) {
				permitUsed = true
				continue
			}
			why := "生产环境的资源"
			if stateful {
				why = "有状态资源 " + r.Type
			}
			add(pc.GuardBlock, pc.RuleProtectedDestroy, r.Address, why+"将被"+actionText(r.Action)+replaceCause(r)+"，没有与之一致的销毁许可")
		}
	}

	// 2. 爆炸半径。
	destroys, rc := counts.Destroys(), in.Stack.ResourceCount
	if destroys > in.Limits.BlastCount ||
		(rc >= blastMinResources && int64(destroys)*100 > int64(in.Limits.BlastPercent)*int64(rc)) {
		add(pc.GuardElevated, pc.RuleBlastRadius, "", fmt.Sprintf("本次销毁或替换 %d 个资源（栈内共 %d 个）", destroys, rc))
	}

	// 3. 栈大小。
	resulting := rc + counts.Create - counts.Delete
	switch {
	case counts.Create > 0 && resulting > in.Limits.MaxResources:
		add(pc.GuardBlock, pc.RuleStackSize, "", fmt.Sprintf("执行后栈内将有 %d 个资源，超过上限 %d；请拆分成多个栈", resulting, in.Limits.MaxResources))
	case resulting > in.Limits.WarnResources:
		add(pc.GuardWarn, pc.RuleStackSize, "", fmt.Sprintf("执行后栈内将有 %d 个资源，超过建议值 %d", resulting, in.Limits.WarnResources))
	}

	// 4 / 5. 标签与删除保护。
	if in.Changes != nil {
		for i := range in.Changes.Resources {
			r := &in.Changes.Resources[i]
			if r.Action == pc.ActionDelete {
				continue
			}
			after := decodeObject(r.After)
			if tagsMissing(after, r.Unknown, in.Stack.ID) {
				add(pc.GuardBlock, pc.RuleMissingTag, r.Address, "资源没有带栈标签 "+pc.TagStack)
			}
			if _, stateful := in.Protected[r.Type]; stateful && r.Action == pc.ActionCreate {
				for _, attr := range in.Limits.DeletionGuardAttrs {
					if raw, ok := after[attr]; ok && bytes.Equal(bytes.TrimSpace(raw), []byte("false")) {
						level := pc.GuardWarn
						if in.Stack.Production {
							level = pc.GuardBlock
						}
						add(level, pc.RuleDeletionGuard, r.Address, "有状态资源没有开启云上的删除保护（"+attr+" = false）")
					}
				}
			}
		}
	}

	// 6. 升级引出了变更。
	if in.Upgrade && !in.Changes.Empty() {
		add(pc.GuardWarn, pc.RuleUpgradeChanges, "", "本次只升级了模板版本、变量未变，却会改动现有资源")
	}

	// 7. 整栈销毁或用到了销毁许可。
	res.PermitUsed = permitUsed && !res.Blocked
	switch {
	case in.Destroy:
		add(pc.GuardElevated, pc.RuleProtectedDestroy, "", "整栈销毁，需要更高一级的第二个批准人")
	case res.PermitUsed:
		add(pc.GuardElevated, pc.RuleProtectedDestroy, "", "本计划使用了销毁许可，需要更高一级的第二个批准人")
	}
	return res
}

// permitCovers 一处销毁或替换是否被候选许可覆盖。
func permitCovers(p *GuardPermit, planDestroy bool, r *pc.ResourceChange) bool {
	if p == nil {
		return false
	}
	if p.WholeStack {
		return planDestroy
	}
	return slices.ContainsFunc(p.Targets, func(t pc.PermitTarget) bool {
		return t.Address == r.Address && (t.ExternalID == "" || t.ExternalID == r.ExternalID)
	})
}

func actionText(action string) string {
	if action == pc.ActionReplace {
		return "替换"
	}
	return "销毁"
}

// replaceCause 替换的原因（引起替换的属性路径）；没有则为空。
func replaceCause(r *pc.ResourceChange) string {
	if r.Action != pc.ActionReplace || len(r.ReplacePaths) == 0 {
		return ""
	}
	paths := r.ReplacePaths
	more := ""
	if len(paths) > 3 {
		paths, more = paths[:3], " 等"
	}
	out := "（因属性 "
	for i, p := range paths {
		if i > 0 {
			out += "、"
		}
		out += p
	}
	return out + more + " 变化）"
}

// decodeObject 把属性 JSON 解成顶层键到原文；不是对象返回 nil。
func decodeObject(raw json.RawMessage) map[string]json.RawMessage {
	var obj map[string]json.RawMessage
	if len(raw) == 0 || json.Unmarshal(raw, &obj) != nil {
		return nil
	}
	return obj
}

// tagsMissing 资源变化后的属性里有对象形态的 tags、却没有等于栈 ID 的栈标签。tags 不存在、为 null、不是对象，
// 或者要到执行后才知道（tags 或栈标签这一项在 Unknown 里）的不算。
func tagsMissing(after map[string]json.RawMessage, unknown []string, stackID string) bool {
	raw, ok := after["tags"]
	if !ok || slices.Contains(unknown, "tags") || slices.Contains(unknown, "tags."+pc.TagStack) {
		return false
	}
	var tags map[string]json.RawMessage
	if json.Unmarshal(raw, &tags) != nil || tags == nil {
		return false
	}
	var value string
	return json.Unmarshal(tags[pc.TagStack], &value) != nil || value != stackID
}
