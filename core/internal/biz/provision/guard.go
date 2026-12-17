package biz

import (
	"bytes"
	"encoding/json"
	"fmt"
	"maps"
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
	// Taggable 可打标签的资源类型（平台内置清单）：这些类型的资源没有设置标签即拦截。
	Taggable map[string]struct{}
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

// cascadeByType 连带删除关系表（设计 7.9 第五层）：这类资源被销毁或替换时，云上会跟着一起没了的东西。
// 这些在变更集里只显示为一个资源，审批人未必知道——计划守卫据此在审批页给出提示。
// 覆盖面随云逐步补，不保证完整；它只是提示，不拦截、不升级审批。
var cascadeByType = map[string][]string{
	// 主机：随实例释放的云盘（配置为随实例释放的数据盘）、实例的公网 IP
	"alicloud_instance":     {pc.CascadeAttachedDisks, pc.CascadePublicIP},
	"alicloud_ecs_instance": {pc.CascadeAttachedDisks, pc.CascadePublicIP},
	"tencentcloud_instance": {pc.CascadeAttachedDisks, pc.CascadePublicIP},
	// 数据库：自动备份
	"alicloud_db_instance":             {pc.CascadeBackups},
	"alicloud_polardb_cluster":         {pc.CascadeBackups},
	"alicloud_kvstore_instance":        {pc.CascadeBackups},
	"alicloud_mongodb_instance":        {pc.CascadeBackups},
	"tencentcloud_mysql_instance":      {pc.CascadeBackups},
	"tencentcloud_postgresql_instance": {pc.CascadeBackups},
	"tencentcloud_redis_instance":      {pc.CascadeBackups},
	"tencentcloud_mongodb_instance":    {pc.CascadeBackups},
	// 云盘、文件系统：里面存放的数据
	"alicloud_disk":                {pc.CascadeData},
	"alicloud_ecs_disk":            {pc.CascadeData},
	"alicloud_nas_file_system":     {pc.CascadeData},
	"tencentcloud_cbs_storage":     {pc.CascadeData},
	"tencentcloud_cfs_file_system": {pc.CascadeData},
	// 对象存储：桶里的全部对象
	"alicloud_oss_bucket":     {pc.CascadeObjects},
	"tencentcloud_cos_bucket": {pc.CascadeObjects},
	// 密钥：用它加密过的数据，密钥删除后无法再解密
	"alicloud_kms_key":     {pc.CascadeEncryptedData},
	"tencentcloud_kms_key": {pc.CascadeEncryptedData},
	// 负载均衡：监听与转发规则
	"alicloud_slb":               {pc.CascadeListeners},
	"alicloud_alb_load_balancer": {pc.CascadeListeners},
	"tencentcloud_clb_instance":  {pc.CascadeListeners},
}

// Guard 计划守卫：对中性变更集的纯判定，没有任何 IO，也没有绕过的参数。规则：
//
//  1. 销毁与替换：栈开着「禁止销毁」→ 拦截。否则受保护的资源（生产环境栈里的全部资源，或类型在有状态清单里）
//     必须被许可覆盖——整栈许可且本计划是整栈销毁，或许可里有同地址的条目（条目带云上标识时还要与变更前的标识
//     相同）——否则拦截并指出地址。整栈销毁的计划另外恒要求一张整栈许可，栈里没有受保护资源也一样。
//  2. 爆炸半径：销毁 + 替换的条数超过 BlastCount，或栈内资源不少于 10 个且超过 BlastPercent% → 升级审批。
//  3. 栈大小：执行后的资源数 = 当前 + 新增 − 销毁。有新增且超过 MaxResources → 拦截；否则超过 WarnResources → 提示。
//  4. 栈标签（两层）：资源带了标签（tags 是对象）却没有栈标签 → 拦截；资源类型在可打标签清单里、却根本没有设置
//     标签 → 同样拦截（模板忘了合并 var.platform_tags）。tags 要到执行后才知道的跳过。
//  5. 删除保护：新增类型在有状态清单里的资源，删除保护属性明确为 false → 生产环境拦截，其余提示。
//  6. 只升级模板版本的修订引出了资源变更 → 提示。
//  7. 整栈销毁，或用到了销毁许可 → 升级审批。
//  8. 连带删除：被销毁或替换的资源类型在连带关系表里 → 提示（同类资源合并成一条，列出连带的类别）。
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

	// 4 / 5. 栈标签与删除保护（只看新建、修改、替换；销毁的资源不再有标签可查）。
	if in.Changes != nil {
		for i := range in.Changes.Resources {
			r := &in.Changes.Resources[i]
			if r.Action == pc.ActionDelete || r.Action == pc.ActionMove {
				continue // 只改地址的不带属性，云上资源也没有变
			}
			after := decodeObject(r.After)
			_, taggable := in.Taggable[r.Type]
			set, known := tagsSet(after, r.Unknown)
			switch {
			case tagsMissing(after, r.Unknown, in.Stack.ID):
				add(pc.GuardBlock, pc.RuleMissingTag, r.Address, "资源带了标签，却没有栈标签 "+pc.TagStack)
			case taggable && known && !set:
				add(pc.GuardBlock, pc.RuleMissingTag, r.Address, "这类资源支持标签，但没有设置标签；把 var.platform_tags 合并进它的 tags")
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
	if in.Upgrade && counts.Total() > 0 {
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

	// 8. 连带删除：同类资源合并成一条（Address 是资源类型，Count 是资源个数，Cascade 是连带的类别）。
	if in.Changes != nil {
		cascade := map[string]int{}
		for i := range in.Changes.Resources {
			r := &in.Changes.Resources[i]
			if pc.ActionDestroys(r.Action) {
				if _, ok := cascadeByType[r.Type]; ok {
					cascade[r.Type]++
				}
			}
		}
		for _, typ := range slices.Sorted(maps.Keys(cascade)) {
			res.Findings = append(res.Findings, pc.GuardFinding{
				Level: pc.GuardWarn, Rule: pc.RuleCascadeDelete, Address: typ,
				Count:   int32(cascade[typ]), //nolint:gosec // 资源个数受变更集大小上限约束，不会溢出
				Cascade: slices.Clone(cascadeByType[typ]),
			})
		}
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
		// 许可是照着当前状态里的地址申请的：本次计划同时改了地址时，按原地址比对。
		addr := r.Address
		if r.PreviousAddress != "" {
			addr = r.PreviousAddress
		}
		return t.Address == addr && (t.ExternalID == "" || t.ExternalID == r.ExternalID)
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
// 或者要到执行后才知道（tags 或栈标签这一项在 Unknown 里）的不算——有没有设置标签由 tagsSet 另行判定。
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

// tagsSet 资源变化后的属性里有没有标签对象，以及此刻能不能确定。set 为真 = 有标签对象；known 为假 = tags 要到
// 执行后才知道（在 Unknown 里），此时不下结论——可打标签的资源类型是否带了标签，由模板登记时的检查兜底。
// tags 不存在或为 null（且不是未知）= 确定没有设置标签；不是对象同样算没有。
func tagsSet(after map[string]json.RawMessage, unknown []string) (set, known bool) {
	if slices.Contains(unknown, "tags") {
		return false, false
	}
	raw, ok := after["tags"]
	if !ok {
		return false, true
	}
	var tags map[string]json.RawMessage
	if json.Unmarshal(raw, &tags) != nil {
		return false, true
	}
	return tags != nil, true
}
