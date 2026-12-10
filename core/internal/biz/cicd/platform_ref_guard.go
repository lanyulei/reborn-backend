package biz

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"

	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
)

// 仓库文件来源的流水线，定义取自触发它的那个提交：能往仓库推分支 / 打标签的人就能改定义，而 deploy / trigger / job
// 这三类平台动作是以应用负责人（或运行触发人）的身份落地的。合并请求触发的运行由 mrBlocked 整体拦下；这里管其余的
// 非缺省分支与标签：平台动作以**缺省分支上的定义**为准——缺省分支上的同一份流水线文件也授权了这次动作才执行。
//
// 「授权了」= 两条同时成立：
//  1. 推送 / 标签触发的运行，缺省分支定义的触发规则覆盖这个分支 / 标签（分支上自己把 on.push.branches 改成 ** 不算数）；
//  2. 这条平台作业，以及它前置链上的每一条平台作业（审批、观察、等待这类关口），在缺省分支定义里同名存在且内容一致
//     （uses / with / if / needs）；前置链上的普通作业只要求仍在链上（它们本来就是构建、测试这类随分支变化的内容）。
//
// 所以「推 develop 自动发测试环境」这类正常用法不受影响：缺省分支上的定义本来就是这么写的。只有分支上私自加的、
// 或改了目标环境 / 作业模板 / 去掉了审批关口的平台动作会失败，合进缺省分支之后即可执行。缺省分支上的运行、
// 平台定义的流水线、没有绑定应用的流水线、发布流水线不走这里。

// refBlocked 返回非空原因 = 拒绝执行这条平台作业。读不到代码平台时返回 error（由队列重试，不当作拒绝）。
func (uc *PlatformUsecase) refBlocked(ctx context.Context, run *Run, j *Job, action string) (string, error) {
	if run.Event.MR != nil || run.AppID == "" || run.Trigger == cc.TriggerRelease {
		return "", nil
	}
	if uc.d.Pipelines == nil || uc.d.PipelineUC == nil || uc.d.Apps == nil {
		return "", nil
	}
	if action != cc.PlatformDeploy && action != cc.PlatformTrigger && action != cc.PlatformJob {
		return "", nil
	}
	if run.Event.Branch == "" && run.Event.Tag == "" {
		return "", nil
	}
	// 与 mrBlocked 同口径：按运行创建时冻结的定义来源判；没有这个变量的是升级前建的运行，退回看流水线当前的来源。
	var source string
	if run.Spec != nil {
		source = run.Spec.Variables[varPipelineSource]
	}
	p, err := uc.d.Pipelines.Get(ctx, run.PipelineID)
	if err != nil && !errorsIs(err, ErrPipelineNotFound) {
		return "", err
	}
	if source == "" && p != nil {
		source = pipelineSourceName(p.Source)
	}
	if source == pipelineSourceName(cc.SourcePlatform) {
		return "", nil
	}
	app, err := uc.d.Apps.Get(ctx, run.AppID)
	if err != nil {
		return "", err
	}
	if run.Event.Tag == "" && run.Event.Branch == app.DefaultBranch {
		return "", nil
	}
	ref := "分支 " + run.Event.Branch
	if run.Event.Tag != "" {
		ref = "标签 " + run.Event.Tag
	}
	deny := func(why string) string {
		return fmt.Sprintf("%s 上的运行不能执行 platform/%s：%s（仓库定义的流水线里，平台动作以缺省分支 %s 上的定义为准；合入缺省分支后即可执行，或改用平台定义的流水线）",
			ref, action, why, app.DefaultBranch)
	}
	if p == nil || p.Source != cc.SourceRepo {
		// 流水线已删除，或建运行之后被改成了平台来源：没有可对照的缺省分支定义。
		return deny("流水线已删除或已不是仓库来源，无从核对"), nil
	}
	trusted, why, err := uc.d.PipelineUC.defaultBranchSpec(ctx, p, app)
	if err != nil {
		return "", err
	}
	if trusted == nil {
		return deny(why), nil
	}
	if why := refDrift(run, j, trusted); why != "" {
		return deny(why), nil
	}
	return "", nil
}

// refDrift 本次运行里的平台作业 j 是否被缺省分支上的定义 trusted 授权（纯函数）：返回非空 = 不一致的第一处。
func refDrift(run *Run, j *Job, trusted *cc.Spec) string {
	switch run.Trigger {
	case cc.TriggerPush:
		if trusted.Triggers.Push == nil || !cc.MatchGlob(trusted.Triggers.Push.Branches, run.Event.Branch) {
			return "缺省分支上的定义没有让这个分支的推送触发本流水线"
		}
	case cc.TriggerTag:
		if trusted.Triggers.Tag == nil || !cc.MatchGlob(trusted.Triggers.Tag.Tags, run.Event.Tag) {
			return "缺省分支上的定义没有让这个标签触发本流水线"
		}
	}
	var branch map[string]*cc.JobSpec
	if run.Spec != nil {
		branch = jobsByName(run.Spec.Jobs)
	}
	if branch[j.Name] == nil {
		// 运行没有冻结的规格（不应出现）：至少核对这条作业本身。
		branch = map[string]*cc.JobSpec{j.Name: &j.Spec}
	}
	return gateDrift(j.Name, branch, jobsByName(trusted.Jobs), map[string]bool{})
}

func jobsByName(jobs []cc.JobSpec) map[string]*cc.JobSpec {
	out := make(map[string]*cc.JobSpec, len(jobs))
	for i := range jobs {
		out[jobs[i].Name] = &jobs[i]
	}
	return out
}

// gateDrift 核对作业 name 及其前置链：返回非空 = 与缺省分支的定义不一致的第一处。
// 平台作业要求内容一致；普通作业只要求缺省分支定义里的每个前置在本次运行里仍是它的前置（关口不能被摘掉）。
func gateDrift(name string, branch, trusted map[string]*cc.JobSpec, seen map[string]bool) string {
	if seen[name] {
		return ""
	}
	seen[name] = true
	b, t := branch[name], trusted[name]
	switch {
	case t == nil:
		return fmt.Sprintf("缺省分支上的定义里没有作业 %q", name)
	case b == nil:
		return fmt.Sprintf("缺省分支上的定义要求的前置作业 %q 不在本次运行里", name)
	case b.Kind != t.Kind:
		return fmt.Sprintf("作业 %q 的类型与缺省分支上的定义不一致", name)
	}
	if t.Kind == cc.JobKindPlatform {
		switch {
		case strings.TrimSpace(b.Uses) != strings.TrimSpace(t.Uses):
			return fmt.Sprintf("作业 %q 的 uses 与缺省分支上的定义不一致", name)
		case !maps.Equal(b.With, t.With):
			return fmt.Sprintf("作业 %q 的参数（with）与缺省分支上的定义不一致", name)
		case strings.TrimSpace(b.If) != strings.TrimSpace(t.If):
			return fmt.Sprintf("作业 %q 的运行条件（if）与缺省分支上的定义不一致", name)
		case !sameSet(b.Needs, t.Needs):
			return fmt.Sprintf("作业 %q 的前置作业（needs）与缺省分支上的定义不一致", name)
		}
	}
	for _, need := range t.Needs {
		if !slices.Contains(b.Needs, need) {
			return fmt.Sprintf("作业 %q 缺少缺省分支上的定义要求的前置作业 %q", name, need)
		}
		if why := gateDrift(need, branch, trusted, seen); why != "" {
			return why
		}
	}
	return ""
}

func sameSet(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for _, v := range a {
		if !slices.Contains(b, v) {
			return false
		}
	}
	for _, v := range b {
		if !slices.Contains(a, v) {
			return false
		}
	}
	return true
}
