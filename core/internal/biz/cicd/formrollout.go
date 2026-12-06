package biz

import (
	"context"

	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
)

// 表单清单的渐进式发布：FormDeploy.Strategy.Kind 非空时渲染的是 Argo Rollouts 的 Rollout（argoproj.io/v1alpha1）而不是
// Deployment，Pod 模板、标签与名字都相同；发布走同一条 manifest-apply，观察与推进见 rollout.go。
//
// 灰度不配置流量路由：权重由控制器按副本数比例实现（setWeight 20 即约 20% 的副本是新版本，副本数少时只能取整近似；
// 要按请求比例精确分流需在集群里另配 Ingress / 服务网格的 trafficRouting，那不在表单的范围内）。
// 蓝绿：Service <应用名> 是正式流量（activeService），可选再建 <应用名>-preview 指向新版本供切流前验证。
//
// 同一应用从 Deployment 切到 Rollout（或反过来）时，表单只生成新的那一种，旧对象不会被删除：两者选中同一批 Pod
// 标签，需人工删掉旧的工作负载。

// rolloutKind Rollout 的 kind（绑定里的 workload.kind 与清单里的 kind）。
const rolloutKind = "Rollout"

// maxStrategySteps 灰度步骤数上限。
const maxStrategySteps = 20

// DeployStrategy 表单清单的发布策略（cicd_app_env.config.form.strategy）。
type DeployStrategy struct {
	// Kind cc.StrategyCanary / cc.StrategyBlueGreen；空 = 滚动更新（Deployment）。
	Kind string `json:"kind"`
	// Steps 灰度步骤；空 = defaultCanarySteps。
	Steps []StrategyStep `json:"steps,omitempty"`
	// AutoPromotion 蓝绿：新版本就绪后自动切流（缺省停下等人推进）。
	AutoPromotion bool `json:"auto_promotion,omitempty"`
	// PreviewService 蓝绿：另建指向新版本的预览 Service。
	PreviewService bool `json:"preview_service,omitempty"`
}

// StrategyStep 灰度的一步：SetWeight 与 PauseSeconds 恰有一个非 nil。
type StrategyStep struct {
	// SetWeight 新版本的比例（1-100）。
	SetWeight *int32 `json:"set_weight,omitempty"`
	// PauseSeconds 暂停秒数；0 = 一直暂停到有人推进。
	PauseSeconds *int32 `json:"pause_seconds,omitempty"`
}

// defaultCanarySteps 缺省的灰度步骤：20% → 暂停等人推进 → 50% → 暂停 60 秒 → 全量。
func defaultCanarySteps() []StrategyStep {
	w, p := func(v int32) StrategyStep { return StrategyStep{SetWeight: &v} }, func(v int32) StrategyStep { return StrategyStep{PauseSeconds: &v} }
	return []StrategyStep{w(20), p(0), w(50), p(60), w(100)}
}

// normalizeStrategy 规整并校验策略；滚动更新（kind 为空）规整为 nil。
func normalizeStrategy(s *DeployStrategy) (*DeployStrategy, error) {
	if s == nil || s.Kind == cc.StrategyRolling {
		return nil, nil
	}
	switch s.Kind {
	case cc.StrategyCanary:
		out := &DeployStrategy{Kind: s.Kind, Steps: s.Steps}
		if len(out.Steps) == 0 {
			out.Steps = defaultCanarySteps()
		}
		if len(out.Steps) > maxStrategySteps {
			return nil, detail(ErrAppEnvInvalid, "a canary strategy has at most %d steps", maxStrategySteps)
		}
		for i, st := range out.Steps {
			switch {
			case (st.SetWeight == nil) == (st.PauseSeconds == nil):
				return nil, detail(ErrAppEnvInvalid, "canary step %d must set exactly one of set_weight and pause_seconds", i+1)
			case st.SetWeight != nil && (*st.SetWeight < 1 || *st.SetWeight > 100):
				return nil, detail(ErrAppEnvInvalid, "canary step %d: set_weight must be 1-100", i+1)
			case st.PauseSeconds != nil && (*st.PauseSeconds < 0 || *st.PauseSeconds > 86400):
				return nil, detail(ErrAppEnvInvalid, "canary step %d: pause_seconds must be 0-86400", i+1)
			}
		}
		return out, nil
	case cc.StrategyBlueGreen:
		return &DeployStrategy{Kind: s.Kind, AutoPromotion: s.AutoPromotion, PreviewService: s.PreviewService}, nil
	}
	return nil, detail(ErrAppEnvInvalid, "strategy kind must be canary or bluegreen")
}

// previewServiceName 蓝绿预览 Service 的名字。
func previewServiceName(appName string) string { return appName + "-preview" }

// formWorkload 表单清单生成的工作负载。
func formWorkload(f *FormDeploy, appName string) WorkloadRef {
	if f != nil && f.Strategy != nil && f.Strategy.Kind != cc.StrategyRolling {
		return WorkloadRef{Kind: rolloutKind, Name: appName}
	}
	return WorkloadRef{Kind: "Deployment", Name: appName}
}

// formRollout 把渲染好的 Deployment 换成 Rollout（同名、同 spec），并返回蓝绿要额外创建的预览 Service（没有为 nil）。
// service 是表单生成的正式 Service，预览 Service 照它复制（始终 ClusterIP：预览不对外）。
func formRollout(appName string, s *DeployStrategy, deployment, service map[string]any) (rollout, preview map[string]any) {
	spec, _ := deployment["spec"].(map[string]any)
	rollout = map[string]any{"apiVersion": "argoproj.io/v1alpha1", "kind": rolloutKind, "metadata": deployment["metadata"], "spec": spec}
	if s.Kind == cc.StrategyBlueGreen {
		bg := map[string]any{"activeService": appName, "autoPromotionEnabled": s.AutoPromotion}
		if s.PreviewService {
			bg["previewService"] = previewServiceName(appName)
			svcSpec, _ := service["spec"].(map[string]any)
			preview = map[string]any{
				"apiVersion": "v1", "kind": "Service",
				"metadata": map[string]any{"name": previewServiceName(appName), "labels": nestedLabels(service)},
				"spec":     map[string]any{"type": "ClusterIP", "selector": svcSpec["selector"], "ports": svcSpec["ports"]},
			}
		}
		spec["strategy"] = map[string]any{"blueGreen": bg}
		return rollout, preview
	}
	steps := make([]any, 0, len(s.Steps))
	for _, st := range s.Steps {
		switch {
		case st.SetWeight != nil:
			steps = append(steps, map[string]any{"setWeight": int(*st.SetWeight)})
		case st.PauseSeconds != nil && *st.PauseSeconds > 0:
			steps = append(steps, map[string]any{"pause": map[string]any{"duration": int(*st.PauseSeconds)}})
		default:
			steps = append(steps, map[string]any{"pause": map[string]any{}})
		}
	}
	spec["strategy"] = map[string]any{"canary": map[string]any{"steps": steps}}
	return rollout, nil
}

func nestedLabels(obj map[string]any) any {
	meta, _ := obj["metadata"].(map[string]any)
	return meta["labels"]
}

// requireProgressive 保存绑定时：渐进式发布被功能开关关闭即拒绝（已保存的绑定与进行中的发布不受影响）。
func (uc *ApplicationUsecase) requireProgressive(ctx context.Context) error {
	if uc.d.Settings == nil {
		return nil
	}
	if s, err := uc.d.Settings.Get(ctx); err == nil && !s.FeatureEnabled(cc.FeatureProgressive) {
		return detail(ErrFeatureDisabled, "progressive delivery (Argo Rollouts) is disabled by the platform")
	}
	return nil
}
