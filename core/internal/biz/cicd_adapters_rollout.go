package biz

import (
	"context"
	"net/http"

	bizcicd "github.com/lanyulei/reborn/backend/core/internal/biz/cicd"
	kc "github.com/lanyulei/reborn/backend/kit/k8scontract"

	kerrors "github.com/go-kratos/kratos/v3/errors"
)

// cicd → k8s：渐进式发布（Argo Rollouts）。Rollout 的读写与其它工作负载走同一条路（PlaneUsecase.Call，以真人身份；
// 数据范围、审计与变更审批照常生效），这里只做类型换算与错误归一。

// rolloutError 数据面的错误 → cicd 域的错误：集群没有安装 Argo Rollouts、Rollout 不存在。
func rolloutError(err error) error {
	e := kerrors.FromError(err)
	switch {
	case e == nil:
		return err
	case e.Reason == kc.ReasonRolloutsNotInstalled:
		return bizcicd.ErrRolloutsNotInstalled
	case e.Code == http.StatusNotFound && e.Reason == kc.ReasonNotFound:
		return bizcicd.ErrWorkloadNotFound
	}
	return err
}

func rolloutRef(namespace, name string) kc.Ref {
	g := kc.GVRRollout
	return kc.Ref{Group: g.Group, Version: g.Version, Resource: g.Resource, Namespace: namespace, Name: name}
}

// RolloutStatus implements bizcicd.Deployer.
func (d cicdDeployer) RolloutStatus(ctx context.Context, actor, clusterID, namespace, name string) (*bizcicd.RolloutState, error) {
	var resp kc.RolloutStatusResponse
	if err := d.call(ctx, actor, clusterID, kc.OpRolloutStatus, kc.ObjectRequest{Ref: rolloutRef(namespace, name)}, &resp); err != nil {
		return nil, rolloutError(err)
	}
	st := &bizcicd.RolloutState{
		Strategy: resp.Strategy, Phase: resp.Phase, Message: resp.Message, Step: resp.CurrentStepIndex, Weight: resp.Weight,
		Paused: resp.PausedIndefinitely, Observed: resp.Observed, Aborted: resp.Aborted, StableImages: resp.StableImages, NewImages: resp.NewImages,
		Ready: clampInt32(resp.Replicas.Ready), Desired: clampInt32(resp.Replicas.Desired),
	}
	for _, s := range resp.Steps {
		st.Steps = append(st.Steps, bizcicd.RolloutStep{Kind: s.Kind, Weight: s.Weight, PauseSeconds: s.PauseSeconds})
	}
	return st, nil
}

// RolloutAction implements bizcicd.Deployer：写操作，集群要求审批时由 k8s 域转成变更单（428 → ChangeID）。
func (d cicdDeployer) RolloutAction(ctx context.Context, actor, clusterID, namespace, name, action string) (*bizcicd.DeployResult, error) {
	req := kc.RolloutActionRequest{Namespace: namespace, Name: name, Action: action}
	if err := d.call(ctx, actor, clusterID, kc.OpRolloutAction, req, nil); err != nil {
		return submitted(rolloutError(err))
	}
	return &bizcicd.DeployResult{Changed: true}, nil
}

// rolloutTemplateRef Rollout 的 Pod 模板所在的对象：用 spec.workloadRef 引用 Deployment 的 Rollout 自己没有模板，
// 读镜像 / 预览改镜像都要落到那个 Deployment 上（数据面的 set-image 同此规则）。其它情况原样返回。
func (d cicdDeployer) rolloutTemplateRef(ctx context.Context, actor, clusterID, namespace string, ref bizcicd.WorkloadRef) (bizcicd.WorkloadRef, error) {
	if ref.Kind != kc.RolloutKind {
		return ref, nil
	}
	obj, err := d.getObject(ctx, actor, clusterID, namespace, ref)
	if err != nil {
		return ref, err
	}
	spec, _ := obj.Object["spec"].(map[string]any)
	w, _ := spec["workloadRef"].(map[string]any)
	if kind, _ := w["kind"].(string); kind != "Deployment" {
		return ref, nil
	}
	name, _ := w["name"].(string)
	if name == "" {
		return ref, nil
	}
	return bizcicd.WorkloadRef{Kind: "Deployment", Name: name, Container: ref.Container}, nil
}

func clampInt32(v int64) int32 {
	return int32(min(max(v, 0), 1<<31-1))
}
