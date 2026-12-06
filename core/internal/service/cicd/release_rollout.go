package service

import (
	"context"
	"strings"

	v1 "github.com/lanyulei/reborn/backend/core/api/cicd/v1"
	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cicd"
	systemservice "github.com/lanyulei/reborn/backend/core/internal/service/system"

	"google.golang.org/protobuf/types/known/timestamppb"
)

// 渐进式发布（灰度 / 蓝绿）：进度快照与表单策略的转换、推进 / 中止两个接口。

func toProtoRolloutSteps(steps []biz.RolloutStep) []*v1.CicdRolloutStep {
	out := make([]*v1.CicdRolloutStep, 0, len(steps))
	for _, s := range steps {
		out = append(out, &v1.CicdRolloutStep{Kind: s.Kind, Weight: s.Weight, PauseSeconds: s.PauseSeconds})
	}
	return out
}

func toProtoRollout(s *biz.RolloutSnapshot) *v1.CicdRollout {
	if s == nil {
		return nil
	}
	out := &v1.CicdRollout{
		Strategy: s.Strategy, Phase: s.Phase, Step: s.Step, Steps: toProtoRolloutSteps(s.Steps), Weight: s.Weight, Message: s.Message, Waiting: s.Waiting(),
	}
	if !s.UpdatedAt.IsZero() {
		out.UpdateTime = timestamppb.New(s.UpdatedAt)
	}
	for _, t := range s.Targets {
		out.Targets = append(out.Targets, &v1.CicdRolloutTarget{
			ClusterId: t.ClusterID, Namespace: t.Namespace, Name: t.Name, Strategy: t.Strategy, Phase: t.Phase, Step: t.Step,
			Steps: toProtoRolloutSteps(t.Steps), Weight: t.Weight, Message: t.Message, Paused: t.Paused, Ready: t.Ready, Desired: t.Desired,
			StableImages: t.StableImages, NewImages: t.NewImages,
		})
	}
	if a := s.LastAction; a != nil {
		out.LastAction = &v1.CicdRolloutAction{Action: a.Action, UserId: a.UserID, UserName: a.UserName, Time: timestamppb.New(a.Time), ChangeIds: a.ChangeIDs}
	}
	return out
}

// toProtoRolloutPreview 发布预览里一个目标上 Rollout 的策略与当前进度。
func toProtoRolloutPreview(t biz.TargetPreview) *v1.CicdRolloutTarget {
	st := t.Rollout
	if st == nil {
		return nil
	}
	return &v1.CicdRolloutTarget{
		ClusterId: t.Target.ClusterID, Namespace: t.Target.Namespace, Name: strings.TrimPrefix(t.Workload, "Rollout/"), Strategy: st.Strategy, Phase: st.Phase, Step: st.Step,
		Steps: toProtoRolloutSteps(st.Steps), Weight: st.Weight, Message: st.Message, Paused: st.Paused, Ready: st.Ready, Desired: st.Desired,
		StableImages: st.StableImages, NewImages: st.NewImages,
	}
}

func toDeployStrategy(s *v1.DeployStrategy) *biz.DeployStrategy {
	if s == nil {
		return nil
	}
	out := &biz.DeployStrategy{Kind: s.GetKind(), AutoPromotion: s.GetAutoPromotion(), PreviewService: s.GetPreviewService()}
	for _, st := range s.GetSteps() {
		out.Steps = append(out.Steps, biz.StrategyStep{SetWeight: st.SetWeight, PauseSeconds: st.PauseSeconds})
	}
	return out
}

func toProtoDeployStrategy(s *biz.DeployStrategy) *v1.DeployStrategy {
	if s == nil {
		return nil
	}
	out := &v1.DeployStrategy{Kind: s.Kind, AutoPromotion: s.AutoPromotion, PreviewService: s.PreviewService}
	for _, st := range s.Steps {
		out.Steps = append(out.Steps, &v1.DeployStrategyStep{SetWeight: st.SetWeight, PauseSeconds: st.PauseSeconds})
	}
	return out
}

// PromoteCicdRelease implements proto CicdReleaseService/PromoteCicdRelease.
func (s *ReleaseService) PromoteCicdRelease(ctx context.Context, req *v1.PromoteCicdReleaseRequest) (*v1.PromoteCicdReleaseResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	r, err := s.uc.Promote(ctx, userID, req.GetId(), req.GetFull())
	if err != nil {
		return nil, err
	}
	return &v1.PromoteCicdReleaseResponse{Release: toProtoRelease(r)}, nil
}

// AbortCicdRollout implements proto CicdReleaseService/AbortCicdRollout.
func (s *ReleaseService) AbortCicdRollout(ctx context.Context, req *v1.AbortCicdRolloutRequest) (*v1.AbortCicdRolloutResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	r, err := s.uc.AbortRollout(ctx, userID, req.GetId())
	if err != nil {
		return nil, err
	}
	return &v1.AbortCicdRolloutResponse{Release: toProtoRelease(r)}, nil
}
