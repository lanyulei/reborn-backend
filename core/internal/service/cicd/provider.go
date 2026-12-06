// Package service 持续交付域 proto 接口实现：只做身份提取、参数编排与 proto ↔ 领域模型转换；
// 权限（项目数据范围档位）、业务规则全部收敛在 biz。任何响应都不含凭据密文。
package service

import (
	"encoding/json"
	"time"

	"github.com/google/wire"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// ProviderSet is 持续交付域 service providers。
var ProviderSet = wire.NewSet(
	NewProjectService, NewCredentialService, NewScmSourceService, NewRegistryService, NewRunnerService,
	NewApplicationService, NewPipelineService, NewRunService, NewStreamService, NewOpenService, NewReleaseService, NewStatsService, NewBadgeService, NewTrainService,
	NewPolicyService, NewForkService,
	NewTemplateService, NewDriftService, NewAssistService, NewDebugService, NewDoraService, NewProvenanceService,
)

// optTime proto 时间戳 → *time.Time（未设置为 nil）。
func optTime(ts *timestamppb.Timestamp) *time.Time {
	if ts == nil {
		return nil
	}
	t := ts.AsTime()
	return &t
}

// protoTime *time.Time → proto 时间戳（nil 保持为空）。
func protoTime(t *time.Time) *timestamppb.Timestamp {
	if t == nil {
		return nil
	}
	return timestamppb.New(*t)
}

// jsonStruct 任意可 JSON 序列化的值（结构体 / map）转为 structpb.Struct；nil 返回 nil。
func jsonStruct(v any) *structpb.Struct {
	if v == nil {
		return nil
	}
	raw, err := json.Marshal(v)
	if err != nil {
		return nil
	}
	var st structpb.Struct
	if err := st.UnmarshalJSON(raw); err != nil {
		return nil
	}
	return &st
}

// structMap structpb.Struct → map（nil 返回 nil）。
func structMap(st *structpb.Struct) map[string]any {
	if st == nil {
		return nil
	}
	return st.AsMap()
}
