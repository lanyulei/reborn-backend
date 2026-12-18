// Package service 资源编排域（provision）proto 接口实现：只做身份提取、参数编排与 proto ↔ 领域模型转换；
// 校验之外的全部规则（状态机、守卫、审批门槛）在 biz。任何响应都不含云凭据与敏感变量的取值；执行节点令牌的
// 明文只在登记与重置时返回一次。唯一的例外是状态导出（stateio.go）：导出包里是状态文件的明文，单独授权、限次、留痕。
//
// 每个 proto 服务一个类型：account.go（云账号、执行节点）、template.go、stack.go（栈服务另有 stateop.go /
// transfer.go / stateio.go）、run.go、plan.go（计划、销毁许可）、control.go（全局控制、未采纳状态）、drift.go（带外变更）。
package service

import (
	"encoding/json"
	"time"

	"github.com/google/wire"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// ProviderSet is 资源编排域 service providers。
var ProviderSet = wire.NewSet(
	NewAccountService, NewRunnerService, NewTemplateService, NewStackService, NewRunService, NewPlanService,
	NewPermitService, NewControlService, NewPendingStateService, NewDriftService,
)

// protoTime 可空时间 → proto 时间戳（nil 保持 nil）。
func protoTime(t *time.Time) *timestamppb.Timestamp {
	if t == nil {
		return nil
	}
	return timestamppb.New(*t)
}

// rawValues 接口里的「变量名 → JSON 字面量文本」→ 领域模型；字面量是否合法由 biz 按变量定义校验。
func rawValues(in map[string]string) map[string]json.RawMessage {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]json.RawMessage, len(in))
	for k, v := range in {
		out[k] = json.RawMessage(v)
	}
	return out
}

// textValues 领域模型 → 接口里的「变量名 → JSON 字面量文本」。
func textValues(in map[string]json.RawMessage) map[string]string {
	out := make(map[string]string, len(in))
	for k, v := range in {
		out[k] = string(v)
	}
	return out
}
