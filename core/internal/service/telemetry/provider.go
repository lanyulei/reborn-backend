// Package service 日志链路域 proto 接口实现：只做身份提取、参数编排与 proto ↔ 领域模型转换；数据范围、按钮权限、
// 业务规则全部收敛在 biz。任何响应都不含凭据：connection.secret 恒不返回，请求头的值恒为掩码 biz.HeaderMask。
//
// 每个 proto 服务一个文件。负责范围——管理面：datasource.go scope.go link.go mask.go saved_query.go setting.go
// collect.go；查询网关：log.go trace.go audit.go（以及 setting.go 的 GetTelemetryStatus、collect.go 的
// ListCollectCoverage）。
package service

import (
	"context"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/telemetry"
	systemservice "github.com/lanyulei/reborn/backend/core/internal/service/system"

	"github.com/google/wire"
)

// ProviderSet is 日志链路域 service providers。
var ProviderSet = wire.NewSet(
	NewDatasourceService, NewScopeService, NewLinkService, NewMaskService, NewSavedQueryService,
	NewSettingService, NewCollectService, NewLogService, NewTraceService, NewAuditService,
)

// callerOf 从请求上下文取调用者（鉴权中间件注入的用户 ID 与登录名、来源 IP）。
func callerOf(ctx context.Context) (biz.Caller, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return biz.Caller{}, err
	}
	return biz.Caller{UserID: userID, Username: systemservice.UsernameFromContext(ctx), ClientIP: systemservice.ClientIP(ctx)}, nil
}
