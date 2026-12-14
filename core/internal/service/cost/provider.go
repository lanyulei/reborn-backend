// Package service 成本管理域 proto 接口实现：只做身份提取、参数编排与 proto ↔ 领域模型转换；数据范围与业务规则
// 全部在 biz。任何响应都不含账号密钥（只有 has_secret）。金额在接口里是十进制文本，日期是 YYYY-MM-DD。
//
// 每个 proto 服务一个文件：account.go report.go allocation.go budget.go advisor.go anomaly.go digest.go。
package service

import (
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cost"

	"github.com/google/wire"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// ProviderSet is 成本管理域 service providers。
var ProviderSet = wire.NewSet(
	NewAccountService, NewReportService, NewAllocationService, NewBudgetService, NewAdvisorService, NewAnomalyService, NewDigestService,
)

// parseMonth 解析 YYYY-MM（格式已由 proto 校验）。
func parseMonth(s string) (time.Time, error) {
	m, err := time.Parse("2006-01", s)
	if err != nil {
		return time.Time{}, biz.Detail(biz.ErrInvalidArgument, "month is not a valid month")
	}
	return m, nil
}

// protoTime 可空时间 → proto 时间戳（nil 保持 nil）。
func protoTime(t *time.Time) *timestamppb.Timestamp {
	if t == nil {
		return nil
	}
	return timestamppb.New(*t)
}

// parseDay 解析 YYYY-MM-DD；空串返回零值。格式已由 proto 校验，这里兜住不存在的日期（如 2026-02-30）。
func parseDay(field, s string) (time.Time, error) {
	if s == "" {
		return time.Time{}, nil
	}
	day, err := biz.ParseDay(s)
	if err != nil {
		return time.Time{}, biz.Detail(biz.ErrInvalidArgument, "%s is not a valid date", field)
	}
	return day, nil
}
