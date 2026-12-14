package service

import (
	"context"
	"time"

	v1 "github.com/lanyulei/reborn/backend/core/api/cost/v1"
	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cost"
	systemservice "github.com/lanyulei/reborn/backend/core/internal/service/system"
	"github.com/lanyulei/reborn/backend/kit/paging"
)

// ReportService 实现 CostReportServiceHTTPServer（概览、走势、构成、资源成本、筛选项）。
type ReportService struct {
	uc *biz.ReportUsecase
}

var _ v1.CostReportServiceHTTPServer = (*ReportService)(nil)

// NewReportService new a ReportService.
func NewReportService(uc *biz.ReportUsecase) *ReportService { return &ReportService{uc: uc} }

func toFilter(f *v1.CostFilter) biz.Filter {
	return biz.Filter{
		Currency: f.GetCurrency(), Metric: f.GetMetric(), Accounts: f.GetAccountIds(), Services: f.GetServiceCodes(),
		Regions: f.GetRegions(), Projects: f.GetProjects(), Depts: f.GetDeptIds(), Unallocated: f.GetUnallocated(),
	}
}

// rangeOf 解析请求里的起止日期。
func rangeOf(start, end string) (time.Time, time.Time, error) {
	from, err := parseDay("start", start)
	if err != nil {
		return time.Time{}, time.Time{}, err
	}
	to, err := parseDay("end", end)
	return from, to, err
}

// GetCostOverview 一个月的概览。
func (s *ReportService) GetCostOverview(ctx context.Context, req *v1.GetCostOverviewRequest) (*v1.GetCostOverviewResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	var month time.Time
	if req.GetMonth() != "" {
		if month, err = time.Parse("2006-01", req.GetMonth()); err != nil {
			return nil, biz.Detail(biz.ErrInvalidArgument, "month is not a valid month")
		}
	}
	ov, err := s.uc.Overview(ctx, userID, month, req.GetCurrency())
	if err != nil {
		return nil, err
	}
	out := &v1.GetCostOverviewResponse{
		Month: biz.FormatMonth(ov.Month), Currency: ov.Currency, Currencies: ov.Currencies, DataDay: biz.FormatDay(ov.DataDay),
		MonthToDate: ov.MonthToDate.String(), PrevSamePeriod: ov.PrevSamePeriod.String(), PrevMonthTotal: ov.PrevMonthTotal.String(),
		Unallocated: ov.Unallocated.String(), Restricted: ov.Restricted, FailedAccounts: ov.FailedAccounts,
		MissingDays: ov.MissingDays, Locked: ov.Locked, Anomalies: int32(min(ov.Anomalies, 1<<31-1)), //nolint:gosec // 已夹紧
	}
	if ov.Forecast != nil {
		out.Forecast = ov.Forecast.String()
	}
	return out, nil
}

// periodText 周期 → 文本：按月 YYYY-MM，按天 YYYY-MM-DD。
func periodText(granularity int32, t time.Time) string {
	if granularity == biz.GranularityMonth {
		return biz.FormatMonth(t)
	}
	return biz.FormatDay(t)
}

// QueryCostTrend 成本走势。
func (s *ReportService) QueryCostTrend(ctx context.Context, req *v1.QueryCostTrendRequest) (*v1.QueryCostTrendResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	from, to, err := rangeOf(req.GetStart(), req.GetEnd())
	if err != nil {
		return nil, err
	}
	currency, series, total, err := s.uc.Trend(ctx, userID, from, to, req.GetGranularity(), req.GetGroupBy(), int(req.GetLimit()), toFilter(req.GetFilter()))
	if err != nil {
		return nil, err
	}
	out := &v1.QueryCostTrendResponse{Currency: currency, Total: total.String(), Series: make([]*v1.CostSeries, 0, len(series))}
	for _, sr := range series {
		item := &v1.CostSeries{Key: sr.Key, Name: sr.Name, Total: sr.Total.String(), Points: make([]*v1.CostPoint, 0, len(sr.Points))}
		for _, p := range sr.Points {
			item.Points = append(item.Points, &v1.CostPoint{Period: periodText(req.GetGranularity(), p.Period), Amount: p.Amount.String()})
		}
		out.Series = append(out.Series, item)
	}
	return out, nil
}

// QueryCostBreakdown 成本构成。
func (s *ReportService) QueryCostBreakdown(ctx context.Context, req *v1.QueryCostBreakdownRequest) (*v1.QueryCostBreakdownResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	from, to, err := rangeOf(req.GetStart(), req.GetEnd())
	if err != nil {
		return nil, err
	}
	b, err := s.uc.Breakdown(ctx, userID, from, to, req.GetGroupBy(), int(req.GetLimit()), toFilter(req.GetFilter()))
	if err != nil {
		return nil, err
	}
	out := &v1.QueryCostBreakdownResponse{
		Currency: b.Currency, Total: b.Total.String(), PrevTotal: b.PrevTotal.String(), Items: make([]*v1.CostBreakdownItem, 0, len(b.Items)),
	}
	for _, it := range b.Items {
		out.Items = append(out.Items, &v1.CostBreakdownItem{Key: it.Key, Name: it.Name, Amount: it.Amount.String(), PrevAmount: it.Prev.String()})
	}
	return out, nil
}

// QueryCostCompare 期间对比。
func (s *ReportService) QueryCostCompare(ctx context.Context, req *v1.QueryCostCompareRequest) (*v1.QueryCostCompareResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	from, to, err := rangeOf(req.GetStart(), req.GetEnd())
	if err != nil {
		return nil, err
	}
	c, err := s.uc.Compare(ctx, userID, from, to, req.GetGroupBy(), req.GetCompare(), int(req.GetLimit()), toFilter(req.GetFilter()))
	if err != nil {
		return nil, err
	}
	out := &v1.QueryCostCompareResponse{
		Currency: c.Currency, BaseStart: biz.FormatDay(c.BaseStart), BaseEnd: biz.FormatDay(c.BaseEnd),
		Total: c.Total.String(), BaseTotal: c.BaseTotal.String(), Items: make([]*v1.CostCompareItem, 0, len(c.Items)),
	}
	for _, it := range c.Items {
		out.Items = append(out.Items, &v1.CostCompareItem{
			Key: it.Key, Name: it.Name, Amount: it.Amount.String(), BaseAmount: it.Base.String(), Delta: (it.Amount - it.Base).String(),
		})
	}
	return out, nil
}

// ListCostResources 资源成本排行。
func (s *ReportService) ListCostResources(ctx context.Context, req *v1.ListCostResourcesRequest) (*v1.ListCostResourcesResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	from, to, err := rangeOf(req.GetStart(), req.GetEnd())
	if err != nil {
		return nil, err
	}
	page, size := paging.Normalize(req.GetPage(), int64(req.GetPageSize()))
	currency, rows, total, err := s.uc.Resources(ctx, userID, from, to, toFilter(req.GetFilter()), req.GetKeyword(), page, size)
	if err != nil {
		return nil, err
	}
	return &v1.ListCostResourcesResponse{Currency: currency, Total: total, Items: toProtoResources(rows)}, nil
}

func toProtoResources(rows []biz.ResourceRow) []*v1.CostResource {
	out := make([]*v1.CostResource, 0, len(rows))
	for _, r := range rows {
		out = append(out, &v1.CostResource{
			Id: r.ID, AccountId: r.AccountID, AccountName: r.AccountName, ServiceCode: r.ServiceCode, ServiceName: r.ServiceName,
			Region: r.Region, Project: r.Project, ResourceId: r.ResourceID, ResourceName: r.ResourceName, Tags: r.Tags,
			CiId: r.CIID, DeptId: r.DeptID, DeptName: r.DeptName, RuleName: r.RuleName, Amount: r.Amount.String(),
		})
	}
	return out
}

// ExportCostResources 导出资源成本（条件与数据范围同 ListCostResources，至多 10000 行）。
func (s *ReportService) ExportCostResources(ctx context.Context, req *v1.ExportCostResourcesRequest) (*v1.ExportCostResourcesResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	from, to, err := rangeOf(req.GetStart(), req.GetEnd())
	if err != nil {
		return nil, err
	}
	currency, rows, truncated, err := s.uc.ExportResources(ctx, userID, from, to, toFilter(req.GetFilter()), req.GetKeyword())
	if err != nil {
		return nil, err
	}
	return &v1.ExportCostResourcesResponse{Currency: currency, Items: toProtoResources(rows), Truncated: truncated}, nil
}

// GetCostOfCI 一个 CMDB 资源最近几个月的成本。
func (s *ReportService) GetCostOfCI(ctx context.Context, req *v1.GetCostOfCIRequest) (*v1.GetCostOfCIResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	c, err := s.uc.CICost(ctx, userID, req.GetCiId(), int(req.GetMonths()))
	if err != nil {
		return nil, err
	}
	out := &v1.GetCostOfCIResponse{Linked: c.Linked, Currency: c.Currency, Months: make([]*v1.CostPoint, 0, len(c.Months))}
	if c.Linked {
		out.Total = c.Total.String()
	}
	for _, p := range c.Months {
		out.Months = append(out.Months, &v1.CostPoint{Period: biz.FormatMonth(p.Period), Amount: p.Amount.String()})
	}
	return out, nil
}

func toProtoOptions(in []biz.Option) []*v1.CostOption {
	out := make([]*v1.CostOption, 0, len(in))
	for _, o := range in {
		out = append(out, &v1.CostOption{Key: o.Key, Name: o.Name})
	}
	return out
}

// ListCostFilterOptions 调用者可见范围内的筛选项。
func (s *ReportService) ListCostFilterOptions(ctx context.Context, _ *v1.ListCostFilterOptionsRequest) (*v1.ListCostFilterOptionsResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	o, err := s.uc.Options(ctx, userID)
	if err != nil {
		return nil, err
	}
	return &v1.ListCostFilterOptionsResponse{
		Accounts: toProtoOptions(o.Accounts), Services: toProtoOptions(o.Services), Regions: o.Regions, Projects: o.Projects,
		Depts: toProtoOptions(o.Depts), Currencies: o.Currencies, Restricted: o.Restricted,
	}, nil
}

// CheckCostViewAll 权限标记接口：能调通即持有「查看全部成本」（判定在授权中间件，这里没有逻辑）。
func (s *ReportService) CheckCostViewAll(context.Context, *v1.CheckCostViewAllRequest) (*v1.CheckCostViewAllResponse, error) {
	return &v1.CheckCostViewAllResponse{}, nil
}

// QueryCostUnallocated 未分摊分析。
func (s *ReportService) QueryCostUnallocated(ctx context.Context, req *v1.QueryCostUnallocatedRequest) (*v1.QueryCostUnallocatedResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	from, to, err := rangeOf(req.GetStart(), req.GetEnd())
	if err != nil {
		return nil, err
	}
	u, err := s.uc.Unallocated(ctx, userID, from, to, req.GetCurrency(), int(req.GetLimit()))
	if err != nil {
		return nil, err
	}
	out := &v1.QueryCostUnallocatedResponse{
		Currency: u.Currency, Total: u.Total.String(), AllTotal: u.AllTotal.String(), Resources: u.Resources,
		ByAccount: toProtoBreakdown(u.ByAccount), ByService: toProtoBreakdown(u.ByService), ByRegion: toProtoBreakdown(u.ByRegion),
		TopResources: toProtoResources(u.TopResources), Tags: make([]*v1.CostUnallocatedTag, 0, len(u.Tags)),
	}
	for _, t := range u.Tags {
		out.Tags = append(out.Tags, &v1.CostUnallocatedTag{Key: t.Key, Resources: t.Resources})
	}
	return out, nil
}

func toProtoBreakdown(items []biz.BreakdownItem) []*v1.CostBreakdownItem {
	out := make([]*v1.CostBreakdownItem, 0, len(items))
	for _, it := range items {
		out = append(out, &v1.CostBreakdownItem{Key: it.Key, Name: it.Name, Amount: it.Amount.String(), PrevAmount: it.Prev.String()})
	}
	return out
}
