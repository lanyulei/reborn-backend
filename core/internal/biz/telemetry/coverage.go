package biz

import (
	"context"
	"slices"
	"strings"

	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
)

// CoverageUsecase 采集覆盖度：时间范围内哪些服务有日志、哪些有链路。
type CoverageUsecase struct {
	logs   *LogQueryUsecase
	traces *TraceQueryUsecase
}

// NewCoverageUsecase new a CoverageUsecase.
func NewCoverageUsecase(logs *LogQueryUsecase, traces *TraceQueryUsecase) *CoverageUsecase {
	return &CoverageUsecase{logs: logs, traces: traces}
}

// List 采集覆盖度。日志侧取 service 字段的取值（LogQueryUsecase.FieldValues，要求数据源映射了 service），链路侧取
// 服务名清单（TraceQueryUsecase.Services）；两边都走查询网关，所以同样受数据范围约束并各记一条审计。
// 任一侧失败整体失败（返回那一侧的错误）。合并后按名称排序，至多 MaxCoverageServices 个，超出时 truncated=true。
//
// 日志侧按日志量取前 MaxCoverageServices 个服务（字段取值的个数上限 tc.MaxFieldValues 与它相同）。
func (uc *CoverageUsecase) List(ctx context.Context, caller Caller, q CoverageQuery) (services []ServiceCoverage, truncated bool, err error) {
	if q.LogDatasourceID == "" && q.TraceDatasourceID == "" {
		return nil, false, Detail(ErrQueryInvalid, "at least one of log_datasource_id and trace_datasource_id is required")
	}
	byName := map[string]*ServiceCoverage{}
	mark := func(name string, logs bool) {
		if name = strings.TrimSpace(name); name == "" {
			return
		}
		sc := byName[name]
		if sc == nil {
			sc = &ServiceCoverage{Name: name}
			byName[name] = sc
		}
		if logs {
			sc.HasLogs = true
		} else {
			sc.HasTraces = true
		}
	}
	if q.LogDatasourceID != "" {
		fq := tc.LogFieldValuesQuery{
			// 取值个数要到覆盖度的上限：缺省的 Top 20 只看得到日志量最多的那些服务。
			LogQuery: tc.LogQuery{DatasourceID: q.LogDatasourceID, FromMs: q.FromMs, ToMs: q.ToMs, Limit: MaxCoverageServices},
			Field:    tc.StdService,
		}
		res, err := uc.logs.fieldValues(ctx, caller, fq, QueryOptions{}, func(ds *Datasource) error {
			if effectiveMapping(ds).Service == "" {
				return Detail(ErrUnsupported, "the log datasource has no field mapped to service")
			}
			return nil
		})
		if err != nil {
			return nil, false, err
		}
		for _, v := range res.Values {
			mark(v.Value, true)
		}
	}
	if q.TraceDatasourceID != "" {
		res, err := uc.traces.Services(ctx, caller, tc.TraceServicesQuery{DatasourceID: q.TraceDatasourceID, FromMs: q.FromMs, ToMs: q.ToMs})
		if err != nil {
			return nil, false, err
		}
		for _, name := range res.Services {
			mark(name, false)
		}
	}
	services = make([]ServiceCoverage, 0, len(byName))
	for _, sc := range byName {
		services = append(services, *sc)
	}
	slices.SortFunc(services, func(a, b ServiceCoverage) int { return strings.Compare(a.Name, b.Name) })
	if len(services) > MaxCoverageServices {
		services, truncated = services[:MaxCoverageServices], true
	}
	return services, truncated, nil
}
