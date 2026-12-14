package biz

import (
	"cmp"
	"context"
	"math/big"
	"slices"
	"time"

	"github.com/lanyulei/reborn/backend/kit/deps"
	"github.com/lanyulei/reborn/backend/kit/txrun"
)

// 报表输出里的特殊键。
const (
	// KeyOther 走势与构成里前 N 项之外的合并项。
	KeyOther = "__other__"
	// KeyUnallocated 按部门分组时「未分摊」的键。
	KeyUnallocated = "__unallocated__"
)

// 查询范围与条数的上限 / 缺省。
const (
	maxTrendDays   = 92
	maxTrendMonths = 36
	maxRangeDays   = 366
	// maxResourceDays 资源成本的范围更小：它按明细汇总（不走按天汇总表），范围越大扫的行越多。
	maxResourceDays     = 92
	defaultTrendLimit   = 8
	defaultBreakLimit   = 20
	defaultCompareLimit = 20
	defaultCIMonths     = 6
	forecastWindow      = 7
	// ExportMaxRows 一次导出资源成本至多的行数。
	ExportMaxRows = 10000
)

// Filter 报表的筛选（接口入参；数据范围在用例里合并进去）。
type Filter struct {
	Currency    string
	Metric      int32
	Accounts    []string
	Services    []string
	Regions     []string
	Projects    []string
	Depts       []string
	Unallocated bool
}

// ReportDeps 报表用例的依赖。
type ReportDeps struct {
	Reports   ReportRepo
	Accounts  AccountRepo
	Periods   PeriodRepo
	Anomalies AnomalyRepo
	Perms     Permissions
	Depts     Depts
	Txs       txrun.Manager
}

// ReportUsecase 成本报表。
//
// 数据范围：持有「查看全部成本」的看全部；其余只看本人所在或负责的部门（含下级）名下的成本——看不到未分摊的
// 部分，也不能按账单账号分组或过滤（账号是全局视角，一个账号的钱往往分属多个部门）。
type ReportUsecase struct{ d ReportDeps }

// NewReportUsecase new a ReportUsecase.
func NewReportUsecase(d ReportDeps) (*ReportUsecase, error) {
	if err := deps.Require("cost report usecase", map[string]any{
		"Reports": d.Reports, "Accounts": d.Accounts, "Periods": d.Periods, "Anomalies": d.Anomalies, "Perms": d.Perms,
		"Depts": d.Depts, "Txs": d.Txs,
	}); err != nil {
		return nil, err
	}
	return &ReportUsecase{d: d}, nil
}

// scope 调用者的数据范围：all = 看全部；否则 keys 是可见的部门（非 nil，可能为空）。
type scope struct {
	all  bool
	keys []string
}

// deptKeys 作为查询条件的部门键：看全部为 nil（不限）。
func (s scope) deptKeys() []string {
	if s.all {
		return nil
	}
	return s.keys
}

func (uc *ReportUsecase) scopeOf(ctx context.Context, userID string) (scope, error) {
	return resolveScope(ctx, uc.d.Perms, uc.d.Depts, userID)
}

// resolveScope 算出调用者的数据范围（报表与到期闲置共用同一口径）。
func resolveScope(ctx context.Context, perms Permissions, depts Depts, userID string) (scope, error) {
	all, err := perms.CanViewAll(ctx, userID)
	if err != nil || all {
		return scope{all: all}, err
	}
	keys, err := depts.VisibleTo(ctx, userID)
	if err != nil {
		return scope{}, err
	}
	if keys == nil {
		keys = []string{}
	}
	return scope{keys: keys}, nil
}

// query 把筛选与数据范围合并成查询条件。
func (uc *ReportUsecase) query(ctx context.Context, sc scope, f Filter, start, end time.Time) (Query, error) {
	q := Query{
		Start: start, End: end, Currency: f.Currency, Metric: f.Metric,
		Accounts: f.Accounts, Services: f.Services, Regions: f.Regions, Projects: f.Projects, DeptKeys: sc.deptKeys(),
	}
	if q.Metric == 0 {
		q.Metric = MetricBilled
	}
	if !sc.all {
		if len(f.Accounts) > 0 || f.Unallocated {
			return q, ErrForbidden
		}
		for _, id := range f.Depts {
			if !slices.Contains(sc.keys, id) {
				return q, ErrForbidden
			}
		}
	}
	if len(f.Depts) > 0 || f.Unallocated {
		keys := []string{}
		if len(f.Depts) > 0 {
			var err error
			if keys, err = uc.d.Depts.Expand(ctx, f.Depts); err != nil {
				return q, err
			}
		}
		if f.Unallocated {
			keys = append(keys, UnallocatedKey)
		}
		q.DeptKeys = keys
	}
	if q.Currency == "" {
		cur, err := uc.d.Reports.Currencies(ctx)
		if err != nil {
			return q, err
		}
		q.Currency = DefaultCurrency
		if len(cur) > 0 {
			q.Currency = cur[0]
		}
	}
	return q, nil
}

// daysBetween [a, b] 的天数。
func daysBetween(a, b time.Time) int { return int(b.Sub(a).Hours()/24) + 1 }

func checkRange(start, end time.Time, maxDays int) error {
	if end.Before(start) {
		return Detail(ErrInvalidArgument, "end is before start")
	}
	if daysBetween(start, end) > maxDays {
		return Detail(ErrInvalidArgument, "the range is at most %d days", maxDays)
	}
	return nil
}

// Overview 一个月的概览。
type Overview struct {
	Month      time.Time
	Currency   string
	Currencies []string
	// DataDay 该月已有数据的最后一个计费日；零值 = 这个月还没有数据。
	DataDay        time.Time
	MonthToDate    Amount
	PrevSamePeriod Amount
	PrevMonthTotal Amount
	// Forecast 月末预测；nil = 不是当前月或还没有数据。
	Forecast       *Amount
	Unallocated    Amount
	Restricted     bool
	FailedAccounts int32
	// MissingDays 这个月里还没有成功入库的计费日数（各账号相加）：大于 0 时数字不完整、偏低。
	MissingDays int32
	// Locked 这个月的账期已锁定。
	Locked bool
	// Anomalies 这个月里待处理的费用异常数（按调用者的数据范围）。
	Anomalies int64
}

// Overview 某个月（零值 = 当前月）的概览。
func (uc *ReportUsecase) Overview(ctx context.Context, userID string, month time.Time, currency string) (*Overview, error) {
	sc, err := uc.scopeOf(ctx, userID)
	if err != nil {
		return nil, err
	}
	today, err := uc.d.Reports.Today(ctx, BillingTimezone)
	if err != nil {
		return nil, err
	}
	current := MonthStart(today)
	if month.IsZero() {
		month = current
	}
	month = MonthStart(month)
	if month.After(current) {
		return nil, Detail(ErrInvalidArgument, "the month is in the future")
	}
	out := &Overview{Month: month, Restricted: !sc.all}
	if out.Currencies, err = uc.d.Reports.Currencies(ctx); err != nil {
		return nil, err
	}
	monthEnd := month.AddDate(0, 1, -1)
	// 数据完整与否、账期锁没锁是全局的事实，不按部门范围裁剪（只是一个天数与一个布尔值，不带账号信息）。
	missing, err := uc.d.Periods.MissingDays(ctx, BillingTimezone, GapGraceDays, month, monthEnd)
	if err != nil {
		return nil, err
	}
	out.MissingDays = int32(min(missing, 1<<31-1)) //nolint:gosec // 已夹紧
	locked, err := uc.d.Periods.LockedMonths(ctx, month, monthEnd)
	if err != nil {
		return nil, err
	}
	out.Locked = len(locked) > 0
	aq := AnomalyQuery{Status: AnomalyOpen, Start: month, End: monthEnd}
	if !sc.all {
		aq.Dims, aq.DeptKeys = []int32{DimDept}, sc.deptKeys()
	}
	if out.Anomalies, err = uc.d.Anomalies.Count(ctx, aq); err != nil {
		return nil, err
	}
	q, err := uc.query(ctx, sc, Filter{Currency: currency}, month, month.AddDate(0, 1, -1))
	if err != nil {
		return nil, err
	}
	out.Currency = q.Currency
	if out.DataDay, err = uc.d.Reports.LastDay(ctx, q); err != nil {
		return nil, err
	}
	if out.MonthToDate, err = uc.d.Reports.Sum(ctx, q); err != nil {
		return nil, err
	}
	prev := q
	prev.Start, prev.End = month.AddDate(0, -1, 0), month.AddDate(0, 0, -1)
	if out.PrevMonthTotal, err = uc.d.Reports.Sum(ctx, prev); err != nil {
		return nil, err
	}
	if !out.DataDay.IsZero() {
		// 上月同期：上月 1 日到「与数据截止日同一天」，上月没有那一天就到月底。
		same := prev
		if e := prev.Start.AddDate(0, 0, out.DataDay.Day()-1); e.Before(prev.End) {
			same.End = e
		}
		if out.PrevSamePeriod, err = uc.d.Reports.Sum(ctx, same); err != nil {
			return nil, err
		}
		if month.Equal(current) {
			fc, err := forecastMonth(ctx, uc.d.Reports, q, out.DataDay, out.MonthToDate)
			if err != nil {
				return nil, err
			}
			out.Forecast = &fc
		}
	}
	if sc.all {
		un := q
		un.DeptKeys = []string{UnallocatedKey}
		if out.Unallocated, err = uc.d.Reports.Sum(ctx, un); err != nil {
			return nil, err
		}
		if out.FailedAccounts, err = uc.d.Accounts.FailedCount(ctx); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// forecastMonth 月末预测。两种算法，按上个月有没有可参照的数据选：
//   - 按上月曲线形状：上月同样到 dataDay 这一天为止的用量类费用占上月用量类全月的比例 r，本月月初至今的用量类
//     费用 ÷ r 就是本月用量类的全月估计，再加上本月已发生的非用量类费用。月内有固定节奏（周末低、月中结算）的
//     账单比日均外推准；要求上月完整、到这一天为止的部分至少占全月的 forecastShapeMinShare，且本月已有
//     forecastShapeMinDays 天数据，否则比例太不稳。
//   - 日均外推（退路）：月初至今 + 最近至多 forecastWindow 天用量类费用的日均 × 剩余天数。
//
// 两种都只用用量类费用外推：包年包月的购买、退款、调账是一次性的，摊进去会把预测带偏。q 是整月的查询条件。
func forecastMonth(ctx context.Context, reports ReportRepo, q Query, dataDay time.Time, mtd Amount) (Amount, error) {
	remaining := q.End.Day() - dataDay.Day()
	if remaining <= 0 {
		return mtd, nil
	}
	if fc, ok, err := forecastByShape(ctx, reports, q, dataDay, mtd); err != nil || ok {
		return fc, err
	}
	w := q
	w.ChargeUsageOnly = true
	w.End = dataDay
	if w.Start = dataDay.AddDate(0, 0, -(forecastWindow - 1)); w.Start.Before(q.Start) {
		w.Start = q.Start
	}
	usage, err := reports.Sum(ctx, w)
	if err != nil {
		return 0, err
	}
	if usage < 0 {
		usage = 0
	}
	return mtd + usage/Amount(daysBetween(w.Start, w.End))*Amount(remaining), nil
}

const (
	// forecastShapeMinDays 按上月形状预测至少要有这么多天的本月数据。
	forecastShapeMinDays = 3
	// forecastShapeMinShare 上月到同一天为止的用量类费用至少占上月全月的百分比，低于它不用形状法。
	forecastShapeMinShare = 25
)

// forecastByShape 按上月曲线形状预测；ok=false 表示条件不满足（上月没有数据、比例太小、本月数据太少）。
func forecastByShape(ctx context.Context, reports ReportRepo, q Query, dataDay time.Time, mtd Amount) (Amount, bool, error) {
	if dataDay.Day() < forecastShapeMinDays {
		return 0, false, nil
	}
	prev := q
	prev.ChargeUsageOnly = true
	prev.Start = q.Start.AddDate(0, -1, 0)
	prev.End = q.Start.AddDate(0, 0, -1)
	prevTotal, err := reports.Sum(ctx, prev)
	if err != nil || prevTotal <= 0 {
		return 0, false, err
	}
	toDay := prev
	if toDay.End = prev.Start.AddDate(0, 0, dataDay.Day()-1); toDay.End.After(prev.End) {
		toDay.End = prev.End
	}
	prevToDay, err := reports.Sum(ctx, toDay)
	if err != nil || prevToDay <= 0 || percentOf(prevToDay, prevTotal) < forecastShapeMinShare || prevToDay >= prevTotal {
		return 0, false, err
	}
	cur := q
	cur.ChargeUsageOnly = true
	cur.End = dataDay
	usage, err := reports.Sum(ctx, cur)
	if err != nil || usage <= 0 {
		return 0, false, err
	}
	// 本月用量类全月估计 = usage × prevTotal / prevToDay；用大数算，金额相乘会超出 int64。
	est := new(big.Int).Mul(big.NewInt(int64(usage)), big.NewInt(int64(prevTotal)))
	est.Quo(est, big.NewInt(int64(prevToDay)))
	if !est.IsInt64() {
		return 0, false, nil
	}
	return mtd - usage + Amount(est.Int64()), true, nil
}

// Point 走势里的一个点。
type Point struct {
	Period time.Time
	Amount Amount
}

// Series 走势里的一条线。
type Series struct {
	Key    string
	Name   string
	Total  Amount
	Points []Point
}

// Trend 一段时间的成本走势。dim = DimNone 时只有一条线；否则每个取值一条，金额大的前 limit 条之外合并成 KeyOther。
// 没有数据的周期补 0。
func (uc *ReportUsecase) Trend(ctx context.Context, userID string, start, end time.Time, granularity, dim int32, limit int, f Filter) (string, []Series, Amount, error) {
	sc, err := uc.scopeOf(ctx, userID)
	if err != nil {
		return "", nil, 0, err
	}
	var periods []time.Time
	if granularity == GranularityMonth {
		for m := MonthStart(start); !m.After(end); m = m.AddDate(0, 1, 0) {
			periods = append(periods, m)
		}
		if end.Before(start) || len(periods) > maxTrendMonths {
			return "", nil, 0, Detail(ErrInvalidArgument, "the range is at most %d months", maxTrendMonths)
		}
	} else {
		if err := checkRange(start, end, maxTrendDays); err != nil {
			return "", nil, 0, err
		}
		for d := start; !d.After(end); d = d.AddDate(0, 0, 1) {
			periods = append(periods, d)
		}
	}
	if dim == DimAccount && !sc.all {
		return "", nil, 0, ErrForbidden
	}
	q, err := uc.query(ctx, sc, f, start, end)
	if err != nil {
		return "", nil, 0, err
	}
	rows, err := uc.d.Reports.Series(ctx, q, granularity, dim)
	if err != nil {
		return "", nil, 0, err
	}
	if limit <= 0 {
		limit = defaultTrendLimit
	}
	series, total := buildSeries(rows, periods, dim, limit)
	keys := make([]string, 0, len(series))
	for _, s := range series {
		keys = append(keys, s.Key)
	}
	names, err := uc.names(ctx, dim, keys)
	if err != nil {
		return "", nil, 0, err
	}
	for i := range series {
		if name, ok := names[series[i].Key]; ok {
			series[i].Name = name
		}
		series[i].Key = outputKey(dim, series[i].Key)
	}
	return q.Currency, series, total, nil
}

// buildSeries 把查询行整理成线：补零、取前 limit 条、其余合并。
func buildSeries(rows []SeriesRow, periods []time.Time, dim int32, limit int) ([]Series, Amount) {
	index := make(map[time.Time]int, len(periods))
	for i, p := range periods {
		index[p] = i
	}
	blank := func(key string) *Series {
		s := &Series{Key: key, Points: make([]Point, len(periods))}
		for i, p := range periods {
			s.Points[i].Period = p
		}
		return s
	}
	byKey := map[string]*Series{}
	var total Amount
	for _, r := range rows {
		i, ok := index[r.Period]
		if !ok {
			continue
		}
		s := byKey[r.Key]
		if s == nil {
			s = blank(r.Key)
			byKey[r.Key] = s
		}
		if r.Name != "" {
			s.Name = r.Name
		}
		s.Points[i].Amount += r.Amount
		s.Total += r.Amount
		total += r.Amount
	}
	if dim == DimNone {
		if s := byKey[""]; s != nil {
			return []Series{*s}, total
		}
		return []Series{*blank("")}, total
	}
	list := make([]*Series, 0, len(byKey))
	for _, s := range byKey {
		list = append(list, s)
	}
	slices.SortFunc(list, func(a, b *Series) int {
		if c := cmp.Compare(b.Total, a.Total); c != 0 {
			return c
		}
		return cmp.Compare(a.Key, b.Key)
	})
	out := make([]Series, 0, min(len(list), limit)+1)
	var other *Series
	for i, s := range list {
		if i < limit {
			out = append(out, *s)
			continue
		}
		if other == nil {
			other = blank(KeyOther)
		}
		for j := range s.Points {
			other.Points[j].Amount += s.Points[j].Amount
		}
		other.Total += s.Total
	}
	if other != nil {
		out = append(out, *other)
	}
	return out, total
}

// outputKey 查询键 → 接口里的键（未分摊的全零 UUID 换成 KeyUnallocated）。
func outputKey(dim int32, key string) string {
	if dim == DimDept && key == UnallocatedKey {
		return KeyUnallocated
	}
	return key
}

// names 账号 / 部门维度取值的显示名（产品名称随查询行带回）。没有名称的键不在结果里（前端自行兜底：地域 / 项目显示键本身，费用类别与计费方式
// 按枚举翻译，未分摊与「其它」有固定文案）。
func (uc *ReportUsecase) names(ctx context.Context, dim int32, keys []string) (map[string]string, error) {
	keys = slices.DeleteFunc(slices.Clone(keys), func(k string) bool { return k == "" || k == KeyOther || k == UnallocatedKey })
	if len(keys) == 0 {
		return nil, nil
	}
	switch dim {
	case DimAccount:
		return uc.d.Accounts.Names(ctx, keys)
	case DimDept:
		return uc.d.Depts.Names(ctx, keys)
	}
	return nil, nil
}

// BreakdownItem 构成里的一项。
type BreakdownItem struct {
	Key    string
	Name   string
	Amount Amount
	Prev   Amount
}

// Breakdown 构成查询的结果。
type Breakdown struct {
	Currency  string
	Items     []BreakdownItem
	Total     Amount
	PrevTotal Amount
}

// Breakdown 按一个维度看构成，并给出紧邻的上一个等长周期的金额作对比。
func (uc *ReportUsecase) Breakdown(ctx context.Context, userID string, start, end time.Time, dim int32, limit int, f Filter) (*Breakdown, error) {
	sc, err := uc.scopeOf(ctx, userID)
	if err != nil {
		return nil, err
	}
	if err := checkRange(start, end, maxRangeDays); err != nil {
		return nil, err
	}
	if dim == DimAccount && !sc.all {
		return nil, ErrForbidden
	}
	q, err := uc.query(ctx, sc, f, start, end)
	if err != nil {
		return nil, err
	}
	if limit <= 0 {
		limit = defaultBreakLimit
	}
	rows, total, err := uc.d.Reports.Breakdown(ctx, q, dim, limit)
	if err != nil {
		return nil, err
	}
	out := &Breakdown{Currency: q.Currency, Total: total, Items: make([]BreakdownItem, 0, len(rows))}
	keys := make([]string, 0, len(rows))
	for _, r := range rows {
		keys = append(keys, r.Key)
	}
	prev := q
	n := daysBetween(start, end)
	prev.Start, prev.End = start.AddDate(0, 0, -n), start.AddDate(0, 0, -1)
	if out.PrevTotal, err = uc.d.Reports.Sum(ctx, prev); err != nil {
		return nil, err
	}
	prevByKey, err := uc.d.Reports.SumByKeys(ctx, prev, dim, keys)
	if err != nil {
		return nil, err
	}
	names, err := uc.names(ctx, dim, keys)
	if err != nil {
		return nil, err
	}
	for _, r := range rows {
		name := names[r.Key]
		if name == "" {
			name = r.Name
		}
		out.Items = append(out.Items, BreakdownItem{Key: outputKey(dim, r.Key), Name: name, Amount: r.Amount, Prev: prevByKey[r.Key]})
	}
	// 截掉的部分合并成一项，保证各项之和恒等于合计（上期同理）。
	if len(rows) >= limit {
		rest, prevRest := out.Total, out.PrevTotal
		for _, it := range out.Items {
			rest -= it.Amount
			prevRest -= it.Prev
		}
		if rest != 0 {
			out.Items = append(out.Items, BreakdownItem{Key: KeyOther, Amount: rest, Prev: prevRest})
		}
	}
	return out, nil
}

// 对比期的取法。
const (
	ComparePrevious  int32 = 1
	CompareLastMonth int32 = 2
	CompareLastYear  int32 = 3
)

// CompareItem 期间对比里的一项。
type CompareItem struct {
	Key    string
	Name   string
	Amount Amount
	Base   Amount
}

// Compare 期间对比的结果。
type Compare struct {
	Currency           string
	BaseStart, BaseEnd time.Time
	Items              []CompareItem
	Total, BaseTotal   Amount
}

// basePeriod 对比期：紧邻的前一个等长周期；或起止各往前一个月 / 一年（整月的范围保持整月，日期不存在时取月末）。
func basePeriod(start, end time.Time, mode int32) (time.Time, time.Time) {
	switch mode {
	case CompareLastMonth, CompareLastYear:
		months := -1
		if mode == CompareLastYear {
			months = -12
		}
		wholeMonths := start.Day() == 1 && end.AddDate(0, 0, 1).Day() == 1
		bs := shiftMonths(start, months)
		be := shiftMonths(end, months)
		if wholeMonths {
			be = MonthStart(end).AddDate(0, months+1, -1)
		}
		return bs, be
	}
	n := daysBetween(start, end)
	return start.AddDate(0, 0, -n), start.AddDate(0, 0, -1)
}

// shiftMonths 往前 / 后 months 个月；目标月没有这一天时取目标月的月末（time.AddDate 会溢出到下个月）。
func shiftMonths(d time.Time, months int) time.Time {
	m := MonthStart(d).AddDate(0, months, 0)
	last := m.AddDate(0, 1, -1)
	if d.Day() > last.Day() {
		return last
	}
	return time.Date(m.Year(), m.Month(), d.Day(), 0, 0, 0, 0, time.UTC)
}

// Compare 按一个维度把本期与对比期的金额并排，变化额的绝对值大的在前；前 limit 项之外合并成 KeyOther，
// 保证各项之和恒等于合计。
func (uc *ReportUsecase) Compare(ctx context.Context, userID string, start, end time.Time, dim, mode int32, limit int, f Filter) (*Compare, error) {
	sc, err := uc.scopeOf(ctx, userID)
	if err != nil {
		return nil, err
	}
	if err := checkRange(start, end, maxRangeDays); err != nil {
		return nil, err
	}
	if dim == DimAccount && !sc.all {
		return nil, ErrForbidden
	}
	if mode == 0 {
		mode = ComparePrevious
	}
	q, err := uc.query(ctx, sc, f, start, end)
	if err != nil {
		return nil, err
	}
	base := q
	base.Start, base.End = basePeriod(start, end, mode)
	if limit <= 0 {
		limit = defaultCompareLimit
	}
	out := &Compare{Currency: q.Currency, BaseStart: base.Start, BaseEnd: base.End}
	if out.Total, err = uc.d.Reports.Sum(ctx, q); err != nil {
		return nil, err
	}
	if out.BaseTotal, err = uc.d.Reports.Sum(ctx, base); err != nil {
		return nil, err
	}
	rows, err := uc.d.Reports.Compare(ctx, q, base, dim, limit)
	if err != nil {
		return nil, err
	}
	keys := make([]string, 0, len(rows))
	for _, r := range rows {
		keys = append(keys, r.Key)
	}
	names, err := uc.names(ctx, dim, keys)
	if err != nil {
		return nil, err
	}
	out.Items = make([]CompareItem, 0, len(rows)+1)
	rest, baseRest := out.Total, out.BaseTotal
	for _, r := range rows {
		name := names[r.Key]
		if name == "" {
			name = r.Name
		}
		out.Items = append(out.Items, CompareItem{Key: outputKey(dim, r.Key), Name: name, Amount: r.Amount, Base: r.Base})
		rest -= r.Amount
		baseRest -= r.Base
	}
	if len(rows) >= limit && (rest != 0 || baseRest != 0) {
		out.Items = append(out.Items, CompareItem{Key: KeyOther, Amount: rest, Base: baseRest})
	}
	return out, nil
}

// ResourceRow 资源成本列表的一行。
type ResourceRow struct {
	ResourceCost
	DeptName string
}

// Resources 资源成本排行（金额从高到低）。
func (uc *ReportUsecase) Resources(ctx context.Context, userID string, start, end time.Time, f Filter, keyword string, page, pageSize int64) (string, []ResourceRow, int64, error) {
	sc, err := uc.scopeOf(ctx, userID)
	if err != nil {
		return "", nil, 0, err
	}
	if err := checkRange(start, end, maxResourceDays); err != nil {
		return "", nil, 0, err
	}
	q, err := uc.query(ctx, sc, f, start, end)
	if err != nil {
		return "", nil, 0, err
	}
	items, total, err := uc.d.Reports.Resources(ctx, q, keyword, page, pageSize)
	if err != nil {
		return "", nil, 0, err
	}
	ids := make([]string, 0, len(items))
	for _, it := range items {
		if it.DeptID != "" {
			ids = append(ids, it.DeptID)
		}
	}
	names, err := uc.d.Depts.Names(ctx, ids)
	if err != nil {
		return "", nil, 0, err
	}
	rows := make([]ResourceRow, len(items))
	for i, it := range items {
		rows[i] = ResourceRow{ResourceCost: *it, DeptName: names[it.DeptID]}
	}
	return q.Currency, rows, total, nil
}

// ExportResources 导出资源成本：与 Resources 同样的条件与数据范围，一次取金额最高的至多 ExportMaxRows 行；
// truncated 报告符合条件的是否不止这些。每次导出记一条变更记录（谁、什么范围、多少行）。
func (uc *ReportUsecase) ExportResources(ctx context.Context, userID string, start, end time.Time, f Filter, keyword string) (string, []ResourceRow, bool, error) {
	currency, rows, total, err := uc.Resources(ctx, userID, start, end, f, keyword, 1, ExportMaxRows)
	if err != nil {
		return "", nil, false, err
	}
	truncated := total > int64(len(rows))
	auditModule.RecordDetached(ctx, uc.d.Txs, auditEntry(auditObjectResourceCost, auditObjectResourceCost, "资源成本", auditExport, map[string]any{
		"start": FormatDay(start), "end": FormatDay(end), "currency": currency, "rows": len(rows), "truncated": truncated,
		"keyword": keyword,
	}))
	return currency, rows, truncated, nil
}

// CICost 一个 CMDB 资源最近几个月的成本。
type CICost struct {
	Linked   bool
	Currency string
	Months   []Point
	Total    Amount
}

// CICost 某个 CMDB 资源最近 months（缺省 6）个月的应付金额。没有关联的账单资源、或不在调用者的数据范围内，
// Linked = false。
func (uc *ReportUsecase) CICost(ctx context.Context, userID, ciID string, months int) (*CICost, error) {
	sc, err := uc.scopeOf(ctx, userID)
	if err != nil {
		return nil, err
	}
	if months <= 0 {
		months = defaultCIMonths
	}
	today, err := uc.d.Reports.Today(ctx, BillingTimezone)
	if err != nil {
		return nil, err
	}
	current := MonthStart(today)
	from := current.AddDate(0, -(months - 1), 0)
	rows, currency, linked, err := uc.d.Reports.CIMonthly(ctx, ciID, from, sc.deptKeys())
	if err != nil {
		return nil, err
	}
	out := &CICost{Linked: linked, Currency: currency}
	if !linked {
		return out, nil
	}
	byMonth := make(map[time.Time]Amount, len(rows))
	for _, r := range rows {
		byMonth[r.Period] += r.Amount
	}
	for m := from; !m.After(current); m = m.AddDate(0, 1, 0) {
		out.Months = append(out.Months, Point{Period: m, Amount: byMonth[m]})
		out.Total += byMonth[m]
	}
	return out, nil
}

// FilterOptions 筛选项。
type FilterOptions struct {
	Accounts   []Option
	Services   []Option
	Regions    []string
	Projects   []string
	Depts      []Option
	Currencies []string
	Restricted bool
}

// Options 调用者可见范围内的筛选项。
func (uc *ReportUsecase) Options(ctx context.Context, userID string) (*FilterOptions, error) {
	sc, err := uc.scopeOf(ctx, userID)
	if err != nil {
		return nil, err
	}
	out := &FilterOptions{Restricted: !sc.all}
	if out.Currencies, err = uc.d.Reports.Currencies(ctx); err != nil {
		return nil, err
	}
	var deptKeys []string
	if out.Services, out.Regions, out.Projects, deptKeys, err = uc.d.Reports.Options(ctx, sc.deptKeys()); err != nil {
		return nil, err
	}
	names, err := uc.d.Depts.Names(ctx, deptKeys)
	if err != nil {
		return nil, err
	}
	for _, k := range deptKeys {
		if name, ok := names[k]; ok {
			out.Depts = append(out.Depts, Option{Key: k, Name: name})
		}
	}
	slices.SortFunc(out.Depts, func(a, b Option) int { return cmp.Compare(a.Name, b.Name) })
	if sc.all {
		if out.Accounts, err = uc.d.Accounts.Options(ctx); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// CanViewAll 报告调用者能否看全部成本。
func (uc *ReportUsecase) CanViewAll(ctx context.Context, userID string) (bool, error) {
	return uc.d.Perms.CanViewAll(ctx, userID)
}

// 未分摊分析每个拆分维度、资源列表与标签键的条数上限与缺省值。
const (
	defaultUnallocatedLimit = 10
	maxUnallocatedLimit     = 50
)

// Unallocated 未分摊分析的结果。
type Unallocated struct {
	Currency string
	// Total 未分摊金额；AllTotal 同期全部成本。
	Total, AllTotal Amount
	// Resources 范围内有费用的未分摊资源数。
	Resources int64
	// ByAccount / ByService / ByRegion 未分摊金额的拆分（超出上限的合并成 KeyOther）。
	ByAccount, ByService, ByRegion []BreakdownItem
	// TopResources 金额最高的未分摊资源。
	TopResources []ResourceRow
	// Tags 未分摊资源上出现的云标签键。
	Tags []TagKeyCount
}

// Unallocated 未分摊分析：没有归到任何部门的成本从哪些账号 / 产品 / 地域来、落在哪些资源上、这些资源带什么标签，
// 用来决定该补哪条分摊规则。只有「查看全部成本」的人能看（未分摊的部分不属于任何部门范围）。
// 拆分查按天汇总表；资源与标签键按明细汇总，范围与资源成本一样至多 maxResourceDays 天。
func (uc *ReportUsecase) Unallocated(ctx context.Context, userID string, start, end time.Time, currency string, limit int) (*Unallocated, error) {
	sc, err := uc.scopeOf(ctx, userID)
	if err != nil {
		return nil, err
	}
	if !sc.all {
		return nil, ErrForbidden
	}
	if err := checkRange(start, end, maxResourceDays); err != nil {
		return nil, err
	}
	if limit <= 0 {
		limit = defaultUnallocatedLimit
	}
	limit = min(limit, maxUnallocatedLimit)
	q, err := uc.query(ctx, sc, Filter{Currency: currency, Unallocated: true}, start, end)
	if err != nil {
		return nil, err
	}
	out := &Unallocated{Currency: q.Currency}
	if out.Total, err = uc.d.Reports.Sum(ctx, q); err != nil {
		return nil, err
	}
	all := q
	all.DeptKeys = nil
	if out.AllTotal, err = uc.d.Reports.Sum(ctx, all); err != nil {
		return nil, err
	}
	for _, g := range []struct {
		dim int32
		dst *[]BreakdownItem
	}{{DimAccount, &out.ByAccount}, {DimService, &out.ByService}, {DimRegion, &out.ByRegion}} {
		if *g.dst, err = uc.breakdownItems(ctx, q, g.dim, limit, out.Total); err != nil {
			return nil, err
		}
	}
	items, total, err := uc.d.Reports.Resources(ctx, q, "", 1, int64(limit))
	if err != nil {
		return nil, err
	}
	out.Resources = total
	out.TopResources = make([]ResourceRow, len(items))
	for i, it := range items {
		out.TopResources[i] = ResourceRow{ResourceCost: *it}
	}
	if out.Tags, err = uc.d.Reports.UnallocatedTagKeys(ctx, q, limit); err != nil {
		return nil, err
	}
	return out, nil
}

// breakdownItems q 范围内按 dim 拆分的前 limit 项（带展示名），其余合并成 KeyOther，各项之和恒等于 total。
func (uc *ReportUsecase) breakdownItems(ctx context.Context, q Query, dim int32, limit int, total Amount) ([]BreakdownItem, error) {
	rows, _, err := uc.d.Reports.Breakdown(ctx, q, dim, limit)
	if err != nil {
		return nil, err
	}
	keys := make([]string, 0, len(rows))
	for _, r := range rows {
		keys = append(keys, r.Key)
	}
	names, err := uc.names(ctx, dim, keys)
	if err != nil {
		return nil, err
	}
	out := make([]BreakdownItem, 0, len(rows)+1)
	rest := total
	for _, r := range rows {
		name := names[r.Key]
		if name == "" {
			name = r.Name
		}
		out = append(out, BreakdownItem{Key: outputKey(dim, r.Key), Name: name, Amount: r.Amount})
		rest -= r.Amount
	}
	if len(rows) >= limit && rest != 0 {
		out = append(out, BreakdownItem{Key: KeyOther, Amount: rest})
	}
	return out, nil
}
