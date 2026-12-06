package biz

import (
	"context"
	"time"

	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
)

// ---------------------------------------------------------------------------
// DORA 四项指标：部署频率、变更前置时间、变更失败率、服务恢复时间。
// 口径（都只看某类环境、kind = 部署的发布，按结束时间落窗）：
//   - 部署：成功的部署发布（回滚、仅配置的发布不算）。
//   - 前置时间：发布结束时间 − 版本的提交时间（没记到提交时间的退回版本创建时间，并计入 LeadApprox）。
//   - 失败：已开始执行后失败的部署，加上成功后 24 小时内被回滚（人工或自动）的部署；分母 = 成功 + 失败。
//   - 恢复时间：失败 / 被回滚的部署结束 → 同应用同环境下一次成功的部署或回滚结束；至今未恢复的单独计数。
// 全部由数据层一条语句从 cicd_release 即时算出，不落表。
// ---------------------------------------------------------------------------

// DoraTimezone 走势分桶所用时区（与运行统计一致）。
const DoraTimezone = "Asia/Shanghai"

// DORA 走势的时间桶。
const (
	DoraBucketDay  = "day"
	DoraBucketWeek = "week"
)

// DORA 窗口天数的范围与缺省；窗口不超过 doraDayBucketMax 天时缺省按天分桶。
const (
	doraMinDays      = 7
	doraMaxDays      = 365
	doraDefaultDays  = 30
	doraDayBucketMax = 90
)

// doraLocation 中国不实行夏令时，固定 +8 即可，不依赖宿主的时区库。
var doraLocation = time.FixedZone(DoraTimezone, 8*3600)

// DoraQuery 接口入参。
type DoraQuery struct {
	ProjectID string
	AppID     string
	EnvClass  string
	Days      int
	Bucket    string
}

// DoraScope 数据层的查询范围：[PrevStart, Start) 为上一个窗口，[Start, End) 为本窗口。
type DoraScope struct {
	// ProjectIDs 非 nil 时只统计这些项目；nil = 不限（超管）。
	ProjectIDs []string
	AppID      string
	EnvClass   string
	Bucket     string
	PrevStart  time.Time
	Start      time.Time
	End        time.Time
}

// DoraAgg 一组部署的原始聚合；分位数没有样本时为 nil。
type DoraAgg struct {
	Deployments int64
	Failed      int64
	RolledBack  int64
	LeadApprox  int64
	Unrestored  int64
	LeadP50     *float64
	LeadP90     *float64
	RestoreP50  *float64
}

// Failures 失败 + 成功后被回滚。
func (a DoraAgg) Failures() int64 { return a.Failed + a.RolledBack }

// FailureRate 变更失败率（0-1）；没有已结束的部署返回 nil。被回滚的部署状态仍是成功，已含在 Deployments 里。
func (a DoraAgg) FailureRate() *float64 {
	total := a.Deployments + a.Failed
	if total == 0 {
		return nil
	}
	rate := float64(a.Failures()) / float64(total)
	return &rate
}

// DoraBucketAgg 一个时间桶的聚合（BucketStart 为 YYYY-MM-DD）。
type DoraBucketAgg struct {
	BucketStart string
	DoraAgg
}

// DoraAppAgg 一个应用的聚合。
type DoraAppAgg struct {
	AppID       string
	AppName     string
	ProjectName string
	DoraAgg
}

// DoraRows 数据层的返回：两个窗口的汇总、本窗口的走势（只含有数据的桶）、应用排行。
type DoraRows struct {
	Current  DoraAgg
	Previous DoraAgg
	Trend    []DoraBucketAgg
	Apps     []DoraAppAgg
}

// DoraRepo DORA 的只读查询。
type DoraRepo interface {
	Dora(ctx context.Context, s DoraScope) (*DoraRows, error)
}

// DoraTiers 四项指标的分档（cc.DoraElite / High / Medium / Low；数据不足为空）。
type DoraTiers struct {
	DeploymentFrequency string
	LeadTime            string
	ChangeFailureRate   string
	TimeToRestore       string
}

// DoraSummary 一个窗口的汇总。
type DoraSummary struct {
	DoraAgg
	DeploymentsPerDay float64
	Tiers             DoraTiers
}

// DoraReport 接口出参。
type DoraReport struct {
	Summary  DoraSummary
	Previous DoraSummary
	Trend    []DoraBucketAgg
	Apps     []DoraAppAgg
	EnvClass string
	Days     int
	Bucket   string
}

// DoraUsecase DORA 指标。
type DoraUsecase struct {
	repo     DoraRepo
	settings SettingRepo
	scopes   *ScopeUsecase
	clock    Clock
}

// NewDoraUsecase new a DoraUsecase.
func NewDoraUsecase(repo DoraRepo, settings SettingRepo, scopes *ScopeUsecase, clock Clock) *DoraUsecase {
	if clock == nil {
		clock = time.Now
	}
	return &DoraUsecase{repo: repo, settings: settings, scopes: scopes, clock: clock}
}

// normalize 补缺省值：环境类别缺省生产类，天数缺省 30 并夹到 7-365，时间桶缺省按窗口大小定。
func (q DoraQuery) normalize() DoraQuery {
	if !cc.ValidEnvClass(q.EnvClass) {
		q.EnvClass = cc.EnvProd
	}
	if q.Days <= 0 {
		q.Days = doraDefaultDays
	}
	q.Days = min(max(q.Days, doraMinDays), doraMaxDays)
	if q.Bucket != DoraBucketDay && q.Bucket != DoraBucketWeek {
		q.Bucket = DoraBucketDay
		if q.Days > doraDayBucketMax {
			q.Bucket = DoraBucketWeek
		}
	}
	return q
}

// Get 按数据范围计算 DORA 指标（与运行统计同一口径：超管看全部，其余只看有查看档的项目；范围外的项目返回空结果）。
func (uc *DoraUsecase) Get(ctx context.Context, userID string, q DoraQuery) (*DoraReport, error) {
	if err := requireFeature(ctx, uc.settings, cc.FeatureDORA); err != nil {
		return nil, err
	}
	q = q.normalize()
	end := uc.clock()
	start := end.AddDate(0, 0, -q.Days)
	out := &DoraReport{EnvClass: q.EnvClass, Days: q.Days, Bucket: q.Bucket}
	access, err := uc.scopes.Resolve(ctx, userID)
	if err != nil {
		return nil, err
	}
	ids, ok := VisibleProjectIDs(access, q.ProjectID)
	rows := &DoraRows{}
	if ok && (ids == nil || len(ids) > 0) {
		rows, err = uc.repo.Dora(ctx, DoraScope{
			ProjectIDs: ids, AppID: q.AppID, EnvClass: q.EnvClass, Bucket: q.Bucket, PrevStart: start.AddDate(0, 0, -q.Days), Start: start, End: end,
		})
		if err != nil {
			return nil, err
		}
	}
	out.Summary, out.Previous = summarizeDora(rows.Current, q.Days), summarizeDora(rows.Previous, q.Days)
	out.Trend = fillDoraTrend(rows.Trend, start, end, q.Bucket)
	if q.AppID == "" {
		out.Apps = rows.Apps
	}
	return out, nil
}

// summarizeDora 由原始聚合得出汇总与分档。
func summarizeDora(a DoraAgg, days int) DoraSummary {
	s := DoraSummary{DoraAgg: a, DeploymentsPerDay: float64(a.Deployments) / float64(days)}
	if a.Deployments > 0 {
		s.Tiers.DeploymentFrequency = DoraFrequencyTier(s.DeploymentsPerDay)
	}
	s.Tiers.LeadTime = DoraLeadTimeTier(a.LeadP50)
	s.Tiers.ChangeFailureRate = DoraFailureRateTier(a.FailureRate())
	s.Tiers.TimeToRestore = DoraRestoreTier(a.RestoreP50)
	return s
}

// 分档阈值（Accelerate 报告常用口径）。
const (
	doraHour  = 3600.0
	doraDay   = 24 * doraHour
	doraWeek  = 7 * doraDay
	doraMonth = 30 * doraDay
)

// DoraFrequencyTier 部署频率分档：平均每天 ≥ 1 次为 elite，每周 ≥ 1 次 high，每月 ≥ 1 次 medium，否则 low。
func DoraFrequencyTier(perDay float64) string {
	switch {
	case perDay >= 1:
		return cc.DoraElite
	case perDay >= 1.0/7:
		return cc.DoraHigh
	case perDay >= 1.0/30:
		return cc.DoraMedium
	}
	return cc.DoraLow
}

// DoraLeadTimeTier 前置时间（秒）分档：< 1 天 elite，< 1 周 high，< 1 个月 medium，否则 low；nil 为空。
func DoraLeadTimeTier(seconds *float64) string {
	return doraDurationTier(seconds, doraDay, doraWeek, doraMonth)
}

// DoraRestoreTier 恢复时间（秒）分档：< 1 小时 elite，< 1 天 high，< 1 周 medium，否则 low；nil 为空。
func DoraRestoreTier(seconds *float64) string {
	return doraDurationTier(seconds, doraHour, doraDay, doraWeek)
}

func doraDurationTier(seconds *float64, elite, high, medium float64) string {
	switch {
	case seconds == nil:
		return ""
	case *seconds < elite:
		return cc.DoraElite
	case *seconds < high:
		return cc.DoraHigh
	case *seconds < medium:
		return cc.DoraMedium
	}
	return cc.DoraLow
}

// DoraFailureRateTier 变更失败率（0-1）分档：≤ 5% elite，≤ 10% high，≤ 15% medium，否则 low；nil 为空。
func DoraFailureRateTier(rate *float64) string {
	switch {
	case rate == nil:
		return ""
	case *rate <= 0.05:
		return cc.DoraElite
	case *rate <= 0.10:
		return cc.DoraHigh
	case *rate <= 0.15:
		return cc.DoraMedium
	}
	return cc.DoraLow
}

// fillDoraTrend 把只含有数据的桶补成连续的序列（[start, end] 覆盖到的每一天 / 每一周，周从周一起），空桶为零值。
func fillDoraTrend(rows []DoraBucketAgg, start, end time.Time, bucket string) []DoraBucketAgg {
	byStart := make(map[string]DoraBucketAgg, len(rows))
	for _, r := range rows {
		byStart[r.BucketStart] = r
	}
	s, e := start.In(doraLocation), end.In(doraLocation)
	cur := time.Date(s.Year(), s.Month(), s.Day(), 0, 0, 0, 0, doraLocation)
	step := 1
	if bucket == DoraBucketWeek {
		step = 7
		cur = cur.AddDate(0, 0, -(int(cur.Weekday())+6)%7)
	}
	var out []DoraBucketAgg
	for ; !cur.After(e); cur = cur.AddDate(0, 0, step) {
		key := cur.Format(time.DateOnly)
		row := byStart[key]
		row.BucketStart = key
		out = append(out, row)
	}
	return out
}

// normCommitTime 把代码平台 webhook 里的提交时间（RFC3339）归一成 UTC 的 RFC3339；空或不合法返回空。
func normCommitTime(s string) string {
	if s == "" {
		return ""
	}
	t, err := time.Parse(time.RFC3339, s)
	if err != nil {
		return ""
	}
	return t.UTC().Format(time.RFC3339)
}

// eventCommitTime 运行事件里的提交时间；没有或不合法为 nil（版本的 commit_time 留空，前置时间退回版本创建时间）。
func eventCommitTime(ev cc.Event) *time.Time {
	if ev.CommitTime == "" {
		return nil
	}
	t, err := time.Parse(time.RFC3339, ev.CommitTime)
	if err != nil {
		return nil
	}
	return &t
}
