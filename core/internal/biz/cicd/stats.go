package biz

import (
	"context"
	"strings"
	"time"

	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
	"github.com/lanyulei/reborn/backend/kit/idgen"
)

// StatsUsecase 统计、总览、维护模式、工作台、账号映射。
type StatsUsecase struct {
	stats       StatsRepo
	settings    SettingRepo
	scopes      *ScopeUsecase
	apps        ApplicationRepo
	appEnvs     AppEnvRepo
	releases    *ReleaseUsecase
	pipelines   PipelineRepo
	identities  IdentityRepo
	integration *IntegrationUsecase
	dir         Directory
	clock       Clock
	probe       *ProbeUsecase
	forks       ForkRepo
}

// StatsDeps 统计用例的依赖。
type StatsDeps struct {
	Stats       StatsRepo
	Settings    SettingRepo
	Scopes      *ScopeUsecase
	Apps        ApplicationRepo
	AppEnvs     AppEnvRepo
	Releases    *ReleaseUsecase
	Pipelines   PipelineRepo
	Identities  IdentityRepo
	Integration *IntegrationUsecase
	Dir         Directory
	Clock       Clock
	Probe       *ProbeUsecase
	// Forks 派生合并请求放行记录（工作台待处理）；可为 nil。
	Forks ForkRepo
}

// NewStatsUsecase new a StatsUsecase.
func NewStatsUsecase(d StatsDeps) *StatsUsecase {
	if d.Clock == nil {
		d.Clock = time.Now
	}
	return &StatsUsecase{
		stats: d.Stats, settings: d.Settings, scopes: d.Scopes, apps: d.Apps, appEnvs: d.AppEnvs, releases: d.Releases,
		pipelines: d.Pipelines, identities: d.Identities, integration: d.Integration, dir: d.Dir, clock: d.Clock, probe: d.Probe, forks: d.Forks,
	}
}

// Stats 运行统计（按数据范围）。
func (uc *StatsUsecase) Stats(ctx context.Context, userID string, q StatsQuery) (*Stats, error) {
	access, err := uc.scopes.Resolve(ctx, userID)
	if err != nil {
		return nil, err
	}
	// 时区留空或无法识别（浏览器报出的名称较新 / 异常）时退回缺省，页面照常可用；"Local" 取决于部署机器。
	loc, err := time.LoadLocation(strings.TrimSpace(q.Timezone))
	if err != nil || strings.TrimSpace(q.Timezone) == "" || loc.String() == "Local" {
		loc, _ = time.LoadLocation(statsDefaultTimezone)
	}
	if loc == nil {
		loc = time.FixedZone(statsDefaultTimezone, 8*3600)
	}
	q.Timezone = loc.String()
	ids, ok := VisibleProjectIDs(access, q.ProjectID)
	if !ok {
		return &Stats{Timezone: q.Timezone}, nil
	}
	if ids != nil && len(ids) == 0 {
		return &Stats{Timezone: q.Timezone}, nil
	}
	q.ProjectIDs = ids
	if q.Days <= 0 || q.Days > 90 {
		q.Days = 30
	}
	// 「近 N 天」按该时区的自然日，含今天：起点是 N-1 天前的零点（与工单 / 作业统计同一口径）。
	local := uc.clock().In(loc)
	today := time.Date(local.Year(), local.Month(), local.Day(), 0, 0, 0, 0, loc)
	st, err := uc.stats.Stats(ctx, q, today.AddDate(0, 0, -q.Days+1))
	if err != nil {
		return nil, err
	}
	st.Trend = fillRunTrend(st.Trend, today, q.Days)
	return st, nil
}

// statsDefaultTimezone 运行统计未指定时区时的分日时区。
const statsDefaultTimezone = "Asia/Shanghai"

// fillRunTrend 把趋势补成连续的 days 天（没有运行的日期补零），截止到 today 所在的自然日。
func fillRunTrend(trend []TrendPoint, today time.Time, days int) []TrendPoint {
	byDay := make(map[string]TrendPoint, len(trend))
	for _, p := range trend {
		byDay[p.Day] = p
	}
	out := make([]TrendPoint, 0, days)
	for i := days - 1; i >= 0; i-- {
		day := today.AddDate(0, 0, -i).Format("2006-01-02")
		if p, ok := byDay[day]; ok {
			out = append(out, p)
		} else {
			out = append(out, TrendPoint{Day: day})
		}
	}
	return out
}

// Overview 平台总览。
func (uc *StatsUsecase) Overview(ctx context.Context) (*Overview, error) {
	o, err := uc.stats.Overview(ctx)
	if err != nil {
		return nil, err
	}
	s, err := uc.settings.Get(ctx)
	if err != nil {
		return nil, err
	}
	o.Maintenance, o.MaintenanceReason = s.Maintenance, s.MaintenanceReason
	if o.CapacityTotal > 0 {
		o.CapacityUsed = int32(min(o.RunningJobs, int64(o.CapacityTotal))) //nolint:gosec // 不超过容量总数（int32）
	} else {
		o.CapacityUsed = int32(min(o.RunningJobs, 1<<30)) //nolint:gosec // 已截到 int32 范围
	}
	if uc.probe != nil && s.FeatureEnabled(cc.FeatureProbe) {
		if st, err := uc.probe.Status(ctx); err == nil {
			o.Probe = st
		}
	}
	return o, nil
}

// SetMaintenance 开关维护模式。
func (uc *StatsUsecase) SetMaintenance(ctx context.Context, userID string, on bool, reason string) (*Settings, error) {
	s, err := uc.settings.Get(ctx)
	if err != nil {
		return nil, err
	}
	s.Maintenance = on
	s.MaintenanceReason = ""
	if on {
		s.MaintenanceReason = truncateRunes(strings.TrimSpace(reason), 255)
	}
	if err := uc.settings.Put(ctx, s, userID); err != nil {
		return nil, err
	}
	return s, nil
}

// Settings 当前设置。
func (uc *StatsUsecase) Settings(ctx context.Context) (*Settings, error) { return uc.settings.Get(ctx) }

// Workbench 工作台：我负责的应用、收藏、待我处理、最近发布。
func (uc *StatsUsecase) Workbench(ctx context.Context, userID string) (*Workbench, error) {
	access, err := uc.scopes.Resolve(ctx, userID)
	if err != nil {
		return nil, err
	}
	out := &Workbench{}
	if s, err := uc.settings.Get(ctx); err == nil {
		out.Settings = *s
	}
	out.Features = EffectiveFeatures(&out.Settings)
	ids, _ := VisibleProjectIDs(access, "")
	if ids != nil && len(ids) == 0 {
		return out, nil
	}
	apps, _, err := uc.apps.List(ctx, ApplicationFilter{ProjectIDs: ids, Owner: userID}, 1, 50)
	if err != nil {
		return nil, err
	}
	for _, a := range apps {
		card := &WorkbenchApp{App: a}
		bindings, err := uc.appEnvs.List(ctx, a.ID)
		if err == nil {
			current, _ := uc.releases.d.Repo.Current(ctx, a.ID)
			for _, b := range bindings {
				if b.PendingConfig {
					card.PendingConfig = true
				}
				if env, err := uc.releases.d.Envs.Get(ctx, b.EnvID); err == nil && env.Class == cc.EnvProd {
					if r := current[b.EnvID]; r != nil && card.ProdVersion == "" {
						if names, err := uc.releases.d.Versions.Names(ctx, []string{r.VersionID}); err == nil {
							card.ProdVersion = names[r.VersionID]
						}
					}
				}
			}
		}
		out.Apps = append(out.Apps, card)
	}
	if fav, err := uc.pipelines.Favorites(ctx, userID); err == nil {
		out.FavoritePipelineIDs = fav
	}
	// 待我处理：待审批的发布（我能看到的项目里）、我触发的近 24 小时失败运行。
	if pending, err := uc.releases.d.Repo.PendingApprovals(ctx, ids, 20); err == nil {
		uc.releases.Fill(ctx, pending)
		for _, r := range pending {
			out.Pending = append(out.Pending, &PendingItem{
				Kind: "approval", Title: kindText(r.Kind) + "待审批：" + r.AppName + " → " + r.EnvName, Subtitle: r.VersionName + " · " + r.ActorName,
				URL: "/cicd/release/" + r.ID, Time: r.CreateTime,
			})
		}
	}
	// 我发起的、正在批间等待确认的分批发布。
	if uc.releases.d.Batches != nil {
		if waiting, err := uc.releases.d.Batches.WaitingReleases(ctx, userID, 20); err == nil {
			uc.releases.Fill(ctx, waiting)
			for _, r := range waiting {
				out.Pending = append(out.Pending, &PendingItem{
					Kind: "batch_waiting", Title: "分批发布等待确认：" + r.AppName + " → " + r.EnvName, Subtitle: r.VersionName + " · 确认后继续下一批",
					URL: "/cicd/release/" + r.ID, Time: r.CreateTime,
				})
			}
		}
	}
	if failed, err := uc.stats.FailedRunsByActor(ctx, userID, uc.clock().Add(-24*time.Hour), 20); err == nil {
		for _, r := range failed {
			out.Pending = append(out.Pending, &PendingItem{
				Kind: "failed_run", Title: "运行失败：" + r.PipelineName + " #" + itoa(r.Number), Subtitle: r.Error,
				URL: RunPath(r.ID), Time: r.CreateTime,
			})
		}
	}
	// 待放行的派生合并请求（我能看到的项目里；放行要开发档，由接口权限把关）。
	if uc.forks != nil {
		if pending, err := uc.forks.Pending(ctx, ids, 20); err == nil && len(pending) > 0 {
			var appIDs []string
			for _, r := range pending {
				appIDs = append(appIDs, r.AppID)
			}
			appNames, _ := uc.apps.Names(ctx, appIDs)
			for _, r := range pending {
				out.Pending = append(out.Pending, &PendingItem{
					Kind: "fork_pending", Title: "派生合并请求待放行：" + appNames[r.AppID] + " !" + itoa(r.MRIID), Subtitle: r.MRTitle + " · " + r.Author,
					URL: "/cicd/fork-request/" + r.ID, Time: r.CreateTime,
				})
			}
		}
	}
	if recent, err := uc.releases.d.Repo.RecentByActor(ctx, userID, 10); err == nil {
		uc.releases.Fill(ctx, recent)
		out.RecentReleases = recent
	}
	return out, nil
}

func itoa(n int64) string {
	if n == 0 {
		return "0"
	}
	neg := n < 0
	if neg {
		n = -n
	}
	var b []byte
	for ; n > 0; n /= 10 {
		b = append([]byte{byte('0' + n%10)}, b...)
	}
	if neg {
		b = append([]byte{'-'}, b...)
	}
	return string(b)
}

// MyIdentities 我在各代码源的账号映射。
func (uc *StatsUsecase) MyIdentities(ctx context.Context, userID string) ([]*Identity, error) {
	items, err := uc.identities.ByUser(ctx, userID)
	if err != nil {
		return nil, err
	}
	for _, it := range items {
		if src, err := uc.integration.GetSCM(ctx, it.SourceID); err == nil {
			it.SourceName = src.Name
		}
	}
	return items, nil
}

// BindIdentity 手动绑定 / 解除我在某代码源的账号。
func (uc *StatsUsecase) BindIdentity(ctx context.Context, userID, sourceID, login string) ([]*Identity, error) {
	if !idgen.IsUUID(sourceID) {
		return nil, detail(ErrSCMInvalid, "invalid scm source")
	}
	if _, err := uc.integration.GetSCM(ctx, sourceID); err != nil {
		return nil, err
	}
	login = strings.TrimSpace(login)
	if login == "" {
		if err := uc.identities.Delete(ctx, sourceID, userID); err != nil {
			return nil, err
		}
		return uc.MyIdentities(ctx, userID)
	}
	if len(login) > 255 || strings.ContainsAny(login, " \t\r\n") {
		return nil, detail(ErrSCMInvalid, "invalid login")
	}
	if err := uc.identities.Put(ctx, &Identity{SourceID: sourceID, Login: login, UserID: userID, Manual: true}); err != nil {
		return nil, err
	}
	return uc.MyIdentities(ctx, userID)
}
