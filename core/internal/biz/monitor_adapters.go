package biz

import (
	"context"
	"slices"
	"strings"

	"github.com/google/wire"

	bizmonitor "github.com/lanyulei/reborn/backend/core/internal/biz/monitor"
	bizsystem "github.com/lanyulei/reborn/backend/core/internal/biz/system"
	bizworkflow "github.com/lanyulei/reborn/backend/core/internal/biz/workflow"
	"github.com/lanyulei/reborn/backend/core/internal/conf"
	mc "github.com/lanyulei/reborn/backend/kit/monitorcontract"
	"github.com/lanyulei/reborn/backend/kit/paging"
)

// 监控告警域第二、三期的跨域适配器（组合根）：monitor 域定义的窄接口（biz/monitor/deps_p2.go 与同步来源
// CISource）在这里用 ticket / workflow / cmdb / oncall / system 各域**已有的公开用例方法**实现（AI 摘要见 aiplane_adapters.go）。
// 依赖单向（monitor → 各域）：各域不感知监控域，也没有为它新增任何方法。

// MonitorP2ProviderSet 上述适配器的构造函数，由 ProviderSet 聚合。
var MonitorP2ProviderSet = wire.NewSet(
	NewMonitorTickets, NewMonitorWorkflows, NewMonitorCMDB,
	NewMonitorOncallGroups, NewMonitorShifts, NewMonitorEngineAudience,
	NewMonitorCalendarSource, NewMonitorCISource,
	// 主 / 备值班人与值班表名称由值班端口直接满足（ports_oncall.go），接口权限由 system 端口满足（ports_system.go）。
)

// monitorListCap 候选项类列表的条数上限（各域的列表接口一页至多 paging.MaxPageSize 条，按页读到这个数为止）。
const monitorListCap = 500

// monitorPages 按页读取一个「页码 + 页大小」的列表接口，至多 monitorListCap 条。
func monitorPages[T any](list func(page, pageSize int64) ([]T, int64, error)) ([]T, error) {
	out := make([]T, 0, paging.MaxPageSize)
	for page := int64(1); len(out) < monitorListCap; page++ {
		items, _, err := list(page, paging.MaxPageSize)
		if err != nil {
			return nil, err
		}
		out = append(out, items...)
		if int64(len(items)) < paging.MaxPageSize {
			break
		}
	}
	return out[:min(len(out), monitorListCap)], nil
}

// ---------------------------------------------------------------------------
// 组织目录、工作日历
// ---------------------------------------------------------------------------

type monitorEngineAudience struct {
	dir    *bizsystem.DirectoryUsecase
	admins *bizsystem.AdminDirectory
	roles  []string
}

// NewMonitorEngineAudience 构造平台自监控通知的收件人解析器：部署配置 monitor.engine_notify_roles 里各角色的
// 可用成员；没有配置时取全部可用的超级管理员——全新部署不改配置也有人收到「数据源不可用 / 引擎评估失败」。
func NewMonitorEngineAudience(dir *bizsystem.DirectoryUsecase, admins *bizsystem.AdminDirectory, c *conf.Monitor) bizmonitor.EngineAudience {
	var roles []string
	for _, code := range c.GetEngineNotifyRoles() {
		if code = strings.TrimSpace(code); code != "" && !slices.Contains(roles, code) {
			roles = append(roles, code)
		}
	}
	return monitorEngineAudience{dir: dir, admins: admins, roles: roles}
}

// UserIDs implements bizmonitor.EngineAudience：配置了角色就只按角色取（哪怕角色下暂时没有可用成员，
// 也不回退——显式配置优先）；没有配置才回退到超级管理员。
func (m monitorEngineAudience) UserIDs(ctx context.Context) ([]string, error) {
	if len(m.roles) == 0 {
		return m.admins.AdminUserIDs(ctx)
	}
	return m.dir.UserIDsByRoles(ctx, m.roles)
}

type monitorCalendarSource struct {
	calendar *bizworkflow.CalendarUsecase
}

// NewMonitorCalendarSource 构造监控域的工作日历来源。
func NewMonitorCalendarSource(calendar *bizworkflow.CalendarUsecase) bizmonitor.CalendarSource {
	return monitorCalendarSource{calendar: calendar}
}

// WorkCalendar implements bizmonitor.CalendarSource：流程域的日历配置逐字段搬到契约结构（两边的 json 键
// 相同）。配置通不过流程域自己的校验（尚未配置）时 ok 为 false。
func (m monitorCalendarSource) WorkCalendar(ctx context.Context) (mc.CalendarSnapshot, bool, error) {
	c, err := m.calendar.Get(ctx)
	if err != nil {
		return mc.CalendarSnapshot{}, false, err
	}
	if _, err := bizworkflow.NewCalendar(c); err != nil {
		return mc.CalendarSnapshot{}, false, nil
	}
	// 空列表写成 []（不是 null）：快照的内容只在日历真的变了才不同。
	snap := mc.CalendarSnapshot{
		Timezone: c.Timezone, Weekdays: append([]int32{}, c.Weekdays...), Holidays: append([]string{}, c.Holidays...),
		Workdays: append([]string{}, c.Workdays...), Segments: make([]mc.CalendarSegment, 0, len(c.Segments)),
	}
	for _, seg := range c.Segments {
		snap.Segments = append(snap.Segments, mc.CalendarSegment{Start: seg.Start, End: seg.End})
	}
	return snap, true, nil
}
