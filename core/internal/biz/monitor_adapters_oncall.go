package biz

import (
	"context"
	"slices"
	"strings"
	"time"

	oncallv1 "github.com/lanyulei/reborn/backend/core/api/oncall/v1"

	kerrors "github.com/go-kratos/kratos/v3/errors"

	bizmonitor "github.com/lanyulei/reborn/backend/core/internal/biz/monitor"
	bizoncall "github.com/lanyulei/reborn/backend/core/internal/biz/oncall"
	bizsystem "github.com/lanyulei/reborn/backend/core/internal/biz/system"
)

// ---------------------------------------------------------------------------
// 值班
// ---------------------------------------------------------------------------

// monitorOncallActor 以系统身份读值班域的只读列表（分组名称、成员）：这些是监控域自己的候选项 / 通知对象
// 解析，对外只披露最小信息，访问控制在监控域的接口上。
var monitorOncallActor = bizoncall.Actor{IsAdmin: true}

type monitorOncallGroups struct {
	groups *bizoncall.GroupUsecase
}

// NewMonitorOncallGroups 构造监控域的值班分组适配器。
func NewMonitorOncallGroups(groups *bizoncall.GroupUsecase) bizmonitor.OncallGroups {
	return monitorOncallGroups{groups: groups}
}

// Groups implements bizmonitor.OncallGroups.
func (m monitorOncallGroups) Groups(ctx context.Context) ([]bizmonitor.OncallGroup, error) {
	groups, err := monitorPages(func(page, pageSize int64) ([]*bizoncall.Group, int64, error) {
		return m.groups.List(ctx, monitorOncallActor, "", false, page, pageSize)
	})
	if err != nil {
		return nil, err
	}
	out := make([]bizmonitor.OncallGroup, 0, len(groups))
	for _, g := range groups {
		out = append(out, bizmonitor.OncallGroup{ID: g.ID, Name: g.Name})
	}
	slices.SortStableFunc(out, func(a, b bizmonitor.OncallGroup) int { return strings.Compare(a.Name, b.Name) })
	return out, nil
}

// AdminIDs implements bizmonitor.OncallGroups.
func (m monitorOncallGroups) AdminIDs(ctx context.Context, groupID string) ([]string, error) {
	members, err := m.groups.ListMembers(ctx, monitorOncallActor, groupID)
	if kerrors.Is(err, bizoncall.ErrGroupNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var out []string
	for _, mb := range members {
		if mb.Role == bizoncall.MemberRoleAdmin && mb.Available {
			out = append(out, mb.UserID)
		}
	}
	return out, nil
}

type monitorDutyRoster struct {
	schedules *bizoncall.ScheduleUsecase
}

// NewMonitorDutyRoster 构造监控域的主 / 备值班人适配器。
func NewMonitorDutyRoster(schedules *bizoncall.ScheduleUsecase) bizmonitor.DutyRoster {
	return monitorDutyRoster{schedules: schedules}
}

// OnDutyByRole implements bizmonitor.DutyRoster：值班域的「此刻值班人」只含启用的值班表。
func (m monitorDutyRoster) OnDutyByRole(ctx context.Context, scheduleID string) (primary, backup []string, err error) {
	duties, err := m.schedules.Current(ctx, "", scheduleID)
	if err != nil {
		return nil, nil, err
	}
	for _, d := range duties {
		if d.Primary != nil && d.Primary.UserID != "" {
			primary = append(primary, d.Primary.UserID)
		}
		if d.Backup != nil && d.Backup.UserID != "" {
			backup = append(backup, d.Backup.UserID)
		}
	}
	return primary, backup, nil
}

type monitorShifts struct {
	schedules *bizoncall.ScheduleUsecase
}

// NewMonitorShifts 构造监控域的班次适配器。
func NewMonitorShifts(schedules *bizoncall.ScheduleUsecase) bizmonitor.Shifts {
	return monitorShifts{schedules: schedules}
}

// Shifts implements bizmonitor.Shifts.
func (m monitorShifts) Shifts(ctx context.Context, scheduleID string, from, to time.Time, limit int) ([]bizmonitor.ShiftSlot, bool, error) {
	if _, err := m.schedules.Get(ctx, scheduleID); err != nil {
		if kerrors.Is(err, bizoncall.ErrScheduleNotFound) {
			return nil, false, nil
		}
		return nil, false, err
	}
	shifts, _, err := m.schedules.ListShifts(ctx, bizoncall.ShiftQuery{From: from, To: to, ScheduleID: scheduleID})
	if err != nil {
		return nil, false, err
	}
	if len(shifts) > limit {
		// 班次超过一次能统计的上限：明确报错而不是只返回前 limit 个——窗口后段的班次会看起来像「没有排班」。
		return nil, true, bizmonitor.Detail(bizmonitor.ErrTimeRangeInvalid, "more than %d shifts in the time range, please narrow it down", limit)
	}
	out := make([]bizmonitor.ShiftSlot, 0, len(shifts))
	for _, sh := range shifts {
		out = append(out, bizmonitor.ShiftSlot{UserID: sh.UserID, UserName: sh.UserName, Role: sh.Role, Start: sh.Start, End: sh.End})
	}
	return out, true, nil
}

type monitorOncallAccess struct {
	authz *bizsystem.AuthzUsecase
}

// NewMonitorOncallAccess 构造监控域对值班日历的接口权限判定器。
func NewMonitorOncallAccess(authz *bizsystem.AuthzUsecase) bizmonitor.OncallAccess {
	return monitorOncallAccess{authz: authz}
}

// CanViewOncallCalendar implements bizmonitor.OncallAccess：持有「查询值班班次」接口权限。
func (m monitorOncallAccess) CanViewOncallCalendar(ctx context.Context, userID string) (bool, error) {
	return m.authz.Allowed(ctx, userID, bizsystem.OperationCode(oncallv1.OperationOncallScheduleServiceListShifts))
}
