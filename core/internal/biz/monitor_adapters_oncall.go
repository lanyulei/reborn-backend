package biz

import (
	"context"
	"slices"
	"strings"
	"time"

	kerrors "github.com/go-kratos/kratos/v3/errors"

	bizmonitor "github.com/lanyulei/reborn/backend/core/internal/biz/monitor"
	bizoncall "github.com/lanyulei/reborn/backend/core/internal/biz/oncall"
)

// ---------------------------------------------------------------------------
// 值班：DutyRoster / Schedules 由 OncallPort 直接满足（wire.Bind）；分组清单与班次的展示模型不同
// ---------------------------------------------------------------------------

type monitorOncallGroups struct {
	*OncallPort
}

// NewMonitorOncallGroups 构造监控域的值班分组适配器（AdminIDs 来自端口）。
func NewMonitorOncallGroups(port *OncallPort) bizmonitor.OncallGroups {
	return monitorOncallGroups{OncallPort: port}
}

// Groups implements bizmonitor.OncallGroups：全部分组，按名称排序。
func (m monitorOncallGroups) Groups(ctx context.Context) ([]bizmonitor.OncallGroup, error) {
	groups, err := m.AllGroups(ctx)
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
