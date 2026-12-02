package biz

import (
	"context"
	"errors"
	"time"

	bizincident "github.com/lanyulei/reborn/backend/core/internal/biz/incident"
	bizoncall "github.com/lanyulei/reborn/backend/core/internal/biz/oncall"

	kerrors "github.com/go-kratos/kratos/v3/errors"
)

// ---------------------------------------------------------------------------
// oncall
// ---------------------------------------------------------------------------

// incidentOncallActor 以系统身份读值班域的只读列表（分组成员、值班表）。
var incidentOncallActor = bizoncall.Actor{IsAdmin: true}

type incidentDuty struct {
	duty      *bizoncall.DutyUsecase
	schedules *bizoncall.ScheduleUsecase
}

// NewIncidentDuty 构造值班人适配器。
func NewIncidentDuty(duty *bizoncall.DutyUsecase, schedules *bizoncall.ScheduleUsecase) bizincident.Duty {
	return incidentDuty{duty: duty, schedules: schedules}
}

func (d incidentDuty) OnDuty(ctx context.Context, scheduleID string, at time.Time) ([]string, error) {
	return d.duty.OnDuty(ctx, scheduleID, at)
}

func (d incidentDuty) OnDutyByRole(ctx context.Context, scheduleID string) (primary, backup []string, err error) {
	duties, err := d.schedules.Current(ctx, "", scheduleID)
	if err != nil {
		return nil, nil, err
	}
	for _, du := range duties {
		if du.Primary != nil && du.Primary.UserID != "" {
			primary = append(primary, du.Primary.UserID)
		}
		if du.Backup != nil && du.Backup.UserID != "" {
			backup = append(backup, du.Backup.UserID)
		}
	}
	return primary, backup, nil
}

type incidentOncallGroups struct {
	groups *bizoncall.GroupUsecase
}

// NewIncidentOncallGroups 构造值班分组管理员适配器。
func NewIncidentOncallGroups(groups *bizoncall.GroupUsecase) bizincident.OncallGroups {
	return incidentOncallGroups{groups: groups}
}

func (g incidentOncallGroups) AdminIDs(ctx context.Context, groupID string) ([]string, error) {
	members, err := g.groups.ListMembers(ctx, incidentOncallActor, groupID)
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

type incidentSchedules struct {
	schedules *bizoncall.ScheduleUsecase
}

// NewIncidentSchedules 构造值班表候选与名称适配器。
func NewIncidentSchedules(schedules *bizoncall.ScheduleUsecase) bizincident.Schedules {
	return incidentSchedules{schedules: schedules}
}

func (s incidentSchedules) Schedules(ctx context.Context) ([]bizincident.Named, error) {
	all, err := s.schedules.List(ctx, "")
	if err != nil {
		return nil, err
	}
	out := make([]bizincident.Named, 0, len(all))
	for _, sc := range all {
		if sc.Status == bizoncall.StatusEnabled {
			name := sc.Name
			if sc.GroupName != "" {
				name = sc.GroupName + " / " + sc.Name
			}
			out = append(out, bizincident.Named{ID: sc.ID, Name: name})
		}
		if len(out) >= 500 {
			break
		}
	}
	return out, nil
}

func (s incidentSchedules) ScheduleNames(ctx context.Context, ids []string) (map[string]string, error) {
	out := make(map[string]string, len(ids))
	for _, id := range ids {
		if id == "" {
			continue
		}
		sc, err := s.schedules.Get(ctx, id)
		if errors.Is(err, bizoncall.ErrScheduleNotFound) {
			continue
		}
		if err != nil {
			return nil, err
		}
		if sc.Status == bizoncall.StatusEnabled {
			out[id] = sc.Name
		}
	}
	return out, nil
}
