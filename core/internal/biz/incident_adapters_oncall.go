package biz

import (
	"context"

	bizincident "github.com/lanyulei/reborn/backend/core/internal/biz/incident"
)

// ---------------------------------------------------------------------------
// oncall：Duty / OncallGroups 由 OncallPort 直接满足（wire.Bind）；只有值班表清单的展示模型不同
// ---------------------------------------------------------------------------

type incidentSchedules struct {
	*OncallPort
}

// NewIncidentSchedules 构造值班表候选与名称适配器（ScheduleNames 来自端口）。
func NewIncidentSchedules(port *OncallPort) bizincident.Schedules {
	return incidentSchedules{OncallPort: port}
}

// Schedules implements bizincident.Schedules：启用的值班表，名称带值班组，至多 500。
func (s incidentSchedules) Schedules(ctx context.Context) ([]bizincident.Named, error) {
	all, err := s.EnabledSchedules(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]bizincident.Named, 0, min(len(all), monitorListCap))
	for _, sc := range all[:min(len(all), monitorListCap)] {
		name := sc.Name
		if sc.GroupName != "" {
			name = sc.GroupName + " / " + sc.Name
		}
		out = append(out, bizincident.Named{ID: sc.ID, Name: name})
	}
	return out, nil
}
