package biz

import (
	"context"
	"slices"
	"time"

	bizincident "github.com/lanyulei/reborn/backend/core/internal/biz/incident"
	bizmonitor "github.com/lanyulei/reborn/backend/core/internal/biz/monitor"
	bizoncall "github.com/lanyulei/reborn/backend/core/internal/biz/oncall"

	kerrors "github.com/go-kratos/kratos/v3/errors"
	"github.com/google/wire"
)

// OncallPortSet 值班端口及其直接满足的窄接口。
var OncallPortSet = wire.NewSet(
	wire.Struct(new(OncallPort), "*"),
	wire.Bind(new(bizincident.Duty), new(*OncallPort)),
	wire.Bind(new(bizincident.OncallGroups), new(*OncallPort)),
	wire.Bind(new(bizmonitor.DutyRoster), new(*OncallPort)),
	wire.Bind(new(bizmonitor.Schedules), new(*OncallPort)),
)

// OncallPort 值班域对其它域的唯一端口：当前值班人、分组管理员、分组与值班表的只读清单。方法集直接满足
// incident.Duty / incident.OncallGroups / monitor.DutyRoster / monitor.Schedules（wire.Bind），返回值类型不同的
// 窄接口由嵌入它的一行适配器补齐。
type OncallPort struct {
	Duty      *bizoncall.DutyUsecase
	Schedules *bizoncall.ScheduleUsecase
	Groups    *bizoncall.GroupUsecase
}

// oncallSystemActor 以系统身份读值班域的只读列表（分组名称、成员）：这些是监控 / 故障域自己的候选项与通知对象
// 解析，对外只披露最小信息（ID、名称、成员 ID），访问控制在各消费域的接口上；值班域按 Actor 过滤的是
// 「我的分组」这类视角，这里要的是全部。
var oncallSystemActor = bizoncall.Actor{IsAdmin: true}

var (
	_ bizincident.Duty         = (*OncallPort)(nil)
	_ bizincident.OncallGroups = (*OncallPort)(nil)
	_ bizmonitor.DutyRoster    = (*OncallPort)(nil)
	_ bizmonitor.Schedules     = (*OncallPort)(nil)
)

// OnDuty 值班表在 at 时刻的值班人（主班在前、备班在后）。
func (p *OncallPort) OnDuty(ctx context.Context, scheduleID string, at time.Time) ([]string, error) {
	return p.Duty.OnDuty(ctx, scheduleID, at)
}

// OnDutyByRole 值班表此刻的主班与备班；值班表不存在、已停用或无人值班时对应的返回值为空。
func (p *OncallPort) OnDutyByRole(ctx context.Context, scheduleID string) (primary, backup []string, err error) {
	duties, err := p.Schedules.Current(ctx, "", scheduleID)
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

// AdminIDs 分组的管理员（只含可用用户）；分组不存在返回空。
func (p *OncallPort) AdminIDs(ctx context.Context, groupID string) ([]string, error) {
	members, err := p.Groups.ListMembers(ctx, oncallSystemActor, groupID)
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

// AllGroups 全部值班分组（至多 monitorListCap 个）。
func (p *OncallPort) AllGroups(ctx context.Context) ([]*bizoncall.Group, error) {
	return monitorPages(func(page, pageSize int64) ([]*bizoncall.Group, int64, error) {
		return p.Groups.List(ctx, oncallSystemActor, "", false, page, pageSize)
	})
}

// EnabledSchedules 启用的值班表（值班域的列表已按值班组、名称排序）。
func (p *OncallPort) EnabledSchedules(ctx context.Context) ([]*bizoncall.Schedule, error) {
	all, err := p.Schedules.List(ctx, "")
	if err != nil {
		return nil, err
	}
	return slices.DeleteFunc(all, func(s *bizoncall.Schedule) bool { return s.Status != bizoncall.StatusEnabled }), nil
}

// scheduleLookups 逐个读取值班表的个数上限：超过它改为一次读全部。值班域没有按 ID 批量取名称的查询，而「全部
// 值班表」会连同轮转名单一起读出来——保存规则、派发通知时通常只涉及一两张值班表，不值得把所有值班表都读一遍。
const scheduleLookups = 4

// ScheduleNames 批量取值班表名称，只含启用的（停用的不会有值班人）。
func (p *OncallPort) ScheduleNames(ctx context.Context, ids []string) (map[string]string, error) {
	out := make(map[string]string, len(ids))
	ids = slices.DeleteFunc(slices.Clone(ids), func(id string) bool { return id == "" })
	if len(ids) == 0 {
		return out, nil
	}
	if len(ids) <= scheduleLookups {
		for _, id := range ids {
			s, err := p.Schedules.Get(ctx, id)
			if kerrors.Is(err, bizoncall.ErrScheduleNotFound) {
				continue
			}
			if err != nil {
				return nil, err
			}
			if s.Status == bizoncall.StatusEnabled {
				out[id] = s.Name
			}
		}
		return out, nil
	}
	all, err := p.EnabledSchedules(ctx)
	if err != nil {
		return nil, err
	}
	for _, s := range all {
		if slices.Contains(ids, s.ID) {
			out[s.ID] = s.Name
		}
	}
	return out, nil
}
