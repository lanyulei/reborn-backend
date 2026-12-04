package data

import (
	"fmt"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/oncall"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
)

// Backlogs 值班域出队循环的积压自报：上班提醒（oncall-remind）。
type Backlogs struct {
	Sources []basedata.BacklogSource
}

// NewBacklogs 收集本域的积压自报（组合根 internal/data/backlogs 汇总）。
func NewBacklogs(s *store) Backlogs {
	return Backlogs{Sources: []basedata.BacklogSource{s.Backlog()}}
}

// Backlog 到点未发的上班提醒：与 ListDueReminders 同一口径（启用且配置了提醒的值班表、班次开始时间在宽限之后与
// 7 天之内、至少一个提醒位已到点未置上）；等待起点为最早到点的那个提醒时刻。退避中的班次也算待处理。
func (s *store) Backlog() basedata.BacklogSource {
	return basedata.Backlog{Name: "oncall-remind", SQL: fmt.Sprintf(`SELECT count(*), min(d.due_at)
	 FROM oncall_shift sh
	 JOIN oncall_schedule sc ON sc.id = sh.schedule_id AND sc.delete_time IS NULL AND sc.status = %d AND cardinality(sc.remind_minutes) > 0
	 CROSS JOIN LATERAL (
	   SELECT min(sh.start_time - r.m * interval '1 minute') AS due_at
	   FROM unnest(sc.remind_minutes) WITH ORDINALITY AS r(m, i)
	   WHERE sh.reminded_mask & (1 << (r.i - 1)::int) = 0 AND sh.start_time <= now() + r.m * interval '1 minute') d
	 WHERE sh.start_time > now() - interval '%d seconds' AND sh.start_time <= now() + interval '7 days' AND d.due_at IS NOT NULL`,
		biz.StatusEnabled, int(reminderGrace.Seconds()))}
}
