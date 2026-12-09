package biz

import (
	"slices"
	"testing"

	jc "github.com/lanyulei/reborn/backend/kit/jobcontract"
)

// 持续交付提交的执行在 TriggerRef 里放的是幂等键而不是对象 ID：不能进入按 uuid 查名称的清单。
func TestTriggerSourceRefsSkipsNonUUID(t *testing.T) {
	const scheduleID, triggerID = "11111111-1111-4111-8111-111111111111", "22222222-2222-4222-8222-222222222222"
	schedules, triggers := triggerSourceRefs([]*Execution{
		{Trigger: jc.TriggerManual},
		{Trigger: jc.TriggerSchedule, TriggerRef: scheduleID},
		{Trigger: jc.TriggerWorkflow, TriggerRef: triggerID},
		{Trigger: jc.TriggerAlert, TriggerRef: triggerID},
		{Trigger: jc.TriggerCICD, TriggerRef: "release:33333333-3333-4333-8333-333333333333:0"},
	})
	if !slices.Equal(schedules, []string{scheduleID}) {
		t.Fatalf("schedules = %v", schedules)
	}
	if !slices.Equal(triggers, []string{triggerID, triggerID}) {
		t.Fatalf("triggers = %v", triggers)
	}
}
