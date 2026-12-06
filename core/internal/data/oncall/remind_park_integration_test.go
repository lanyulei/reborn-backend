//go:build integration

package data

import (
	"context"
	"testing"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/oncall"
)

// 上班提醒的失败状态入表：ParkReminder 记次数、把下次可领取时间推到将来，暂缓中的班次不再被领取；达到上限即把到点的
// 提醒位标为已发、次数清零。
func TestIntegration_ParkReminder(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	g := e.group(t, uA, uB)
	cfg := dailyConfig(time.Now().UTC().Truncate(time.Second).Add(-24*time.Hour+30*time.Minute), uA, uB)
	cfg.BackupEnabled = false
	if _, err := e.schedules.Create(ctx, e.admin, g.ID, cfg); err != nil {
		t.Fatalf("create schedule: %v", err)
	}
	listDue := func() []*biz.DueReminder {
		t.Helper()
		var due []*biz.DueReminder
		err := e.store.WithinTx(ctx, func(tx biz.Tx) error {
			var err error
			due, err = tx.ListDueReminders(ctx, time.Now(), 10, nil)
			return err
		})
		if err != nil {
			t.Fatalf("list due reminders: %v", err)
		}
		return due
	}
	due := listDue()
	if len(due) == 0 {
		t.Fatal("expected at least one shift with a due reminder")
	}
	shiftID := due[0].Shift.ID
	// 放弃时写入的提醒位：这张值班表配置的全部提醒（否则没到点的那一位到点后还会被领取——那是正常行为）。
	fullMask := int32(1)<<len(due[0].RemindMinutes) - 1
	claimed := func() bool {
		t.Helper()
		for _, d := range listDue() {
			if d.Shift.ID == shiftID {
				return true
			}
		}
		return false
	}
	state := func() (attempts int32, parked bool, mask int32) {
		t.Helper()
		if err := e.pool.QueryRow(ctx, "SELECT remind_attempts, COALESCE(remind_next_time > now() + interval '4 minutes', false), reminded_mask FROM oncall_shift WHERE id = $1", shiftID).
			Scan(&attempts, &parked, &mask); err != nil {
			t.Fatal(err)
		}
		return attempts, parked, mask
	}

	var nextNull bool
	if dropped, err := e.shiftRepo.ParkReminder(ctx, shiftID, fullMask, 5*time.Minute, 2); err != nil || dropped {
		t.Fatalf("ParkReminder(#1) = %v, %v; want parked", dropped, err)
	}
	if attempts, parked, mask := state(); attempts != 1 || !parked || mask != 0 {
		t.Fatalf("after the first failure: attempts = %d parked = %v mask = %d", attempts, parked, mask)
	}
	if claimed() {
		t.Fatal("a parked shift must not be claimed before its retry time")
	}
	// 提醒发出（SetRemindedMask）即算成功：重试状态清零——同一班次的多个提前量共用一份计数，不清零的话前一个
	// 提前量的失败会把后一个提前推到放弃上限。这里把掩码写回 0，不影响后面对放弃路径的核对。
	if err := e.store.WithinTx(ctx, func(tx biz.Tx) error { return tx.SetRemindedMask(ctx, shiftID, 0) }); err != nil {
		t.Fatalf("SetRemindedMask: %v", err)
	}
	if err := e.pool.QueryRow(ctx, "SELECT remind_next_time IS NULL FROM oncall_shift WHERE id = $1", shiftID).Scan(&nextNull); err != nil {
		t.Fatal(err)
	}
	if attempts, _, mask := state(); attempts != 0 || mask != 0 || !nextNull {
		t.Fatalf("after a successful reminder: attempts = %d mask = %d next cleared = %v; want 0 / 0 / true", attempts, mask, nextNull)
	}
	if !claimed() {
		t.Fatal("a shift whose retry state was cleared must be claimable again")
	}
	if dropped, err := e.shiftRepo.ParkReminder(ctx, shiftID, fullMask, 5*time.Minute, 2); err != nil || dropped {
		t.Fatalf("ParkReminder(after reset) = %v, %v; want parked again from a clean count", dropped, err)
	}
	if attempts, parked, _ := state(); attempts != 1 || !parked {
		t.Fatalf("after failing again: attempts = %d parked = %v; want 1 / true", attempts, parked)
	}
	if dropped, err := e.shiftRepo.ParkReminder(ctx, shiftID, fullMask, 5*time.Minute, 2); err != nil || !dropped {
		t.Fatalf("ParkReminder(#2) = %v, %v; want dropped at the limit", dropped, err)
	}
	if err := e.pool.QueryRow(ctx, "SELECT remind_next_time IS NULL FROM oncall_shift WHERE id = $1", shiftID).Scan(&nextNull); err != nil {
		t.Fatal(err)
	}
	if attempts, _, mask := state(); attempts != 0 || mask != fullMask || !nextNull {
		t.Fatalf("after giving up: attempts = %d mask = %d next cleared = %v; want 0 / %d / true", attempts, mask, nextNull, fullMask)
	}
	// 无人可领：到点的位已标为已发。
	if claimed() {
		t.Fatal("a given-up shift must not be claimed again")
	}
}
