package biz

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"testing"
	"time"

	biznotify "github.com/lanyulei/reborn/backend/core/internal/biz/notify"
	"github.com/lanyulei/reborn/backend/kit/txrun"
)

// remindTx 只实现提醒批处理用到的事务方法；其余方法走嵌入的 nil 接口（调用即 panic，测试不会触及）。
// 领取按 data 层口径：已置位（本轮已处理）与 exclude 中的不再给；记录置位过的班次。
type remindTx struct {
	Tx
	due    []*DueReminder
	masked map[string]int32
}

func (t *remindTx) ListDueReminders(_ context.Context, _ time.Time, limit int, exclude []string) ([]*DueReminder, error) {
	var out []*DueReminder
	for _, d := range t.due {
		if len(out) >= limit {
			break
		}
		if _, done := t.masked[d.Shift.ID]; done || slices.Contains(exclude, d.Shift.ID) {
			continue
		}
		out = append(out, d)
	}
	return out, nil
}

func (t *remindTx) SetRemindedMask(_ context.Context, shiftID string, mask int32) error {
	t.masked[shiftID] = mask
	return nil
}

// remindStore 每行一个「事务」：回调出错即回滚——撤掉这一行刚置的位（与数据库一致）。
type remindStore struct{ tx *remindTx }

func (s remindStore) WithinTx(_ context.Context, fn func(tx Tx) error) error {
	before := maps.Clone(s.tx.masked)
	if err := fn(s.tx); err != nil {
		s.tx.masked = before
		return err
	}
	return nil
}

// parkedShifts 记失败次数的 ShiftRepo 桩（表里的 remind_attempts）。
type parkedShifts struct {
	ShiftRepo
	attempts map[string]int32
	masks    map[string]int32
}

func (p *parkedShifts) ParkReminder(_ context.Context, shiftID string, mask int32, _ time.Duration, maxAttempts int32) (bool, error) {
	p.attempts[shiftID]++
	p.masks[shiftID] = mask
	return p.attempts[shiftID] >= maxAttempts, nil
}

// failingWriter 对收件人含 failUser 的事件报错（模拟一行坏数据让通知校验不过）。
type failingWriter struct {
	failUser string
	written  []string
}

func (w *failingWriter) NotifyEvent(_ context.Context, _ txrun.Tx, e biznotify.Notice) (*biznotify.Event, error) {
	if slices.Contains(e.Recipients, w.failUser) {
		return nil, errors.New("bad row")
	}
	w.written = append(w.written, e.Title)
	return &biznotify.Event{ID: "ev"}, nil
}

func remindFixture(now time.Time, id, user string) *DueReminder {
	return &DueReminder{
		Shift:         &Shift{ID: id, ScheduleID: "s1", ScheduleName: "一线", GroupID: "g1", Role: RolePrimary, UserID: user, UserName: user, Start: now.Add(10 * time.Minute), End: now.Add(8 * time.Hour)},
		Timezone:      "UTC",
		RemindMinutes: []int32{15},
	}
}

// 一批提醒里一行失败：只回滚它自己，其余照常提醒并置位；失败的不置位、在表里记一次失败（带上本应置的位），
// 本轮不再领它；一行失败不让整轮报错（循环不退避）。
func TestRemindIsolatesABadRow(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 11, 18, 9, 0, 0, 0, time.UTC)
	tx := &remindTx{due: []*DueReminder{remindFixture(now, "sh-ok-1", "alice"), remindFixture(now, "sh-bad", "mallory"), remindFixture(now, "sh-ok-2", "bob")}, masked: map[string]int32{}}
	writer := &failingWriter{failUser: "mallory"}
	shifts := &parkedShifts{attempts: map[string]int32{}, masks: map[string]int32{}}
	uc := NewWorkerUsecase(remindStore{tx}, nil, nil, shifts, NewNotifier(writer), nil)
	uc.now = func() time.Time { return now }

	sent, err := uc.Remind(context.Background())
	if err != nil {
		t.Fatalf("Remind() error = %v; a single bad row must not fail the round", err)
	}
	if sent != 2 || len(writer.written) != 2 {
		t.Fatalf("sent = %d, written = %v; want the two good rows", sent, writer.written)
	}
	if tx.masked["sh-ok-1"] != 1 || tx.masked["sh-ok-2"] != 1 {
		t.Fatalf("good rows must be marked reminded: %v", tx.masked)
	}
	if _, ok := tx.masked["sh-bad"]; ok {
		t.Fatal("the failed row must not be marked (retried after the backoff)")
	}
	if shifts.attempts["sh-bad"] != 1 || shifts.masks["sh-bad"] != 1 || len(shifts.attempts) != 1 {
		t.Fatalf("failure bookkeeping = %v / %v; want one failure for sh-bad with the due bit", shifts.attempts, shifts.masks)
	}
}

// 连续失败到上限：收手报错（系统性故障，交给循环退避），失败次数都记下了，排在后面的留给下一轮。
func TestRemindStopsAfterConsecutiveFailures(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 11, 18, 9, 0, 0, 0, time.UTC)
	var due []*DueReminder
	for i := range remindMaxFailures + 1 {
		due = append(due, remindFixture(now, fmt.Sprintf("sh-bad-%d", i), "mallory"))
	}
	due = append(due, remindFixture(now, "sh-ok", "alice"))
	tx := &remindTx{due: due, masked: map[string]int32{}}
	writer := &failingWriter{failUser: "mallory"}
	shifts := &parkedShifts{attempts: map[string]int32{}, masks: map[string]int32{}}
	uc := NewWorkerUsecase(remindStore{tx}, nil, nil, shifts, NewNotifier(writer), nil)
	uc.now = func() time.Time { return now }

	sent, err := uc.Remind(context.Background())
	if err == nil || sent != 0 || len(writer.written) != 0 {
		t.Fatalf("Remind() = %d, %v; want an error after %d consecutive failures and nothing sent", sent, err, remindMaxFailures)
	}
	if len(shifts.attempts) != remindMaxFailures || len(tx.masked) != 0 {
		t.Fatalf("attempts = %v masked = %v; want exactly %d failures recorded and no row marked", shifts.attempts, tx.masked, remindMaxFailures)
	}
}
