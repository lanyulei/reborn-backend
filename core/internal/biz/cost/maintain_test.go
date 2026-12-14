package biz

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"
)

func TestNewLineRetention(t *testing.T) {
	for _, tc := range []struct {
		name string
		d    time.Duration
		ok   bool
	}{
		{"forever", 0, true},
		{"min", MinLineRetention, true},
		{"two years", 2 * 365 * 24 * time.Hour, true},
		{"negative", -time.Hour, false},
		{"too short", 30 * 24 * time.Hour, false},
	} {
		_, err := NewLineRetention(tc.d)
		if (err == nil) != tc.ok {
			t.Errorf("%s: NewLineRetention(%s) error = %v, want ok=%v", tc.name, tc.d, err, tc.ok)
		}
	}
}

// maintainBills 只实现分区维护两个方法的 BillRepo 替身。
type maintainBills struct {
	BillRepo
	ensured int
	cutoff  time.Time
	dropped int
}

func (b *maintainBills) EnsureLinePartitions(context.Context, int) error { b.ensured++; return nil }

func (b *maintainBills) DropLinesBefore(_ context.Context, cutoff time.Time) (int, error) {
	b.cutoff, b.dropped = cutoff, b.dropped+1
	return 3, nil
}

func TestMaintainUsecase_Maintain(t *testing.T) {
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	// 永久保留：只预建分区，不删。
	bills := &maintainBills{}
	uc, err := NewMaintainUsecase(MaintainDeps{Bills: bills, Retention: 0, Log: log})
	if err != nil {
		t.Fatal(err)
	}
	if n, err := uc.Maintain(context.Background()); err != nil || n != 0 || bills.ensured != 1 || bills.dropped != 0 {
		t.Fatalf("Maintain(forever) = %d, %v; ensured %d dropped %d; want 0 / ensure once / no drop", n, err, bills.ensured, bills.dropped)
	}
	// 有保留期：截止时间 = 现在 - 保留期。
	bills = &maintainBills{}
	uc, _ = NewMaintainUsecase(MaintainDeps{Bills: bills, Retention: LineRetention(MinLineRetention), Log: log})
	before := time.Now()
	n, err := uc.Maintain(context.Background())
	if err != nil || n != 3 || bills.dropped != 1 {
		t.Fatalf("Maintain(93d) = %d, %v; dropped calls %d; want 3 / 1", n, err, bills.dropped)
	}
	if want := before.Add(-MinLineRetention); bills.cutoff.Before(want) || bills.cutoff.After(want.Add(time.Minute)) {
		t.Errorf("cutoff = %s, want about %s", bills.cutoff, want)
	}
	if _, err := NewMaintainUsecase(MaintainDeps{}); err == nil {
		t.Error("NewMaintainUsecase(empty deps) should fail")
	}
}
