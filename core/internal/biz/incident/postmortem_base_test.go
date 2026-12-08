package biz

import (
	"testing"
	"time"
)

// 保存复盘的并发前置条件：按微秒比较；Unix 零点 / 零值表示「基于空稿」，只在还没有记录时成立。
func TestPostmortemUnchanged(t *testing.T) {
	t.Parallel()
	at := time.Date(2026, 12, 6, 10, 0, 0, 123456000, time.UTC)
	cases := []struct {
		name      string
		cur, base time.Time
		want      bool
	}{
		{"same", at, at, true},
		{"same up to microsecond", at, at.Add(789 * time.Nanosecond), true},
		{"changed", at.Add(time.Second), at, false},
		{"empty base, no record", time.Time{}, time.Unix(0, 0), true},
		{"empty base, record exists", at, time.Unix(0, 0), false},
		{"base given, no record", time.Time{}, at, false},
	}
	for _, c := range cases {
		if got := postmortemUnchanged(c.cur, c.base); got != c.want {
			t.Errorf("%s: postmortemUnchanged = %v, want %v", c.name, got, c.want)
		}
	}
}
