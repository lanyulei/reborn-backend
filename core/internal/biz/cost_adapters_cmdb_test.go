package biz

import (
	"testing"
	"time"
)

// 资源属性里的到期时间：采集器写 RFC3339；人工录入的只有日期或不带时区时按北京时间解释；认不出来当作没有。
func TestParseAttrTime(t *testing.T) {
	t.Parallel()
	cases := []struct {
		in   string
		want string // UTC 的 RFC3339；空 = 零值
	}{
		{"2027-01-31T16:00:00Z", "2027-01-31T16:00:00Z"},
		{"2027-02-01T00:00:00+08:00", "2027-01-31T16:00:00Z"},
		{"2027-02-01", "2027-01-31T16:00:00Z"},
		{"2027-02-01 08:30:00", "2027-02-01T00:30:00Z"},
		{" 2027-02-01 08:30 ", "2027-02-01T00:30:00Z"},
		{"", ""},
		{"下个月", ""},
		{"0001-01-01T00:00:00Z", ""},
	}
	for _, tc := range cases {
		got := parseAttrTime(tc.in)
		if tc.want == "" {
			if !got.IsZero() {
				t.Errorf("parseAttrTime(%q) = %v, want zero", tc.in, got)
			}
			continue
		}
		if got.UTC().Format(time.RFC3339) != tc.want {
			t.Errorf("parseAttrTime(%q) = %s, want %s", tc.in, got.UTC().Format(time.RFC3339), tc.want)
		}
	}
}
