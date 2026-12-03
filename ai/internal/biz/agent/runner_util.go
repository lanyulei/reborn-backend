package biz

import (
	"math"
	"strconv"
	"strings"
	"time"
)

// ---- 参数小工具 ----

// i32 把 int 收窄到 int32（溢出取边界）。
func i32(n int) int32 {
	if n > math.MaxInt32 {
		return math.MaxInt32
	}
	if n < math.MinInt32 {
		return math.MinInt32
	}
	return int32(n) // #nosec G115 -- 已夹在 int32 范围内
}

func str(v any) string {
	s, _ := v.(string)
	return s
}

func firstAny(m map[string]any, keys ...string) any {
	for _, k := range keys {
		if v, ok := m[k]; ok {
			return v
		}
	}
	return nil
}

func firstStr(m map[string]any, keys ...string) string { return str(firstAny(m, keys...)) }

func clampInt(v any, lo, hi int) int {
	n := 0
	switch t := v.(type) {
	case float64:
		n = int(t)
	case int:
		n = t
	case string:
		n, _ = strconv.Atoi(strings.TrimSpace(t))
	}
	if n < lo {
		return lo
	}
	if n > hi {
		return hi
	}
	return n
}

func strList(v any, limit int) []string {
	out := []string{}
	items, ok := v.([]any)
	if !ok {
		return out
	}
	for _, it := range items {
		if s, ok := it.(string); ok && strings.TrimSpace(s) != "" {
			out = append(out, clip(strings.TrimSpace(s), 2000))
		}
		if len(out) >= limit {
			break
		}
	}
	return out
}

func parseTime(v any) time.Time {
	s, _ := v.(string)
	if s == "" {
		return time.Time{}
	}
	for _, layout := range []string{time.RFC3339Nano, time.RFC3339, "2006-01-02 15:04:05", "2006-01-02T15:04:05"} {
		if t, err := time.Parse(layout, s); err == nil {
			return t
		}
	}
	return time.Time{}
}
