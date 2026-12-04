package kitconf

import (
	"time"

	"google.golang.org/protobuf/types/known/durationpb"
)

// Dur 取配置里的时长：未设置或非正值取缺省 def。
func Dur(d *durationpb.Duration, def time.Duration) time.Duration {
	if d == nil || d.AsDuration() <= 0 {
		return def
	}
	return d.AsDuration()
}

// Num 取配置里的数量：非正值取缺省 def。
func Num[T ~int | ~int32 | ~int64](v T, def int) int {
	if v <= 0 {
		return def
	}
	return int(v)
}

// Retention 取配置里的保留期。与 Dur 不同，保留期里「0 = 不删除」是有意义的取值，所以要区分
// 「没配」与「配了 0」：未设置返回 (0, false)，调用方取自己的缺省；显式设置返回 (值, true)，
// 其中 0（负值也按 0 算）表示不删除 / 永久保留。全部服务的保留期类配置只用这一种写法。
func Retention(d *durationpb.Duration) (keep time.Duration, set bool) {
	if d == nil {
		return 0, false
	}
	return max(d.AsDuration(), 0), true
}

// RetentionOr 同 Retention，未设置时取缺省 def（显式 0 仍是 0 = 不删除）。
func RetentionOr(d *durationpb.Duration, def time.Duration) time.Duration {
	if keep, set := Retention(d); set {
		return keep
	}
	return def
}
