package kitconf

import (
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/durationpb"
)

func TestDurNum(t *testing.T) {
	t.Parallel()
	if Dur(nil, time.Second) != time.Second || Dur(durationpb.New(0), time.Second) != time.Second || Dur(durationpb.New(-time.Second), time.Second) != time.Second {
		t.Fatal("unset / non-positive durations must take the default")
	}
	if Dur(durationpb.New(3*time.Second), time.Second) != 3*time.Second {
		t.Fatal("a positive duration must be returned as is")
	}
	if Num(int32(0), 7) != 7 || Num(-1, 7) != 7 || Num(int64(5), 7) != 5 {
		t.Fatal("Num: non-positive takes the default, positive is returned as is")
	}
}

func TestRetention(t *testing.T) {
	t.Parallel()
	if keep, set := Retention(nil); keep != 0 || set {
		t.Fatalf("unset: got (%v, %v), want (0, false)", keep, set)
	}
	if keep, set := Retention(durationpb.New(0)); keep != 0 || !set {
		t.Fatalf("explicit 0 = never delete: got (%v, %v), want (0, true)", keep, set)
	}
	if keep, set := Retention(durationpb.New(-time.Hour)); keep != 0 || !set {
		t.Fatalf("negative = never delete: got (%v, %v), want (0, true)", keep, set)
	}
	if keep, set := Retention(durationpb.New(time.Hour)); keep != time.Hour || !set {
		t.Fatalf("positive: got (%v, %v), want (1h, true)", keep, set)
	}
	if RetentionOr(nil, time.Hour) != time.Hour || RetentionOr(durationpb.New(0), time.Hour) != 0 || RetentionOr(durationpb.New(time.Minute), time.Hour) != time.Minute {
		t.Fatal("RetentionOr: unset takes the default, explicit 0 stays 0")
	}
}
