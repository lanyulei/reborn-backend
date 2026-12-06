package biz

import "testing"

func TestRequestID(t *testing.T) {
	id := "01a24a9f-5ae6-78dd-b538-b28012b4c277"
	if got := requestID("run", id, "deploy"); got != "run:"+id+":deploy" {
		t.Fatalf("short tail must stay literal, got %s", got)
	}
	long := requestID("train", id, "01a2490d-3458-7db3-bdba-0ea363431151")
	if len(long) > maxRequestIDLen {
		t.Fatalf("len=%d > %d: %s", len(long), maxRequestIDLen, long)
	}
	if long != requestID("train", id, "01a2490d-3458-7db3-bdba-0ea363431151") {
		t.Fatal("must be deterministic")
	}
	if long == requestID("train", id, "01a2490d-3458-7db3-bdba-0ea363431152") {
		t.Fatal("different tails must not collide")
	}
}
