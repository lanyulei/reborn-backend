package jobcontract

import (
	"fmt"
	"strconv"
	"strings"
	"testing"
)

// SQL 片段必须与状态常量一致（改常量不改片段、或反过来，都在这里被发现）。
func TestSQLFragmentsMatchConstants(t *testing.T) {
	t.Parallel()
	if want := fmt.Sprintf("%d, %d, %d", StatusQueued, StatusRunning, StatusPending); SQLActiveStatuses != want {
		t.Fatalf("SQLActiveStatuses = %q, want %q", SQLActiveStatuses, want)
	}
	// 与 Active 的口径逐值比对。
	set := map[string]bool{}
	for _, s := range strings.Split(SQLActiveStatuses, ",") {
		set[strings.TrimSpace(s)] = true
	}
	for s := StatusQueued; s <= StatusRejected; s++ {
		if set[strconv.Itoa(int(s))] != Active(s) {
			t.Fatalf("status %d: in SQLActiveStatuses = %v, Active = %v", s, set[strconv.Itoa(int(s))], Active(s))
		}
	}
	if want := fmt.Sprintf("%d, %d, %d, %d", StatusFailed, StatusPartial, StatusTimeout, StatusUnknown); SQLFailedStatuses != want {
		t.Fatalf("SQLFailedStatuses = %q, want %q", SQLFailedStatuses, want)
	}
	if want := fmt.Sprintf("%d, %d", HostOK, HostChanged); SQLHostOKStatuses != want {
		t.Fatalf("SQLHostOKStatuses = %q, want %q", SQLHostOKStatuses, want)
	}
}
