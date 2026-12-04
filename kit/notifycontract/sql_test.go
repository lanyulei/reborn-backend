package notifycontract

import (
	"fmt"
	"testing"
)

func TestSQLFragmentsMatchConstants(t *testing.T) {
	t.Parallel()
	if want := fmt.Sprintf("%d, %d", DispatchPending, DispatchFailed); SQLDispatchClaimable != want {
		t.Fatalf("SQLDispatchClaimable = %q, want %q", SQLDispatchClaimable, want)
	}
}
