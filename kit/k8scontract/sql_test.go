package k8scontract

import (
	"fmt"
	"testing"
)

func TestSQLFragmentsMatchConstants(t *testing.T) {
	t.Parallel()
	if want := fmt.Sprintf("%d, %d", ChangeKindOp, ChangeKindNamespace); SQLChangeKindsExecutable != want {
		t.Fatalf("SQLChangeKindsExecutable = %q, want %q", SQLChangeKindsExecutable, want)
	}
}
