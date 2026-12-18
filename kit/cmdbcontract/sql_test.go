package cmdbcontract

import (
	"fmt"
	"testing"
)

func TestSQLFragmentsMatchConstants(t *testing.T) {
	t.Parallel()
	for name, got := range map[string]struct{ got, want string }{
		"SQLTaskActive":   {SQLTaskActive, fmt.Sprintf("'%s', '%s'", TaskPending, TaskRunning)},
		"SQLTaskFinished": {SQLTaskFinished, fmt.Sprintf("'%s', '%s'", TaskSucceeded, TaskFailed)},
		"SQLRunFinished":  {SQLRunFinished, fmt.Sprintf("'%s', '%s'", RunSucceeded, RunFailed)},
		"SQLCIRetired":    {SQLCIRetired, fmt.Sprintf("'%s'", CIStatusRetired)},
	} {
		if got.got != got.want {
			t.Errorf("%s = %q, want %q", name, got.got, got.want)
		}
	}
}
