package runner

import (
	"testing"
	"time"

	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
)

func TestShouldRetain(t *testing.T) {
	dockerExec, kubeExec := &dockerExecutor{}, &kubeExecutor{}
	failed := []cc.StepState{{No: 1, Status: cc.StepFailed}}
	passed := []cc.StepState{{No: 1, Status: cc.StepSucceeded}}
	cases := []struct {
		name      string
		retention time.Duration
		exec      executor
		outcome   string
		steps     []cc.StepState
		want      bool
	}{
		{"docker step failed", time.Hour, dockerExec, cc.OutcomeExited, failed, true},
		{"docker could not run", time.Hour, dockerExec, cc.OutcomeError, nil, true},
		{"docker succeeded", time.Hour, dockerExec, cc.OutcomeExited, passed, false},
		{"docker cancelled", time.Hour, dockerExec, cc.OutcomeCancelled, failed, false},
		{"docker timeout", time.Hour, dockerExec, cc.OutcomeTimeout, failed, false},
		{"retention disabled", 0, dockerExec, cc.OutcomeExited, failed, false},
		{"kubernetes never", time.Hour, kubeExec, cc.OutcomeExited, failed, false},
	}
	for _, tc := range cases {
		if got := shouldRetain(tc.retention, tc.exec, tc.outcome, tc.steps); got != tc.want {
			t.Errorf("%s: shouldRetain = %v, want %v", tc.name, got, tc.want)
		}
	}
}
