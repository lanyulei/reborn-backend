package biz

import (
	"context"
	"errors"
	"testing"
	"time"

	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
)

// 调试终端签发门槛：触发者本人、运行与作业失败、工作区仍在保留期、功能开关开启。仓储与范围用最小桩（嵌接口，只实现用到的方法）。

type debugRuns struct {
	RunRepo
	run  *Run
	jobs []*Job
}

func (r debugRuns) Get(context.Context, string) (*Run, error)    { return r.run, nil }
func (r debugRuns) Jobs(context.Context, string) ([]*Job, error) { return r.jobs, nil }

type debugRoles struct{}

func (debugRoles) EnabledRoleIDs(context.Context, string) (bool, []string, error) {
	return true, nil, nil
}

type debugSettings struct {
	SettingRepo
	s *Settings
}

func (d debugSettings) Get(context.Context) (*Settings, error) { return d.s, nil }

type debugRepoStub struct {
	DebugRepo
	created *NewDebugSession
}

func (d *debugRepoStub) Create(_ context.Context, in *NewDebugSession) error {
	d.created = in
	return nil
}

type debugPlaneStub struct{ configured bool }

func (p debugPlaneStub) Configured() bool { return p.configured }
func (debugPlaneStub) Dial(context.Context, string, string, DebugIdentity) (DebugConn, error) {
	return nil, errors.New("not used")
}

func TestDebugOpenGates(t *testing.T) {
	now := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	until := now.Add(30 * time.Minute)
	expired := now.Add(-time.Minute)
	base := func() (*Run, *Job) {
		return &Run{ID: "run", ProjectID: "p", Actor: "u1", Status: cc.RunFailed},
			&Job{ID: "job", Name: "build", Status: cc.JobFailed, RunnerID: "r1", DebugUntil: &until}
	}
	cases := []struct {
		name    string
		mutate  func(r *Run, j *Job, s *Settings, p *debugPlaneStub)
		actor   string
		wantErr error
	}{
		{name: "ok", actor: "u1"},
		{name: "not actor", actor: "u2", wantErr: ErrForbidden},
		{name: "feature off", actor: "u1", mutate: func(_ *Run, _ *Job, s *Settings, _ *debugPlaneStub) {
			s.Features = map[string]bool{cc.FeatureDebugTerminal: false}
		}, wantErr: ErrFeatureDisabled},
		{name: "plane unconfigured", actor: "u1", mutate: func(_ *Run, _ *Job, _ *Settings, p *debugPlaneStub) { p.configured = false }, wantErr: ErrDebugUnavailable},
		{name: "run not failed", actor: "u1", mutate: func(r *Run, _ *Job, _ *Settings, _ *debugPlaneStub) { r.Status = cc.RunSucceeded }, wantErr: ErrDebugUnavailable},
		{name: "job not failed", actor: "u1", mutate: func(_ *Run, j *Job, _ *Settings, _ *debugPlaneStub) { j.Status = cc.JobSkipped }, wantErr: ErrDebugUnavailable},
		{name: "retention expired", actor: "u1", mutate: func(_ *Run, j *Job, _ *Settings, _ *debugPlaneStub) { j.DebugUntil = &expired }, wantErr: ErrDebugUnavailable},
		{name: "not retained", actor: "u1", mutate: func(_ *Run, j *Job, _ *Settings, _ *debugPlaneStub) { j.DebugUntil = nil }, wantErr: ErrDebugUnavailable},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			run, job := base()
			settings := &Settings{}
			plane := &debugPlaneStub{configured: true}
			if tc.mutate != nil {
				tc.mutate(run, job, settings, plane)
			}
			repo := &debugRepoStub{}
			uc := NewDebugUsecase(DebugDeps{
				Repo: repo, Runs: debugRuns{run: run, jobs: []*Job{job}}, Settings: debugSettings{s: settings},
				Scopes: NewScopeUsecase(nil, debugRoles{}, nil, nil), Plane: plane, Clock: func() time.Time { return now },
			})
			id, ticket, err := uc.Open(context.Background(), DebugIdentity{UserID: tc.actor, Username: "n"}, "run", "build")
			if tc.wantErr != nil {
				if !errorsIs(err, tc.wantErr) {
					t.Fatalf("err = %v, want %v", err, tc.wantErr)
				}
				if repo.created != nil {
					t.Fatal("session must not be created on a rejected request")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if id == "" || len(ticket) < 32 || repo.created == nil || repo.created.RunnerID != "r1" || repo.created.JobID != "job" || repo.created.TicketTTL != cc.DebugTicketTTL {
				t.Fatalf("unexpected session: id=%q ticket=%d created=%+v", id, len(ticket), repo.created)
			}
			if string(repo.created.TicketHash) != string(cc.HashDebugTicket(ticket)) {
				t.Fatal("stored hash must be the hash of the returned ticket")
			}
		})
	}
	// 作业名不存在 → 作业不存在。
	run, job := base()
	uc := NewDebugUsecase(DebugDeps{
		Repo: &debugRepoStub{}, Runs: debugRuns{run: run, jobs: []*Job{job}}, Settings: debugSettings{s: &Settings{}},
		Scopes: NewScopeUsecase(nil, debugRoles{}, nil, nil), Plane: &debugPlaneStub{configured: true}, Clock: func() time.Time { return now },
	})
	if _, _, err := uc.Open(context.Background(), DebugIdentity{UserID: "u1"}, "run", "nope"); !errorsIs(err, ErrJobNotFound) {
		t.Fatalf("unknown job: err = %v", err)
	}
}
