package biz

import (
	"context"
	"strings"
	"testing"
)

// 构造函数在启动时就报出缺失的必填依赖（kit/deps.Require），而不是等到用到那一步才空指针。
func TestConstructorsReportMissingDeps(t *testing.T) {
	t.Parallel()
	_, err := NewIncidentUsecase(&CoreDeps{Txm: fakeTxm{}}, &IntegrationDeps{}, nil)
	if err == nil || !strings.Contains(err.Error(), "Incidents") || strings.Contains(err.Error(), "Txm") {
		t.Fatalf("NewIncidentUsecase(partial core deps) error = %v, want the missing ones listed", err)
	}
	if _, err := NewIncidentUsecase(fullCoreDeps(), &IntegrationDeps{Alerts: &stubAlerts{}}, nil); err == nil || !strings.Contains(err.Error(), "CMDB") || strings.Contains(err.Error(), "Alerts") {
		t.Fatalf("NewIncidentUsecase(partial integration deps) error = %v", err)
	}
	if _, err := NewStatsUsecase(fullCoreDeps(), &ReviewDeps{}, nil); err == nil || !strings.Contains(err.Error(), "Stats") {
		t.Fatalf("NewStatsUsecase(no review deps) error = %v", err)
	}
	if _, err := NewWebhookUsecase(nil, nil); err == nil || !strings.Contains(err.Error(), "CoreDeps") {
		t.Fatalf("NewWebhookUsecase(nil deps) error = %v", err)
	}
	// AI 是可选的：不填也能装配。
	if _, err := NewIncidentUsecase(fullCoreDeps(), fullIntegrationDeps(), NewSettingsUsecase(fakeSettingRepo{})); err != nil {
		t.Fatalf("NewIncidentUsecase(full deps without AI) error = %v", err)
	}
}

// 只为「非 nil」而存在的桩（内嵌接口，调用即 panic）。
type (
	stubChanges    struct{ ChangeRefRepo }
	stubCandidateR struct{ CandidateRepo }
	stubBusinesses struct{ BusinessRepo }
	stubUpdates    struct{ UpdateRepo }
	stubSources    struct{ SourceRepo }
	stubSender     struct{ WebhookSender }
	stubMatchers   struct{ MatcherCompiler }
	stubCMDB       struct{ CMDB }
	stubFiles      struct{ Files }
	stubDuty       struct{ Duty }
	stubGroups     struct{ OncallGroups }
	stubLeaders    struct{ DeptLeaders }
	stubSchedules  struct{ sched Schedules }
)

// fullCoreDeps 全部必填项都给上的 CoreDeps。
func fullCoreDeps() *CoreDeps {
	return &CoreDeps{
		Txm: fakeTxm{}, Incidents: fakeIncidents{}, Writer: fakeWriter{}, Members: fakeMembers{}, Events: fakeEvents{}, Links: fakeLinks{},
		Changes: stubChanges{}, Candidates: stubCandidateR{}, Cursor: &fakeCursor{}, Rules: fakeRules{}, Businesses: stubBusinesses{},
		Playbooks: fakePlaybooks{}, Proposals: &fakeProposals{}, Updates: stubUpdates{}, Sources: stubSources{}, Actions: &claimActions{},
		Webhooks: fakeWebhookRepo{}, Outbox: &fakeOutbox{}, Notify: &fakeNotify{}, Dir: fakeDirectory{}, Admins: fakeAdmins{}, Perms: &fakePerms{},
		Cipher: plainCipher{}, Sender: stubSender{}, Logger: testLogger(),
	}
}

// fullIntegrationDeps 全部必填项都给上的 IntegrationDeps（AI 留空）。
func fullIntegrationDeps() *IntegrationDeps {
	return &IntegrationDeps{
		Alerts: &stubAlerts{}, Matchers: stubMatchers{}, CMDB: stubCMDB{}, ChangeSources: ChangeSources{}, Tickets: &stubTickets{},
		Flows: fakeFlows{}, Jobs: &fakeJobs{}, Files: stubFiles{}, Workdays: fakeWorkdays{}, Duty: stubDuty{}, Groups: stubGroups{},
		Leaders: stubLeaders{}, Schedules: stubSchedules{},
	}
}

func (s stubSchedules) Schedules(ctx context.Context) ([]Named, error) { return s.sched.Schedules(ctx) }

func (s stubSchedules) ScheduleNames(ctx context.Context, ids []string) (map[string]string, error) {
	return s.sched.ScheduleNames(ctx, ids)
}
