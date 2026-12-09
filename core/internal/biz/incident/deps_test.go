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
	// 以指针传入的其它用例（settings / inc / proposals / postmortems）同样是必填：缺了在用到那一步会空指针。
	settings := NewSettingsUsecase(fakeSettingRepo{})
	inc, err := NewIncidentUsecase(fullCoreDeps(), fullIntegrationDeps(), settings)
	if err != nil {
		t.Fatalf("NewIncidentUsecase(full deps) error = %v", err)
	}
	proposals, err := NewProposalUsecase(fullCoreDeps(), fullIntegrationDeps(), inc, settings)
	if err != nil {
		t.Fatalf("NewProposalUsecase(full deps) error = %v", err)
	}
	review := &ReviewDeps{Postmortems: stubPostmortems{}, Items: stubItemsR{}, Shares: stubShares{}, Stats: stubStats{}}
	postmortems, err := NewPostmortemUsecase(fullCoreDeps(), fullIntegrationDeps(), review, inc, settings)
	if err != nil {
		t.Fatalf("NewPostmortemUsecase(full deps) error = %v", err)
	}
	for name, tc := range map[string]struct {
		construct func() error
		want      []string
	}{
		"incident/settings":   {func() error { _, err := NewIncidentUsecase(fullCoreDeps(), fullIntegrationDeps(), nil); return err }, []string{"SettingsUsecase"}},
		"webhook/inc":         {func() error { _, err := NewWebhookUsecase(fullCoreDeps(), nil); return err }, []string{"IncidentUsecase"}},
		"action/inc+proposal": {func() error { _, err := NewActionUsecase(fullCoreDeps(), fullIntegrationDeps(), nil, nil); return err }, []string{"IncidentUsecase", "ProposalUsecase"}},
		"correlator/settings": {func() error {
			_, err := NewCorrelatorUsecase(fullCoreDeps(), fullIntegrationDeps(), inc, nil)
			return err
		}, []string{"SettingsUsecase"}},
		"inspector/all": {func() error { _, err := NewInspectorUsecase(fullCoreDeps(), nil, nil, nil, nil); return err }, []string{"IncidentUsecase", "ProposalUsecase", "PostmortemUsecase", "SettingsUsecase"}},
		"proposal/inc": {func() error {
			_, err := NewProposalUsecase(fullCoreDeps(), fullIntegrationDeps(), nil, settings)
			return err
		}, []string{"IncidentUsecase"}},
		"open/settings": {func() error { _, err := NewOpenUsecase(fullCoreDeps(), fullIntegrationDeps(), inc, nil); return err }, []string{"SettingsUsecase"}},
		"postmortem/inc": {func() error {
			_, err := NewPostmortemUsecase(fullCoreDeps(), fullIntegrationDeps(), review, nil, settings)
			return err
		}, []string{"IncidentUsecase"}},
		"stats/settings": {func() error { _, err := NewStatsUsecase(fullCoreDeps(), review, nil); return err }, []string{"SettingsUsecase"}},
		"update/settings": {func() error {
			_, err := NewUpdateUsecase(fullCoreDeps(), fullIntegrationDeps(), review, inc, nil)
			return err
		}, []string{"SettingsUsecase"}},
	} {
		err := tc.construct()
		if err == nil {
			t.Fatalf("%s: constructor with nil pointer deps returned no error", name)
		}
		for _, want := range tc.want {
			if !strings.Contains(err.Error(), want) {
				t.Fatalf("%s: error = %v, want it to list %s", name, err, want)
			}
		}
	}
	// 全部给上即装配成功。
	if _, err := NewInspectorUsecase(fullCoreDeps(), inc, proposals, postmortems, settings); err != nil {
		t.Fatalf("NewInspectorUsecase(full deps) error = %v", err)
	}
	if _, err := NewActionUsecase(fullCoreDeps(), fullIntegrationDeps(), inc, proposals); err != nil {
		t.Fatalf("NewActionUsecase(full deps) error = %v", err)
	}
	if _, err := NewWebhookUsecase(fullCoreDeps(), inc); err != nil {
		t.Fatalf("NewWebhookUsecase(full deps) error = %v", err)
	}
	// AI 是可选的：不填也能装配。
	if _, err := NewIncidentUsecase(fullCoreDeps(), fullIntegrationDeps(), NewSettingsUsecase(fakeSettingRepo{})); err != nil {
		t.Fatalf("NewIncidentUsecase(full deps without AI) error = %v", err)
	}
}

// 只为「非 nil」而存在的桩（内嵌接口，调用即 panic）。
type (
	stubChanges     struct{ ChangeRefRepo }
	stubCandidateR  struct{ CandidateRepo }
	stubBusinesses  struct{ BusinessRepo }
	stubUpdates     struct{ UpdateRepo }
	stubSources     struct{ SourceRepo }
	stubSender      struct{ WebhookSender }
	stubMatchers    struct{ MatcherCompiler }
	stubCMDB        struct{ CMDB }
	stubFiles       struct{ Files }
	stubDuty        struct{ Duty }
	stubGroups      struct{ OncallGroups }
	stubLeaders     struct{ DeptLeaders }
	stubSchedules   struct{ sched Schedules }
	stubPostmortems struct{ PostmortemRepo }
	stubItemsR      struct{ ActionItemRepo }
	stubShares      struct{ ShareRepo }
	stubStats       struct{ StatsRepo }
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

// 详情链接要落在前端路由 /incident/detail/:id 上（通知、Webhook、开放接口、工单描述都用它）。
func TestSiteURLIncidentURL(t *testing.T) {
	t.Parallel()
	if got := SiteURL("https://ops.example.com").IncidentURL("abc"); got != "https://ops.example.com/incident/detail/abc" {
		t.Fatalf("IncidentURL() = %s", got)
	}
	if got := SiteURL("").IncidentURL("abc"); got != "/incident/detail/abc" {
		t.Fatalf("IncidentURL(no site) = %s", got)
	}
}
