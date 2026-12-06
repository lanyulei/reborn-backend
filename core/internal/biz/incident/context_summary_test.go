package biz

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"
)

// systemCtxIncidents 故障读仓储：Get 返回固定故障，相似检索为空。
type systemCtxIncidents struct {
	IncidentReader
	inc *Incident
}

func (r systemCtxIncidents) Get(context.Context, string) (*Incident, error) { return r.inc, nil }
func (systemCtxIncidents) Search(context.Context, string, string, int) ([]*Incident, []float32, error) {
	return nil, nil, nil
}

type emptyChanges struct{ ChangeRefRepo }

func (emptyChanges) List(context.Context, string) ([]*ChangeRef, error) { return nil, nil }

type emptyUpdates struct{ UpdateRepo }

func (emptyUpdates) List(context.Context, string, int) ([]*Update, error) { return nil, nil }

type enabledPlaybooks struct{ fakePlaybooks }

func (enabledPlaybooks) ListEnabled(context.Context) ([]*Playbook, error) { return nil, nil }

// strictAdmins 模拟真实的 system 域判定：不是用户 ID 的身份（空串 / SystemActor）拿去对 uuid 列查用户会报错。
type strictAdmins struct{ Admins }

func (strictAdmins) IsAdmin(_ context.Context, userID string) (bool, error) {
	if userID == "" || userID == SystemActor {
		return false, errors.New("22P02: invalid input syntax for type uuid: " + userID)
	}
	return false, nil
}

// recordingCMDB 记录每次资源读取的身份；只有系统身份能读到资源（空身份什么都读不到，与组合根的端口同口径）。
type recordingCMDB struct {
	CMDB
	viewers []string
}

func (c *recordingCMDB) Cards(_ context.Context, viewer string, ids []string) ([]*CICard, error) {
	c.viewers = append(c.viewers, viewer)
	if viewer != SystemActor {
		return nil, nil
	}
	out := make([]*CICard, 0, len(ids))
	for _, id := range ids {
		out = append(out, &CICard{ID: id, Name: "db-" + id, ModelCode: "mysql", ModelName: "MySQL"})
	}
	return out, nil
}

func (c *recordingCMDB) Downstream(_ context.Context, viewer, ciID string, _, _ int) ([]*CINode, bool, error) {
	c.viewers = append(c.viewers, viewer)
	if viewer != SystemActor {
		return nil, false, nil
	}
	return []*CINode{{ID: ciID + "-app", Name: "app", ModelCode: "service", ModelName: "服务", Depth: 1}}, false, nil
}

func (c *recordingCMDB) History(_ context.Context, viewer string, _ []string, _, _ time.Time, _ int) ([]*ChangeItem, error) {
	c.viewers = append(c.viewers, viewer)
	return nil, nil
}

type captureAI struct{ prompt string }

func (*captureAI) Available() bool { return true }
func (a *captureAI) Summarize(_ context.Context, _, prompt string) (string, error) {
	a.prompt = prompt
	return "疑似数据库变更导致", nil
}

// 后台生成 AI 摘要没有当前用户，上下文必须以系统身份读：此前传空身份，端口化后资源要么报错要么全空，
// 摘要里就没有受影响资源与影响面。
func TestSummarizeReadsContextAsSystemActor(t *testing.T) {
	t.Parallel()
	inc := &Incident{ID: "i1", Number: "INC-1", Title: "数据库连接超时", Status: StatusResponding, Severity: SeverityS2, OccurTime: time.Now(), AffectedCIIDs: []string{"ci-1"}}
	cmdb := &recordingCMDB{}
	ai := &captureAI{}
	d := &testDeps{
		Txm: fakeTxm{}, Incidents: systemCtxIncidents{inc: inc}, Writer: &mapWriter{byID: map[string]*Incident{inc.ID: inc}}, Members: fakeMembers{},
		Admins: strictAdmins{}, Events: &recordingEvents{}, Links: fakeLinks{}, Dir: fakeDirectory{}, Rules: stubRules{}, Changes: emptyChanges{},
		Updates: emptyUpdates{}, Playbooks: enabledPlaybooks{}, Proposals: &fakeProposals{}, Actions: &claimActions{}, Workdays: fakeWorkdays{},
		Notify: &fakeNotify{}, Webhooks: fakeWebhookRepo{}, Alerts: &stubAlerts{}, CMDB: cmdb, AI: ai, Logger: testLogger(),
	}
	uc := testIncidentUsecase(d, NewSettingsUsecase(fakeSettingRepo{}))

	summary, err := uc.summarize(context.Background(), inc.ID)
	if err != nil {
		t.Fatalf("summarize() error = %v", err)
	}
	if summary == "" || inc.AISummary != summary {
		t.Fatalf("summary = %q, stored = %q", summary, inc.AISummary)
	}
	if len(cmdb.viewers) == 0 || slices.ContainsFunc(cmdb.viewers, func(v string) bool { return v != SystemActor }) {
		t.Fatalf("CMDB viewers = %v, want every read as %q", cmdb.viewers, SystemActor)
	}
	if !strings.Contains(ai.prompt, "db-ci-1") || !strings.Contains(ai.prompt, "层级 1") {
		t.Fatalf("prompt lacks the affected resource and its downstream:\n%s", ai.prompt)
	}
}
