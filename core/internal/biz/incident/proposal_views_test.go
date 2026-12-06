package biz

import (
	"context"
	"errors"
	"testing"
	"time"
)

// viewerCMDB 记录 Cards 以谁的身份调用；空身份视同数据层对 uuid 列送空串（22P02）直接报错。
type viewerCMDB struct {
	CMDB
	viewers []string
}

func (c *viewerCMDB) Cards(_ context.Context, viewer string, ids []string) ([]*CICard, error) {
	c.viewers = append(c.viewers, viewer)
	if viewer == "" {
		return nil, errors.New("22P02: invalid input syntax for type uuid")
	}
	out := make([]*CICard, 0, len(ids))
	for _, id := range ids {
		out = append(out, &CICard{ID: id, Name: "host-" + id})
	}
	return out, nil
}

type listProposals struct {
	*fakeProposals
	items []*Proposal
}

func (p *listProposals) List(context.Context, string, int32) ([]*Proposal, error) {
	return p.items, nil
}

type idPlaybooks struct{ fakePlaybooks }

func (idPlaybooks) ListByIDs(_ context.Context, ids []string) ([]*Playbook, error) {
	out := make([]*Playbook, 0, len(ids))
	for _, id := range ids {
		out = append(out, &Playbook{ID: id, Spec: PlaybookSpec{Name: "pb-" + id}})
	}
	return out, nil
}

// 建议列表的资源名以查看者的身份读 CMDB：此前视图组装漏填 viewer，带作业靶标的建议一列表就 500。
func TestProposalListResolvesTargetsAsViewer(t *testing.T) {
	t.Parallel()
	cmdb := &viewerCMDB{}
	inc := &Incident{ID: "inc-1"}
	items := []*Proposal{{ID: "p-1", IncidentID: inc.ID, PlaybookID: "pb-1", Status: ProposalPending, Action: ProposalAction{Kind: "job", CIIDs: []string{"ci-1", "ci-2"}}}}
	d := &testDeps{
		CMDB: cmdb, Incidents: fakeIncidents{inc: inc}, Proposals: &listProposals{fakeProposals: &fakeProposals{}, items: items},
		Playbooks: idPlaybooks{}, Admins: fakeAdmins{}, Dir: fakeDirectory{}, Logger: testLogger(),
	}
	uc := testProposalUsecase(d, &IncidentUsecase{d: d.core(), x: d.integ(), now: time.Now}, nil)

	views, err := uc.List(context.Background(), "u-1", inc.ID, 0)
	if err != nil {
		t.Fatalf("List() error = %v", err)
	}
	if len(views) != 1 || len(views[0].CIRefs) != 2 || views[0].CIRefs[0].Name != "host-ci-1" || views[0].PlaybookName != "pb-pb-1" {
		t.Fatalf("List() = %+v, want one view with two named targets", views)
	}
	if len(cmdb.viewers) != 1 || cmdb.viewers[0] != "u-1" {
		t.Fatalf("Cards viewers = %v, want [u-1]", cmdb.viewers)
	}
}
