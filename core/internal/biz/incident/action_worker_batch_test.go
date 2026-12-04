package biz

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"
)

// ctxProposals 在 ctx 已取消时读取失败（模拟停机中的数据库调用）。
type ctxProposals struct{ *fakeProposals }

func (p *ctxProposals) Get(ctx context.Context, id string) (*Proposal, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return p.fakeProposals.Get(ctx, id)
}

func verifyActions(ids ...string) []*Action {
	items := make([]*Action, 0, len(ids))
	for _, id := range ids {
		items = append(items, &Action{ID: id, IncidentID: "i1", Kind: ActionVerify, RefID: "p1", Attempts: 1})
	}
	return items
}

// 一条动作落不了账（数据库错误）不丢掉同批其余已领取的动作：外部效果已经发生，这一条按一次暂时性失败处理
// （带原因、按退避推后重做，而不是立刻重领），后面的照常执行并落账；落账失败不是循环级错误（Retry 落下去了，
// 说明数据库还在）。
func TestActionRunContinuesAfterOneFailedRecord(t *testing.T) {
	t.Parallel()
	actions := &claimActions{items: verifyActions("a1", "a2", "a3"), failDone: map[string]error{"a1": errBoom}}
	proposals := &fakeProposals{get: &Proposal{ID: "p1", Status: ProposalSucceeded, VerifyResult: &VerifyResult{}}} // 无需验证：执行即完成
	d := &testDeps{Txm: fakeTxm{}, Proposals: proposals, Actions: actions, Logger: testLogger()}
	uc := testActionUsecase(d, nil, nil)

	n, err := uc.Run(context.Background())
	if err != nil {
		t.Fatalf("Run() error = %v, want none (the failure was recorded as a retry)", err)
	}
	if n != 3 || !slices.Equal(actions.finished, []string{"a2", "a3"}) {
		t.Fatalf("Run() = %d, finished %v; want 3 settled with a2 and a3 recorded", n, actions.finished)
	}
	if got := actions.retries["a1"]; len(got) != 1 || got[0] <= 0 {
		t.Fatalf("retries of a1 = %v, want one retry with a backoff", got)
	}
}

// 落账彻底失败（连重试都记不下来 = 数据库不可用）：这一批停下，剩下的放回（下次可领取时间拉回现在），
// 错误返回给循环退避。
func TestActionRunStopsWhenNothingCanBeRecorded(t *testing.T) {
	t.Parallel()
	actions := &claimActions{items: verifyActions("a1", "a2", "a3"), failDone: map[string]error{"a2": errBoom}, retryErr: errBoom}
	proposals := &fakeProposals{get: &Proposal{ID: "p1", Status: ProposalSucceeded, VerifyResult: &VerifyResult{}}}
	d := &testDeps{Txm: fakeTxm{}, Proposals: proposals, Actions: actions, Logger: testLogger()}
	uc := testActionUsecase(d, nil, nil)

	n, err := uc.Run(context.Background())
	if !errors.Is(err, errBoom) || n != 1 || !slices.Equal(actions.finished, []string{"a1"}) {
		t.Fatalf("Run() = %d, %v, finished %v; want 1 and the database error", n, err, actions.finished)
	}
}

// 正在停机：执行被取消的动作不记失败（此前每次停机都消耗一次尝试，恰逢最后一次还会被直接丢弃），
// 整批的租约收回，重启后立刻可以重做。
func TestActionRunReleasesLeaseOnShutdown(t *testing.T) {
	t.Parallel()
	actions := &claimActions{items: verifyActions("a1", "a2", "a3")}
	proposals := &ctxProposals{fakeProposals: &fakeProposals{get: &Proposal{ID: "p1", Status: ProposalSucceeded}}}
	d := &testDeps{Txm: fakeTxm{}, Proposals: proposals, Actions: actions, Logger: testLogger()}
	uc := testActionUsecase(d, nil, nil)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	n, err := uc.Run(ctx)
	if !errors.Is(err, context.Canceled) || n != 0 {
		t.Fatalf("Run() = %d, %v; want 0 and the cancellation", n, err)
	}
	if len(actions.finished) != 0 {
		t.Fatalf("finished = %v, want nothing recorded while shutting down", actions.finished)
	}
	for _, id := range []string{"a1", "a2", "a3"} {
		if !slices.Equal(actions.retries[id], []time.Duration{0}) {
			t.Fatalf("retries of %s = %v, want only an immediate lease release (no failure, no backoff)", id, actions.retries[id])
		}
	}
}

// 全部成功：不收回任何租约，也不返回错误。
func TestActionRunAllSucceed(t *testing.T) {
	t.Parallel()
	actions := &claimActions{items: verifyActions("a1", "a2")}
	proposals := &fakeProposals{get: &Proposal{ID: "p1", Status: ProposalSucceeded, VerifyResult: &VerifyResult{}}}
	d := &testDeps{Txm: fakeTxm{}, Proposals: proposals, Actions: actions, Logger: testLogger()}
	uc := testActionUsecase(d, nil, nil)

	n, err := uc.Run(context.Background())
	if err != nil || n != 2 || len(actions.finished) != 2 || len(actions.retries) != 0 {
		t.Fatalf("Run() = %d, %v, finished %v, retries %v; want 2, nil, both recorded, no retries", n, err, actions.finished, actions.retries)
	}
}
