package biz

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"testing"

	kc "github.com/lanyulei/reborn/backend/kit/k8scontract"
)

// 权限申请的执行队列（kit/workq.Runner）：申请不合规则是明确的失败，直接置为失败、不重试；授权写入遇到暂时性故障
// 记原因、退避后重试（状态仍为执行中），次数用尽才置为失败；正常执行成功后状态为成功、授权与审计各一条；
// 执行途中停机：放回已批准、本次尝试不计。
func TestChangeWorkerExecutionOutcomes(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newChangeFakes()
	mk := func(id, params string) *Change {
		c := &Change{
			ID: id, Kind: kc.ChangeKindPermission, Status: kc.ChangeApproved, ClusterID: "c1", ClusterName: "prod-1",
			RequesterID: alice.UserID, RequesterName: "alice", Params: json.RawMessage(params),
		}
		f.changes[id] = c
		return c
	}
	w := NewChangeWorker(ChangeWorkerDeps{
		Queue: f, Scopes: fakeScopeRepo{f}, Roles: fakeSelfRoles{}, Notes: fakeNotes{f}, Events: &fakeEvents{},
		Identities: f, Accounts: f, Txm: fakeTxm{}, Logger: discardLog(),
	})

	// 系统命名空间不接受申请：明确的失败，一次即放弃。
	bad := mk("bad", `{"namespace":"kube-system","level":2}`)
	if _, err := w.Run(ctx); err != nil {
		t.Fatal(err)
	}
	if bad.Status != kc.ChangeFailed || bad.Message == "" || bad.Attempts != 1 || len(f.retried) != 0 {
		t.Fatalf("invalid request: status = %d message = %q attempts = %d retried = %v; want failed at once", bad.Status, bad.Message, bad.Attempts, f.retried)
	}

	// 暂时性故障：退避重试、原因留在说明里、状态仍为执行中；租约到期被重领直到次数用尽才放弃。
	f.grantErr = errors.New("db down")
	tmp := mk("tmp", `{"namespace":"team-a","level":2}`)
	if _, err := w.Run(ctx); err != nil {
		t.Fatal(err)
	}
	if tmp.Status != kc.ChangeExecuting || tmp.Message != "db down" || !slices.Equal(f.retried, []string{"tmp"}) {
		t.Fatalf("transient failure: status = %d message = %q retried = %v; want executing with a retry", tmp.Status, tmp.Message, f.retried)
	}
	for rounds := 0; tmp.Status == kc.ChangeExecuting; rounds++ {
		if rounds > int(changeMaxAttempts) {
			t.Fatalf("the change must be given up after %d attempts, still executing after %d rounds", changeMaxAttempts, rounds)
		}
		tmp.Status = kc.ChangeApproved // 模拟租约到期后被重领
		if _, err := w.Run(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if tmp.Status != kc.ChangeFailed || tmp.Attempts != changeMaxAttempts || len(f.retried) != int(changeMaxAttempts)-1 {
		t.Fatalf("exhausted: status = %d attempts = %d retried = %d; want failed after %d attempts", tmp.Status, tmp.Attempts, len(f.retried), changeMaxAttempts)
	}
	if len(f.scopes["self-"+alice.UserID]) != 0 || len(f.audits) != 0 {
		t.Fatalf("a failed change must not grant anything: scopes = %+v audits = %d", f.scopes, len(f.audits))
	}

	// 正常执行：成功、授权一条、审计一条。
	f.grantErr = nil
	ok := mk("ok", `{"namespace":"team-a","level":2}`)
	if _, err := w.Run(ctx); err != nil {
		t.Fatal(err)
	}
	got := f.scopes["self-"+alice.UserID]
	if ok.Status != kc.ChangeSucceeded || ok.Message != "" || len(got) != 1 || got[0].Namespace != "team-a" || len(f.audits) != 1 || f.audits[0].RequestID != "ok" {
		t.Fatalf("grant: status = %d message = %q scopes = %+v audits = %d", ok.Status, ok.Message, got, len(f.audits))
	}

	// 执行途中停机：不算失败，放回已批准、尝试次数退回。
	cctx, cancel := context.WithCancel(ctx)
	defer cancel()
	f.cancelOnGrant = cancel
	rel := mk("rel", `{"namespace":"team-b","level":1}`)
	if _, err := w.Run(cctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("Run() during shutdown error = %v, want context.Canceled", err)
	}
	if rel.Status != kc.ChangeApproved || rel.Attempts != 0 || !slices.Equal(f.released, []string{"rel"}) {
		t.Fatalf("interrupted: status = %d attempts = %d released = %v; want approved with the attempt refunded", rel.Status, rel.Attempts, f.released)
	}
}

// 永久失败的判定：申请不合规则 / 集群已删（Kratos 4xx）不重试；数据库故障（普通 error、5xx）重试。
func TestPermanentChangeError(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		err  error
		want bool
	}{
		{"invalid request", detail(ErrChangeInvalid, "x"), true},
		{"scope invalid", ScopeInvalid("cluster gone"), true},
		{"plain error", errors.New("db down"), false},
		{"plane unavailable", PlaneUnavailable("down"), false},
	} {
		if got := permanentChangeError(tc.err); got != tc.want {
			t.Errorf("%s: permanent = %v, want %v", tc.name, got, tc.want)
		}
	}
}
