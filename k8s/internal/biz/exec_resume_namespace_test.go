package biz

import (
	"context"
	"testing"

	"github.com/lanyulei/reborn/backend/kit/k8scontract"
)

// 接回会话时票据里的命名空间须是会话所在的命名空间（core 按票据的命名空间复核授权）：换一个命名空间接不回来，
// 应答与「不存在」相同；同一命名空间、以及没带命名空间的旧调用方照常。
func TestExecResumeBindsNamespace(t *testing.T) {
	t.Parallel()
	m, shell, _, _, _ := newExecEnv(t, &Cluster{ID: "c1", Name: "c1"})
	alice := Identity{UserID: "alice"}
	first := &client{}
	h, err := m.Attach(context.Background(), "c1", alice, k8scontract.ExecParams{Namespace: "team-a", Pod: "p"}, first.sink)
	if err != nil {
		t.Fatal(err)
	}
	h.Detach()
	shell.emitDetached("while-away")

	// 填一个别的命名空间（自己还有授权的那个）接不回来。
	other := k8scontract.ExecParams{Namespace: "team-b", Pod: "p", SessionID: h.SessionID()}
	if _, err := m.Attach(context.Background(), "c1", alice, other, (&client{}).sink); AsError(err).Code != 404 {
		t.Fatalf("resume with another namespace: err = %v, want 404", err)
	}
	// 失败的接回不影响会话：同一命名空间照常接回，断线期间的输出还在。
	second := &client{}
	same := k8scontract.ExecParams{Namespace: "team-a", Pod: "p", SessionID: h.SessionID()}
	h2, err := m.Attach(context.Background(), "c1", alice, same, second.sink)
	if err != nil || second.last().State != k8scontract.ExecResumed || second.output() != "while-away" {
		t.Fatalf("resume in the same namespace: err = %v, status = %+v, replay = %q", err, second.last(), second.output())
	}
	h2.Detach()
	// 没带命名空间（旧版本 core 的调用方）：按旧口径只比对用户与集群。
	third := &client{}
	if _, err := m.Attach(context.Background(), "c1", alice, k8scontract.ExecParams{SessionID: h.SessionID()}, third.sink); err != nil || third.last().State != k8scontract.ExecResumed {
		t.Fatalf("resume without a namespace: err = %v, status = %+v", err, third.last())
	}
}
