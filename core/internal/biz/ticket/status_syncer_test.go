package biz

import (
	"context"
	"testing"

	bizworkflow "github.com/lanyulei/reborn/backend/core/internal/biz/workflow"
	"github.com/lanyulei/reborn/backend/kit/txrun"
)

// syncerStore 工单仓储桩：只记录状态同步。
type syncerStore struct {
	TicketStore
	synced []FlowSync
}

func (s *syncerStore) SyncTx(_ context.Context, _ txrun.Tx, _ string, sync FlowSync) error {
	s.synced = append(s.synced, sync)
	return nil
}

// syncerOps 工单事务内操作桩：记录登记的动作与写下的系统评论。
type syncerOps struct {
	TicketOps
	enqueued []string
	notes    []string
}

func (o *syncerOps) EnqueueActionTx(_ context.Context, _ txrun.Tx, id, _ string) error {
	o.enqueued = append(o.enqueued, id)
	return nil
}

func (o *syncerOps) NoteTx(_ context.Context, _ txrun.Tx, _, _, content string) error {
	o.notes = append(o.notes, content)
	return nil
}

// syncerReader 工单读桩：每张工单都带同一份动作快照。
type syncerReader struct {
	TicketReader
	action CompleteAction
}

func (r syncerReader) Get(_ context.Context, id string) (*Ticket, error) {
	if id == "gone" {
		return nil, ErrTicketNotFound
	}
	return &Ticket{ID: id, Creator: "u1", CompleteAction: r.action}, nil
}

// lenientHandler 一个不要求「审批即授权」的动作。
type lenientHandler struct{ failingHandler }

func (lenientHandler) Strict() bool { return false }

// 「审批即授权」的口径只在 workflow 域（Outcome.Granted）：根流程以「已完成」结束才登记自动动作，且绑定角色这类
// 严格动作要求有发起人以外的人点过同意——审批环节全被跳过的「通过」不登记，只在工单上留一条说明。
func TestStatusSyncerEnqueuesActionOnlyWhenGranted(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	handlers := ActionHandlers{ActionBindRole: NewBindRoleHandler(nil, nil, nil), "lenient": lenientHandler{}}
	for _, tc := range []struct {
		name     string
		kind     string
		in       *bizworkflow.Instance
		enqueued bool
		noted    bool
	}{
		{"有人同意过：登记", ActionBindRole, &bizworkflow.Instance{BusinessID: "t1", Status: StatusCompleted, Approval: &bizworkflow.ApprovalEvidence{HumanApprovals: 1}}, true, false},
		{"有人同意过、另有环节被跳过：登记", ActionBindRole, &bizworkflow.Instance{BusinessID: "t1", Status: StatusCompleted, Approval: &bizworkflow.ApprovalEvidence{HumanApprovals: 1, SkippedApprovals: 1}}, true, false},
		{"审批环节全被跳过：不登记、留评论", ActionBindRole, &bizworkflow.Instance{BusinessID: "t1", Status: StatusCompleted, Approval: &bizworkflow.ApprovalEvidence{SkippedApprovals: 2}}, false, true},
		{"流程里没有审批环节：绑定角色仍不登记", ActionBindRole, &bizworkflow.Instance{BusinessID: "t1", Status: StatusCompleted, Approval: &bizworkflow.ApprovalEvidence{}}, false, true},
		{"没有审批证据：不登记", ActionBindRole, &bizworkflow.Instance{BusinessID: "t1", Status: StatusCompleted}, false, true},
		{"宽松动作、没有环节被跳过：登记", "lenient", &bizworkflow.Instance{BusinessID: "t1", Status: StatusCompleted, Approval: &bizworkflow.ApprovalEvidence{}}, true, false},
		{"宽松动作、环节被跳过：不登记", "lenient", &bizworkflow.Instance{BusinessID: "t1", Status: StatusCompleted, Approval: &bizworkflow.ApprovalEvidence{SkippedApprovals: 1}}, false, true},
		{"未登记的动作类型按严格处理", "unknown", &bizworkflow.Instance{BusinessID: "t1", Status: StatusCompleted, Approval: &bizworkflow.ApprovalEvidence{}}, false, true},
		{"驳回：只同步状态", ActionBindRole, &bizworkflow.Instance{BusinessID: "t1", Status: bizworkflow.InstanceRejected, Approval: &bizworkflow.ApprovalEvidence{HumanApprovals: 1}}, false, false},
		{"子流程结束：不登记", ActionBindRole, &bizworkflow.Instance{BusinessID: "t1", ParentInstanceID: "p", Status: StatusCompleted, Approval: &bizworkflow.ApprovalEvidence{HumanApprovals: 1}}, false, false},
		{"没有配置动作：什么都不做", "", &bizworkflow.Instance{BusinessID: "t1", Status: StatusCompleted, Approval: &bizworkflow.ApprovalEvidence{HumanApprovals: 1}}, false, false},
		{"工单已不在：不报错", ActionBindRole, &bizworkflow.Instance{BusinessID: "gone", Status: StatusCompleted, Approval: &bizworkflow.ApprovalEvidence{HumanApprovals: 1}}, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			store, ops := &syncerStore{}, &syncerOps{}
			s := NewStatusSyncer(store, ops, syncerReader{action: CompleteAction{Kind: tc.kind, RoleField: "roles"}}, handlers)
			if err := s.OnInstanceFinished(ctx, nil, tc.in); err != nil {
				t.Fatal(err)
			}
			if len(store.synced) != 1 || store.synced[0].Status != tc.in.Status {
				t.Fatalf("status sync = %+v, want exactly one with status %d", store.synced, tc.in.Status)
			}
			if got := len(ops.enqueued) == 1; got != tc.enqueued {
				t.Fatalf("enqueued = %v, want %v", ops.enqueued, tc.enqueued)
			}
			if got := len(ops.notes) == 1; got != tc.noted {
				t.Fatalf("notes = %v, want a note: %v", ops.notes, tc.noted)
			}
		})
	}
}
