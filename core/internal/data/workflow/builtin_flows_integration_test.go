//go:build integration

package data

import (
	"context"
	"slices"
	"testing"

	"github.com/lanyulei/reborn/backend/kit/jobcontract"

	topbiz "github.com/lanyulei/reborn/backend/core/internal/biz"
	bizjob "github.com/lanyulei/reborn/backend/core/internal/biz/job"
	biznotify "github.com/lanyulei/reborn/backend/core/internal/biz/notify"
	bizsystem "github.com/lanyulei/reborn/backend/core/internal/biz/system"
	biz "github.com/lanyulei/reborn/backend/core/internal/biz/workflow"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	datanotify "github.com/lanyulei/reborn/backend/core/internal/data/notify"
	datasystem "github.com/lanyulei/reborn/backend/core/internal/data/system"
	"github.com/lanyulei/reborn/backend/kit/txrun"

	"github.com/go-kratos/kratos/v3/errors"
)

// 「系统管理员」审批人规则与内置标记（本版本不预置任何内置流程，标记由测试自己打上）：审批落到超管，
// 没有可用的超管时拦住而不是自动通过；带内置标记的流程可以修改、停用，不能删除。
func TestIntegration_SuperAdminRuleAndBuiltinMarker(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	if _, err := e.d.Pool.Exec(ctx, `UPDATE "system_user" SET is_admin = true WHERE id = $1`, uBoss); err != nil {
		t.Fatal(err)
	}
	admins := bizsystem.NewAdminDirectory(datasystem.NewDirectoryRepo(e.d))
	d := e.publish("admin_approval", line(`{"id":"approve","type":"userTask","name":"系统管理员审批","assignee":{"mode":"any","onEmpty":"block","rules":[{"kind":"superAdmin"}]}}`))
	if _, err := e.d.Pool.Exec(ctx, `UPDATE workflow_definition SET builtin = true WHERE id = $1`, d.ID); err != nil {
		t.Fatal(err)
	}
	v, err := e.defs.GetVersion(ctx, d.ID, 1)
	if err != nil {
		t.Fatalf("GetVersion() error = %v", err)
	}
	// 模拟运行：审批节点落到超管，没有被跳过、也没有被拦住。
	res, err := e.defs.Simulate(ctx, d.ID, v.Graph, biz.Instance{Initiator: uInit}, e.dir, usersAdapter{e.dir}, nil, admins)
	if err != nil {
		t.Fatalf("Simulate() error = %v", err)
	}
	if res.Status != biz.InstanceCompleted {
		t.Fatalf("simulated status = %d, steps %+v; want completed", res.Status, res.Steps)
	}
	for _, st := range res.Steps {
		if st.Type != "userTask" {
			continue
		}
		if st.Blocked || st.Skipped || !slices.Contains(st.Assignees, uBoss) {
			t.Fatalf("step %s = %+v; want the super admin among the assignees", st.NodeID, st)
		}
	}
	// 带内置标记的流程不能删除。
	if err := e.defs.Delete(ctx, d.ID); !errors.Is(err, biz.ErrDefinitionBuiltin) {
		t.Fatalf("Delete() error = %v, want ErrDefinitionBuiltin", err)
	}

	// 真实发起：审批落在超管的待办里，同意后结束。夹具的运行时没有接系统管理员查询，这里按组合根另建一个。
	instRepo := NewInstanceRepo(e.d)
	rt := biz.NewRuntimeUsecase(biz.RuntimeDeps{
		Defs:     e.defs,
		Store:    instRepo,
		Reader:   instRepo,
		Lookup:   instRepo,
		Dir:      e.dir,
		Users:    usersAdapter{e.dir},
		Proxies:  e.cfg,
		Calendar: biz.NewCalendarUsecase(e.cfg),
		Txs:      basedata.NewTxManager(e.d),
		Notify:   biznotify.NewNotificationUsecase(datanotify.NewEventRepo(e.d), nil),
		Admins:   admins,
	})
	in, err := rt.Start(ctx, biz.StartParams{DefinitionKey: "admin_approval", Title: "开通账号", Initiator: uInit})
	if err != nil {
		t.Fatalf("Start(admin_approval) error = %v", err)
	}
	todo := e.todo(uBoss)
	if len(todo) != 1 || todo[0].InstanceID != in.ID {
		t.Fatalf("todo(boss) = %+v; want the approval of %s", todo, in.ID)
	}
	if _, err := rt.Approve(ctx, todo[0].TaskID, uBoss, "同意"); err != nil {
		t.Fatalf("Approve() error = %v", err)
	}
	if status := e.count("SELECT status FROM workflow_instance WHERE id = $1", in.ID); status != int(biz.InstanceCompleted) {
		t.Fatalf("status after approval = %d, want completed", status)
	}
	// 没有可用的超管：缺省拦住，不会自动通过。
	if _, err := e.d.Pool.Exec(ctx, `UPDATE "system_user" SET is_admin = false WHERE id = $1`, uBoss); err != nil {
		t.Fatal(err)
	}
	if _, err := rt.Start(ctx, biz.StartParams{DefinitionKey: "admin_approval", Title: "再开一个", Initiator: uInit}); !errors.Is(err, biz.ErrNoAssignee) {
		t.Fatalf("Start() without a super admin error = %v, want ErrNoAssignee", err)
	}
}

// approvalRecorder 记录审批结果的执行仓储桩。
type approvalRecorder struct {
	bizjob.ExecutionWriter
	got []bool
	why []string
}

func (r *approvalRecorder) ResolveApprovalTx(_ context.Context, _ bizjob.Tx, _ string, approved bool, reason string) (int64, error) {
	r.got, r.why = append(r.got, approved), append(r.why, reason)
	return 1, nil
}

// 作业审批：「流程走完」不等于有人审批过。审批环节被自动跳过、又没有人点过同意时不批准；流程本来没有
// 审批环节、或确实有人同意（包括只有一名管理员时自己同意）时照常批准。
func TestIntegration_JobApprovalNeedsAHumanApproval(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	txs := basedata.NewTxManager(e.d)
	approvals := topbiz.NewJobApprovals(e.rt, &topbiz.WorkflowPort{Defs: e.defs, Runtime: e.rt})
	e.publish("job_skip", line(`{"id":"approve","type":"userTask","name":"审批","assignee":{"rules":[{"kind":"user","userIds":["`+uGone+`"]}],"onEmpty":"skip"}}`))
	e.publish("job_auto", line())
	e.publish("job_review", line(task("approve", uBoss)))
	start := func(key, businessID, initiator string) bizjob.ApprovalOutcome {
		t.Helper()
		var out bizjob.ApprovalOutcome
		if err := txs.WithinTx(ctx, func(tx txrun.Tx) error {
			var err error
			out, err = approvals.StartTx(ctx, tx, bizjob.ApprovalStart{DefinitionKey: key, BusinessID: businessID, Initiator: initiator})
			return err
		}); err != nil {
			t.Fatalf("StartTx(%s) error = %v", key, err)
		}
		return out
	}

	// 审批环节被跳过：发起即结束，但没有人审批过，不算通过。
	if out := start("job_skip", "exec-skip", uInit); !out.Finished || out.Approved || out.Reason != bizjob.MsgApprovalUnreviewed {
		t.Fatalf("a skipped approval: outcome = %+v; want finished, not approved, with the reason", out)
	}
	// 流程本来就没有审批环节：维持原行为。
	if out := start("job_auto", "exec-auto", uInit); !out.Finished || !out.Approved || out.Reason != "" {
		t.Fatalf("a flow without approvals: outcome = %+v; want finished and approved", out)
	}
	// 需要人审批：先等审批；别人同意后通过。
	if out := start("job_review", "exec-others", uInit); out.Finished {
		t.Fatalf("a flow waiting for approval: outcome = %+v; want not finished", out)
	}
	e.approveTodo(uBoss)
	// 只有提交人自己（他也是审批人）：没有被跳过的环节，同样算审批过。
	if out := start("job_review", "exec-self", uBoss); out.Finished {
		t.Fatalf("a flow waiting for approval: outcome = %+v; want not finished", out)
	}
	e.approveTodo(uBoss)

	// 流程结束时作业侧落结果走的同一口径：审批证据由引擎按业务对象统计（这里用引擎对外的同一查询补读），
	// 作业侧只按结论落账。
	rec := &approvalRecorder{}
	syncer := bizjob.NewApprovalSyncer(rec)
	for _, c := range []struct {
		id, submitter string
	}{
		{"exec-skip", uInit}, {"exec-auto", uInit}, {"exec-others", uInit}, {"exec-self", uBoss},
	} {
		ev, err := e.rt.ApprovalEvidenceFor(ctx, jobcontract.ApprovalBusinessType, c.id, c.submitter)
		if err != nil {
			t.Fatalf("ApprovalEvidenceFor(%s) error = %v", c.id, err)
		}
		if err := txs.WithinTx(ctx, func(tx txrun.Tx) error {
			return syncer.Resolve(ctx, tx, c.id, true, ev.Reviewed(false), "")
		}); err != nil {
			t.Fatalf("Resolve(%s) error = %v", c.id, err)
		}
	}
	if want := []bool{false, true, true, true}; !slices.Equal(rec.got, want) {
		t.Fatalf("approved = %v, reasons %q; want %v", rec.got, rec.why, want)
	}
	if rec.why[0] != bizjob.MsgApprovalUnreviewed || rec.why[1] != "" {
		t.Fatalf("reasons = %q; want the unreviewed reason first and the default elsewhere", rec.why)
	}
}

// 接口创建的流程 / 模板一律不是内置的；内置前缀保留给系统。
func TestIntegration_UserCreatedDataIsNotBuiltin(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	d := e.publish("user_flow", line(task("approve", uBoss)))
	if d.Builtin {
		t.Fatal("a definition created through the API is marked built-in")
	}
	if err := e.defs.Delete(ctx, d.ID); err != nil {
		t.Fatalf("Delete(a user-created definition) error = %v", err)
	}
	if _, err := e.defs.Create(ctx, &biz.Definition{Key: "builtin_mine", Name: "占用内置前缀"}); !errors.Is(err, biz.ErrDefinitionInvalid) {
		t.Fatalf("Create(builtin_ key) error = %v, want ErrDefinitionInvalid", err)
	}
}
