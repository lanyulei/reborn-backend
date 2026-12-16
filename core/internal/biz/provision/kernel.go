package biz

import (
	"context"
	"log/slog"

	"github.com/lanyulei/reborn/backend/kit/auditevent"
	"github.com/lanyulei/reborn/backend/kit/deps"
	"github.com/lanyulei/reborn/backend/kit/txrun"

	kerrors "github.com/go-kratos/kratos/v3/errors"
)

// Deps 资源编排域全部用例共用的依赖（wire.Struct 填充）。
type Deps struct {
	Accounts      AccountRepo
	Templates     TemplateRepo
	Versions      TemplateVersionRepo
	Stacks        StackRepo
	Revisions     RevisionRepo
	References    ReferenceRepo
	States        StateRepo
	Runs          RunRepo
	RunLogs       RunLogRepo
	Plans         PlanRepo
	Approvals     ApprovalRepo
	Permits       PermitRepo
	Controls      ControlRepo
	PendingStates PendingStateRepo
	Runners       RunnerRepo
	Sealer        Sealer
	Txs           txrun.Manager
	Config        Config
	Log           *slog.Logger
}

// Kernel 校验过的依赖集合与各用例共用的事务样板。构造后只读。
type Kernel struct {
	Deps
}

// NewKernel 校验依赖齐全（缺任何一项装配失败）。
func NewKernel(d Deps) (*Kernel, error) {
	if err := deps.Require("provision.Deps", map[string]any{
		"Accounts": d.Accounts, "Templates": d.Templates, "Versions": d.Versions, "Stacks": d.Stacks,
		"Revisions": d.Revisions, "References": d.References, "States": d.States, "Runs": d.Runs, "RunLogs": d.RunLogs,
		"Plans": d.Plans, "Approvals": d.Approvals, "Permits": d.Permits, "Controls": d.Controls,
		"PendingStates": d.PendingStates, "Runners": d.Runners, "Sealer": d.Sealer, "Txs": d.Txs, "Log": d.Log,
	}); err != nil {
		return nil, err
	}
	return &Kernel{Deps: d}, nil
}

// inTx 开事务执行 fn；传给 fn 的 ctx 携带事务句柄，只读仓储据此在同一事务里读。
func (k *Kernel) inTx(ctx context.Context, fn func(ctx context.Context, tx txrun.Tx) error) error {
	return k.Txs.WithinTx(ctx, func(tx txrun.Tx) error {
		return fn(txrun.NewContext(ctx, tx), tx)
	})
}

// inStackTx 栈状态机事务的固定开头：先对控制行加共享锁（事务内纪元不变，与声明恢复互斥），再对栈行加排它锁
// （该栈的全部状态机写入在此串行化）。加锁顺序全域一致（控制行 → 栈行），不会互相等待成环。
func (k *Kernel) inStackTx(ctx context.Context, stackID string,
	fn func(ctx context.Context, tx txrun.Tx, ctl *Control, s *Stack) error,
) error {
	return k.inTx(ctx, func(ctx context.Context, tx txrun.Tx) error {
		ctl, err := k.Controls.Share(ctx, tx)
		if err != nil {
			return err
		}
		s, err := k.Stacks.Lock(ctx, tx, stackID)
		if err != nil {
			return err
		}
		return fn(ctx, tx, ctl, s)
	})
}

// record 在业务事务里写一条变更记录。
func (k *Kernel) record(ctx context.Context, tx txrun.Tx, e auditevent.Entry) error {
	return auditModule.Record(ctx, tx, e)
}

// patchStack 状态机对栈的一次写入；状态有变化时在同一事务里留一条「栈状态变化」记录。cause 说明起因
// （哪次运行、哪个操作）。写完把 s 的状态更新为新值，便于同一事务里后续判断。
func (k *Kernel) patchStack(ctx context.Context, tx txrun.Tx, s *Stack, p StackPatch, cause map[string]any) error {
	if p.Status != nil && *p.Status == s.Status {
		p.Status = nil
	}
	if p.empty() {
		return nil
	}
	if err := k.Stacks.Patch(ctx, tx, s.ID, p); err != nil {
		return err
	}
	if p.Status == nil {
		return nil
	}
	detail := map[string]any{"from": s.Status, "to": *p.Status}
	for key, v := range cause {
		detail[key] = v
	}
	from := s.Status
	s.Status = *p.Status
	return k.record(ctx, tx, auditevent.Entry{
		ObjectType: objStack, ObjectID: s.ID, ObjectName: s.Name, Action: actStatus,
		Summary: "栈状态 " + from + " → " + *p.Status, Detail: detail,
	})
}

// ptr 取值的指针（StackPatch 的可选项）。
func ptr[T comparable](v T) *T { return &v }

// kerrIs 按 code + reason 比较 Kratos 结构化错误。
func kerrIs(err, target error) bool { return err != nil && kerrors.Is(err, target) }

// invalidIfMissing 被引用的对象不存在时，把 404 换成 400（请求里的引用不合法）。
func invalidIfMissing(err error, msg string) error {
	if kerrIs(err, ErrNotFound) {
		return detail(ErrInvalid, "%s", msg)
	}
	return err
}
