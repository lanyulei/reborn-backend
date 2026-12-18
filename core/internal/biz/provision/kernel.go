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
	Restores      StateRestoreRepo
	Runners       RunnerRepo
	Drifts        DriftRepo
	Resolutions   ResolutionRepo
	Waivers       WaiverRepo
	AuditEvents   AuditEventRepo
	// Projects / Directory 交付项目的数据范围与目录（资源栈归属交付项目；组合根以 cicd 域适配）。
	Projects  ProjectScope
	Directory ProjectDirectory
	// Notifier 通知事件的写入（组合根以 notify 域适配）；nil = 不发通知。Site 通知里链接的站点地址。
	Notifier Notifier
	Site     SiteURL
	// Inventory 资源管理的对接（组合根以 cmdb 域适配）；nil = 没有对接：云账号不能关联采集源、执行后不触发同步。
	Inventory Inventory
	// Managed 登记兜底、Index 登记查询（inventory.go；组合根以 cmdb 域适配）；nil = 该项功能关闭。
	Managed ManagedInventory
	Index   InventoryIndex
	// Inventories 云账号一侧为登记兜底与孤儿扫描服务的读写。
	Inventories AccountInventoryRepo
	// StateOps 状态操作清单（存量资源导入、移出而不销毁）；Transfers 栈的拆分 / 合并。
	StateOps  StateOpRepo
	Transfers TransferRepo
	// Plane 执行引擎的内部接口（实时候选项、状态导出 / 导入；组合根以 internal/pkg/provisionplane 适配）；
	// nil = 没有配置引擎地址：这几项功能不可用，其余照常。
	Plane PlaneGateway
	// Verifier 云账号连通性检查（同一个引擎内部接口客户端）；nil = 这项功能不可用。
	Verifier AccountVerifier
	// TemplateGate 用户能否查看模板版本（不属于栈的运行——模板校验——的日志与详情只对这些人可见）；
	// ElevatedGate 用户是否有高级审批的接口权限（拆分 / 合并涉及生产环境的栈时要）。都由组合根以
	// AuthzUsecase.Gate 构造，经 Gates 注入（两个字段同一类型，wire 按类型分不开，所以不由 wire.Struct 填）。
	TemplateGate PermissionGate `wire:"-"`
	ElevatedGate PermissionGate `wire:"-"`
	// UserRoles 用户的启用角色 ID（超管返回 (true, nil)）：模板的「可申请角色」判定用；nil = 限定了可申请角色的
	// 模板一律不可申请、只有模板管理者看得到（仅测试用，组合根总是接上）。
	UserRoles UserRoleSource
	// Approvers 找有审批权的人（待审批通知的收件人）；nil = 待审批不通知。
	Approvers Approvers
	Sealer    Sealer
	Txs       txrun.Manager
	Config    Config
	Log       *slog.Logger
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
		"PendingStates": d.PendingStates, "Restores": d.Restores, "Runners": d.Runners, "Sealer": d.Sealer, "Txs": d.Txs, "Log": d.Log,
		"Projects": d.Projects, "Directory": d.Directory,
		"Drifts": d.Drifts, "Resolutions": d.Resolutions, "Waivers": d.Waivers, "AuditEvents": d.AuditEvents,
		"Inventories": d.Inventories, "StateOps": d.StateOps, "Transfers": d.Transfers, "TemplateGate": d.TemplateGate,
	}); err != nil {
		return nil, err
	}
	return &Kernel{Deps: d}, nil
}

// inStackTxAs 带身份的栈状态机事务：先解析用户的数据范围（事务外，不占着锁去查别的表），再按 inStackTx 的
// 固定开头锁栈，栈不在可见范围内按「不存在」返回；write 为真时还要求档位够改。之后的判定与写入都在栈行锁内。
func (k *Kernel) inStackTxAs(ctx context.Context, userID, stackID string, write bool,
	fn func(ctx context.Context, tx txrun.Tx, ctl *Control, s *Stack) error,
) error {
	sc, err := k.scopeOf(ctx, userID)
	if err != nil {
		return err
	}
	return k.inStackTx(ctx, stackID, func(ctx context.Context, tx txrun.Tx, ctl *Control, s *Stack) error {
		if write {
			err = requireWrite(sc, s)
		} else {
			err = requireRead(sc, s)
		}
		if err != nil {
			return err
		}
		return fn(ctx, tx, ctl, s)
	})
}

// stackRead 带身份读栈：不在可见范围内按「不存在」返回。
func (k *Kernel) stackRead(ctx context.Context, userID, stackID string) (*Stack, error) {
	sc, err := k.scopeOf(ctx, userID)
	if err != nil {
		return nil, err
	}
	s, err := k.Stacks.Get(ctx, stackID)
	if err != nil {
		return nil, err
	}
	return s, requireRead(sc, s)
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

// notTransferring 栈正在参与拆分 / 合并时不接受别的写操作（编辑、保存修订、引用、删除、销毁许可、恢复与漂移处理）；
// 迁移引出的运行在 checkSubmit 里放行。
func notTransferring(s *Stack) error {
	if s.TransferID != "" {
		return detail(ErrStackBusy, "the stack takes part in a stack transfer; wait for it to finish or fail")
	}
	return nil
}

// record 在业务事务里写一条变更记录。
func (k *Kernel) record(ctx context.Context, tx txrun.Tx, e auditevent.Entry) error {
	return auditModule.Record(ctx, tx, e)
}

// patchStack 状态机对栈的一次写入；状态有变化时在同一事务里留一条「栈状态变化」记录。cause 说明起因
// （哪次运行、哪个操作）。写完把补丁里的每一项同步回内存里的 s（applyTo）：同一事务里后续的判断——
// 落账之后接着提交下一次运行、推进迁移——看到的必须是写回之后的栈，而不是事务开头读到的那份。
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
	from := s.Status
	p.applyTo(s)
	if p.Status == nil {
		return nil
	}
	detail := map[string]any{"from": from, "to": *p.Status}
	for key, v := range cause {
		detail[key] = v
	}
	return k.record(ctx, tx, auditevent.Entry{
		ObjectType: objStack, ObjectID: s.ID, ObjectName: s.Name, Action: actStatus,
		Summary: "栈状态 " + from + " → " + *p.Status, Detail: detail,
	})
}

// requirePhase3 三期入口（迁出平台、状态操作、拆分 / 合并、状态迁入）的开关检查：没打开时返回 ErrFeatureDisabled。
// 这些入口会产生旧版本实例不认识的运行类型与落账分支（旧版本落账迁出运行时栈留在「已同步」而状态已清空，
// 之后一次普通计划会把资源重建），所以滚动升级期间保持关闭，全部实例升级完成后再打开。模板校验不受它影响。
func (k *Kernel) requirePhase3() error {
	if !k.phase3Enabled() {
		return ErrFeatureDisabled
	}
	return nil
}

// requireNoPendingState 栈上有待审核的未采纳状态时拒绝（调用方已持有栈行锁）：见 ErrPendingStateOpen。
func (k *Kernel) requireNoPendingState(ctx context.Context, tx txrun.Tx, stackID string) error {
	open, err := k.PendingStates.HasOpen(ctx, tx, stackID)
	if err != nil {
		return err
	}
	if open {
		return ErrPendingStateOpen
	}
	return nil
}

// ptr 取值的指针（StackPatch 的可选项）。
func ptr[T comparable](v T) *T { return &v }

// kerrIs 按 code + reason 比较 Kratos 结构化错误。
func kerrIs(err, target error) bool { return err != nil && kerrors.Is(err, target) }

// kerrReason 一个业务错误的说明文字（detail 构造的错误取其 message；其它错误取 Error()）。
func kerrReason(err error) string {
	if e := kerrors.FromError(err); e != nil && e.Message != "" {
		return e.Message
	}
	return err.Error()
}

// invalidIfMissing 被引用的对象不存在时，把 404 换成 400（请求里的引用不合法）。
func invalidIfMissing(err error, msg string) error {
	if kerrIs(err, ErrNotFound) {
		return detail(ErrInvalid, "%s", msg)
	}
	return err
}
