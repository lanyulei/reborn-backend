package biz

import (
	"context"
	"slices"
	"strings"

	"github.com/lanyulei/reborn/backend/kit/auditevent"
	"github.com/lanyulei/reborn/backend/kit/idgen"
	pc "github.com/lanyulei/reborn/backend/kit/provisioncontract"
	"github.com/lanyulei/reborn/backend/kit/txrun"
)

// ---------------------------------------------------------------------------
// 状态操作清单（三期：存量资源导入、移出而不销毁）
//
// 模板仍然不许写 import / removed 块。清单由人在栈上登记（provision_state_op），随下一次变更计划下发：节点把它翻成
// 配置片段，计划里出现 import / forget 动作，照常审批、执行（只动状态的计划只给只读凭据）。计划结束后清单的状态
// 由计划仓储同步（执行成功 → 已完成；被拒绝 / 作废 / 过期 → 回到待处理）。
// ---------------------------------------------------------------------------

// StateOpInput 登记一条导入：Address 是模板在根模块里已声明的资源（实例地址，可带下标），ExternalID 是它在云上的标识。
type StateOpInput struct {
	Address    string
	ExternalID string
	Note       string
}

// StateOpUsecase 状态操作清单的用例。带身份的入口都过数据范围：看不到的栈按不存在返回，登记与删除要够档位。
type StateOpUsecase struct {
	k      *Kernel
	counts ExportCounter
}

// NewStateOpUsecase new a StateOpUsecase。counts 给「把孤儿资源导入状态」按用户限次用，nil = 不限次（测试用）。
func NewStateOpUsecase(k *Kernel, counts ExportCounter) *StateOpUsecase {
	return &StateOpUsecase{k: k, counts: counts}
}

// List 栈的状态操作清单（新的在前）。onlyOpen 只列未了结的（待处理、已进计划、失败）。
func (uc *StateOpUsecase) List(ctx context.Context, userID, stackID string, onlyOpen bool) ([]*StateOp, error) {
	if _, err := uc.k.stackRead(ctx, userID, stackID); err != nil {
		return nil, err
	}
	return uc.k.StateOps.List(ctx, stackID, StateOpFilter{Open: onlyOpen, Limit: 1000})
}

// declaredResources 模板版本在根模块里声明的受管资源：配置地址（类型.名称）→ 资源类型。只看原生语法的 .tf 文件
// （JSON 语法的配置登记时就被拒绝）。登记时已过静态检查，这里只是再读一遍；读不了按模板被拒处理。
func declaredResources(files map[string]string) (map[string]string, error) {
	out := map[string]string{}
	for name, src := range files {
		if !strings.HasSuffix(name, ".tf") {
			continue
		}
		blocks, err := hclBlocks(src)
		if err != nil {
			return nil, detail(ErrTemplateRejected, "%s: %v", name, err)
		}
		for _, b := range blocks {
			if b.Type == "resource" && len(b.Labels) == 2 && len(b.Parents) == 0 {
				out[b.Labels[0]+"."+b.Labels[1]] = b.Labels[0]
			}
		}
	}
	return out, nil
}

// configAddressOf 实例地址对应的配置地址（去掉下标）。
func configAddressOf(address string) string {
	if i := strings.IndexByte(address, '['); i >= 0 {
		return address[:i]
	}
	return address
}

// declaredType 栈下一次计划所用的声明里，这个资源地址的类型；没有声明返回 ok = false。
// 用最新的修订（下一次计划就是按它做的）：从未保存过修订的栈返回错误。
func (k *Kernel) declaredType(ctx context.Context, stackID, address string) (resourceType string, ok bool, err error) {
	rev, err := k.Revisions.Latest(ctx, stackID)
	if err != nil {
		return "", false, err
	}
	v, err := k.Versions.Get(ctx, rev.TemplateVersionID)
	if err != nil {
		return "", false, err
	}
	declared, err := declaredResources(v.Files)
	if err != nil {
		return "", false, err
	}
	resourceType, ok = declared[configAddressOf(address)]
	return resourceType, ok, nil
}

// inState 这个实例地址此刻在栈的状态里。
func (k *Kernel) inState(ctx context.Context, stackID, address string) (bool, error) {
	items, err := k.Stacks.AddressInstances(ctx, stackID, address)
	if err != nil {
		return false, err
	}
	return slices.Contains(items, address), nil
}

// AddImport 登记一条导入（随下一次变更计划带上）。resourceType 可为空；给了就与模板里的声明核对。
// 栈须处于已同步 / 部分完成 / 空的状态：漂移待处理与需要核对的栈先核对、处理。
func (uc *StateOpUsecase) AddImport(ctx context.Context, userID, stackID string, in StateOpInput, resourceType string) (*StateOp, error) {
	in.Address, in.ExternalID, in.Note = strings.TrimSpace(in.Address), strings.TrimSpace(in.ExternalID), strings.TrimSpace(in.Note)
	if err := uc.add(ctx, userID, stackID, pc.StateOp{Kind: pc.OpImport, Address: in.Address, ExternalID: in.ExternalID},
		pc.OpSourceManual, resourceType, "", in.Note, ""); err != nil {
		return nil, err
	}
	return uc.latest(ctx, stackID, in.Address)
}

// ImportOrphan 从疑似孤儿资源的漂移项「导入到状态」：云上标识与资源类型取漂移项上的，清单来源记为 orphan。
// 漂移项的地址（执行时资源的地址）作为导入地址。
//
// 按用户限次（provision.export_rate_per_hour，与状态导出共用这个配置值，次数各算各的；见 Kernel.takeQuota）：
// 限次、登记、留痕在同一个事务里，只有登记成了的才计数（变更记录的动作码 import_orphan）。
func (uc *StateOpUsecase) ImportOrphan(ctx context.Context, userID, stackID, driftID string) (*StateOp, error) {
	items, err := uc.k.Drifts.ByIDs(ctx, stackID, []string{driftID})
	if err != nil {
		return nil, err
	}
	if len(items) != 1 {
		return nil, ErrNotFound
	}
	d := items[0]
	if d.Kind != pc.DriftOrphan || d.ExternalID == "" || d.Address == "" {
		return nil, detail(ErrDriftState, "the drift item is not an orphan resource of this stack with a resource address")
	}
	if err := uc.add(ctx, userID, stackID, pc.StateOp{Kind: pc.OpImport, Address: d.Address, ExternalID: d.ExternalID},
		pc.OpSourceOrphan, d.ResourceType, driftID, "从疑似孤儿资源导入", ""); err != nil {
		return nil, err
	}
	return uc.latest(ctx, stackID, d.Address)
}

// AddForget 登记一条移出（随下一次变更计划带上；执行后资源离开状态，云上不动）。模板里必须已不再声明这个资源
// （声明还在的话执行器直接报错，移出之后下一份计划还会把它重建）。confirmName 须等于栈名称。
func (uc *StateOpUsecase) AddForget(ctx context.Context, userID, stackID, address, confirmName, note string) (*StateOp, error) {
	if confirmName == "" {
		return nil, ErrConfirmMismatch
	}
	address = strings.TrimSpace(address)
	if err := uc.add(ctx, userID, stackID, pc.StateOp{Kind: pc.OpForget, Address: address},
		pc.OpSourceManual, "", "", strings.TrimSpace(note), confirmName); err != nil {
		return nil, err
	}
	return uc.latest(ctx, stackID, address)
}

// add 登记的公共部分：栈行锁内校验、写清单、留痕。
func (uc *StateOpUsecase) add(ctx context.Context, userID, stackID string, op pc.StateOp, source, resourceType, driftID, note, confirmName string) error {
	if err := uc.k.requirePhase3(); err != nil {
		return err
	}
	norm, err := pc.NormalizeStateOps([]pc.StateOp{op})
	if err != nil {
		return detail(ErrInvalid, "%s", strings.TrimPrefix(err.Error(), "provisioncontract: "))
	}
	op = norm[0]
	id, err := idgen.NewID()
	if err != nil {
		return err
	}
	return uc.k.inStackTxAs(ctx, userID, stackID, true, func(ctx context.Context, tx txrun.Tx, _ *Control, s *Stack) error {
		switch {
		case !slices.Contains([]string{pc.StackEmpty, pc.StackSynced, pc.StackPartial}, s.Status):
			return detail(ErrStackState, "the stack is %s; resolve it before recording state operations", s.Status)
		case op.Kind == pc.OpForget && s.Name != confirmName:
			return ErrConfirmMismatch
		}
		if err := stateOpsEditable(s); err != nil {
			return err
		}
		action := actCreate
		if source == pc.OpSourceOrphan {
			// 从孤儿资源导入按用户限次：留痕用单独的动作码，限次数的就是它。
			action = actImportOrphan
			if err := uc.k.takeQuota(ctx, tx, uc.counts, userID, action); err != nil {
				return err
			}
		}
		if op.Kind == pc.OpImport {
			declaredType, ok, err := uc.k.declaredType(ctx, s.ID, op.Address)
			if err != nil {
				return err
			}
			inState, err := uc.k.inState(ctx, s.ID, op.Address)
			if err != nil {
				return err
			}
			owner, _, err := uc.k.Stacks.OwnerOf(ctx, op.ExternalID, "")
			if err != nil {
				return err
			}
			switch {
			case !ok:
				return detail(ErrInvalid, "resource %s is not declared in the root module of the stack's template; declare it first",
					configAddressOf(op.Address))
			case resourceType != "" && resourceType != declaredType:
				return detail(ErrInvalid, "resource %s is declared as %s in the template, not %s", op.Address, declaredType, resourceType)
			case inState:
				return detail(ErrInvalid, "resource %s is already in the stack's state; run a read-only check instead", op.Address)
			case owner != "" && owner != s.ID:
				return detail(ErrInUse, "the cloud resource %s already belongs to another stack", op.ExternalID)
			}
		} else {
			inState, err := uc.k.inState(ctx, s.ID, op.Address)
			if err != nil {
				return err
			}
			_, declared, err := uc.k.declaredType(ctx, s.ID, op.Address)
			if err != nil {
				return err
			}
			switch {
			case !inState:
				return detail(ErrInvalid, "resource %s is not in the stack's state", op.Address)
			case declared:
				return detail(ErrInvalid, "resource %s is still declared in the stack's template; save a revision without it first, "+
					"otherwise the next plan would recreate it", configAddressOf(op.Address))
			}
		}
		// 上限数的是待处理的：它们会一起随下一次计划下发（此刻没有未了结的计划，不会有「已进计划」的）。
		open, err := uc.k.StateOps.List(ctx, s.ID, StateOpFilter{PendingOnly: true, Limit: pc.MaxStateOps})
		if err != nil {
			return err
		}
		if len(open) >= pc.MaxStateOps {
			return detail(ErrInvalid, "at most %d pending state operations per stack", pc.MaxStateOps)
		}
		row := &StateOp{
			ID: id, StackID: s.ID, Kind: op.Kind, Address: op.Address, ResourceType: resourceType, ExternalID: op.ExternalID,
			Source: source, Status: pc.OpPending, DriftID: driftID, Note: note,
		}
		if err := uc.k.StateOps.Add(ctx, tx, row, userID); err != nil {
			return err
		}
		d := map[string]any{"id": id, "kind": op.Kind, "address": op.Address, "external_id": op.ExternalID, "source": source}
		if resourceType != "" {
			d["resource_type"] = resourceType
		}
		summary := "登记导入"
		if op.Kind == pc.OpForget {
			summary = "登记移出"
		}
		return uc.k.record(ctx, tx, auditevent.Entry{
			ObjectType: objStateOp, ObjectID: id, ObjectName: s.Name, Scope: s.ID, Action: action, Summary: summary, Detail: d,
		})
	})
}

// stateOpsEditable 栈的状态操作清单此刻能不能改（登记、删除；纯函数，调用方持有栈行锁）：
//   - 栈在拆分 / 合并中：清单归迁移管；
//   - 有在途的运行：计划类运行可能已经带着此刻的清单下发到节点，之后登记的会在生成计划时被误标成
//     「计划里没有它」，之后删除的在执行时对不上；
//   - 有未了结的计划：清单的一部分已经进了那份计划，等它结束（或撤回它）再改。
func stateOpsEditable(s *Stack) error {
	switch {
	case s.TransferID != "":
		return detail(ErrStackBusy, "the stack takes part in a stack transfer")
	case s.ActiveRunID != "":
		return detail(ErrStackBusy, "the stack has a run in progress; change its state operations after the run finishes")
	case s.ActivePlanID != "":
		return detail(ErrStackBusy, "the stack has an open plan; withdraw it or wait for it to finish before changing state operations")
	}
	return nil
}

// Delete 删除一条未进计划的状态操作（待处理、失败、已取消）。已进计划或已完成的留作记录。
// 不受三期开关影响：关掉开关之后留下的清单仍然要能清理。
func (uc *StateOpUsecase) Delete(ctx context.Context, userID, stackID, id string) error {
	return uc.k.inStackTxAs(ctx, userID, stackID, true, func(ctx context.Context, tx txrun.Tx, _ *Control, s *Stack) error {
		if err := stateOpsEditable(s); err != nil {
			return err
		}
		if err := uc.k.StateOps.Delete(ctx, tx, s.ID, id, userID); err != nil {
			return err
		}
		return uc.k.record(ctx, tx, auditevent.Entry{ObjectType: objStateOp, ObjectID: id, ObjectName: s.Name, Scope: s.ID, Action: actDelete})
	})
}

// latest 栈上某个地址最新的一条操作。
func (uc *StateOpUsecase) latest(ctx context.Context, stackID, address string) (*StateOp, error) {
	items, err := uc.k.StateOps.List(ctx, stackID, StateOpFilter{Limit: 1000})
	if err != nil {
		return nil, err
	}
	for _, op := range items {
		if op.Address == address {
			return op, nil
		}
	}
	return nil, ErrNotFound
}
