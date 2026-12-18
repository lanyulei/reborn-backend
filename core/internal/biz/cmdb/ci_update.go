package biz

import (
	"context"
	"log/slog"
	"slices"
	"strings"
	"time"

	"github.com/lanyulei/reborn/backend/kit/cmdbcontract"
	"github.com/lanyulei/reborn/backend/kit/idgen"
	"github.com/lanyulei/reborn/backend/kit/paging"
)

func (uc *CIUsecase) Update(ctx context.Context, actor Actor, scope Scope, id string, expectedVersion int64, upd CIUpdate) (*CI, error) {
	next, changed, err := uc.update(ctx, actor, scope, id, expectedVersion, upd)
	if err != nil {
		return nil, err
	}
	if !changed {
		if err := uc.mask(ctx, next); err != nil {
			return nil, err
		}
		return next, nil
	}
	return uc.getMasked(ctx, id)
}

// update Update 的校验、合并与写入：返回合并后的资源（未回读、未脱敏）与是否有真实变化。
func (uc *CIUsecase) update(ctx context.Context, actor Actor, scope Scope, id string, expectedVersion int64, upd CIUpdate) (next *CI, changed bool, err error) {
	cur, err := uc.cis.Get(ctx, id)
	if err != nil {
		return nil, false, err
	}
	if cur.Version != expectedVersion {
		return nil, false, ErrCIVersionConflict
	}
	return uc.updateCurrent(ctx, actor, scope, cur, upd)
}

// updateCurrent 对刚读取的当前资源做校验、合并与写入（乐观锁条件 = 该读取的版本），返回合并后的资源
// （未回读、未脱敏）与是否有真实变化。导入走这里：它读一次当下状态后判定 skip / update，
// 不必像 Update 那样再读一遍做版本比对（导入行本来就不携带期望版本）。
func (uc *CIUsecase) updateCurrent(ctx context.Context, actor Actor, scope Scope, cur *CI, upd CIUpdate) (next *CI, changed bool, err error) {
	fields, err := uc.fields.ListByModel(ctx, cur.ModelCode)
	if err != nil {
		return nil, false, err
	}
	next, _, err = uc.applyUpdate(ctx, actor, scope, cur, fields, upd)
	if err != nil {
		return nil, false, err
	}
	before, after := diffCI(cur, next)
	if len(after) == 0 {
		return cur, false, nil
	}
	next.Version = cur.Version + 1
	next.UpdateUser, next.UpdateTime = actor.UserID, time.Now()
	h, err := newHistory(actor, cur.ID, ActionUpdate, map[string]any{"before": before, "after": after})
	if err != nil {
		return nil, false, err
	}
	if err := uc.cis.Update(ctx, next, cur.Version, h); err != nil {
		return nil, false, err
	}
	return next, true, nil
}

// Transition 状态流转：状态机校验；退役时按关系类型策略级联退役 dst 资源（restrict 则拒绝）。
// 级联闭包先整体算出，再与当前资源在同一事务内写入；scope 为调用者数据范围，
// 闭包内任一资源越权则整体拒绝。
func (uc *CIUsecase) Transition(ctx context.Context, actor Actor, scope Scope, id string, expectedVersion int64, to string) (*CI, error) {
	cur, err := uc.cis.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	if cur.Version != expectedVersion {
		return nil, ErrCIVersionConflict
	}
	if !CanTransition(cur.Status, to) {
		return nil, detail(ErrCITransitionInvalid, "%s → %s", cur.Status, to)
	}
	targets := []*CI{cur}
	if to == CIStatusRetired {
		manual := actor.source() == SourceManual
		// 受管资源在云上还在、由栈管着：人工不在这里退役（云上删掉之后云采集会把它退役）。先查根、再算级联、
		// 把下游也查一遍：退役一个不受管的资源不能顺带把栈管着的下游退役掉。
		if manual {
			if err := uc.checkManaged(ctx, cur); err != nil {
				return nil, err
			}
		}
		deps, err := uc.retireClosure(ctx, scope, cur)
		if err != nil {
			return nil, err
		}
		targets = append(targets, deps...)
		if manual {
			for _, t := range deps {
				if err := uc.checkManaged(ctx, t); err != nil {
					return nil, err
				}
			}
		}
	}
	now := time.Now()
	items := make([]*CI, 0, len(targets))
	histories := make([]*History, 0, len(targets))
	for _, t := range targets {
		next := *t
		next.Status = to
		next.Version = t.Version + 1
		next.UpdateUser, next.UpdateTime = actor.UserID, now
		h, err := newHistory(actor, t.ID, ActionTransition, map[string]any{
			"before": map[string]any{"status": t.Status}, "after": map[string]any{"status": to},
		})
		if err != nil {
			return nil, err
		}
		items = append(items, &next)
		histories = append(histories, h)
	}
	if err := uc.updateAll(ctx, items, histories); err != nil {
		return nil, err
	}
	if to == CIStatusRetired {
		uc.notifyRetired(ctx, actor, targets)
	}
	return uc.getMasked(ctx, id)
}

// notifyRetired 退役已提交后给负责人发 cmdb.ci.retired（根资源一条、级联的每个下游各一条）。
// 通知是事后旁路：写失败只记日志，不向调用方报错（退役已经生效）。
func (uc *CIUsecase) notifyRetired(ctx context.Context, actor Actor, targets []*CI) {
	if uc.retired == nil || len(targets) == 0 {
		return
	}
	root := targets[0]
	notices := make([]RetiredNotice, 0, len(targets))
	for i, t := range targets {
		notices = append(notices, RetiredNotice{CI: t, Cascaded: i > 0, Root: root, Operator: actor.UserID})
	}
	if err := uc.retired.NotifyRetired(ctx, notices); err != nil {
		slog.WarnContext(ctx, "cmdb: notify retired cis", "root", root.ID, "count", len(notices), "error", err)
	}
}

// updateAll 写入一组乐观锁更新：单条走 Update；多条优先同事务（CIBatchUpdater），
// 仓储不支持时自后向前逐条更新（依赖在前、根在后）。
func (uc *CIUsecase) updateAll(ctx context.Context, items []*CI, histories []*History) error {
	if len(items) > 1 {
		if b, ok := uc.cis.(CIBatchUpdater); ok {
			return b.UpdateBatch(ctx, items, histories)
		}
	}
	for i := len(items) - 1; i >= 0; i-- {
		if err := uc.cis.Update(ctx, items[i], items[i].Version-1, histories[i]); err != nil {
			return err
		}
	}
	return nil
}

// retireClosure 计算退役 root 时需级联退役的资源闭包（不含 root）：沿 outgoing 关系
// 广度优先遍历，visited 去重（环与菱形各只处理一次）；cascade_retire 的未退役 dst 纳入
// 闭包并继续展开，restrict 且仍有关联则拒绝；已退役的 dst 跳过；越权的 dst 整体拒绝。
// 返回的资源带读取时的当前版本。
// 展开要读的边由仓储一条语句取齐（RetireGraphRepo），判定在内存里按同样的遍历顺序重放
// （retireClosureOf）；仓储不具备该能力时退回逐类型分页遍历（retireClosureByType）。
func (uc *CIUsecase) retireClosure(ctx context.Context, scope Scope, root *CI) ([]*CI, error) {
	repo, ok := uc.relations.(RetireGraphRepo)
	if !ok {
		return uc.retireClosureByType(ctx, scope, root)
	}
	edges, err := repo.RetireEdges(ctx, root.ID)
	if err != nil {
		return nil, err
	}
	return retireClosureOf(scope, root, edges)
}

// retireOutgoing 一个资源的出边按关系类型分组；order 为类型首次出现的顺序（即仓储行序里
// 关系类型的顺序）。
type retireOutgoing struct {
	order  []*retireGroup
	byType map[string]*retireGroup
}

// retireGroup 某资源在一个关系类型下的出边（对端按仓储行序）。
type retireGroup struct {
	code, onDelete string
	cis            []*CI
}

// retireClosureOf 在取齐的出边上重放逐类型遍历，判定与 retireClosureByType 逐条一致：每个资源
// 依次处理它的各关系类型；非 cascade_retire 的类型只要有未删除的对端就拒绝整个退役（报错带条数），
// 处理时机同逐类型遍历——排在前面的类型先判定，所以同时命中多种拒绝原因时返回的错误相同；
// cascade_retire 的对端按行序 visited 去重，已退役的跳过且不展开，越权的整体拒绝，其余入闭包。
func retireClosureOf(scope Scope, root *CI, edges []*RetireEdge) ([]*CI, error) {
	outgoing := make(map[string]*retireOutgoing)
	for _, e := range edges {
		out, ok := outgoing[e.SrcID]
		if !ok {
			out = &retireOutgoing{byType: map[string]*retireGroup{}}
			outgoing[e.SrcID] = out
		}
		group, ok := out.byType[e.TypeCode]
		if !ok {
			group = &retireGroup{code: e.TypeCode, onDelete: e.OnDelete}
			out.byType[e.TypeCode] = group
			out.order = append(out.order, group)
		}
		group.cis = append(group.cis, e.CI)
	}
	visited := map[string]struct{}{root.ID: {}}
	var deps []*CI
	for queue := []*CI{root}; len(queue) > 0; queue = queue[1:] {
		ci := queue[0]
		out, ok := outgoing[ci.ID]
		if !ok {
			continue
		}
		for _, group := range out.order {
			if group.onDelete != OnDeleteCascadeRetire {
				return nil, detail(ErrCIInUse, "%d resources linked via %s", len(group.cis), group.code)
			}
			for _, peer := range group.cis {
				if _, ok := visited[peer.ID]; ok {
					continue
				}
				visited[peer.ID] = struct{}{}
				if peer.Status == CIStatusRetired {
					continue
				}
				if !scope.Allows(peer.ModelCode, peer.Env) {
					return nil, ErrScopeForbidden
				}
				deps = append(deps, peer)
				queue = append(queue, peer)
			}
		}
	}
	return deps, nil
}

// retireClosureByType 逐类型分页遍历的闭包计算（RetireGraphRepo 的退化路径，语义见 retireClosure）：
// 每个资源 × 每个适用的关系类型一次计数 + 逐页列举。
func (uc *CIUsecase) retireClosureByType(ctx context.Context, scope Scope, root *CI) ([]*CI, error) {
	visited := map[string]struct{}{root.ID: {}}
	typesByModel := map[string][]*RelationType{}
	var deps []*CI
	for queue := []*CI{root}; len(queue) > 0; queue = queue[1:] {
		ci := queue[0]
		types, ok := typesByModel[ci.ModelCode]
		if !ok {
			var err error
			if types, err = uc.relTypes.List(ctx, ci.ModelCode); err != nil {
				return nil, err
			}
			typesByModel[ci.ModelCode] = types
		}
		for _, t := range types {
			if t.SrcModel != ModelAny && t.SrcModel != ci.ModelCode {
				continue
			}
			// 逐页遍历（依赖数可能超过单页上限）。
			for page := int64(1); ; page++ {
				related, total, err := uc.relations.ListRelated(ctx, ci.ID, t.Code, DirectionOutgoing, "", page, paging.MaxPageSize)
				if err != nil {
					return nil, err
				}
				if page == 1 && total > 0 && t.OnDelete != OnDeleteCascadeRetire {
					return nil, detail(ErrCIInUse, "%d resources linked via %s", total, t.Code)
				}
				for _, r := range related {
					if _, ok := visited[r.CI.ID]; ok {
						continue
					}
					visited[r.CI.ID] = struct{}{}
					if r.CI.Status == CIStatusRetired {
						continue
					}
					if !scope.Allows(r.CI.ModelCode, r.CI.Env) {
						return nil, ErrScopeForbidden
					}
					deps = append(deps, r.CI)
					queue = append(queue, r.CI)
				}
				if int64(page*paging.MaxPageSize) >= total {
					break
				}
			}
		}
	}
	return deps, nil
}

// Delete 软删资源：仍有任何关系时拒绝（先解除关系）。关系数在仓储的删除事务内、锁住资源行之后判定，
// 与并发的关联写入互斥（这里不做无锁预检）。
func (uc *CIUsecase) Delete(ctx context.Context, actor Actor, id string) error {
	ci, err := uc.cis.Get(ctx, id)
	if err != nil {
		return err
	}
	if err := uc.checkReferencedBy(ctx, ci); err != nil {
		return err
	}
	if err := uc.checkManaged(ctx, ci); err != nil {
		return err
	}
	h, err := newHistory(actor, id, ActionDelete, map[string]any{"before": snapshot(ci)})
	if err != nil {
		return err
	}
	return uc.cis.SoftDelete(ctx, id, time.Now(), h)
}

// Unclaim 解除同步托管：资源改回人工维护，同步不再更新或退役它。
// 采集源里若仍有这台设备，下次同步会把它当作新资源（重名时进入同步冲突清单）。
// 它身上由同步建立的关联转为人工关联保留。关联类型上的"级联退役"不区分来源，对它照常生效
// （与人工资源一致）；之后被重新认领时，源端仍声明的关联由同步收回维护（见数据面 stmtRelationsAdopt）。
func (uc *CIUsecase) Unclaim(ctx context.Context, actor Actor, id string) (*CI, error) {
	ci, err := uc.cis.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	if !cmdbcontract.IsSyncSource(ci.Source) {
		return nil, ErrNotSyncManaged
	}
	// 由栈管着的资源不能解除同步：解除后外部标识被清掉，它就不再被认作受管，云采集还会为同一个云资源再建一条
	// 登记（重名，进同步冲突清单）。它的登记跟着栈走，不改为人工维护。
	if ref, err := uc.ManagedBy(ctx, "", ci); err != nil || ref != nil {
		if err != nil {
			return nil, err
		}
		return nil, detail(ErrCIInUse, "the resource %q is managed by a provisioning stack and cannot be detached from collection", ci.Name)
	}
	hid, err := idgen.NewID()
	if err != nil {
		return nil, err
	}
	if err := uc.cis.Unclaim(ctx, ci, actor, time.Now(), hid); err != nil {
		return nil, err
	}
	return uc.getMasked(ctx, id)
}

// GetDeleted 回收站中的资源（守卫与恢复用，未脱敏）。
func (uc *CIUsecase) GetDeleted(ctx context.Context, id string) (*CI, error) {
	return uc.cis.GetDeleted(ctx, id)
}

// Restore 从回收站恢复资源：类型须仍存在；名称 / 唯一规则冲突由仓储判定。
// 恢复后不重校验属性（字段定义可能已变化，与"存量值不重校验"同口径）。
func (uc *CIUsecase) Restore(ctx context.Context, actor Actor, id string) (*CI, error) {
	ci, err := uc.cis.GetDeleted(ctx, id)
	if err != nil {
		return nil, err
	}
	m, err := uc.models.Get(ctx, ci.ModelCode)
	if err != nil {
		return nil, err
	}
	// 与新建同口径：停用的类型不接受新的在册资源。
	if m.Status != ModelStatusEnabled {
		return nil, detail(ErrCIInvalid, "model %s is disabled", m.Code)
	}
	now := time.Now()
	ci.Version++
	ci.UpdateUser, ci.UpdateTime = actor.UserID, now
	h, err := newHistory(actor, id, ActionRestore, map[string]any{"after": snapshot(ci)})
	if err != nil {
		return nil, err
	}
	if err := uc.cis.Restore(ctx, ci, now, h); err != nil {
		return nil, err
	}
	return uc.getMasked(ctx, id)
}

// Purge 彻底删除回收站里的资源（物理删除，不可恢复）：只接受已软删的资源，未删除或不存在返回 ErrCINotFound。
// 与软删同口径，仍被别的资源的引用字段指着时拒绝；关系数由仓储在删除事务内锁住资源行后复核。
// 同一事务写一条 purge 历史作为留痕：只含名称 / 类型 / 状态 / 环境 / 负责人 / 标签 / 外部标识，不含属性值
// （属性里可能有敏感字段，而字段定义此后可能变化、类型也可能被删，读取时已无从按定义脱敏）。
// 该资源此前的变更历史不随之删除（历史表 append-only，由数据面按保留期清理）；全局变更审计里只有这条
// purge 记录仍可见（见仓储 historyRepo.List）。
func (uc *CIUsecase) Purge(ctx context.Context, actor Actor, id string) error {
	ci, err := uc.cis.GetDeleted(ctx, id)
	if err != nil {
		return err
	}
	if err := uc.checkReferencedBy(ctx, ci); err != nil {
		return err
	}
	h, err := newHistory(actor, id, ActionPurge, purgeDiff(ci))
	if err != nil {
		return err
	}
	return uc.cis.Purge(ctx, id, h)
}

// purgeDiff 彻底删除的留痕：基本信息快照，不带 attrs。顶层的 modelCode / env 供全局审计在资源行已不存在时
// 取类型与环境（仓储 historyRepo.List 按这两个键读）。
func purgeDiff(ci *CI) map[string]any {
	return map[string]any{
		"modelCode": ci.ModelCode,
		"env":       ci.Env,
		"before": map[string]any{
			"name": ci.Name, "status": ci.Status, "env": ci.Env, "owner": ci.Owner,
			"tags": slices.Clone(ci.Tags), "externalId": ci.ExternalID,
		},
	}
}

// ListOwnerCandidates 可选负责人。
func (uc *CIUsecase) ListOwnerCandidates(ctx context.Context, keyword string) ([]OwnerCandidate, error) {
	return uc.owners.ListOwnerCandidates(ctx, strings.TrimSpace(keyword), OwnerCandidateLimit)
}

// StateAtMaxChanges 时间点回溯最多倒推的变更条数（超过则拒绝：回溯跨度过大）。

// ReferenceGuard CIRepo 的可选能力：统计引用字段指向某个资源的在册资源数。
type ReferenceGuard interface {
	// CountReferencing 类型 fieldModel 下、字段 fieldCode 的取值等于 targetID 的未删除资源数。
	CountReferencing(ctx context.Context, fieldModel, fieldCode, targetID string) (int64, error)
}

// checkReferencedBy 别的资源的引用字段还指着这个资源时不允许删除（与删除类型、删除有关系的资源同一口径）：
// 删了就留下指向不存在资源的悬挂引用，页面上只剩一个 ID。被谁引用由字段定义决定（指向本类型的、未废弃的
// 引用字段），每个字段一条走属性 GIN 索引的计数。仓储不具备该能力（内存桩）时跳过。
func (uc *CIUsecase) checkReferencedBy(ctx context.Context, ci *CI) error {
	guard, ok := uc.cis.(ReferenceGuard)
	fieldsOf, ok2 := uc.models.(ModelDeleteGuard)
	if !ok || !ok2 {
		return nil
	}
	refs, err := fieldsOf.RefFields(ctx, ci.ModelCode)
	if err != nil {
		return err
	}
	for _, ref := range refs {
		model, code, found := strings.Cut(ref, ".")
		if !found {
			continue
		}
		n, err := guard.CountReferencing(ctx, model, code, strings.ToLower(ci.ID))
		if err != nil {
			return err
		}
		if n > 0 {
			return detail(ErrCIInUse, "referenced by %d resources through field %s", n, ref)
		}
	}
	return nil
}
