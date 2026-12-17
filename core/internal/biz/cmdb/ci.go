package biz

import (
	"context"
	"time"

	"github.com/lanyulei/reborn/backend/kit/idgen"
	"github.com/lanyulei/reborn/backend/kit/paging"
)

// CIDeps 资源用例的依赖。
type CIDeps struct {
	Models     ModelRepo
	Fields     FieldRepo
	RelTypes   RelationTypeRepo
	Cis        CIRepo
	Relations  RelationRepo
	History    HistoryRepo
	RelationUC *RelationUsecase
	Owners     OwnerDirectory
	// Envs 环境字典校验；nil = 不校验（测试替身）。严格模式下资源的环境必须取自字典的启用项。
	Envs EnvChecker
	// Retired 退役通知（cmdb.ci.retired）；nil = 不通知（测试替身）。
	Retired RetireNotifier
	// Managed 资源编排的受管标记；nil = 没有对接（测试替身）：资源一律不受管。
	Managed ManagedLookup
}

// RetiredNotice 一条退役通知：人工退役的资源本身（Cascaded = false）或随它级联退役的下游资源。
type RetiredNotice struct {
	CI       *CI
	Cascaded bool
	Root     *CI
	Operator string
}

// RetireNotifier 退役通知的出口（组合根用通知域的 NotificationWriter 实现）。退役已提交后调用，失败只记日志。
type RetireNotifier interface {
	NotifyRetired(ctx context.Context, notices []RetiredNotice) error
}

// 资源生命周期状态（字面量由 kit/cmdbcontract 统一，数据面对账写入同一取值）。
func NewCIUsecase(d CIDeps) *CIUsecase {
	return &CIUsecase{models: d.Models, fields: d.Fields, relTypes: d.RelTypes, cis: d.Cis, relations: d.Relations, history: d.History, relationUC: d.RelationUC, owners: d.Owners, envs: d.Envs, retired: d.Retired, managed: d.Managed}
}

// Create 创建资源：类型须启用；属性按字段定义全量校验；ref 字段指向存在且在调用者数据范围
// 内的资源（scope）。资源本身的环境是否在范围内由调用方（守卫）先行校验。
// 返回值重新读取并脱敏（与 Get / List 口径一致）。
func (uc *CIUsecase) Create(ctx context.Context, actor Actor, scope Scope, ci *CI) (*CI, error) {
	created, err := uc.create(ctx, actor, scope, ci)
	if err != nil {
		return nil, err
	}
	return uc.getMasked(ctx, created.ID)
}

// create Create 的校验与写入，返回写入后的资源（未回读、未脱敏）。导入走这里：它只用到资源 ID，
// 每行写入后不必再读一遍（也不存在「已写入、回读失败、这一行却被报成 error」的窗口）。
func (uc *CIUsecase) create(ctx context.Context, actor Actor, scope Scope, ci *CI) (*CI, error) {
	m, err := uc.models.Get(ctx, ci.ModelCode)
	if err != nil {
		return nil, err
	}
	if m.Status != ModelStatusEnabled {
		return nil, detail(ErrCIInvalid, "model %s is disabled", m.Code)
	}
	if err := uc.checkEnv(ctx, ci.Env); err != nil {
		return nil, err
	}
	fields, err := uc.fields.ListByModel(ctx, ci.ModelCode)
	if err != nil {
		return nil, err
	}
	// 创建时补字段缺省值（更新不补）；缺省值与其它属性一起校验归一。
	attrs, err := ValidateAttrs(fields, applyDefaults(fields, ci.Attrs), false)
	if err != nil {
		return nil, err
	}
	if err := uc.checkRefs(ctx, scope, fields, attrs); err != nil {
		return nil, err
	}
	id, err := idgen.NewID()
	if err != nil {
		return nil, err
	}
	now := time.Now()
	if ci.Status == "" {
		ci.Status = CIStatusActive
	}
	ci.ID, ci.Attrs = id, attrs
	ci.Source, ci.Version = actor.source(), 1
	ci.CreateUser, ci.UpdateUser, ci.CreateTime, ci.UpdateTime = actor.UserID, actor.UserID, now, now
	if ci.Tags == nil {
		ci.Tags = []string{}
	}
	h, err := newHistory(actor, ci.ID, ActionCreate, map[string]any{"after": snapshot(ci)})
	if err != nil {
		return nil, err
	}
	if err := uc.cis.Create(ctx, ci, h); err != nil {
		return nil, err
	}
	return ci, nil
}

// getMasked 读取资源并脱敏（写接口的返回值；与 Get / List 口径一致）。
func (uc *CIUsecase) getMasked(ctx context.Context, id string) (*CI, error) {
	ci, err := uc.cis.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	if err := uc.mask(ctx, ci); err != nil {
		return nil, err
	}
	return ci, nil
}

// GetByID 资源详情（不含关联统计；守卫与编排用）。
func (uc *CIUsecase) GetByID(ctx context.Context, id string) (*CI, error) {
	return uc.cis.Get(ctx, id)
}

// GetByIDs 按 ID 批量读取未删除资源（未脱敏；不存在的 ID 静默略过，调用方按需核对）。
// 供守卫与其它域（故障卡片等）一次取齐多条资源，代替逐条 GetByID。
func (uc *CIUsecase) GetByIDs(ctx context.Context, ids []string) ([]*CI, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	return uc.cis.GetByIDs(ctx, ids)
}

// Get 资源详情 + 各适用关系类型两个方向的关联统计。受限调用者（scope）的统计只计范围内的
// 对端，与关联列表同口径；资源本身是否在范围内由调用方（守卫）校验。
func (uc *CIUsecase) Get(ctx context.Context, scope Scope, id string) (*CI, []RelationSummary, error) {
	ci, err := uc.cis.Get(ctx, id)
	if err != nil {
		return nil, nil, err
	}
	if err := uc.mask(ctx, ci); err != nil {
		return nil, nil, err
	}
	types, err := uc.relTypes.List(ctx, ci.ModelCode)
	if err != nil {
		return nil, nil, err
	}
	counts, err := uc.relationCounts(ctx, scope, id)
	if err != nil {
		return nil, nil, err
	}
	summaries := make([]RelationSummary, 0, len(types)*2)
	for _, t := range types {
		if t.SrcModel == ModelAny || t.SrcModel == ci.ModelCode {
			summaries = append(summaries, RelationSummary{
				RelationType: t.Code, Direction: DirectionOutgoing, Name: t.ForwardName,
				TargetModel: t.DstModel, Count: counts[RelationKey{t.Code, DirectionOutgoing}],
			})
		}
		if t.DstModel == ModelAny || t.DstModel == ci.ModelCode {
			summaries = append(summaries, RelationSummary{
				RelationType: t.Code, Direction: DirectionIncoming, Name: t.BackwardName,
				TargetModel: t.SrcModel, Count: counts[RelationKey{t.Code, DirectionIncoming}],
			})
		}
	}
	return ci, summaries, nil
}

// relationCounts 当前资源各关系类型两个方向的关联数。受限调用者只计范围内的对端：关联列表
// （ListRelatedScoped）对范围外对端「不泄露名称与数量」，统计若仍按全部对端计，数字减去
// 列表条数就是范围外对端数。仓储不具备按范围计数的能力（仅内存桩）时不下发统计——
// 宁可少显示，也不退回不按范围计数。
func (uc *CIUsecase) relationCounts(ctx context.Context, scope Scope, ciID string) (map[RelationKey]int64, error) {
	if scope.Unrestricted {
		return uc.relations.CountByCI(ctx, ciID)
	}
	r, ok := uc.relations.(ScopedRelationRepo)
	if !ok {
		return map[RelationKey]int64{}, nil
	}
	return r.CountByCIIn(ctx, ciID, scope.Filter())
}

// Search 全局搜索（limit 非法时取 20，上限 SearchMaxLimit）。
func (uc *CIUsecase) Search(ctx context.Context, filter SearchFilter) ([]*SearchHit, error) {
	if filter.Limit <= 0 {
		filter.Limit = 20
	}
	filter.Limit = min(filter.Limit, SearchMaxLimit)
	hits, err := uc.cis.Search(ctx, filter)
	if err != nil {
		return nil, err
	}
	cis := make([]*CI, 0, len(hits))
	for _, h := range hits {
		cis = append(cis, h.CI)
	}
	if err := uc.maskAll(ctx, cis); err != nil {
		return nil, err
	}
	for _, h := range hits {
		// 以"是否属性命中"判定（敏感字段编码恰为 name / tags 时也须脱敏）；
		// 未标注 Attr 的仓储按字段名兜底。
		attr := h.Attr || (h.Field != "name" && h.Field != "externalId" && h.Field != "tags")
		if attr && h.CI.Attrs[h.Field] == MaskedValue {
			h.Value = MaskedValue
		}
	}
	return hits, nil
}

// List 分页查询资源（filter.Cursor 非空时为键集分页，返回值 nextCursor 由 service 取末行构造）。
func (uc *CIUsecase) List(ctx context.Context, filter CIFilter, page, pageSize int64) ([]*CI, int64, error) {
	page, pageSize = paging.Normalize(page, pageSize)
	if filter.Cursor != "" {
		if _, _, err := DecodeCursor(filter.Cursor); err != nil {
			return nil, 0, err
		}
	}
	// 敏感字段不可作为过滤条件（等值过滤即取值探测）。未指定类型时由仓储按行所属类型排除。
	if len(filter.Attrs) > 0 && filter.ModelCode != "" {
		fields, err := uc.fields.ListByModel(ctx, filter.ModelCode)
		if err != nil {
			return nil, 0, err
		}
		for _, code := range sensitiveCodes(fields) {
			if _, ok := filter.Attrs[code]; ok {
				return nil, 0, detail(ErrCIInvalid, "field %q is sensitive and cannot be used as a filter", code)
			}
		}
		normalizeAttrFilter(fields, filter.Attrs)
	}
	items, total, err := uc.cis.List(ctx, filter, page, pageSize)
	if err != nil {
		return nil, 0, err
	}
	if err := uc.maskAll(ctx, items); err != nil {
		return nil, 0, err
	}
	return items, total, nil
}

// ListHistory 全局变更审计，不按调用者数据范围裁剪（系统链路用：故障管理的变更关联等）。
// 面向用户的查询走 ListHistoryScoped。
func (uc *CIUsecase) ListHistory(ctx context.Context, filter HistoryFilter, page, pageSize int64) ([]*History, int64, error) {
	return uc.ListHistoryScoped(ctx, Scope{Unrestricted: true}, filter, page, pageSize)
}

// ListHistoryScoped 全局变更审计（diff 中的敏感属性脱敏；受限调用者的关联历史抹去范围外的对端，
// 见 maskHistories）。filter 的 ModelCodes / Envs 由数据范围守卫叠加。
func (uc *CIUsecase) ListHistoryScoped(ctx context.Context, scope Scope, filter HistoryFilter, page, pageSize int64) ([]*History, int64, error) {
	page, pageSize = paging.Normalize(page, pageSize)
	items, total, err := uc.history.List(ctx, filter, page, pageSize)
	if err != nil {
		return nil, 0, err
	}
	if err := uc.maskHistories(ctx, scope, items); err != nil {
		return nil, 0, err
	}
	return items, total, nil
}

// mask 按类型敏感字段把属性值替换为占位值。
