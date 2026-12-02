package testfake

import (
	"slices"
	"sync"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cmdb"
)

// 编译期断言：视图类型实现 cmdb 域全部仓储接口。
var (
	_ biz.ModelRepo        = cmdbModelView{}
	_ biz.FieldRepo        = cmdbFieldView{}
	_ biz.RelationTypeRepo = cmdbRelationTypeView{}
	_ biz.CIRepo           = cmdbCIView{}
	_ biz.RelationRepo     = cmdbRelationView{}
	// 批量读取 / 更新能力（生产仓储实现，桩对齐其语义，端到端测试才走得到同一分支）。
	_ biz.CIBatchLookup = cmdbCIView{}
	// 按数据范围过滤的可选能力（生产仓储实现，桩对齐其语义，受限用户的端到端测试才走得到同一分支）。
	_ biz.ScopedRelationRepo   = cmdbRelationView{}
	_ biz.RelationPrecheckRepo = cmdbRelationView{}
	_ biz.RetireGraphRepo      = cmdbRelationView{}
	_ biz.HistoryRepo          = cmdbHistoryView{}
	_ biz.ViewRepo             = cmdbViewView{}
	_ biz.ScopeRepo            = cmdbScopeView{}
)

// CmdbStore 是 cmdb 域六个仓储接口的内存实现，语义对齐 data 层：唯一约束、
// 外键、乐观锁、软删、历史同"事务"（顺序写入）。经各 *View 方法暴露视图。
type CmdbStore struct {
	mu        sync.RWMutex
	models    map[string]*cmdbModelEntry
	fields    map[string]*biz.Field
	relTypes  map[string]*cmdbRelationTypeEntry
	cis       map[string]*cmdbCIEntry
	relations map[string]*biz.Relation
	histories []*biz.History
	views     map[string]*biz.ModelView
	scopes    map[string]*biz.RoleScope
	// 洞察相关：模型分组（预置内置分组）、收藏（userID -> 模型编码）、模型变更审计。
	groups       map[string]*biz.ModelGroup
	favorites    map[string][]string
	schemaAudits []*biz.SchemaAudit
	// 唯一规则（ID -> 规则）；资源的重复判定按规则即时计算，口径同 migrations 0049 的键函数。
	uniqueRules map[string]*biz.UniqueRule
	// 保存的视图（userID/modelCode -> 视图）。
	ciViews map[string][]*biz.CIView
}

type cmdbModelEntry struct {
	model   biz.Model
	deleted bool
}

type cmdbRelationTypeEntry struct {
	t       biz.RelationType
	deleted bool
}

type cmdbCIEntry struct {
	ci      biz.CI
	deleted bool
}

// NewCmdbStore new a CmdbStore。
func NewCmdbStore() *CmdbStore {
	return &CmdbStore{
		models:      make(map[string]*cmdbModelEntry),
		fields:      make(map[string]*biz.Field),
		relTypes:    make(map[string]*cmdbRelationTypeEntry),
		cis:         make(map[string]*cmdbCIEntry),
		relations:   make(map[string]*biz.Relation),
		views:       make(map[string]*biz.ModelView),
		scopes:      make(map[string]*biz.RoleScope),
		groups:      builtinGroups(),
		favorites:   make(map[string][]string),
		uniqueRules: make(map[string]*biz.UniqueRule),
	}
}

// Models 返回 biz.ModelRepo 视图。
func (s *CmdbStore) Models() biz.ModelRepo { return cmdbModelView{s} }

// Fields 返回 biz.FieldRepo 视图。
func (s *CmdbStore) Fields() biz.FieldRepo { return cmdbFieldView{s} }

// RelationTypes 返回 biz.RelationTypeRepo 视图。
func (s *CmdbStore) RelationTypes() biz.RelationTypeRepo { return cmdbRelationTypeView{s} }

// CIs 返回 biz.CIRepo 视图。
func (s *CmdbStore) CIs() biz.CIRepo { return cmdbCIView{s} }

// Relations 返回 biz.RelationRepo 视图。
func (s *CmdbStore) Relations() biz.RelationRepo { return cmdbRelationView{s} }

// Histories 返回 biz.HistoryRepo 视图。
func (s *CmdbStore) Histories() biz.HistoryRepo { return cmdbHistoryView{s} }

func (s *CmdbStore) ciCount(modelCode string) int64 {
	var n int64
	for _, e := range s.cis {
		if !e.deleted && e.ci.ModelCode == modelCode {
			n++
		}
	}
	return n
}

func (s *CmdbStore) relationCount(typeCode string) int64 {
	var n int64
	for _, r := range s.relations {
		if r.TypeCode == typeCode {
			n++
		}
	}
	return n
}

func cloneCI(ci *biz.CI) *biz.CI {
	cp := *ci
	cp.Tags = slices.Clone(ci.Tags)
	cp.Attrs = make(map[string]any, len(ci.Attrs))
	for k, v := range ci.Attrs {
		cp.Attrs[k] = v
	}
	return &cp
}
