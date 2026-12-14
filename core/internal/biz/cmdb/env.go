package biz

import (
	"context"
	"strings"
	"time"
)

// DefaultEnvSort 新建环境的缺省顺序。
const DefaultEnvSort int32 = 500

// MaxTagSuggestions 标签候选一次最多返回的个数。
const MaxTagSuggestions = 50

// Env 环境字典的一项（cmdb_env）。
type Env struct {
	Code    string
	Name    string
	Sort    int32
	Enabled bool
	// CICount / SourceCount / ClusterCount 使用该环境的未删除资源 / 采集源 / 容器集群数（只读查询附带）。
	CICount      int64
	SourceCount  int64
	ClusterCount int64
	CreateTime   time.Time
	UpdateTime   time.Time
}

// EnvUpdate 环境部分更新；nil 不更新（标识不可改）。
type EnvUpdate struct {
	Name    *string
	Sort    *int32
	Enabled *bool
}

// EnvRepo 环境字典仓储接口。
type EnvRepo interface {
	// List 全部环境（sort、code 升序），含使用计数。
	List(ctx context.Context) ([]*Env, error)
	// Get 不存在返回 ErrEnvNotFound。
	Get(ctx context.Context, code string) (*Env, error)
	// Create 标识冲突返回 ErrEnvCodeExists。
	Create(ctx context.Context, e *Env) error
	Update(ctx context.Context, code string, upd EnvUpdate) error
	// Delete 仍被使用时返回 ErrEnvInUse（计数与删除同一语句）。
	Delete(ctx context.Context, code string) error
}

// TagVocabulary 资源标签的只读词表（data 由 cmdb_ci.tags 聚合实现）。
type TagVocabulary interface {
	// TagSuggestions 某个模型（为空 = 全部）的资源上出现过的标签，按使用次数降序，至多 limit 个；keyword 为前缀过滤。
	TagSuggestions(ctx context.Context, modelCode, keyword string, limit int) ([]string, error)
}

// EnvPolicy 环境字典的策略（来自 core 配置 cmdb.env_strict）。
type EnvPolicy struct {
	// Strict 为 true 时资源与采集源的环境必须是字典里启用的项；false（缺省）时字典只作候选。
	Strict bool
}

// EnvChecker 环境取值校验：资源 / 采集源写入前调用。CIDeps / SyncUsecase 里为 nil 时不校验（测试替身、未接字典）。
type EnvChecker interface {
	// CheckEnv 空环境恒通过；非严格模式恒通过；严格模式下不在字典或已停用返回 ErrEnvUnknown。
	CheckEnv(ctx context.Context, env string) error
}

// EnvUsecase 环境字典用例：字典维护、严格模式校验、标签候选。
type EnvUsecase struct {
	envs   EnvRepo
	tags   TagVocabulary
	audits SchemaAuditRepo
	policy EnvPolicy
}

// NewEnvUsecase new an EnvUsecase.
func NewEnvUsecase(envs EnvRepo, tags TagVocabulary, audits SchemaAuditRepo, policy EnvPolicy) *EnvUsecase {
	return &EnvUsecase{envs: envs, tags: tags, audits: audits, policy: policy}
}

// Strict 当前是否为严格模式。
func (uc *EnvUsecase) Strict() bool { return uc.policy.Strict }

// List 全部环境；enabledOnly 只返回启用项。
func (uc *EnvUsecase) List(ctx context.Context, enabledOnly bool) ([]*Env, error) {
	items, err := uc.envs.List(ctx)
	if err != nil || !enabledOnly {
		return items, err
	}
	out := items[:0]
	for _, e := range items {
		if e.Enabled {
			out = append(out, e)
		}
	}
	return out, nil
}

// Create 新增环境（启用；Sort 为 0 时取缺省顺序）。标识两端空白去掉后不能为空。
func (uc *EnvUsecase) Create(ctx context.Context, e *Env) (*Env, error) {
	e.Code = strings.TrimSpace(e.Code)
	e.Name = strings.TrimSpace(e.Name)
	if e.Code == "" || e.Name == "" {
		return nil, detail(ErrEnvUnknown, "code and name are required")
	}
	if e.Sort == 0 {
		e.Sort = DefaultEnvSort
	}
	now := time.Now()
	e.Enabled, e.CreateTime, e.UpdateTime = true, now, now
	if err := uc.envs.Create(ctx, e); err != nil {
		return nil, err
	}
	created, err := uc.envs.Get(ctx, e.Code)
	if err != nil {
		return nil, err
	}
	recordSchemaAudit(ctx, uc.audits, AuditTargetEnv, created.Code, created.Name, "", AuditActionCreate, nil, envAuditMap(created))
	return created, nil
}

// Update 更新名称、顺序、启用状态。
func (uc *EnvUsecase) Update(ctx context.Context, code string, upd EnvUpdate) (*Env, error) {
	before, err := uc.envs.Get(ctx, code)
	if err != nil {
		return nil, err
	}
	if upd.Name != nil {
		name := strings.TrimSpace(*upd.Name)
		if name == "" {
			return nil, detail(ErrEnvUnknown, "name is required")
		}
		upd.Name = &name
	}
	if err := uc.envs.Update(ctx, code, upd); err != nil {
		return nil, err
	}
	after, err := uc.envs.Get(ctx, code)
	if err != nil {
		return nil, err
	}
	b, a := diffAuditMaps(envAuditMap(before), envAuditMap(after))
	if len(a) > 0 {
		recordSchemaAudit(ctx, uc.audits, AuditTargetEnv, code, after.Name, "", AuditActionUpdate, b, a)
	}
	return after, nil
}

// Delete 删除环境：仍有资源 / 采集源 / 容器集群使用时拒绝（ErrEnvInUse）。
func (uc *EnvUsecase) Delete(ctx context.Context, code string) error {
	e, err := uc.envs.Get(ctx, code)
	if err != nil {
		return err
	}
	if n := e.CICount + e.SourceCount + e.ClusterCount; n > 0 {
		return detail(ErrEnvInUse, "%d cis, %d sources, %d clusters", e.CICount, e.SourceCount, e.ClusterCount)
	}
	if err := uc.envs.Delete(ctx, code); err != nil {
		return err
	}
	recordSchemaAudit(ctx, uc.audits, AuditTargetEnv, code, e.Name, "", AuditActionDelete, envAuditMap(e), nil)
	return nil
}

// CheckEnv implements EnvChecker。
func (uc *EnvUsecase) CheckEnv(ctx context.Context, env string) error {
	if env == "" || !uc.policy.Strict {
		return nil
	}
	e, err := uc.envs.Get(ctx, env)
	if err != nil {
		if ErrEnvNotFound.Is(err) {
			return detail(ErrEnvUnknown, "env %q is not in the dictionary", env)
		}
		return err
	}
	if !e.Enabled {
		return detail(ErrEnvUnknown, "env %q is disabled", env)
	}
	return nil
}

// TagSuggestions 标签候选；未接词表时返回空。
func (uc *EnvUsecase) TagSuggestions(ctx context.Context, modelCode, keyword string) ([]string, error) {
	if uc.tags == nil {
		return []string{}, nil
	}
	return uc.tags.TagSuggestions(ctx, modelCode, strings.TrimSpace(keyword), MaxTagSuggestions)
}

func envAuditMap(e *Env) map[string]any {
	return map[string]any{"code": e.Code, "name": e.Name, "sort": e.Sort, "enabled": e.Enabled}
}
