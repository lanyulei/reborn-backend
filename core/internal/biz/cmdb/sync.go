package biz

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"slices"
	"time"

	"github.com/lanyulei/reborn/backend/kit/cmdbcontract"
	"github.com/lanyulei/reborn/backend/kit/idgen"
	"github.com/lanyulei/reborn/backend/kit/netguard"
	"github.com/lanyulei/reborn/backend/kit/paging"
	"github.com/lanyulei/reborn/backend/kit/secretbox"
)

// 采集源缺省参数（秒）。
const (
	DefaultSyncIntervalSeconds = 3600
	DefaultSyncGraceSeconds    = 86400
)

// SyncSource 采集源领域模型（凭据只持有密文，且仅在写路径经过 biz）。
type SyncSource struct {
	ID                 string
	Name               string
	Provider           string
	Config             []byte
	HasCredential      bool
	Env                string
	IntervalSeconds    int32
	GracePeriodSeconds int32
	Enabled            bool
	NextRunTime        *time.Time
	LastRunID          string
	LastRunTime        *time.Time
	LastStatus         string
	ActiveTask         bool
	WebhookEnabled     bool
	// StaleCount 由该采集源同步、当前陈旧且未删除的资源数（列表与详情展示；创建 / 更新时忽略）。
	StaleCount int64
	Version    int64
	CreateUser string
	UpdateUser string
	CreateTime time.Time
	UpdateTime time.Time
}

// SyncSourceFilter 采集源列表过滤。
type SyncSourceFilter struct {
	Keyword  string
	Provider string
}

// SyncSourceUpdate 采集源更新（整体替换；Credential nil = 保留旧密文）。
type SyncSourceUpdate struct {
	Name               string
	Config             []byte
	Credential         []byte
	Env                string
	IntervalSeconds    int32
	GracePeriodSeconds int32
	Enabled            bool
}

// SyncTask 同步任务（控制面只创建手动任务）。
type SyncTask struct {
	ID         string
	SourceID   string
	Trigger    string
	Status     string
	CreateUser string
	CreateTime time.Time
}

// SyncRun 同步运行记录。
type SyncRun struct {
	ID          string
	SourceID    string
	TaskID      string
	Status      string
	Discovered  int32
	Created     int32
	Updated     int32
	Unchanged   int32
	Disappeared int32
	Retired     int32
	Failed      int32
	Error       string
	Errors      []cmdbcontract.RunError
	StartTime   time.Time
	FinishTime  *time.Time
}

// SyncSourceRepo 采集源仓储接口。
type SyncSourceRepo interface {
	// Create 落库；名称冲突返回 ErrSourceNameExists。提供方是插件（非内置）时，仓储在同一事务
	// 内先对该插件的登记行加共享锁再插入，登记行已不在返回 ErrSourceInvalid（SourceProviderGone）：
	// 与插件包的删除 / 移除插件（对登记行加排他锁后才做引用检查）互斥，用例层的
	// 「提供方已登记」检查与落库之间不会漏掉并发的删除。
	Create(ctx context.Context, src *SyncSource, credential []byte) error
	Get(ctx context.Context, id string) (*SyncSource, error)
	List(ctx context.Context, filter SyncSourceFilter, page, pageSize int64) ([]*SyncSource, int64, error)
	// Update 乐观锁更新（version 不匹配返回 ErrSourceVersionConflict）；credential nil = 保留。
	// next_run_time 不整行回写：调度器推进它时不升 version，写回调用方读到的值会把刚推进的计划时间
	// 拉回去。仓储按行内旧值与库内时钟调整——更新后启用且为空时置为 now()，周期变化时不晚于
	// now() + 新周期，其余保持调度器维护的值；src.NextRunTime 只是给不带调度器的内存桩的提示。
	Update(ctx context.Context, src *SyncSource, expectedVersion int64, credential []byte) error
	SoftDelete(ctx context.Context, id string, now time.Time) error
	// SetWebhookHash 写回调令牌哈希；nil = 停用。
	SetWebhookHash(ctx context.Context, id string, hash []byte) error
}

// SyncTaskRepo 任务仓储接口（控制面只插入手动任务）。
type SyncTaskRepo interface {
	// Create 插入任务；同源已有未完成任务返回 ErrSyncBusy（partial unique index 兜底）。
	Create(ctx context.Context, task *SyncTask) error
}

// SyncRunRepo 运行记录仓储接口（控制面只读）。
type SyncRunRepo interface {
	ListBySource(ctx context.Context, sourceID, status string, page, pageSize int64) ([]*SyncRun, int64, error)
	// ClaimConflict 把冲突行绑定到已有资源：资源的来源改为该采集源、外部标识改为冲突行的标识，
	// 版本 +1、写历史并移除冲突行（一事务，与对账互斥）。冲突行不存在返回 ErrSourceInvalid；
	// 资源不存在 / 不是该类型返回 ErrCINotFound；资源已由同步维护返回 ErrCIInvalid；
	// 该外部标识已有在册资源返回 ErrCIDuplicate。
	ClaimConflict(ctx context.Context, claim *ConflictClaim) error
	// ListConflicts 采集源当前未解决的同步冲突（最早出现的在前）。
	ListConflicts(ctx context.Context, sourceID string, page, pageSize int64) ([]*SyncConflict, int64, error)
	// ConflictsCapped 该采集源是否有类型的冲突数达到留存上限（清单不完整）。
	ConflictsCapped(ctx context.Context, sourceID string) (bool, error)
}

// ScopedConflictRepo 冲突清单仓储的可选能力：按调用者可见类型过滤清单与封顶判定。
// 清单带着采集到的资源名称与外部标识，数据范围外的类型不该看得到。生产仓储必须实现
// （编译期断言）；未实现时（内存桩）受限调用者得到空清单，不退回全量。
type ScopedConflictRepo interface {
	// ListConflictsIn 同 ListConflicts，但只取 modelCodes 内类型的冲突行（空集合 = 无结果）。
	ListConflictsIn(ctx context.Context, sourceID string, modelCodes []string, page, pageSize int64) ([]*SyncConflict, int64, error)
	// ConflictsCappedIn 同 ConflictsCapped，但只看 modelCodes 内的类型。
	ConflictsCappedIn(ctx context.Context, sourceID string, modelCodes []string) (bool, error)
}

// ConflictClaim 认领参数。
type ConflictClaim struct {
	SourceID   string
	ModelCode  string
	ExternalID string
	CIID       string
	Actor      Actor
	At         time.Time
	// HistoryID 历史记录 ID（仓储在事务内按实际的前后值写入）。
	HistoryID string
}

// SyncConflict 一条未解决的同步冲突（数据面对账时写入，控制面只读）。
type SyncConflict struct {
	ModelCode  string
	ModelName  string
	ExternalID string
	Name       string
	Reason     string
	FirstSeen  time.Time
	LastSeen   time.Time
}

// CredentialSealer 凭据加密器（data 层以 kit/secretbox 实现；只写不读）。
type CredentialSealer interface {
	// Seal 加密明文；未配置主密钥返回 ErrSecretUnavailable。
	Seal(plaintext string) ([]byte, error)
}

// PluginCatalog 跨域窄接口（插件登记域实现）：采集器插件的登记情况。
type PluginCatalog interface {
	// CollectorRegistered 报告 name 是否是登记在 cmdb 分组下的插件名。
	CollectorRegistered(ctx context.Context, name string) (bool, error)
	// Collectors 列出登记在 cmdb 分组下的全部采集器插件，按插件名升序。
	Collectors(ctx context.Context) ([]CollectorPlugin, error)
}

// CollectorPlugin 一个已登记的采集器插件（cmdb 分组）。
type CollectorPlugin struct {
	// Name 插件名：采集源的 provider 取它。
	Name string
	// Title 展示名。
	Title string
	// Models 该采集器写入的资源类型编码。
	Models []string
	// Enabled 所属插件包是否启用。
	Enabled bool
}

// SyncProvider 采集源可用的一个提供方：内置提供方，或登记在 cmdb 分组下的采集器插件。
type SyncProvider struct {
	Name string
	// Title 展示名；内置提供方为空（由前端给出）。
	Title   string
	Builtin bool
	// Models 该提供方写入的资源类型编码。
	Models []string
	// Enabled 是否可用：内置恒为 true；插件取其所属插件包的启用状态。
	Enabled bool
}

// ProviderUsageRepo 采集源对提供方的引用情况（采集源仓储实现；插件登记域删除插件前据此判定）。
type ProviderUsageRepo interface {
	// ProvidersInUse 返回 providers 中仍被未删除采集源引用的那些（去重、升序）。
	ProvidersInUse(ctx context.Context, providers []string) ([]string, error)
}

// SyncUsecase 同步控制面用例：采集源 CRUD、手动触发、运行记录。
type SyncUsecase struct {
	sources SyncSourceRepo
	tasks   SyncTaskRepo
	runs    SyncRunRepo
	sealer  CredentialSealer
	// plugins 采集器插件目录；nil = 不支持插件提供方（只认内置提供方）。
	plugins PluginCatalog
	// envs 环境字典校验；nil = 不校验。严格模式下采集源的环境必须取自字典的启用项。
	envs EnvChecker
}

// NewSyncUsecase new a SyncUsecase.
func NewSyncUsecase(sources SyncSourceRepo, tasks SyncTaskRepo, runs SyncRunRepo, sealer CredentialSealer, plugins PluginCatalog, envs EnvChecker) *SyncUsecase {
	return &SyncUsecase{sources: sources, tasks: tasks, runs: runs, sealer: sealer, plugins: plugins, envs: envs}
}

// checkEnv 采集源环境的字典校验（严格模式）；未接字典时恒通过。
func (uc *SyncUsecase) checkEnv(ctx context.Context, env string) error {
	if uc.envs == nil {
		return nil
	}
	return uc.envs.CheckEnv(ctx, env)
}

// ListProviders 列出采集源可用的提供方：内置提供方在前（cmdbcontract.Providers 的顺序），
// 随后是登记在 cmdb 分组下的采集器插件（按插件名升序）；未接插件目录时只有内置提供方。
func (uc *SyncUsecase) ListProviders(ctx context.Context) ([]SyncProvider, error) {
	builtins := cmdbcontract.Providers()
	out := make([]SyncProvider, 0, len(builtins))
	for _, name := range builtins {
		out = append(out, SyncProvider{Name: name, Builtin: true, Models: cmdbcontract.ProviderModels(name), Enabled: true})
	}
	if uc.plugins == nil {
		return out, nil
	}
	collectors, err := uc.plugins.Collectors(ctx)
	if err != nil {
		return nil, err
	}
	for i := range collectors {
		c := &collectors[i]
		out = append(out, SyncProvider{Name: c.Name, Title: c.Title, Models: c.Models, Enabled: c.Enabled})
	}
	return out, nil
}

// validateConfig 按提供方校验配置，返回规范化后的 JSON。内置提供方按契约解码（拒绝未知键，避免凭据
// 误入配置）；其余的 provider 必须是登记在 cmdb 分组下的插件名，配置是插件自己定义的 JSON 对象。
func (uc *SyncUsecase) validateConfig(ctx context.Context, provider string, raw []byte) ([]byte, error) {
	if !cmdbcontract.IsBuiltinProvider(provider) {
		registered := false
		if uc.plugins != nil {
			var err error
			if registered, err = uc.plugins.CollectorRegistered(ctx, provider); err != nil {
				return nil, err
			}
		}
		if !registered {
			return nil, detail(ErrSourceInvalid, "unknown provider %q: neither a builtin provider nor a registered cmdb plugin", provider)
		}
		cfg, err := cmdbcontract.ValidatePluginConfig(raw)
		if err != nil {
			return nil, detail(ErrSourceInvalid, "%v", err)
		}
		return cfg, nil
	}
	cfg, err := cmdbcontract.DecodeConfig(provider, raw)
	if err != nil {
		if errors.Is(err, cmdbcontract.ErrConfigInvalid) {
			return nil, detail(ErrSourceInvalid, "%v", err)
		}
		return nil, err
	}
	return json.Marshal(cfg)
}

// Create 创建采集源：配置按提供方校验，凭据加密后落库，首个计划时间 = 现在（启用时立即可被调度）。
func (uc *SyncUsecase) Create(ctx context.Context, actor Actor, src *SyncSource, credential string) (*SyncSource, error) {
	cfg, err := uc.validateConfig(ctx, src.Provider, src.Config)
	if err != nil {
		return nil, err
	}
	if err := uc.checkEnv(ctx, src.Env); err != nil {
		return nil, err
	}
	// 按快照同步的采集源（推送型、容器平台）没有凭据；其它提供方必填。
	var sealed []byte
	if cmdbcontract.IsSnapshotProvider(src.Provider) {
		credential = ""
	} else if credential == "" {
		return nil, detail(ErrSourceInvalid, "credential is required for provider %s", src.Provider)
	}
	if credential != "" {
		if sealed, err = uc.sealer.Seal(credential); err != nil {
			return nil, err
		}
	}
	id, err := idgen.NewID()
	if err != nil {
		return nil, err
	}
	now := time.Now()
	src.ID, src.Config, src.HasCredential = id, cfg, credential != ""
	if src.IntervalSeconds <= 0 {
		src.IntervalSeconds = DefaultSyncIntervalSeconds
	}
	if src.GracePeriodSeconds < 0 {
		src.GracePeriodSeconds = DefaultSyncGraceSeconds
	}
	src.LastStatus, src.Version = cmdbcontract.RunNever, 1
	src.CreateUser, src.UpdateUser, src.CreateTime, src.UpdateTime = actor.UserID, actor.UserID, now, now
	if src.Enabled {
		next := now
		src.NextRunTime = &next
	}
	if err := uc.sources.Create(ctx, src, sealed); err != nil {
		return nil, err
	}
	return uc.sources.Get(ctx, id)
}

// Get 查询采集源。
func (uc *SyncUsecase) Get(ctx context.Context, id string) (*SyncSource, error) {
	return uc.sources.Get(ctx, id)
}

// List 分页查询采集源。
func (uc *SyncUsecase) List(ctx context.Context, filter SyncSourceFilter, page, pageSize int64) ([]*SyncSource, int64, error) {
	page, pageSize = paging.Normalize(page, pageSize)
	return uc.sources.List(ctx, filter, page, pageSize)
}

// Update 乐观锁整体更新；provider 不可改；凭据传新值即轮换。启用且无计划时间时置为现在。
// next_run_time 的落库值由仓储在 UPDATE 内按行内旧值决定（见 SyncSourceRepo.Update）：调度器并发
// 推进它时不升 version，乐观锁发现不了，写回请求开始时读到的值会把它拉回去（当前任务一结束立刻
// 再跑一次）；缩短周期也要等到旧计划时间才生效。
func (uc *SyncUsecase) Update(ctx context.Context, actor Actor, id string, expectedVersion int64, upd SyncSourceUpdate, credential *string) (*SyncSource, error) {
	cur, err := uc.sources.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	if cur.Version != expectedVersion {
		return nil, ErrSourceVersionConflict
	}
	cfg, err := uc.validateConfig(ctx, cur.Provider, upd.Config)
	if err != nil {
		return nil, err
	}
	if upd.Env != cur.Env {
		if err := uc.checkEnv(ctx, upd.Env); err != nil {
			return nil, err
		}
	}
	var sealed []byte
	if cmdbcontract.IsSnapshotProvider(cur.Provider) {
		credential = nil // 按快照同步的采集源不存凭据
	}
	if credential != nil {
		if sealed, err = uc.sealer.Seal(*credential); err != nil {
			return nil, err
		}
	} else if cur.HasCredential && sourceTargetChanged(cur.Config, cfg) {
		// 凭据只写不读，只属于已保存的地址：改了采集地址（或关掉证书校验）而不重填凭据，等于把旧凭据交给新地址。
		return nil, detail(ErrSourceInvalid, "credential must be re-entered when the endpoint host changes or certificate verification is turned off")
	}
	now := time.Now()
	cur.Name, cur.Config, cur.Env = upd.Name, cfg, upd.Env
	cur.IntervalSeconds, cur.GracePeriodSeconds, cur.Enabled = upd.IntervalSeconds, upd.GracePeriodSeconds, upd.Enabled
	cur.UpdateUser, cur.UpdateTime = actor.UserID, now
	if cur.Enabled && cur.NextRunTime == nil {
		next := now
		cur.NextRunTime = &next
	}
	if err := uc.sources.Update(ctx, cur, expectedVersion, sealed); err != nil {
		return nil, err
	}
	return uc.sources.Get(ctx, id)
}

// sourceTarget 采集源配置里决定「凭据发往哪里」的部分：内置提供方的 endpoint（云厂商，可选覆盖）/ url（vCenter）
// 与 insecure。插件采集源的配置由插件自己解释，这两个键只是惯例，没有就都为空（不触发校验）。
type sourceTarget struct {
	Endpoint string `json:"endpoint"`
	URL      string `json:"url"`
	Insecure bool   `json:"insecure"`
}

// sourceTargetChanged 报告配置更新是否换了采集目标：地址的协议 / 主机 / 端口变了（同主机改路径不算），
// 或从校验证书改成不校验。解析不了的配置按未变处理（配置本身的合法性由 validateConfig 把关）。
func sourceTargetChanged(prev, next []byte) bool {
	var a, b sourceTarget
	if json.Unmarshal(prev, &a) != nil || json.Unmarshal(next, &b) != nil {
		return false
	}
	return !sameSourceOrigin(a.Endpoint, b.Endpoint) || !sameSourceOrigin(a.URL, b.URL) || (b.Insecure && !a.Insecure)
}

// sameSourceOrigin 两个地址是否指向同一个目标（kit/netguard.SameOrigin 的口径）；都为空（用厂商缺省地址）算相同。
func sameSourceOrigin(a, b string) bool {
	if a == b {
		return true
	}
	return netguard.SameOrigin(a, b)
}

// Delete 软删采集源（已同步的资源保留，来源字面量不变，后续按周期判定陈旧）。
func (uc *SyncUsecase) Delete(ctx context.Context, id string) error {
	if _, err := uc.sources.Get(ctx, id); err != nil {
		return err
	}
	return uc.sources.SoftDelete(ctx, id, time.Now())
}

// Trigger 手动触发：插入 pending 任务，由数据面领取；同源已有未完成任务返回 ErrSyncBusy。
func (uc *SyncUsecase) Trigger(ctx context.Context, actor Actor, sourceID string) (*SyncTask, error) {
	src, err := uc.sources.Get(ctx, sourceID)
	if err != nil {
		return nil, err
	}
	if !src.HasCredential && !cmdbcontract.IsSnapshotProvider(src.Provider) {
		return nil, detail(ErrSourceInvalid, "credential is not configured")
	}
	id, err := idgen.NewID()
	if err != nil {
		return nil, err
	}
	task := &SyncTask{ID: id, SourceID: sourceID, Trigger: cmdbcontract.TriggerManual, Status: cmdbcontract.TaskPending, CreateUser: actor.UserID, CreateTime: time.Now()}
	if err := uc.tasks.Create(ctx, task); err != nil {
		return nil, err
	}
	return task, nil
}

// RotateWebhook 生成并保存回调令牌（明文只返回一次；库中只存 SHA-256）。
func (uc *SyncUsecase) RotateWebhook(ctx context.Context, id string) (token, path, header string, err error) {
	if _, err := uc.sources.Get(ctx, id); err != nil {
		return "", "", "", err
	}
	raw := make([]byte, 32)
	if _, err := rand.Read(raw); err != nil {
		return "", "", "", err
	}
	token = hex.EncodeToString(raw)
	if err := uc.sources.SetWebhookHash(ctx, id, secretbox.HashToken(token)); err != nil {
		return "", "", "", err
	}
	return token, cmdbcontract.WebhookPath(id), cmdbcontract.WebhookTokenHeader, nil
}

// DisableWebhook 停用回调。
func (uc *SyncUsecase) DisableWebhook(ctx context.Context, id string) error {
	if _, err := uc.sources.Get(ctx, id); err != nil {
		return err
	}
	return uc.sources.SetWebhookHash(ctx, id, nil)
}

// ListRuns 分页查询运行记录；status 非空时只返回该状态的记录。
func (uc *SyncUsecase) ListRuns(ctx context.Context, sourceID, status string, page, pageSize int64) ([]*SyncRun, int64, error) {
	if _, err := uc.sources.Get(ctx, sourceID); err != nil {
		return nil, 0, err
	}
	page, pageSize = paging.Normalize(page, pageSize)
	return uc.runs.ListBySource(ctx, sourceID, status, page, pageSize)
}

// ListRunsScoped 同 ListRuns，但受限调用者只看得到自己可见类型的失败明细（明细里是采集到的资源的名称与
// 外部标识）；采集源的环境对其不可见时明细全部隐去。计数（发现 / 新建 / 失败数）是采集源自己的运行情况，
// 照常返回。
func (uc *SyncUsecase) ListRunsScoped(ctx context.Context, scope Scope, sourceID, status string, page, pageSize int64) ([]*SyncRun, int64, error) {
	src, err := uc.sources.Get(ctx, sourceID)
	if err != nil {
		return nil, 0, err
	}
	page, pageSize = paging.Normalize(page, pageSize)
	runs, total, err := uc.runs.ListBySource(ctx, sourceID, status, page, pageSize)
	if err != nil {
		return nil, 0, err
	}
	modelCodes, visible := conflictScope(scope, src.Env)
	if visible && modelCodes == nil {
		return runs, total, nil
	}
	for _, run := range runs {
		run.Errors = slices.DeleteFunc(run.Errors, func(e cmdbcontract.RunError) bool {
			return !visible || !slices.Contains(modelCodes, e.ModelCode)
		})
	}
	return runs, total, nil
}

// ConflictVisible 报告调用者能否看到（从而认领）采集源上某个类型的冲突：采集到的资源落在采集源的环境
// 里，类型与那个环境须同在调用者某个角色的范围内。
func (uc *SyncUsecase) ConflictVisible(ctx context.Context, scope Scope, sourceID, modelCode string) (bool, error) {
	src, err := uc.sources.Get(ctx, sourceID)
	if err != nil {
		return false, err
	}
	modelCodes, visible := conflictScope(scope, src.Env)
	return visible && (modelCodes == nil || slices.Contains(modelCodes, modelCode)), nil
}

// ListConflicts 分页查询采集源当前未解决的同步冲突。受限调用者（scope）只看得到自己可见类型的
// 冲突；采集源发现的资源会写进它的 env，调用者看不到该环境时整份清单不可见（见 conflictScope）。
func (uc *SyncUsecase) ListConflicts(ctx context.Context, scope Scope, sourceID string, page, pageSize int64) ([]*SyncConflict, int64, error) {
	src, err := uc.sources.Get(ctx, sourceID)
	if err != nil {
		return nil, 0, err
	}
	page, pageSize = paging.Normalize(page, pageSize)
	modelCodes, visible := conflictScope(scope, src.Env)
	if !visible {
		return nil, 0, nil
	}
	if modelCodes == nil {
		return uc.runs.ListConflicts(ctx, sourceID, page, pageSize)
	}
	r, ok := uc.runs.(ScopedConflictRepo)
	if !ok {
		return nil, 0, nil
	}
	return r.ListConflictsIn(ctx, sourceID, modelCodes, page, pageSize)
}

// conflictScope 调用者在某采集源冲突清单上的可见类型集合：nil = 类型不限；ok = false 表示清单
// 对其不可见——冲突行是采集到却没能写入的资源，采集源发现 的资源都落在它的 env 里。
func conflictScope(scope Scope, sourceEnv string) (modelCodes []string, ok bool) {
	models, all := scope.ModelsIn(sourceEnv)
	if all {
		return nil, true
	}
	return models, len(models) > 0
}

// ClaimConflict 认领同步冲突：把冲突行绑定到已有的人工资源。
func (uc *SyncUsecase) ClaimConflict(ctx context.Context, actor Actor, sourceID, modelCode, externalID, ciID string) error {
	if _, err := uc.sources.Get(ctx, sourceID); err != nil {
		return err
	}
	id, err := idgen.NewID()
	if err != nil {
		return err
	}
	return uc.runs.ClaimConflict(ctx, &ConflictClaim{
		SourceID: sourceID, ModelCode: modelCode, ExternalID: externalID, CIID: ciID,
		Actor: actor, At: time.Now(), HistoryID: id,
	})
}

// ConflictsCapped 冲突清单是否不完整（调用者可见类型里是否有达到留存上限的；口径同 ListConflicts）。
func (uc *SyncUsecase) ConflictsCapped(ctx context.Context, scope Scope, sourceID string) (bool, error) {
	src, err := uc.sources.Get(ctx, sourceID)
	if err != nil {
		return false, err
	}
	modelCodes, visible := conflictScope(scope, src.Env)
	if !visible {
		return false, nil
	}
	if modelCodes == nil {
		return uc.runs.ConflictsCapped(ctx, sourceID)
	}
	r, ok := uc.runs.(ScopedConflictRepo)
	if !ok {
		return false, nil
	}
	return r.ConflictsCappedIn(ctx, sourceID, modelCodes)
}
