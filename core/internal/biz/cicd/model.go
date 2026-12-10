package biz

import (
	"time"

	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
)

// SecretChange 一次更新对某个密文列的处理：Set 为假保留原值；为真则写入 Sealed（空 = 清除）。
type SecretChange struct {
	Set    bool
	Sealed []byte
}

// ---------------------------------------------------------------------------
// 项目 / 环境 / 数据范围
// ---------------------------------------------------------------------------

// Project 交付项目。
type Project struct {
	ID            string
	Name          string
	Code          string
	Description   string
	MaxConcurrent int32
	RetentionDays int32
	// RetentionDaysMR 合并请求触发的运行保留天数（其余运行按 RetentionDays）。
	RetentionDaysMR int32
	// CacheQuotaMiB 依赖缓存配额（MiB）；0 = 禁用。
	CacheQuotaMiB int32
	// AppCount / PipelineCount 应用数、流水线数（列表查询填充）。
	AppCount      int32
	PipelineCount int32
	// Level 当前用户在本项目的档位（用例填充）。
	Level          int32
	Version        int32
	CreateTime     time.Time
	UpdateTime     time.Time
	UpdateUser     string
	UpdateUserName string
}

// ProjectInput 新建 / 编辑项目的入参。
type ProjectInput struct {
	Name          string
	Code          string
	Description   string
	MaxConcurrent int32
	RetentionDays int32
	// RetentionDaysMR 合并请求触发的运行保留天数：0 = 缺省 30。
	RetentionDaysMR int32
	// CacheQuotaMiB 依赖缓存配额：0 = 缺省；-1 = 禁用（落库为 0）。
	CacheQuotaMiB int32
}

// DeployTarget 环境的一个部署目标（cicd_environment.targets 的元素）。
type DeployTarget struct {
	Kind      string `json:"kind"`
	ClusterID string `json:"cluster_id"`
	// Namespace 可含 ${PROJECT} / ${ENV} / ${APP} 变量。
	Namespace string `json:"namespace"`
	// ClusterName 展示名（用例填充，不落库）。
	ClusterName string `json:"-"`
	// JobTemplateID / Params 主机目标（kind=host）：job 域作业模板与参数映射（值可含 ${IMAGE} ${VERSION} ${APP} ${ENV} ${PROJECT} ${ARTIFACT}）。
	JobTemplateID string            `json:"job_template_id,omitempty"`
	Params        map[string]string `json:"params,omitempty"`
}

// TargetK8s 部署目标类型：K8s 集群。
const TargetK8s = "k8s"

// Environment 环境。
type Environment struct {
	ID                 string
	ProjectID          string
	Name               string
	Class              string
	Position           int32
	ApprovalRequired   bool
	ApprovalTemplateID string
	// ApprovalTemplateName 审批模板名称（用例填充）。
	ApprovalTemplateName string
	Targets              []DeployTarget
	Variables            map[string]string
	// BatchSize 多目标分批：每批目标数（0 = 全部一批）；BatchPause 批间暂停等人确认（ResumeCicdRelease 放行）。
	BatchSize    int32
	BatchPause   bool
	LockUser     string
	LockUserName string
	LockReason   string
	LockTime     *time.Time
	Version      int32
	CreateTime   time.Time
	UpdateTime   time.Time

	// AutoRollback 发布后自动回滚（cc.AutoRollback*）；AutoRollbackWindowS 发布成功后的告警观察窗秒数。
	AutoRollback, AutoRollbackWindowS int32
}

// Locked 报告环境是否已锁定。
func (e *Environment) Locked() bool { return e.LockUser != "" }

// EnvironmentInput 新建 / 编辑环境的入参。ApprovalRequired 为 nil 时按类别缺省。
type EnvironmentInput struct {
	Name               string
	Class              string
	Position           int32
	ApprovalRequired   *bool
	ApprovalTemplateID string
	Targets            []DeployTarget
	Variables          map[string]string
	// BatchSize / BatchPause 分批设置（见 Environment）。
	BatchSize  int32
	BatchPause bool
	// AutoRollback / AutoRollbackWindowS 发布后自动回滚（见 Environment）；窗口为 0 取缺省。
	AutoRollback, AutoRollbackWindowS int32
}

// RoleScope 角色在某个项目的档位。
type RoleScope struct {
	ProjectID   string
	ProjectName string
	Level       int32
}

// Access 一个用户在交付域的数据范围：超管看全部；否则按项目 → 档位。
type Access struct {
	Admin  bool
	Levels map[string]int32
}

// Level 用户在某项目的档位；没有授权为 0。超管恒为项目管理档。
func (a *Access) Level(projectID string) int32 {
	if a == nil {
		return 0
	}
	if a.Admin {
		return cc.LevelAdmin
	}
	return a.Levels[projectID]
}

// Allows 报告用户在某项目是否至少具备 level 档位。
func (a *Access) Allows(projectID string, level int32) bool { return a.Level(projectID) >= level }

// ProjectIDs 有授权的项目（超管为 nil = 不限）。
func (a *Access) ProjectIDs() []string {
	if a == nil || a.Admin {
		return nil
	}
	out := make([]string, 0, len(a.Levels))
	for id := range a.Levels {
		out = append(out, id)
	}
	return out
}

// Unrestricted 不限项目（超管）。
func (a *Access) Unrestricted() bool { return a != nil && a.Admin }

// ---------------------------------------------------------------------------
// 凭据 / 集成
// ---------------------------------------------------------------------------

// Credential 凭据（不含密文）。
type Credential struct {
	ID             string
	ProjectID      string
	ProjectName    string
	Name           string
	Kind           int32
	Username       string
	Protected      bool
	Description    string
	Version        int32
	CreateTime     time.Time
	UpdateTime     time.Time
	UpdateUser     string
	UpdateUserName string
}

// CredentialInput 新建 / 编辑凭据的入参。Secret 为 nil 表示保留原值。
type CredentialInput struct {
	ProjectID   string
	Name        string
	Kind        int32
	Username    string
	Secret      *string
	Protected   bool
	Description string
}

// ScmSource 代码源（不含密文）。
type ScmSource struct {
	ID          string
	Name        string
	Kind        int32
	BaseURL     string
	HasToken    bool
	CACert      string
	Enabled     bool
	Description string
	// OAuthClientID 账号绑定验证用的 OAuth 应用 ID（空 = 未配置）；HasOAuthSecret 已保存应用密钥（密文不出库）。
	OAuthClientID  string
	HasOAuthSecret bool
	// AppCount 引用本代码源的应用数（列表查询填充）。
	AppCount       int32
	Version        int32
	CreateTime     time.Time
	UpdateTime     time.Time
	UpdateUser     string
	UpdateUserName string
}

// OAuthEnabled 代码源是否配置了账号绑定验证用的 OAuth 应用：配置后绑定必须经代码平台授权，评论命令只认已验证的绑定。
func (s *ScmSource) OAuthEnabled() bool { return s != nil && s.OAuthClientID != "" && s.HasOAuthSecret }

// ScmSourceInput 新建 / 编辑代码源的入参。Token / WebhookSecret / OAuthClientSecret 为 nil 表示保留原值；
// OAuthClientID 为空表示不配置（已保存的应用密钥随之清除）。
type ScmSourceInput struct {
	OAuthClientID     string
	OAuthClientSecret *string
	Name              string
	Kind              int32
	BaseURL           string
	Token             *string
	WebhookSecret     *string
	CACert            string
	Enabled           bool
	Description       string
}

// Registry 镜像仓库（不含密文）。
type Registry struct {
	ID             string
	Name           string
	Kind           int32
	Server         string
	Prefix         string
	Username       string
	HasSecret      bool
	Insecure       bool
	Enabled        bool
	Description    string
	AppCount       int32
	Version        int32
	CreateTime     time.Time
	UpdateTime     time.Time
	UpdateUser     string
	UpdateUserName string
}

// RegistryInput 新建 / 编辑镜像仓库的入参。Secret 为 nil 表示保留原值。
type RegistryInput struct {
	Name        string
	Kind        int32
	Server      string
	Prefix      string
	Username    string
	Secret      *string
	Insecure    bool
	Enabled     bool
	Description string
}

// Repo 代码平台里的一个仓库。
type Repo struct {
	Path          string
	Name          string
	URL           string
	DefaultBranch string
	Description   string
}

// Detection 仓库识别结果。
type Detection struct {
	Language      string
	HasDockerfile bool
	Template      string
	PipelinePath  string
	DefaultBranch string
	Files         []string
}

// ---------------------------------------------------------------------------
// 执行节点
// ---------------------------------------------------------------------------

// Runner 执行节点。
type Runner struct {
	ID           string
	Name         string
	Zone         string
	Labels       []string
	Executor     int32
	ProjectID    string
	ProjectName  string
	Enabled      bool
	Maintenance  bool
	Description  string
	Online       bool
	LastSeen     *time.Time
	AgentVersion string
	Hostname     string
	Capacity     int32
	Running      int32
	Version      int32
	CreateTime   time.Time
	UpdateTime   time.Time
}

// RunnerInput 新建 / 编辑执行节点的入参。
type RunnerInput struct {
	Name        string
	Zone        string
	Labels      []string
	ProjectID   string
	Enabled     bool
	Maintenance bool
	Description string
}

// RunnerFilter 执行节点列表过滤。
type RunnerFilter struct {
	Keyword   string
	ProjectID string
}

// ---------------------------------------------------------------------------
// 应用 / 环境绑定 / 版本
// ---------------------------------------------------------------------------

// Application 应用。
type Application struct {
	ID             string
	ProjectID      string
	ProjectName    string
	ProjectCode    string
	Name           string
	Kind           int32
	ScmSourceID    string
	ScmSourceName  string
	Repo           string
	RepoURL        string
	DefaultBranch  string
	Subdir         string
	Owner          string
	OwnerName      string
	CmdbCIID       string
	RegistryID     string
	RegistryName   string
	ImageRepo      string
	Variables      map[string]string
	WebhookState   string
	Enabled        bool
	Description    string
	MainPipelineID string
	// LastRun 最近一次主构建运行（列表填充）。
	LastRun    *RunBrief
	Version    int32
	CreateTime time.Time
	UpdateTime time.Time
	// ProtectedTags 受保护标签规则（nil = 未配置，所有标签受保护；空 = 没有标签受保护）。见 cc.TagProtected。
	ProtectedTags *[]string
}

// webhook 状态（cicd_application.webhook_state）。
const (
	WebhookPending = "pending"
	WebhookOK      = "ok"
	WebhookManual  = "manual"
	WebhookFailed  = "failed"
)

// ApplicationInput 新建 / 编辑应用的入参。
type ApplicationInput struct {
	ProjectID     string
	Name          string
	Kind          int32
	ScmSourceID   string
	Repo          string
	DefaultBranch string
	Subdir        string
	Owner         string
	CmdbCIID      string
	RegistryID    string
	ImageRepo     string
	Variables     map[string]string
	Enabled       bool
	Description   string
	// ProtectedTags 受保护标签规则：nil = 不改（新建时即未配置，所有标签受保护）；非 nil = 设为这组通配（空 = 没有标签受保护）。
	// ClearProtectedTags 为真 = 改回未配置。两者都须项目管理档。
	ProtectedTags      *[]string
	ClearProtectedTags bool
}

// ApplicationFilter 应用列表过滤。
type ApplicationFilter struct {
	ProjectID string
	// ProjectIDs 数据范围（nil = 不限）。
	ProjectIDs []string
	Keyword    string
	Owner      string
}

// RunBrief 运行摘要。
type RunBrief struct {
	ID         string
	Number     int64
	Status     int32
	Branch     string
	SHA        string
	CreateTime time.Time
	FinishTime *time.Time
}

// AppEnv 应用在某环境的绑定与现状。
type AppEnv struct {
	AppID            string
	EnvID            string
	Method           int32
	Config           DeployConfig
	Variables        map[string]string
	CurrentReleaseID string
	PendingConfig    bool
	UpdateUser       string
	UpdateTime       time.Time
}

// AppEnvInput 设置绑定的入参。
type AppEnvInput struct {
	Method    int32
	Config    DeployConfig
	Variables map[string]string
}

// AppEnvView 环境泳道的一张卡：环境 + 绑定 + 当前 / 进行中的发布。
type AppEnvView struct {
	Env     *Environment
	Binding *AppEnv
	Current *ReleaseBrief
	Active  *ReleaseBrief
	// Targets 渲染后的部署目标（命名空间已展开）。
	Targets []DeployTarget
	// Drift 最近一次漂移检测结果（nil = 未检测）。
	Drift *Drift
}

// Version 版本。
type Version struct {
	ID         string
	ProjectID  string
	AppID      string
	Name       string
	Kind       int32
	Image      string
	Digest     string
	CommitSHA  string
	CommitTime *time.Time // 提交时间（事件里带了才有）
	Ref        string
	RunID      string
	RunNumber  int64
	Reports    *cc.Reports
	// Attestation 供应链信息（SBOM / 签名），由内置步骤的输出汇总（见 supplychain.go）。
	Attestation cc.Attestation
	Envs        []string
	CreateTime  time.Time
}

// ImageRef 带摘要的完整镜像引用（发布时使用，不受标签漂移影响）。
func (v *Version) ImageRef() string {
	if v.Digest != "" {
		if i := indexByte(v.Image, '@'); i >= 0 {
			return v.Image
		}
		return v.Image + "@" + v.Digest
	}
	return v.Image
}

func indexByte(s string, c byte) int {
	for i := 0; i < len(s); i++ {
		if s[i] == c {
			return i
		}
	}
	return -1
}

// ---------------------------------------------------------------------------
// 流水线 / 运行 / 作业
// ---------------------------------------------------------------------------

// Pipeline 流水线。
type Pipeline struct {
	ID          string
	ProjectID   string
	ProjectName string
	AppID       string
	AppName     string
	Name        string
	Source      int32
	RepoPath    string
	YAML        string
	// Spec 编译后的规格（仓库文件来源可能为 nil）。
	Spec      *cc.Spec
	LintError string
	Variables map[string]string
	GroupName string
	Tags      []string
	Owner     string
	OwnerName string
	Enabled   bool
	IsMain    bool
	IsRelease bool
	HasToken  bool
	// TokenOwner 调用令牌的负责人（API 触发以其身份运行）。
	TokenOwner string
	// BadgeToken 状态徽章令牌；空 = 未开放。BadgeURL 由用例按站点地址拼出（不落库）。
	BadgeToken  string
	BadgeURL    string
	NextTime    *time.Time
	Description string
	// Recent 最近 10 次运行；Favorite 当前用户是否收藏（用例填充）。
	Recent     []*RunBrief
	Favorite   bool
	Version    int32
	CreateTime time.Time
	UpdateTime time.Time
	// TemplateRef 定义来自的模板引用 <key>@<version>（内置为 <key>@0；空 = 手写）；TemplateParams 渲染时的参数；
	// TemplateUpgradeAvailable 模板有更新的 released 版本（用例填充）。
	TemplateRef              string
	TemplateParams           map[string]string
	TemplateUpgradeAvailable bool
}

// PipelineRevision 流水线定义的一个历史版本。
type PipelineRevision struct {
	ID         string
	PipelineID string
	Version    int32
	YAML       string
	Spec       *cc.Spec
	Actor      string
	ActorName  string
	CreateTime time.Time
}

// PipelineInput 新建 / 编辑流水线的入参。
type PipelineInput struct {
	// Badge 开放状态徽章（匿名只读，凭地址里的令牌）。
	Badge       bool
	ProjectID   string
	AppID       string
	Name        string
	Source      int32
	YAML        string
	RepoPath    string
	Variables   map[string]string
	GroupName   string
	Tags        []string
	Owner       string
	Enabled     bool
	IsMain      bool
	Description string
	// TemplateRef / TemplateParams 定义来自的模板引用与渲染参数（可空）。
	TemplateRef    string
	TemplateParams map[string]string
}

// PipelineFilter 流水线列表过滤。
type PipelineFilter struct {
	ProjectID      string
	ProjectIDs     []string
	AppID          string
	Keyword        string
	GroupName      string
	Tag            string
	FavoriteOf     string
	IncludeRelease bool
}

// PipelineStats 流水线统计摘要。
type PipelineStats struct {
	Total           int64
	Succeeded       int64
	Failed          int64
	P50Seconds      int64
	P95Seconds      int64
	AvgQueueSeconds int64
}

// Run 运行。
type Run struct {
	ID               string
	ProjectID        string
	ProjectName      string
	PipelineID       string
	PipelineName     string
	AppID            string
	AppName          string
	Number           int64
	Trigger          int32
	TriggerRef       string
	Actor            string
	ActorName        string
	Event            cc.Event
	EventAuthorName  string
	Inputs           map[string]any
	Spec             *cc.Spec
	Status           int32
	FailureClass     string
	Error            string
	CancelRequested  bool
	CancelUser       string
	Held             bool
	ConcurrencyGroup string
	ReleaseID        string
	VersionID        string
	VersionName      string
	// UpstreamRunID 由 platform/trigger 触发时的上游运行（链深 ≤ 5）。
	UpstreamRunID  string
	TimeoutS       int32
	NotifyAttempts int32
	JobTotal       int32
	JobDone        int32
	CreateTime     time.Time
	StartTime      *time.Time
	FinishTime     *time.Time
}

// Brief 运行摘要。
func (r *Run) Brief() *RunBrief {
	return &RunBrief{ID: r.ID, Number: r.Number, Status: r.Status, Branch: r.Event.Branch, SHA: r.Event.SHA, CreateTime: r.CreateTime, FinishTime: r.FinishTime}
}

// RunFilter 运行列表过滤。
type RunFilter struct {
	ProjectID  string
	ProjectIDs []string
	PipelineID string
	AppID      string
	Statuses   []int32
	Triggers   []int32
	Branch     string
	Actor      string
	StartTime  *time.Time
	EndTime    *time.Time
	ReleaseID  string
}

// Job 作业。
type Job struct {
	ID           string
	RunID        string
	ProjectID    string
	Name         string
	Stage        string
	Position     int32
	Kind         int32
	Needs        []string
	RunOn        string
	Spec         cc.JobSpec
	Zone         string
	Labels       []string
	Status       int32
	FailureClass string
	Error        string
	Attempt      int32
	RunnerID     string
	RunnerName   string
	ExternalRef  string
	NextTime     time.Time
	Steps        []cc.StepState
	Outputs      map[string]string
	Reports      *cc.Reports
	LogSeq       int64
	LogBytes     int64
	LogTruncated bool
	LogArchived  bool
	CreateTime   time.Time
	StartTime    *time.Time
	FinishTime   *time.Time
	// DebugUntil 执行节点保留工作区供调试终端使用的截止时刻；nil = 未保留。
	DebugUntil *time.Time
}

// NewRun 建单入参：运行 + 作业（同事务）。
type NewRun struct {
	Run  *Run
	Jobs []*Job
}

// LogChunk 一块日志。
type LogChunk struct {
	Seq     int64
	Step    int32
	Content string
}

// LogPage 一次增量读取到的日志。
type LogPage struct {
	Chunks    []LogChunk
	LastSeq   int64
	More      bool
	Status    int32
	Truncated bool
	Archived  bool
}

// ---------------------------------------------------------------------------
// 发布
// ---------------------------------------------------------------------------

// ReleaseConfig 发布时的配置快照（cicd_release.config）。
type ReleaseConfig struct {
	Method    int32             `json:"method"`
	Deploy    DeployConfig      `json:"deploy"`
	Variables map[string]string `json:"variables,omitempty"`
	// Targets 渲染后的部署目标。
	Targets []DeployTarget `json:"targets"`
	// Image 带摘要的镜像引用。
	Image string `json:"image"`
	// BatchSize / BatchPause 发布创建时从环境捕获的分批设置。
	BatchSize  int32 `json:"batch_size,omitempty"`
	BatchPause bool  `json:"batch_pause,omitempty"`
}

// Release 发布。
type Release struct {
	ID                  string
	ProjectID           string
	AppID               string
	AppName             string
	EnvID               string
	EnvName             string
	EnvClass            string
	VersionID           string
	VersionName         string
	Image               string
	Kind                int32
	Trigger             int32
	Actor               string
	ActorName           string
	Config              ReleaseConfig
	Status              int32
	Error               string
	TicketID            string
	TicketNumber        string
	ChangeIDs           []string
	GitOpsCommits       []GitOpsCommit // 配置仓库里的提交（部署方式 6）
	RunID               string
	PreviousReleaseID   string
	PreviousVersionName string
	RequestID           string
	// TrainID / Batch 所属发布单及其批号（发布单内的发布不单独审批）。
	TrainID string
	Batch   int32
	// BatchWaiting 分批发布的部署作业正在等待人工确认继续（用例填充）。
	BatchWaiting bool
	Rollout      *RolloutSnapshot // 渐进式发布的进度快照（rollout.go）；列表只带阶段
	CreateTime   time.Time
	StartTime    *time.Time
	FinishTime   *time.Time

	// AutoRollbackOf 本次发布是对哪次发布的自动回滚；RolledBackBy 被哪次自动回滚发布回滚；AutoRollbackNote 自动回滚的
	// 处理说明（非空 = 已处理过，不再尝试）；WatchUntil 发布成功后的告警观察窗截止时刻。
	AutoRollbackOf, RolledBackBy, AutoRollbackNote string
	WatchUntil                                     *time.Time
}

// Brief 发布摘要。
func (r *Release) Brief() *ReleaseBrief {
	return &ReleaseBrief{
		ID: r.ID, Status: r.Status, Kind: r.Kind, VersionID: r.VersionID, VersionName: r.VersionName, Image: r.Image,
		Actor: r.Actor, ActorName: r.ActorName, CreateTime: r.CreateTime, FinishTime: r.FinishTime,
	}
}

// ReleaseBrief 发布摘要。
type ReleaseBrief struct {
	ID          string
	Status      int32
	Kind        int32
	VersionID   string
	VersionName string
	Image       string
	Actor       string
	ActorName   string
	CreateTime  time.Time
	FinishTime  *time.Time
}

// ReleaseFilter 发布列表过滤。
type ReleaseFilter struct {
	ProjectID  string
	ProjectIDs []string
	AppID      string
	EnvID      string
	Statuses   []int32
	Actor      string
	StartTime  *time.Time
	EndTime    *time.Time
}

// ReleaseRequest 发起发布的入参。
type ReleaseRequest struct {
	AppID         string
	EnvID         string
	VersionID     string
	Kind          int32
	ReleaseID     string
	SkipPromotion bool
	RequestID     string
	// Trigger / Actor 由调用方给出：手动为点击人；自动部署为应用负责人。
	Trigger int32
	Actor   string
	// TrainID / Batch 由发布单创建时给出：发布单已审批，发布不再单独审批。
	TrainID string
	Batch   int32
}

// TargetPreview 一个部署目标的预览。
type TargetPreview struct {
	Target           DeployTarget
	Workload         string
	CurrentImage     string
	Image            string
	BeforeYAML       string
	AfterYAML        string
	ApprovalRequired bool
	Error            string
	Rollout          *RolloutState // 工作负载是 Rollout 时的策略与当前进度
}

// ReleasePreview 发布前预览。
type ReleasePreview struct {
	Version              *Version
	Targets              []TargetPreview
	ApprovalRequired     bool
	ApprovalTemplateName string
	PromotionOK          bool
	PromotionHint        string
	CanSkipPromotion     bool
	Locked               bool
	LockHint             string
	ConfigChanged        bool
	GitOpsFiles          []GitOpsFilePreview // 部署方式 6：各配置文件的改动
}

// ---------------------------------------------------------------------------
// webhook / 账号映射 / 设置 / 统计
// ---------------------------------------------------------------------------

// WebhookDelivery 一次 webhook 投递。
type WebhookDelivery struct {
	ID         string
	SourceID   string
	SourceName string
	DeliveryID string
	Event      string
	Repo       string
	Ref        string
	Result     int32
	Reason     string
	RunIDs     []string
	Payload    []byte
	CreateTime time.Time
}

// DeliveryFilter 投递列表过滤。
type DeliveryFilter struct {
	SourceID string
	Repo     string
	Result   *int32
}

// Identity 代码平台账号 → 平台用户。
type Identity struct {
	SourceID   string
	SourceName string
	Login      string
	Email      string
	UserID     string
	UserName   string
	Manual     bool
	// Verified 经代码平台授权登录验证过归属；ExternalID 代码平台上不可变的用户 ID（未核实为空）。
	Verified   bool
	ExternalID string
	// OAuth 所属代码源配置了 OAuth 应用（绑定须授权验证）；由用例填充。
	OAuth      bool
	UpdateTime time.Time
}

// IdentityFilter 绑定列表（管理端）的过滤条件；只列手动 / 授权绑定，不含自动匹配出来的通知映射。
type IdentityFilter struct {
	SourceID string
	UserID   string
	Login    string
}

// IdentityState 授权绑定的中间状态（一次性）。Hash 为 state 原文的 SHA-256。
type IdentityState struct {
	Hash         []byte
	SourceID     string
	UserID       string
	CodeVerifier string
	ExpireTime   time.Time
}

// SCMAccount 代码平台确认过的当前用户：ID 为平台上不可变的用户 ID，Login 为登录名。
type SCMAccount struct {
	ID    string
	Login string
}

// OAuthApp 代码源上登记的 OAuth 应用（Secret 为解密后的明文：只进出站请求，不得写进日志、错误或返回值）。
type OAuthApp struct {
	ClientID    string
	Secret      string
	RedirectURI string
}

// Settings 全局设置。
type Settings struct {
	Maintenance       bool   `json:"maintenance"`
	MaintenanceReason string `json:"maintenance_reason,omitempty"`
	// Features 功能开关（键见 kit/cicdcontract Feature*）：缺省全部开启，只记显式关闭 / 开启过的键。
	Features map[string]bool `json:"features,omitempty"`
}

// FeatureEnabled 报告某功能开关是否开启（未设置 = 开启）。
func (s *Settings) FeatureEnabled(key string) bool {
	if s == nil {
		return true
	}
	v, ok := s.Features[key]
	return !ok || v
}

// SettingMaintenance cicd_setting 里维护模式的键。
const SettingMaintenance = "maintenance"

// StatsQuery 统计查询。
type StatsQuery struct {
	ProjectIDs []string
	ProjectID  string
	PipelineID string
	Days       int
	// Timezone 分日所用时区（IANA 名）；由用例规范化后交给仓储。
	Timezone string
}

// TrendPoint 某一天的运行情况。
type TrendPoint struct {
	Day        string
	Total      int64
	Succeeded  int64
	Failed     int64
	AvgSeconds int64
}

// NamedCount 一项分组计数。
type NamedCount struct {
	Key   string
	Name  string
	Count int64
}

// Stats 运行统计。
type Stats struct {
	Total, Succeeded, Failed, Cancelled int64
	P50Seconds, P95Seconds              int64
	AvgQueueSeconds                     int64
	Trend                               []TrendPoint
	ByFailureClass                      []NamedCount
	TopFailedJobs                       []NamedCount
	ByTrigger                           []NamedCount
	ReleasesTotal, ReleasesSucceeded    int64
	Timezone                            string
}

// Overview 平台总览。
type Overview struct {
	QueuedJobs          int64
	OldestQueuedSeconds int64
	RunningJobs         int64
	UnknownJobs         int64
	RunnersOnline       int32
	RunnersTotal        int32
	CapacityTotal       int32
	InfraFailures24h    int64
	Runs24h             int64
	Releases24h         int64
	ReleasesFailed24h   int64
	Maintenance         bool
	MaintenanceReason   string
	// 近 1 小时 runner 作业排队等待（平均 / P95 秒）、近 24 小时 infra 失败占比、近 7 天发布成功率、执行中的作业数、策略拦截数、探针。
	AvgQueueWaitSeconds1h float64
	QueueWaitP95Seconds1h float64
	InfraFailureRate24h   float64
	ReleaseSuccessRate7d  float64
	CapacityUsed          int32
	PolicyBlocks24h       int64
	Probe                 *ProbeStatus
}

// PendingItem 工作台「待我处理」的一项。
type PendingItem struct {
	Kind     string
	Title    string
	Subtitle string
	URL      string
	Time     time.Time
}

// Workbench 工作台内容。
type Workbench struct {
	Apps                []*WorkbenchApp
	FavoritePipelineIDs []string
	Pending             []*PendingItem
	RecentReleases      []*Release
	Settings            Settings
	// Features 功能开关的生效状态（全部键）。
	Features map[string]bool
}

// WorkbenchApp 工作台的应用卡。
type WorkbenchApp struct {
	App           *Application
	ProdVersion   string
	PendingConfig bool
}
