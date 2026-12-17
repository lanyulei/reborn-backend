package biz

import (
	"context"
	"errors"
	"time"

	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
)

// 仓储错误（data 层返回；用例换算成业务哨兵）。
var (
	// ErrFileNotFound 代码平台上文件不存在。
	ErrFileNotFound = errors.New("cicd: file not found")
	// ErrSCMForbidden 令牌权限不足（如不能创建 webhook）。
	ErrSCMForbidden = errors.New("cicd: scm token lacks permission")
	// ErrWorkloadNotFound 目标工作负载不存在。
	ErrWorkloadNotFound = errors.New("cicd: workload not found")
)

// RunnerOnlineWindow 执行节点的在线判定窗口（节点每 10 秒心跳一次）。
const RunnerOnlineWindow = 45 * time.Second

// ---------------------------------------------------------------------------
// 项目 / 环境 / 数据范围
// ---------------------------------------------------------------------------

// ProjectRepo 项目。
type ProjectRepo interface {
	// List ids 为 nil 时不限项目。
	List(ctx context.Context, ids []string, keyword string, page, pageSize int64) ([]*Project, int64, error)
	// Get 不存在返回 ErrProjectNotFound。
	Get(ctx context.Context, id string) (*Project, error)
	Options(ctx context.Context, ids []string) ([]*Project, error)
	// Create 名称 / 标识重复返回 ErrProjectExists。
	Create(ctx context.Context, p *Project, actor string) error
	Update(ctx context.Context, p *Project, expectVersion int32, actor string) error
	// Delete 仍有应用 / 流水线返回 ErrProjectInUse。usage 是别的域在本项目下的占用检查（如资源编排的资源栈）：
	// 在删除事务里、锁住项目行之后调用，仍有占用的同样返回 ErrProjectInUse；为空 = 不检查。
	Delete(ctx context.Context, id, actor string, usage ...ProjectUsage) error
	// LockAlive 对未删除的项目行加共享锁（持续到调用方的事务结束）：资源栈归属到项目下时用，
	// 与删除项目互斥——之后才删的项目一定看得到这期间建好的栈。不存在或已删除返回 ErrProjectNotFound。
	LockAlive(ctx context.Context, tx Tx, id string) error
	// Names 批量取项目名（含已删除）。
	Names(ctx context.Context, ids []string) (map[string]string, error)
}

// ScopeRepo 角色数据范围。
type ScopeRepo interface {
	// LevelsByRoles 这些角色在各项目的最高档位。
	LevelsByRoles(ctx context.Context, roleIDs []string) (map[string]int32, error)
	Get(ctx context.Context, roleID string) ([]*RoleScope, error)
	Replace(ctx context.Context, roleID string, items []*RoleScope, actor string) error
	// Set 把角色在单个项目上的档位设为 level（只动这一条；新增一条会让该角色超过 limit 条时返回 ErrScopeInvalid）。
	Set(ctx context.Context, roleID, projectID string, level int32, limit int, actor string) error
	// Remove 移除角色在单个项目上的档位（只动这一条；本来就没有时不报错）。
	Remove(ctx context.Context, roleID, projectID string) error
	// Grant 在同一角色上并入一条（已有且档位不低于它时不动）。
	Grant(ctx context.Context, roleID, projectID string, level int32, actor string) error
}

// EnvironmentRepo 环境。
type EnvironmentRepo interface {
	List(ctx context.Context, projectID string) ([]*Environment, error)
	// Get 不存在返回 ErrEnvNotFound。
	Get(ctx context.Context, id string) (*Environment, error)
	Create(ctx context.Context, e *Environment, actor string) error
	Update(ctx context.Context, e *Environment, expectVersion int32, actor string) error
	// Delete 仍有应用绑定返回 ErrEnvInUse。
	Delete(ctx context.Context, id, actor string) error
	// Lock userID 为空 = 解锁。
	Lock(ctx context.Context, id, userID, reason string) error
	// Names 批量取环境名。
	Names(ctx context.Context, ids []string) (map[string]string, error)
}

// ---------------------------------------------------------------------------
// 凭据 / 集成 / 节点
// ---------------------------------------------------------------------------

// CredentialRepo 凭据。恒不读密文。
type CredentialRepo interface {
	// List projectID 为空 = 全局凭据。
	List(ctx context.Context, projectID, keyword string) ([]*Credential, error)
	Get(ctx context.Context, id string) (*Credential, error)
	Create(ctx context.Context, c *Credential, sealed []byte, actor string) error
	Update(ctx context.Context, c *Credential, secret SecretChange, expectVersion int32, actor string) error
	Delete(ctx context.Context, id, actor string) error
}

// ScmSourceRepo 代码源。
type ScmSourceRepo interface {
	List(ctx context.Context, keyword string) ([]*ScmSource, error)
	// Get 不存在返回 ErrSCMNotFound。
	Get(ctx context.Context, id string) (*ScmSource, error)
	// Secrets 读令牌与 webhook 密钥的密文（core 出站与校验签名时解密）。
	Secrets(ctx context.Context, id string) (token, webhookSecret []byte, err error)
	// OAuthSecret 读 OAuth 应用密钥的密文；未配置返回空。
	OAuthSecret(ctx context.Context, id string) ([]byte, error)
	// Create / Update 连同 s.OAuthClientID 一起保存；oauthSecret 为 OAuth 应用密钥的密文（Set 且 Sealed 为空 = 清除）。
	Create(ctx context.Context, s *ScmSource, token, webhookSecret, oauthSecret []byte, actor string) error
	Update(ctx context.Context, s *ScmSource, token, webhookSecret, oauthSecret SecretChange, expectVersion int32, actor string) error
	// Delete 仍被应用引用返回 ErrSCMInUse。
	Delete(ctx context.Context, id, actor string) error
}

// RegistryRepo 镜像仓库。
type RegistryRepo interface {
	List(ctx context.Context, keyword string) ([]*Registry, error)
	// Get 不存在返回 ErrRegistryNotFound。
	Get(ctx context.Context, id string) (*Registry, error)
	Create(ctx context.Context, r *Registry, sealed []byte, actor string) error
	Update(ctx context.Context, r *Registry, secret SecretChange, expectVersion int32, actor string) error
	// Delete 仍被应用引用返回 ErrRegistryInUse。
	Delete(ctx context.Context, id, actor string) error
}

// RunnerRepo 执行节点（心跳列归引擎，本域不写）。
type RunnerRepo interface {
	List(ctx context.Context, filter RunnerFilter, page, pageSize int64) ([]*Runner, int64, error)
	// Get 不存在返回 ErrRunnerNotFound。
	Get(ctx context.Context, id string) (*Runner, error)
	Zones(ctx context.Context) ([]string, error)
	// Create 名称重复返回 ErrRunnerExists。
	Create(ctx context.Context, r *Runner, tokenHash []byte, actor string) error
	Update(ctx context.Context, r *Runner, expectVersion int32, actor string) error
	SetToken(ctx context.Context, id string, tokenHash []byte, actor string) error
	Delete(ctx context.Context, id, actor string) error
	// Names 批量取节点名（含已删除）。
	Names(ctx context.Context, ids []string) (map[string]string, error)
	// Summary 节点总数、在线数、在线容量总和。
	Summary(ctx context.Context) (total, online, capacity int32, err error)
}

// ---------------------------------------------------------------------------
// 应用 / 绑定 / 版本
// ---------------------------------------------------------------------------

// ApplicationRepo 应用。
type ApplicationRepo interface {
	List(ctx context.Context, filter ApplicationFilter, page, pageSize int64) ([]*Application, int64, error)
	// Get 不存在返回 ErrAppNotFound。
	Get(ctx context.Context, id string) (*Application, error)
	// GetTx 事务内读取（发布与平台作业用）。
	GetTx(ctx context.Context, tx Tx, id string) (*Application, error)
	// ByRepo 代码源 + 仓库路径下的全部启用应用（webhook 匹配）。
	ByRepo(ctx context.Context, sourceID, repo string) ([]*Application, error)
	// Create 名称重复返回 ErrAppExists。
	Create(ctx context.Context, a *Application, actor string) error
	Update(ctx context.Context, a *Application, expectVersion int32, actor string) error
	// SetProtectedTags 设置受保护标签规则（nil = 改回未配置）。单独一条语句：不动这项的增改不碰这一列。
	SetProtectedTags(ctx context.Context, id string, tags *[]string, actor string) error
	SetWebhookState(ctx context.Context, id, state string) error
	SetMainPipeline(ctx context.Context, tx Tx, id, pipelineID string) error
	Delete(ctx context.Context, id, actor string) error
	// Names 批量取应用名（含已删除）。
	Names(ctx context.Context, ids []string) (map[string]string, error)
	// ByCI 关联了这些 CMDB 资源的应用：应用 ID → 资源 ID（故障域关联变更用）。
	ByCI(ctx context.Context, ciIDs []string) (map[string]string, error)
}

// AppEnvRepo 应用环境绑定。
type AppEnvRepo interface {
	List(ctx context.Context, appID string) ([]*AppEnv, error)
	// Get 不存在返回 (nil, nil)。
	Get(ctx context.Context, appID, envID string) (*AppEnv, error)
	GetTx(ctx context.Context, tx Tx, appID, envID string) (*AppEnv, error)
	Put(ctx context.Context, b *AppEnv, actor string) error
	Delete(ctx context.Context, appID, envID string) error
	// SetCurrentTx 发布成功后更新当前发布指针并清掉「未生效」标记。
	SetCurrentTx(ctx context.Context, tx Tx, appID, envID, releaseID string) error
	// CountByEnv 绑定到某环境的应用数（删除环境前检查）。
	CountByEnv(ctx context.Context, envID string) (int, error)
}

// VersionRepo 版本。
type VersionRepo interface {
	List(ctx context.Context, appID string, page, pageSize int64) ([]*Version, int64, error)
	// Get 不存在返回 ErrVersionNotFound。
	Get(ctx context.Context, id string) (*Version, error)
	GetTx(ctx context.Context, tx Tx, id string) (*Version, error)
	// CreateTx 幂等：(app_id, name) 已存在则返回已有的 ID。
	CreateTx(ctx context.Context, tx Tx, v *Version) (id string, created bool, err error)
	// Envs 各版本已成功发布到的环境名。
	Envs(ctx context.Context, ids []string) (map[string][]string, error)
	// Names 批量取版本名。
	Names(ctx context.Context, ids []string) (map[string]string, error)
	// DeployedTo 版本是否在某环境成功发布过（晋级检查）。
	DeployedTo(ctx context.Context, versionID, envID string) (bool, error)
	// UpdateAttestationTx 行锁下读出版本的供应链信息交给 merge，merge 报告有变化才写回；返回生效的值。
	UpdateAttestationTx(ctx context.Context, tx Tx, id string, merge func(cur cc.Attestation) (cc.Attestation, bool)) (cc.Attestation, error)
}

// ---------------------------------------------------------------------------
// 流水线 / 运行 / 作业 / 日志
// ---------------------------------------------------------------------------

// PipelineRepo 流水线。
type PipelineRepo interface {
	List(ctx context.Context, filter PipelineFilter, page, pageSize int64) ([]*Pipeline, int64, error)
	Groups(ctx context.Context, filter PipelineFilter) ([]string, error)
	// Get 不存在返回 ErrPipelineNotFound。
	Get(ctx context.Context, id string) (*Pipeline, error)
	GetTx(ctx context.Context, tx Tx, id string) (*Pipeline, error)
	// ByApp 应用的全部启用流水线。
	ByApp(ctx context.Context, appID string) ([]*Pipeline, error)
	// Create 名称重复返回 ErrPipelineExists。
	Create(ctx context.Context, p *Pipeline, actor string) error
	Update(ctx context.Context, p *Pipeline, expectVersion int32, actor string) error
	// SetLint 记最近一次编译结果（仓库文件来源在触发时编译）。
	SetLint(ctx context.Context, id, lintError string) error
	SetNextTime(ctx context.Context, id string, next *time.Time) error
	// RenewDue 续上 Due 领取时的租约（围栏：next_time 仍是领取时写下的 claimed）。返回续租后的 next_time；
	// 未命中（租约已过、被别的实例重新领走，或定时被改过）返回 false。
	RenewDue(ctx context.Context, id string, claimed time.Time, lease time.Duration) (time.Time, bool, error)
	// Due 到期的定时流水线（next_time <= now），并以 CAS 把 next_time 推到 next；返回推进成功的。
	Due(ctx context.Context, limit int, lease time.Duration) ([]*Pipeline, error)
	Delete(ctx context.Context, id, actor string) error
	// NextNumberTx 运行序号 +1 并返回。
	NextNumberTx(ctx context.Context, tx Tx, id string) (int64, error)
	// Favorite / Favorites 收藏。
	Favorite(ctx context.Context, userID, pipelineID string, on bool) error
	Favorites(ctx context.Context, userID string) ([]string, error)
	// Token 调用令牌的摘要与负责人；未启用返回 (nil, "", nil)。
	Token(ctx context.Context, id string) (hash []byte, owner string, err error)
	SetToken(ctx context.Context, id string, hash []byte, owner, actor string) error
	// Badge 徽章令牌与流水线名（匿名入口用，不带数据范围）；未开放返回空令牌。不存在返回 ErrPipelineNotFound。
	Badge(ctx context.Context, id string) (token, name string, err error)
	// LatestRunStatus 最近一次非发布运行的状态（branch 非空时限定分支）；没有返回 found=false。
	LatestRunStatus(ctx context.Context, id, branch string) (status int32, found bool, err error)
	// Revisions 定义历史（新在前）；Revision 单条（含 YAML），不属于该流水线返回 ErrPipelineNotFound。
	Revisions(ctx context.Context, pipelineID string, page, pageSize int64) ([]*PipelineRevision, int64, error)
	Revision(ctx context.Context, pipelineID, revisionID string) (*PipelineRevision, error)
	// Recent 各流水线最近 n 次运行摘要。
	Recent(ctx context.Context, ids []string, n int) (map[string][]*RunBrief, error)
	Stats(ctx context.Context, id string, since time.Time) (*PipelineStats, error)
	// ReleasePipeline 内置发布流水线（is_release）在项目内的那一条；没有返回 (nil, nil)。
	ReleasePipeline(ctx context.Context, tx Tx, projectID string) (*Pipeline, error)
	// CountByProject 项目下的流水线数（删除项目前检查）。
	CountByProject(ctx context.Context, projectID string) (int, error)
}

// RunRepo 运行与作业。
type RunRepo interface {
	// CreateTx 建单：运行 + 作业同事务；之后调用方跑 cicdcontract.Settle。
	CreateTx(ctx context.Context, tx Tx, in *NewRun) error
	List(ctx context.Context, filter RunFilter, page, pageSize int64) ([]*Run, int64, error)
	// Get 不存在返回 ErrRunNotFound。
	Get(ctx context.Context, id string) (*Run, error)
	GetTx(ctx context.Context, tx Tx, id string) (*Run, error)
	Jobs(ctx context.Context, runID string) ([]*Job, error)
	JobsTx(ctx context.Context, tx Tx, runID string) ([]*Job, error)
	// Job 不存在返回 ErrJobNotFound。
	Job(ctx context.Context, runID, jobID string) (*Job, error)
	// CancelTx 登记取消：排队中的作业直接取消，执行中的等节点得知；返回是否有改动（已结束为假）。
	CancelTx(ctx context.Context, tx Tx, runID, actor string) (bool, error)
	// CancelGroupTx 取消同一并发组里其它未结束的运行（cancel_in_progress）。
	CancelGroupTx(ctx context.Context, tx Tx, group, exceptRunID string) (int, error)
	// SetVersionTx 记下运行产出的版本。
	SetVersionTx(ctx context.Context, tx Tx, runID, versionID string) error
	// SetReleaseTx 记下运行所属的发布。
	SetReleaseTx(ctx context.Context, tx Tx, runID, releaseID string) error
	// TriggeredSince 流水线自 since 起由同一事件（触发方式 + 提交 + 引用）建出的运行 ID；没有返回空串（投递恢复时去重）。
	TriggeredSince(ctx context.Context, pipelineID string, trigger int32, sha, ref string, since time.Time) (string, error)
	// ActiveCount 项目内未结束且未暂缓的运行数。
	ActiveCount(ctx context.Context, tx Tx, projectID string) (int, error)
	// GroupActiveTx 并发组里是否还有未结束的运行（含暂缓的；与 ActiveCount 同一事务，建单时判是否排队）。
	GroupActiveTx(ctx context.Context, tx Tx, group string) (bool, error)
	// ReleaseHeldTx 放行项目里最早的 n 条暂缓运行，返回放行数（与 ActiveCount 同一事务）。排队型并发组
	// （cancel_in_progress 为假）的运行要等同组没有在跑的运行、且自己是组内最早的暂缓运行才放行。
	ReleaseHeldTx(ctx context.Context, tx Tx, projectID string, n int) (int, error)
	// HeldProjects 有暂缓运行的项目及其配额。
	HeldProjects(ctx context.Context) (map[string]int32, error)
	// ExpireTimeouts 把超过时长上限的运行登记取消；返回条数。
	ExpireTimeouts(ctx context.Context, limit int) (int, error)
	// FinishedUnnotified 已结束、尚未通知的运行（行锁领取并标记）。
	ClaimUnnotifiedTx(ctx context.Context, tx Tx, exclude []string) (*Run, error)
	// RecordNotifyFailure 收尾失败记一次并推后 backoff；达到 maxAttempts 即置为已处理（放弃）并报告。
	RecordNotifyFailure(ctx context.Context, runID string, maxAttempts int, backoff time.Duration) (dropped bool, err error)
	ClaimByIDTx(ctx context.Context, tx Tx, runID string) (*Run, error)
	// PurgeCandidates 按项目保留期选出过期的运行（至多 limit 条，仍有制品行的跳过）及其日志已归档的作业。
	// exclude 里的运行不选（归档对象暂时删不掉的，免得它们每轮占满批量）。
	PurgeCandidates(ctx context.Context, limit int, exclude []string) ([]PurgeCandidate, error)
	// PurgeRuns 删除这些运行（级联作业；日志热表与调试会话一并删）；返回条数。
	PurgeRuns(ctx context.Context, runIDs []string) (int, error)
	// ByRelease 发布流水线的运行。
	ByRelease(ctx context.Context, releaseID string) (*Run, error)
}

// PlatformJobRepo 平台作业队列（core 循环领取；kit/workq.Store 的语义）。
type PlatformJobRepo interface {
	Claim(ctx context.Context, limit int, lease time.Duration) ([]*Job, error)
	// Renew 续租：仍由本次领取（attempt 一致）持有且未结束时把 next_time 推后 lease；未命中返回假。
	Renew(ctx context.Context, jobID string, attempt int32, lease time.Duration) (bool, error)
	// Start 排队 → 执行中（第一次处理）。
	// StartTx 排队 → 执行中；作业已不在排队（被取消 / 被别的实例处理）返回假。
	StartTx(ctx context.Context, tx Tx, jobID string) (bool, error)
	// WaitTx 置为等待外部，下次处理时间推后 backoff；记外部对象与进度（outputs 整体覆盖，nil = 不动）；尝试次数归零。
	WaitTx(ctx context.Context, tx Tx, jobID, externalRef string, outputs map[string]string, backoff time.Duration) error
	// FinishTx 落终态（成功 / 失败）与输出，随后调用方跑 Settle。
	FinishTx(ctx context.Context, tx Tx, jobID string, status int32, failureClass, errMsg string, outputs map[string]string) error
	// Retry 暂时性失败：记原因、推后。
	Retry(ctx context.Context, jobID string, backoff time.Duration, reason string) error
	// Release 停机放回。
	Release(ctx context.Context, jobID string) error
	// RunStartedTx 运行置为执行中。
	RunStartedTx(ctx context.Context, tx Tx, runID string) error
	// ResumeTx 放行批间等待：external_ref 恰为 batchRef（batch:<n>）且仍停放（未被领取执行）的等待外部作业 next_time 置为 now；
	// 引用不符或已被领取返回假（重放的放行不二次唤醒）。
	ResumeTx(ctx context.Context, tx Tx, jobID, batchRef string) (bool, error)
}

// LogRepo 步骤日志（引擎写；core 只读与归档后删除）。
type LogRepo interface {
	// Read 序号大于 afterSeq 的块，累计至多 maxBytes。
	Read(ctx context.Context, jobID string, afterSeq int64, maxBytes int) ([]LogChunk, error)
	// ArchiveCandidates 已结束、超过 age、尚未归档的作业。
	ArchiveCandidates(ctx context.Context, age time.Duration, limit int) ([]*Job, error)
	// ArchiveLocked 独占一个作业完成归档：锁住作业行并确认仍未归档后调用 write（读日志、写对象存储），
	// write 成功则在同一事务内标记已归档并删除热表行。作业正被别的实例归档或已归档时不调用 write，
	// 返回 false——否则晚一步的实例会读到已删空的热表，拿空内容盖掉归档。
	ArchiveLocked(ctx context.Context, jobID string, write func(ctx context.Context) error) (bool, error)
}

// ---------------------------------------------------------------------------
// 发布 / 投递 / 映射 / 设置 / 统计
// ---------------------------------------------------------------------------

// ReleaseRepo 发布。
type ReleaseRepo interface {
	List(ctx context.Context, filter ReleaseFilter, page, pageSize int64) ([]*Release, int64, error)
	// Get 不存在返回 ErrReleaseNotFound。
	Get(ctx context.Context, id string) (*Release, error)
	// VersionIDs 批量取发布对应的版本 ID。
	VersionIDs(ctx context.Context, ids []string) (map[string]string, error)
	GetTx(ctx context.Context, tx Tx, id string) (*Release, error)
	// CreateTx 同一应用同一环境已有进行中的发布返回 ErrReleaseConflict；幂等键命中返回已有的 ID。
	CreateTx(ctx context.Context, tx Tx, r *Release) (id string, created bool, err error)
	// SetTicketTx 记审批工单。
	SetTicketTx(ctx context.Context, tx Tx, id, ticketID, number string) error
	SetRunTx(ctx context.Context, tx Tx, id, runID string) error
	// SetStatusTx 置状态（终态时写 finish_time；Running 时写 start_time）。
	SetStatusTx(ctx context.Context, tx Tx, id string, status int32, errMsg string) error
	// CancelTx 仍在进行中（待审批 / 排队 / 执行中）时置为已取消；已结束返回假，不覆盖终态。
	CancelTx(ctx context.Context, tx Tx, id, errMsg string) (bool, error)
	AddChangeTx(ctx context.Context, tx Tx, id, changeID string) error
	// AddGitOpsCommitTx 记一条配置仓库提交（repo@sha；已记过的不重复）。
	AddGitOpsCommitTx(ctx context.Context, tx Tx, id, commit string) error
	// PendingByTicketTx 工单对应的待审批发布；没有返回 nil。
	PendingByTicketTx(ctx context.Context, tx Tx, ticketID string) (*Release, error)
	// Current / Active 应用在各环境的当前（最近成功）与进行中的发布。
	Current(ctx context.Context, appID string) (map[string]*Release, error)
	Active(ctx context.Context, appID string) (map[string]*Release, error)
	// History 应用在某环境的成功发布（回滚候选），最新在前。
	History(ctx context.Context, appID, envID string, limit int) ([]*Release, error)
	// PendingApprovals 待审批的发布（工作台）。
	PendingApprovals(ctx context.Context, projectIDs []string, limit int) ([]*Release, error)
	// RecentByActor 某人最近发起的发布。
	RecentByActor(ctx context.Context, actor string, limit int) ([]*Release, error)
	// ListWindow 时间窗内的发布（incident 的变更关联）。
	ListWindow(ctx context.Context, appIDs []string, from, to time.Time, limit int) ([]*Release, error)
}

// PurgeCandidate 一条待清理的运行；ArchivedJobs 为日志已归档到对象存储的作业 ID。
type PurgeCandidate struct {
	RunID        string
	ProjectID    string
	ArchivedJobs []string
}

// DeliveryRepo webhook 投递。
type DeliveryRepo interface {
	// CreateTx 幂等：(source_id, delivery_id) 已存在返回 created = false。
	CreateTx(ctx context.Context, tx Tx, d *WebhookDelivery) (created bool, err error)
	// UpdateResult 回写处理结果。
	UpdateResult(ctx context.Context, id string, result int32, reason string, runIDs []string) error
	List(ctx context.Context, filter DeliveryFilter, page, pageSize int64) ([]*WebhookDelivery, int64, error)
	Get(ctx context.Context, id string) (*WebhookDelivery, error)
	Purge(ctx context.Context, retention time.Duration, limit int) (int, error)
	// ClaimStuck 原子地认领原因恰为 from、登记早于 olderThan 且不早于 window 的「跳过」投递，把原因改为
	// claimPrefix + 认领时刻（数据库时钟，UTC，定宽）+ "）" 并返回它们（多实例并发只有一个拿到）；带载荷。
	ClaimStuck(ctx context.Context, from, claimPrefix string, olderThan, window time.Duration, limit int) ([]*WebhookDelivery, error)
	// FailStuck 把原因以 claimPrefix 开头、认领时刻（见 ClaimStuck）早于 staleAfter 的「跳过」投递置为失败（原因 message），
	// 返回条数；只看 window 以内登记的。
	FailStuck(ctx context.Context, claimPrefix, message string, staleAfter, window time.Duration) (int, error)
}

// IdentityRepo 账号映射。
type IdentityRepo interface {
	// Resolve 代码平台账号 → 平台用户；没有返回空串。
	Resolve(ctx context.Context, sourceID, login, email string) (userID string, err error)
	// Put 写入 / 覆盖（manual 为真的不被自动匹配覆盖）。
	Put(ctx context.Context, id *Identity) error
	// Bind 手动绑定：登录名已被别的用户手动绑定时返回 ErrIdentityTaken（不抢占）；成功后该用户在这个代码源
	// 原先手动绑定的其它登录名一并解除（一个代码源只认一个登录名），已记下的代码平台用户 ID 清空待重新核实。
	Bind(ctx context.Context, sourceID, login, userID string) error
	// BindVerified 授权验证后的绑定（account 来自代码平台的当前用户接口）。规则：
	//   - 登录名被别人已验证的绑定占着，且那条绑定记的不是同一个代码平台用户 ID → ErrIdentityTaken；
	//   - 登录名被别人未验证地占着（手填的声明）→ 顶替，返回被顶替的用户（displaced）；
	//   - 该用户在这个代码源的其它绑定、以及这个代码平台用户 ID 名下的其它绑定一并解除。
	BindVerified(ctx context.Context, sourceID string, account SCMAccount, userID string) (displaced string, err error)
	// Delete 本人解除在某代码源的绑定（连同自动匹配出来的映射）。
	Delete(ctx context.Context, sourceID, userID string) error
	// Release 管理员解除一条绑定（只解除，不代为绑定）；没有这条绑定返回 ErrIdentityNotFound。
	Release(ctx context.Context, sourceID, login, actor string) error
	ByUser(ctx context.Context, userID string) ([]*Identity, error)
	// List 绑定列表（管理端，新在前）。
	List(ctx context.Context, filter IdentityFilter, page, pageSize int64) ([]*Identity, int64, error)
	// SaveState 存一条授权中间状态，并顺手清理已过期的行。
	SaveState(ctx context.Context, st *IdentityState) error
	// ConsumeState 原子地删除并取回未过期的状态（一次性）；不存在 / 已过期 / 已用过返回 ErrIdentityStateNotFound。
	ConsumeState(ctx context.Context, hash []byte) (*IdentityState, error)
}

// SettingRepo 全局设置。
type SettingRepo interface {
	Get(ctx context.Context) (*Settings, error)
	Put(ctx context.Context, s *Settings, actor string) error
	// GetProbe / PutProbe 探针配置（cicd_setting 的 probe 行；未设置返回零值）。
	GetProbe(ctx context.Context) (*ProbeSettings, error)
	PutProbe(ctx context.Context, p *ProbeSettings, actor string) error
}

// StatsRepo 统计。
type StatsRepo interface {
	Stats(ctx context.Context, q StatsQuery, since time.Time) (*Stats, error)
	Overview(ctx context.Context) (*Overview, error)
	// FailedRunsByActor 某人触发的、近期失败的运行（工作台）。
	FailedRunsByActor(ctx context.Context, actor string, since time.Time, limit int) ([]*Run, error)
}

// cicd 契约的再导出：用例与仓储都只认 kit/cicdcontract 的字面量。
var _ = cc.RunQueued
