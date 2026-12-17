package biz

import (
	"context"
	"time"

	notifyevents "github.com/lanyulei/reborn/backend/core/internal/biz/notify/events"
	"github.com/lanyulei/reborn/backend/kit/txrun"
)

// 本文件收拢 cicd 域对其他域与外部系统的全部依赖：只读 / 单向，一律是在此定义的窄接口，由组合根
// （internal/biz）绑定到 system / k8s / ticket / workflow / notify 域的用例，或由 data 层实现（SCM、密钥）。
// 其他域不依赖 cicd（incident 经组合根的只读端口读发布记录）。

// Tx 事务句柄（kit/txrun.Tx 的别名）；TxManager 开启事务。
type (
	Tx        = txrun.Tx
	TxManager = txrun.Manager
)

// Directory 用户显示名与候选（system 域 DirectoryUsecase 实现）。
type Directory interface {
	// UserNames 批量取用户显示名；不存在的用户不在结果中。
	UserNames(ctx context.Context, ids []string) (map[string]string, error)
}

// RoleSource 用户的启用角色（system 域 AuthzUsecase 实现）。
type RoleSource interface {
	// EnabledRoleIDs 超管返回 (true, nil)；非可用用户返回 (false, 空)。
	EnabledRoleIDs(ctx context.Context, userID string) (isAdmin bool, roleIDs []string, err error)
}

// Accounts 账号信息（system 域）。
type Accounts interface {
	// Active 用户是否存在且可用；不存在返回 error。
	Active(ctx context.Context, userID string) (bool, error)
	// FindByEmailOrName 按邮箱或用户名找平台用户（账号映射的自动匹配）；找不到返回空串。
	FindByEmailOrName(ctx context.Context, email, name string) (userID string, err error)
}

// SelfRoles 用户专属角色（system 域）：新建项目的人自动获得该项目的管理档位，不必先去授权页。
type SelfRoles interface {
	// Ensure 确保用户有自己的专属角色并已绑定，返回角色 ID。
	Ensure(ctx context.Context, userID string) (roleID string, err error)
}

// Permissions 接口权限判定（system 域 AuthzUsecase.Gate 构造）。以负责人身份的后台动作不经过授权中间件，
// 必须在这里显式判定。
type Permissions interface {
	// CanRun 用户是否持有运行流水线的接口权限。
	CanRun(ctx context.Context, userID string) (bool, error)
	// CanRelease 用户是否持有发起发布的接口权限。
	CanRelease(ctx context.Context, userID string) (bool, error)
	// CanSkipPromotion 用户是否可以跳过晋级顺序。
	CanSkipPromotion(ctx context.Context, userID string) (bool, error)
	// CanViewAllRuns 用户是否能看全部运行（管理端）。
	CanViewAllRuns(ctx context.Context, userID string) (bool, error)
	// CanBindExternalGitOps 用户是否可以把 GitOps 绑定指向应用自己仓库以外的配置仓库。
	CanBindExternalGitOps(ctx context.Context, userID string) (bool, error)
}

// SecretSealer 凭据加密（data 层以 kit/secretbox 实现）。
type SecretSealer interface {
	// Seal 加密明文；主密钥未配置返回 ErrSecretUnavailable。
	Seal(plaintext string) ([]byte, error)
}

// SecretOpener 解密（data 层实现）。只用于代码源令牌与 webhook 密钥——core 出站访问代码平台、校验投递签名
// 需要明文；作业凭据的解密只在引擎。
type SecretOpener interface {
	Open(ciphertext []byte) (string, error)
}

// ---------------------------------------------------------------------------
// 代码平台
// ---------------------------------------------------------------------------

// CommitState 提交状态。
const (
	CommitPending = "pending"
	CommitRunning = "running"
	CommitSuccess = "success"
	CommitFailure = "failure"
	CommitError   = "error"
)

// CommitStatus 回写到代码平台的提交状态。
type CommitStatus struct {
	State       string
	Context     string
	Description string
	TargetURL   string
}

// SCMClient 与一个代码源实例对话（data 层实现：各平台 REST 适配，经 kit/netguard 出站）。
// 错误：令牌无效 / 不可达返回 ErrSCMUnreachable；文件不存在返回 ErrFileNotFound。
type SCMClient interface {
	// Test 校验令牌，返回登录名。
	Test(ctx context.Context) (login string, err error)
	SearchRepos(ctx context.Context, keyword string) ([]Repo, error)
	RepoInfo(ctx context.Context, repo string) (*Repo, error)
	ListBranches(ctx context.Context, repo, keyword string) ([]string, error)
	// GetFile 读一个文件的内容（ref 为分支 / 标签 / 提交）。
	GetFile(ctx context.Context, repo, ref, path string) ([]byte, error)
	// GetFileRev 读文件内容与版本标记（rev：供 CommitFile 做乐观并发校验，各平台含义不同，调用方原样回传）；上限 GitOpsMaxFileBytes。
	GetFileRev(ctx context.Context, repo, ref, path string) (content []byte, rev string, err error)
	// CommitFile 在分支上更新一个已存在的文件并返回提交号，提交人为令牌的身份。文件自 rev 之后被改过返回 ErrSCMConflict；
	// 令牌无写权限 / 分支受保护返回 ErrSCMForbidden；文件或分支不存在返回 ErrFileNotFound。
	CommitFile(ctx context.Context, repo, branch, path string, content []byte, message, rev string) (sha string, err error)
	// ListDir 列出一个目录下的条目名（不递归）。
	ListDir(ctx context.Context, repo, ref, dir string) ([]string, error)
	// ListTree 列出一个目录下的条目及其类型（不递归；目录不存在返回 ErrFileNotFound）。
	ListTree(ctx context.Context, repo, ref, dir string) ([]TreeEntry, error)
	// ResolveRef 解析分支 / 标签到提交号。
	ResolveRef(ctx context.Context, repo, ref string) (sha string, err error)
	// CreateWebhook 在仓库上创建 webhook；令牌权限不足返回 ErrSCMForbidden。
	CreateWebhook(ctx context.Context, repo, url, secret string) error
	// SetCommitStatus 回写提交状态。
	SetCommitStatus(ctx context.Context, repo, sha string, st CommitStatus) error
	// CommentMergeRequest 在合并请求下留评论：已有含 marker 的评论则更新，否则新建（幂等的摘要）。
	CommentMergeRequest(ctx context.Context, repo string, iid int64, marker, body string) error
	// MergeRequestHead 合并请求当前的头提交与分支（评论命令用：评论事件不一定带头提交）；fork 为真 = 来自派生仓库。
	MergeRequestHead(ctx context.Context, repo string, iid int64) (sha, sourceBranch, targetBranch string, fork bool, err error)
	// MergeRequestNote 按评论 ID 取合并请求下的一条评论（评论命令用：webhook 载荷里的评论人与正文不可信，以这里为准）。
	// 评论不存在、不在这个合并请求下或不是用户评论返回 ErrSCMInvalid。
	MergeRequestNote(ctx context.Context, repo string, iid int64, noteID string) (*MRNote, error)
}

// MRNote 代码平台上的一条合并请求评论。
type MRNote struct {
	// AuthorLogin 评论人的登录名（可改名）；AuthorID 评论人在代码平台上不可变的用户 ID。
	AuthorLogin string
	AuthorID    string
	Body        string
}

// SCMFactory 按代码源构造客户端（token 为解密后的明文）。
type SCMFactory interface {
	Client(src *ScmSource, token string) (SCMClient, error)
	// OAuthAuthorizeURL 代码平台的授权地址（账号绑定验证）：端点由代码源的类型与实例地址推出，只申请读取当前用户
	// 所需的最小权限；challenge 为 PKCE 的 S256 挑战值（不支持 PKCE 的平台忽略）。
	OAuthAuthorizeURL(src *ScmSource, app OAuthApp, state, challenge string) (string, error)
	// OAuthAccount 用授权码换取访问令牌，再读取当前用户。访问令牌只在这次调用里使用，不返回、不保存、不进日志。
	OAuthAccount(ctx context.Context, src *ScmSource, app OAuthApp, code, verifier string) (*SCMAccount, error)
}

// ---------------------------------------------------------------------------
// 部署（k8s 域）
// ---------------------------------------------------------------------------

// ClusterOption 集群选项。
type ClusterOption struct {
	ID          string
	Name        string
	DisplayName string
	Env         string
}

// WorkloadHealth 工作负载的健康状态。
type WorkloadHealth struct {
	Desired   int64
	Ready     int64
	Updated   int64
	Available int64
	// Message 不健康时的说明（失败条件、事件）。
	Message string
}

// WorkloadInfo 工作负载的当前信息（预览用）。
type WorkloadInfo struct {
	Containers map[string]string // 容器名 → 当前镜像
	YAML       string
}

// DeployResult 一次写操作的结果。
type DeployResult struct {
	// ChangeID 非空 = 目标集群要求变更审批，操作已转为变更单，待其执行后才生效。
	ChangeID     string
	TicketNumber string
	// Changed 直接生效时是否有实际变化。
	Changed bool
	// Pending Helm 写操作在同步等待窗口内未完成，数据面继续执行；调用方按 HelmStatus 轮询。
	Pending bool
	// ExecutionID 主机目标：已提交的 job 域执行；调用方按 HostJobs.Execution 轮询。
	ExecutionID string
	// Note 给作业输出的补充说明（如 GitOps：文件已是目标内容，未产生提交）。
	Note string
}

// TreeEntry 仓库目录里的一个条目（ListTree）。
type TreeEntry struct {
	Name string
	// Dir 是否为子目录（否则按文件处理；符号链接 / 子模块等视为文件，读取时由 GetFile 决定）。
	Dir bool
}

// HelmRequest 一次 Helm 安装 / 升级的参数。Chart 二选一：RepoID + Chart + Version 指向 k8s 域登记的 Helm 仓库；
// Archive 内联一份由代码仓库目录打出的 Chart 包（见 packChartDir），Source 为其来源说明（审计用）。
type HelmRequest struct {
	ReleaseName string
	RepoID      string
	Chart       string
	Version     string
	Archive     []byte
	Source      string
	// Values 已展开变量并注入镜像的 values（YAML）。
	Values string
}

// HelmPreviewResult Helm 预检：渲染出的清单与当前 Release 的清单（未安装时为空）。
type HelmPreviewResult struct {
	Installed       bool
	Manifest        string
	CurrentManifest string
	CurrentChart    string
}

// HelmState Release 的当前状态。
type HelmState struct {
	// Found 是否存在；Status Helm 状态字符串（deployed / failed / pending-*）；Revision 当前版本。
	Found    bool
	Status   string
	Revision int
	Message  string
}

// ChangeState 变更单的状态。
type ChangeState struct {
	// Finished 已到终态；Succeeded 已执行成功；Message 失败 / 作废原因。
	Finished  bool
	Succeeded bool
	Message   string
}

// Deployer k8s 域的部署能力（组合根适配 PlaneUsecase / ChangeUsecase / ClusterUsecase）。全部以 actor（真人）身份。
type Deployer interface {
	ClusterOptions(ctx context.Context, userID string) ([]ClusterOption, error)
	ClusterNames(ctx context.Context, ids []string) (map[string]string, error)
	// Workload 读取目标工作负载的当前容器镜像与 YAML；不存在返回 ErrWorkloadNotFound。
	Workload(ctx context.Context, actor, clusterID, namespace string, ref WorkloadRef) (*WorkloadInfo, error)
	// PreviewImage dry-run 更新镜像，返回变更前后的 YAML。
	PreviewImage(ctx context.Context, actor, clusterID, namespace string, ref WorkloadRef, image string) (before, after string, err error)
	// SetImage 更新镜像；集群要求审批时返回 ChangeID。
	SetImage(ctx context.Context, actor, clusterID, namespace string, ref WorkloadRef, image string) (*DeployResult, error)
	// ApplyManifest 多文档 apply；集群要求审批时返回 ChangeID。
	ApplyManifest(ctx context.Context, actor, clusterID, namespace, yaml string) (*DeployResult, error)
	// Change 查询变更单状态。
	Change(ctx context.Context, changeID string) (*ChangeState, error)
	// HelmPreview 渲染 Chart（升级时带当前清单），不改集群。
	HelmPreview(ctx context.Context, actor, clusterID, namespace string, req HelmRequest) (*HelmPreviewResult, error)
	// HelmApply 安装（Release 不存在）或升级；集群要求审批时返回 ChangeID；同步窗口内未完成返回 Pending。
	HelmApply(ctx context.Context, actor, clusterID, namespace string, req HelmRequest, installed bool) (*DeployResult, error)
	// HelmStatus Release 当前状态；不存在时 Found 为假。
	HelmStatus(ctx context.Context, actor, clusterID, namespace, release string) (*HelmState, error)
	// Health 工作负载健康。
	Health(ctx context.Context, actor, clusterID, namespace string, ref WorkloadRef) (*WorkloadHealth, error)
	// ClusterApprovalRequired 集群是否开启了变更审批。
	ClusterApprovalRequired(ctx context.Context, clusterID string) (bool, error)
	// RolloutStatus Argo Rollouts 的 Rollout 的进度（见 rollout.go）；不存在返回 ErrWorkloadNotFound，集群没有安装
	// Argo Rollouts 返回 ErrRolloutsNotInstalled。
	RolloutStatus(ctx context.Context, actor, clusterID, namespace, name string) (*RolloutState, error)
	// RolloutAction 推进 / 全量 / 中止 / 重试（cc.RolloutAction*）；集群要求审批时返回 ChangeID。
	RolloutAction(ctx context.Context, actor, clusterID, namespace, name, action string) (*DeployResult, error)
}

// ---------------------------------------------------------------------------
// 审批（ticket / workflow 域）
// ---------------------------------------------------------------------------

// ApprovalTicket 发布审批工单的内容。
type ApprovalTicket struct {
	TemplateID string
	Creator    string
	Title      string
	RequestID  string
	// Fields 可填入工单表单的内容（字段码 → 文本）；模板里没有的字段码忽略。
	Fields map[string]string
}

// 工单表单里本系统会填写的字段码。
const (
	TicketFieldSummary = "summary"
	TicketFieldApp     = "app"
	TicketFieldEnv     = "env"
	TicketFieldVersion = "version"
	TicketFieldDetail  = "detail"
	TicketFieldLink    = "link"
)

// TicketFieldCodes 本系统会填写的全部字段码。
var TicketFieldCodes = []string{TicketFieldSummary, TicketFieldApp, TicketFieldEnv, TicketFieldVersion, TicketFieldDetail, TicketFieldLink}

// Approvals 发布审批（组合根以 ticket / workflow 域的用例实现）。
type Approvals interface {
	// CheckTemplate 模板可用于发布审批：存在、已启用，且必填字段都在 TicketFieldCodes 内。
	CheckTemplate(ctx context.Context, templateID string) (name string, err error)
	// Create 以发起人的名义提单，返回工单 ID、编号，以及流程是否在发起时即结束及其是否放行。
	Create(ctx context.Context, t ApprovalTicket) (id, number string, finished, granted bool, err error)
	// Cancel 以 userID 的名义撤销工单的审批流程。
	Cancel(ctx context.Context, ticketID, userID string) error
	// Comment 在工单上留一条系统评论。
	Comment(ctx context.Context, ticketID, userID, content string) error
	// Outcome 工单流程的结论：未结束返回 (false, false)；结束后 granted 按严格口径（有发起人以外的人实际审批过）。
	Outcome(ctx context.Context, ticketID string) (finished, granted bool, err error)
}

// ---------------------------------------------------------------------------
// 通知 / 事件
// ---------------------------------------------------------------------------

// Notice 一条通知。
type Notice struct {
	Severity   int32
	Title      string
	Payload    notifyevents.Payload
	DedupKey   string
	Recipients []string
}

// Notifier 写通知事件（组合根适配 notify 域的 NotificationWriter）。
type Notifier interface {
	NotifyTx(ctx context.Context, tx Tx, n Notice) error
}

// EventGate 事件总线的消费门闩（data 层实现）。
type EventGate interface {
	Consume(ctx context.Context, tx Tx, consumer, eventID string) (bool, error)
}

// Publisher 往 core 的发件箱写事件（data 层实现）。
type Publisher interface {
	PublishTx(ctx context.Context, tx Tx, topic, key string, payload any) error
}

// SiteURL 前端站点地址（无结尾斜杠；空 = 通知里的链接用相对路径）。
type SiteURL string

// ArchiveStore 日志归档（data 层以 kit/storage.ObjectStore 实现）。
type ArchiveStore interface {
	Put(ctx context.Context, key string, data []byte) error
	Get(ctx context.Context, key string) ([]byte, error)
	// Delete 删除对象；不存在视为成功。
	Delete(ctx context.Context, key string) error
}

// Clock 取当前时刻（测试可替换）。
type Clock func() time.Time

// ---------------------------------------------------------------------------
// 告警（monitor 域；发布后自动回滚的观察窗用）
// ---------------------------------------------------------------------------

// AlertTargetRef 发布的一个容器平台目标：集群（ID 与名称，名称查不到时为空）+ 命名空间。
type AlertTargetRef struct {
	ClusterID   string
	ClusterName string
	Namespace   string
}

// AlertAppRef 一次发布在监控侧可用来归属告警的线索：应用 / 环境名、部署目标（集群 + 命名空间）、工作负载名。
type AlertAppRef struct {
	App       string
	Env       string
	Targets   []AlertTargetRef
	Workloads []string
}

// AlertProbe 查询「某时刻之后新触发、仍在告警中、可归属到该应用」的严重 / 致命告警（组合根以 monitor 域的告警读仓储实现，只读）。
// 归属口径见组合根适配器（internal/biz/cicd_adapters_monitor.go）。
type AlertProbe interface {
	// FiringSince 返回条数与最严重一条的规则名；没有返回 (0, "", nil)。
	FiringSince(ctx context.Context, ref AlertAppRef, since time.Time) (count int, top string, err error)
}

// ProjectUsage 资源编排域对交付项目的占用（组合根以 provision 域适配；cicd 不 import 它）：资源栈归属交付项目，
// 删除项目前要在删除事务里核对项目下还有没有资源栈——删了项目，这些栈就没有归属，除管理员外谁都看不到。
// 调用发生在删除项目的事务里：传入的 ctx 携带事务句柄，实现在同一事务里计数。
type ProjectUsage interface {
	// CountInProject 归属在这个交付项目下、未删除的资源栈个数。
	CountInProject(ctx context.Context, projectID string) (int64, error)
}
