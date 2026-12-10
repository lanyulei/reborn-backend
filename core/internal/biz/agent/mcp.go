package biz

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	agentv1 "github.com/lanyulei/reborn/backend/core/api/agent/v1"
	"github.com/lanyulei/reborn/backend/kit/aicontract"
	"github.com/lanyulei/reborn/backend/kit/deps"
	"github.com/lanyulei/reborn/backend/kit/idgen"
	"github.com/lanyulei/reborn/backend/kit/netguard"
	"github.com/lanyulei/reborn/backend/kit/paging"
	"github.com/lanyulei/reborn/backend/kit/secretbox"

	"github.com/go-kratos/kratos/v3/errors"
)

// 远程 MCP 服务登记：助手经 MCP（Streamable HTTP）调外部系统的工具。安全口径——服务缺省停用；凭据只写不读
// （数据面用同一把主密钥自行解密）；地址过出站地址策略；工具清单由数据面发现后在这里登记快照，每个工具要管理员
// 批准并标注读写（缺省按写）；描述 / 入参结构变化即撤销批准。MCP 工具的输出在数据面一律按外部数据对待。

// MCP 服务的认证方式（agent_mcp_server.auth_type）。
const (
	McpAuthNone   = "none"
	McpAuthBearer = "bearer"
	McpAuthHeader = "header"
)

// 同步状态（agent_mcp_server.sync_status）。
const (
	McpSyncNever   = "never"
	McpSyncOK      = "ok"
	McpSyncChanged = "changed"
	McpSyncFailed  = "failed"
)

// MCP 字段上限。
const (
	maxMcpNameLen        = 32
	maxMcpTitleLen       = 64
	maxMcpDescriptionLen = 255
	maxMcpURLLen         = 512
	maxMcpHeaderLen      = 64
	maxMcpCredentialLen  = 4096
	maxMcpRoles          = 64
	maxMcpSyncErrorLen   = 500
	// maxMcpToolSchemaBytes 单个工具入参结构的上限（超出的工具在同步时丢弃并记入错误）。
	maxMcpToolSchemaBytes = 64 << 10
	maxMcpToolDescLen     = 4000
)

// mcpNamePattern 服务名（与库表 CHECK 一致）。
var mcpNamePattern = regexp.MustCompile(`^[a-z][a-z0-9_-]{1,31}$`)

// headerNamePattern 请求头名（RFC 7230 token）。
var headerNamePattern = regexp.MustCompile(`^[A-Za-z0-9!#$%&'*+.^_` + "`" + `|~-]{1,64}$`)

// 哨兵错误（reason 来自 api/agent/v1 错误码枚举）。
var (
	ErrMcpServerNotFound   = errors.NotFound(agentv1.ErrorReason_AGENT_MCP_SERVER_NOT_FOUND.String(), "mcp server not found")
	ErrMcpServerNameExists = errors.Conflict(agentv1.ErrorReason_AGENT_MCP_SERVER_NAME_EXISTS.String(), "mcp server name already exists")
	ErrMcpToolNotFound     = errors.NotFound(agentv1.ErrorReason_AGENT_MCP_TOOL_NOT_FOUND.String(), "mcp tool not found")
	// ErrMcpSecretUnavailable 主密钥未配置：带凭据的登记做不了（可选能力，不阻断启动）。
	ErrMcpSecretUnavailable = errors.ServiceUnavailable(agentv1.ErrorReason_AGENT_MCP_SERVER_INVALID.String(), "credential master key is not configured")
)

// mcpInvalidf MCP 服务不合法（400）。
func mcpInvalidf(format string, args ...any) error {
	return errors.BadRequest(agentv1.ErrorReason_AGENT_MCP_SERVER_INVALID.String(), fmt.Sprintf(format, args...))
}

// mcpSyncFailed 同步失败（502）。
func mcpSyncFailed(message string) error {
	return errors.New(502, agentv1.ErrorReason_AGENT_MCP_SYNC_FAILED.String(), message)
}

// McpServer MCP 服务领域模型（DO）。Secret 是密文，只在仓储与用例之间流动，不进接口。
type McpServer struct {
	ID          string
	Name        string
	Title       string
	Description string
	URL         string
	AuthType    string
	AuthHeader  string
	// Secret 凭据密文（nil = 未配置）。
	Secret []byte
	// RoleIDs 允许使用的角色；空 = 所有能用助手的用户。
	RoleIDs    []string
	Enabled    bool
	SyncStatus string
	SyncError  string
	SyncTime   *time.Time
	// ToolTotal / ToolApproved 工具快照数与已批准数（列表与详情都带）。
	ToolTotal    int32
	ToolApproved int32
	// Tools 工具快照（详情带）。
	Tools      []McpTool
	CreateUser string
	UpdateUser string
	CreateTime time.Time
	UpdateTime time.Time
	// UpdateUserName 最近修改人显示名（用例层补齐）。
	UpdateUserName string
}

// HasCredential 是否已配置凭据。
func (s *McpServer) HasCredential() bool { return len(s.Secret) > 0 }

// McpTool 工具快照。
type McpTool struct {
	Name         string
	ToolName     string
	Title        string
	Description  string
	InputSchema  json.RawMessage
	ReadOnlyHint bool
	ReadOnly     bool
	Approved     bool
	Changed      bool
	Hash         string
}

// McpServerFilter 列表过滤条件。
type McpServerFilter struct {
	Keyword string
	Enabled *bool
}

// McpServerInput 登记输入（Credential 为明文，用例层加密）。
type McpServerInput struct {
	Name        string
	Title       string
	Description string
	URL         string
	AuthType    string
	AuthHeader  string
	Credential  string
	RoleIDs     []string
}

// McpServerUpdate 更新：指针为 nil 表示不改；Credential 非 nil 且非空替换凭据；ClearSecret 清除凭据。
type McpServerUpdate struct {
	Title       *string
	Description *string
	URL         *string
	AuthType    *string
	AuthHeader  *string
	Credential  *string
	ClearSecret bool
	RoleIDs     *[]string
}

// McpToolReview 一个工具的复核结论。
type McpToolReview struct {
	Name     string
	Approved bool
	ReadOnly bool
}

// McpServerMutation 用例层在锁定的当前行上算出的改动。
type McpServerMutation struct {
	Next *McpServer
	// RevokeTools 撤销全部工具的批准（地址 / 认证方式变了：快照可能已不对应）。
	RevokeTools bool
	Skip        bool
}

// McpSyncResult 一次同步要落库的结果：Tools 为新的快照（approved / read_only 由仓储按旧行与哈希合并）。
type McpSyncResult struct {
	Status string
	Error  string
	Tools  []McpTool
	// Fingerprint 发现时服务的连接参数（见 McpServer.ConnFingerprint）：落库时与当前行比对，期间地址 / 认证被改过的快照作废。
	Fingerprint string
}

// ConnFingerprint 连接参数的指纹：地址与认证方式变了，发现到的工具就不再是这台服务的。
func (s *McpServer) ConnFingerprint() string { return s.URL + "|" + s.AuthType + "|" + s.AuthHeader }

// ErrMcpSyncStale 同步期间服务的地址 / 认证被修改，本次快照作废。
var ErrMcpSyncStale = errors.Conflict(agentv1.ErrorReason_AGENT_MCP_SYNC_FAILED.String(), "mcp server changed during sync; sync again")

// McpServerReader MCP 服务只读仓储。
type McpServerReader interface {
	// Get 按 ID 取服务（含工具快照）；不存在或已删除返回 ErrMcpServerNotFound。
	Get(ctx context.Context, id string) (*McpServer, error)
	// List 分页（不含工具快照，带计数），按名称升序。
	List(ctx context.Context, filter McpServerFilter, page, pageSize int64) ([]*McpServer, int64, error)
}

// McpServerIndex MCP 服务的轻量索引（给助手下发与 Agent 定义校验用）。
type McpServerIndex interface {
	// ListEnabled 全部启用且有已批准工具的服务（只带 ID / Name / RoleIDs），按名称升序。
	ListEnabled(ctx context.Context) ([]*McpServer, error)
	// ListNames 全部未删除服务的名字（含停用的），按名称升序。
	ListNames(ctx context.Context) ([]string, error)
}

// McpServerWriter MCP 服务写仓储。
type McpServerWriter interface {
	// Create 新建；名称已被占用返回 ErrMcpServerNameExists。
	Create(ctx context.Context, s *McpServer) error
	// Mutate 锁行 → 用例层算改动 → 同一事务落库；不存在返回 ErrMcpServerNotFound。
	Mutate(ctx context.Context, id string, mutate func(current *McpServer) (*McpServerMutation, error)) error
	// SoftDelete 软删（工具快照随之不再可见）；不存在返回 ErrMcpServerNotFound。
	SoftDelete(ctx context.Context, id string) error
}

// McpToolWriter 工具快照写仓储。
type McpToolWriter interface {
	// SaveSync 落一次同步：同一事务里更新服务的同步列、替换工具快照——同名且哈希相同的工具保留 approved / read_only；
	// 哈希变化的撤销批准并标 changed；服务不再声明的删除。Status=failed 时只写同步列。
	SaveSync(ctx context.Context, serverID string, result McpSyncResult) error
	// Review 批量复核：不在快照里的名字返回 ErrMcpToolNotFound，整批不写。
	Review(ctx context.Context, serverID string, reviews []McpToolReview) error
}

// McpServerRepo MCP 仓储（data 层实现）。
type McpServerRepo interface {
	McpServerReader
	McpServerIndex
	McpServerWriter
	McpToolWriter
}

// McpDiscoverer 跨服务窄接口：让 AI 数据面连上服务发现工具（internal/pkg/aiplane 的客户端实现）。
type McpDiscoverer interface {
	MCPDiscover(ctx context.Context, serverID string) (*aicontract.MCPDiscoverResponse, error)
}

// RoleSource 跨域窄接口：用户的启用角色（system 域 AuthzUsecase 实现）：超管 (true, nil)。
type RoleSource interface {
	EnabledRoleIDs(ctx context.Context, userID string) (isAdmin bool, roleIDs []string, err error)
}

// McpDeps McpUsecase 的依赖（wire.Struct 装配）。Sealer 为 nil 时不能登记带凭据的服务。
type McpDeps struct {
	Repo       McpServerRepo
	Sealer     secretbox.Sealer
	Discoverer McpDiscoverer
	Roles      RoleSource
	Dir        Directory
	Outbound   netguard.Policy
}

// McpUsecase MCP 服务登记用例。
type McpUsecase struct {
	d *McpDeps
}

// NewMcpUsecase new a McpUsecase（必填：Repo / Discoverer / Roles）。
func NewMcpUsecase(d *McpDeps) (*McpUsecase, error) {
	if err := deps.Require("agent mcp usecase", map[string]any{"Repo": d.Repo, "Discoverer": d.Discoverer, "Roles": d.Roles}); err != nil {
		return nil, err
	}
	return &McpUsecase{d: d}, nil
}

// Create 登记 MCP 服务（缺省停用）。
func (uc *McpUsecase) Create(ctx context.Context, in McpServerInput) (*McpServer, error) {
	if !mcpNamePattern.MatchString(in.Name) {
		return nil, mcpInvalidf("name must match %s", mcpNamePattern.String())
	}
	s := &McpServer{
		Name: in.Name, Title: strings.TrimSpace(in.Title), Description: strings.TrimSpace(in.Description), URL: strings.TrimSpace(in.URL),
		AuthType: in.AuthType, AuthHeader: strings.TrimSpace(in.AuthHeader), SyncStatus: McpSyncNever,
	}
	if err := uc.validateServer(s); err != nil {
		return nil, err
	}
	if err := requireSecureTransport(s); err != nil {
		return nil, err
	}
	roles, err := normalizeRoleIDs(in.RoleIDs)
	if err != nil {
		return nil, err
	}
	s.RoleIDs = roles
	if in.Credential != "" {
		if s.Secret, err = uc.seal(in.Credential); err != nil {
			return nil, err
		}
	}
	if err := requireCredential(s); err != nil {
		return nil, err
	}
	if s.ID, err = idgen.NewID(); err != nil {
		return nil, err
	}
	now := time.Now()
	s.CreateTime, s.UpdateTime = now, now
	if err := uc.d.Repo.Create(ctx, s); err != nil {
		return nil, err
	}
	return uc.Get(ctx, s.ID)
}

// Update 更新 MCP 服务：地址或认证方式变化后撤销全部工具的批准。
func (uc *McpUsecase) Update(ctx context.Context, id string, upd McpServerUpdate) (*McpServer, error) {
	if !idgen.IsUUIDFold(id) {
		return nil, ErrMcpServerNotFound
	}
	var (
		secret []byte
		roles  []string
		err    error
	)
	if upd.Credential != nil && *upd.Credential != "" {
		if secret, err = uc.seal(*upd.Credential); err != nil {
			return nil, err
		}
	}
	if upd.RoleIDs != nil {
		if roles, err = normalizeRoleIDs(*upd.RoleIDs); err != nil {
			return nil, err
		}
	}
	err = uc.d.Repo.Mutate(ctx, id, func(current *McpServer) (*McpServerMutation, error) {
		next := *current
		next.RoleIDs = slices.Clone(current.RoleIDs)
		if upd.Title != nil {
			next.Title = strings.TrimSpace(*upd.Title)
		}
		if upd.Description != nil {
			next.Description = strings.TrimSpace(*upd.Description)
		}
		if upd.URL != nil {
			next.URL = strings.TrimSpace(*upd.URL)
		}
		if upd.AuthType != nil {
			next.AuthType = *upd.AuthType
		}
		if upd.AuthHeader != nil {
			next.AuthHeader = strings.TrimSpace(*upd.AuthHeader)
		}
		switch {
		case upd.ClearSecret:
			next.Secret = nil
		case secret != nil:
			next.Secret = secret
		}
		if upd.RoleIDs != nil {
			next.RoleIDs = roles
		}
		if err := uc.validateServer(&next); err != nil {
			return nil, err
		}
		// 带凭据的明文地址只在「连接目标、认证方式或凭据本身变了」时拒绝：存量的 http 配置改标题 / 说明 / 角色范围照常保存。
		if next.URL != current.URL || next.AuthType != current.AuthType || !strings.EqualFold(next.AuthHeader, current.AuthHeader) || secret != nil {
			if err := requireSecureTransport(&next); err != nil {
				return nil, err
			}
		}
		// 凭据只写不读，不跟着连接目标走：换了目标主机（或换了携带凭据的方式）而沿用旧凭据，等于把它发给
		// 一个它没被授权给的地方——须同时重新提交凭据（或清除）。同主机改路径不受影响。
		if len(current.Secret) > 0 && secret == nil && !upd.ClearSecret && next.AuthType != McpAuthNone &&
			(!netguard.SameOrigin(next.URL, current.URL) || next.AuthType != current.AuthType || !strings.EqualFold(next.AuthHeader, current.AuthHeader)) {
			return nil, mcpInvalidf("credential must be re-entered when the server host or auth method changes")
		}
		if err := requireCredential(&next); err != nil {
			return nil, err
		}
		revoke := next.URL != current.URL || next.AuthType != current.AuthType
		changed := revoke || next.Title != current.Title || next.Description != current.Description ||
			next.AuthHeader != current.AuthHeader || !slices.Equal(next.RoleIDs, current.RoleIDs) ||
			string(next.Secret) != string(current.Secret)
		if revoke {
			// 连接目标变了：快照对应的可能已是另一个服务，先停用、撤销批准，重新同步复核后再启用。
			next.Enabled = false
		}
		return &McpServerMutation{Next: &next, RevokeTools: revoke, Skip: !changed}, nil
	})
	if err != nil {
		return nil, err
	}
	return uc.Get(ctx, id)
}

// SetEnabled 启停；没有已批准工具的服务不能启用。
func (uc *McpUsecase) SetEnabled(ctx context.Context, id string, enabled bool) (*McpServer, error) {
	if !idgen.IsUUIDFold(id) {
		return nil, ErrMcpServerNotFound
	}
	err := uc.d.Repo.Mutate(ctx, id, func(current *McpServer) (*McpServerMutation, error) {
		if enabled && current.ToolApproved == 0 {
			return nil, mcpInvalidf("approve at least one tool before enabling the server")
		}
		next := *current
		next.Enabled = enabled
		return &McpServerMutation{Next: &next, Skip: current.Enabled == enabled}, nil
	})
	if err != nil {
		return nil, err
	}
	return uc.Get(ctx, id)
}

// Delete 软删。
func (uc *McpUsecase) Delete(ctx context.Context, id string) error {
	if !idgen.IsUUIDFold(id) {
		return ErrMcpServerNotFound
	}
	return uc.d.Repo.SoftDelete(ctx, id)
}

// Get 详情（含工具快照）。
func (uc *McpUsecase) Get(ctx context.Context, id string) (*McpServer, error) {
	if !idgen.IsUUIDFold(id) {
		return nil, ErrMcpServerNotFound
	}
	s, err := uc.d.Repo.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	if err := uc.fillMcpNames(ctx, []*McpServer{s}); err != nil {
		return nil, err
	}
	return s, nil
}

// List 分页。
func (uc *McpUsecase) List(ctx context.Context, filter McpServerFilter, page, pageSize int64) ([]*McpServer, int64, error) {
	filter.Keyword = strings.TrimSpace(filter.Keyword)
	if utf8.RuneCountInString(filter.Keyword) > maxSkillKeywordLen {
		return nil, 0, mcpInvalidf("keyword is too long")
	}
	page, pageSize = paging.Normalize(page, pageSize)
	items, total, err := uc.d.Repo.List(ctx, filter, page, pageSize)
	if err != nil {
		return nil, 0, err
	}
	if err := uc.fillMcpNames(ctx, items); err != nil {
		return nil, 0, err
	}
	return items, total, nil
}

// Sync 让数据面发现工具并登记快照。数据面连不上或服务报错：同步列记 failed（原因截断落库）并返回 502；快照不动。
func (uc *McpUsecase) Sync(ctx context.Context, id string) (*McpServer, error) {
	if !idgen.IsUUIDFold(id) {
		return nil, ErrMcpServerNotFound
	}
	current, err := uc.d.Repo.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	found, err := uc.d.Discoverer.MCPDiscover(ctx, id)
	if err != nil {
		reason := truncateRunes(err.Error(), maxMcpSyncErrorLen)
		if serr := uc.d.Repo.SaveSync(ctx, id, McpSyncResult{Status: McpSyncFailed, Error: reason}); serr != nil {
			return nil, serr
		}
		return nil, mcpSyncFailed("MCP server discovery failed: " + reason)
	}
	tools, problems := buildToolSnapshot(current.Name, found.Tools)
	result := McpSyncResult{Status: McpSyncOK, Tools: tools, Fingerprint: current.ConnFingerprint()}
	if len(problems) > 0 {
		result.Error = truncateRunes(strings.Join(problems, "; "), maxMcpSyncErrorLen)
	}
	// 有没有变化由仓储按旧行的哈希判定后写 changed；用例只给出新快照。
	if err := uc.d.Repo.SaveSync(ctx, id, result); err != nil {
		return nil, err
	}
	return uc.Get(ctx, id)
}

// Review 批量复核工具。
func (uc *McpUsecase) Review(ctx context.Context, id string, reviews []McpToolReview) (*McpServer, error) {
	if !idgen.IsUUIDFold(id) {
		return nil, ErrMcpServerNotFound
	}
	if len(reviews) == 0 {
		return nil, mcpInvalidf("no tools to review")
	}
	seen := make(map[string]struct{}, len(reviews))
	for _, r := range reviews {
		if r.Name == "" {
			return nil, mcpInvalidf("tool name is required")
		}
		if _, dup := seen[r.Name]; dup {
			return nil, mcpInvalidf("tool %q reviewed twice", r.Name)
		}
		seen[r.Name] = struct{}{}
	}
	if err := uc.d.Repo.Review(ctx, id, reviews); err != nil {
		return nil, err
	}
	return uc.Get(ctx, id)
}

// AllowedServers 实现 AI 网关域的 MCP 范围窄接口：用户可用的 MCP 服务名——启用且有已批准工具的服务里，角色范围为空的，
// 或与用户启用角色有交集的；超管全部。取不到角色（用户不存在）为空。
func (uc *McpUsecase) AllowedServers(ctx context.Context, userID string) ([]string, error) {
	servers, err := uc.d.Repo.ListEnabled(ctx)
	if err != nil {
		return nil, err
	}
	if len(servers) == 0 {
		return nil, nil
	}
	isAdmin, roleIDs, err := uc.d.Roles.EnabledRoleIDs(ctx, userID)
	if err != nil {
		return nil, err
	}
	mine := make(map[string]struct{}, len(roleIDs))
	for _, r := range roleIDs {
		mine[r] = struct{}{}
	}
	out := make([]string, 0, len(servers))
	for _, s := range servers {
		if isAdmin || len(s.RoleIDs) == 0 || slices.ContainsFunc(s.RoleIDs, func(r string) bool { _, ok := mine[r]; return ok }) {
			out = append(out, s.Name)
		}
	}
	return out, nil
}

// ServerNames implements McpServerNames：登记过的全部服务名（Agent 定义校验白名单用）。
func (uc *McpUsecase) ServerNames(ctx context.Context) ([]string, error) {
	return uc.d.Repo.ListNames(ctx)
}

// validateServer 校验标题 / 描述 / 地址 / 认证方式（地址过出站地址策略：不许指向内网、本机、链路本地）。
func (uc *McpUsecase) validateServer(s *McpServer) error {
	if msg := textProblem("title", s.Title, 1, maxMcpTitleLen); msg != "" {
		return mcpInvalidf("%s", msg)
	}
	if utf8.RuneCountInString(s.Description) > maxMcpDescriptionLen {
		return mcpInvalidf("description must be at most %d characters", maxMcpDescriptionLen)
	}
	if s.URL == "" || len(s.URL) > maxMcpURLLen {
		return mcpInvalidf("url is required and must be at most %d characters", maxMcpURLLen)
	}
	u, err := url.Parse(s.URL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil || u.Fragment != "" {
		return mcpInvalidf("url must be an http(s) address without credentials")
	}
	if uc.d.Outbound.UnsafeHost(u.Hostname()) {
		return mcpInvalidf("url host %q is not allowed by the outbound policy", u.Hostname())
	}
	switch s.AuthType {
	case "":
		s.AuthType = McpAuthNone
	case McpAuthNone, McpAuthBearer:
		s.AuthHeader = ""
	case McpAuthHeader:
		if !headerNamePattern.MatchString(s.AuthHeader) || strings.EqualFold(s.AuthHeader, "Host") ||
			strings.EqualFold(s.AuthHeader, "Content-Length") || strings.EqualFold(s.AuthHeader, "Transfer-Encoding") {
			return mcpInvalidf("auth_header must be a valid header name")
		}
	default:
		return mcpInvalidf("auth_type must be none / bearer / header")
	}
	return nil
}

// requireSecureTransport 带凭据（Bearer / 自定义头）的服务地址必须是 https：http 会把凭据明文发到网络上。回环地址
// （localhost / 127.0.0.0/8 / ::1，本机开发）的 http 允许——流量不出本机；能不能连回环另由出站策略决定。只在保存时
// 校验（新建，或修改了地址 / 认证方式 / 凭据）：存量的 http 配置读取与运行不受影响。须在 validateServer 之后调用
// （地址已确认可解析、认证方式已规整）。
func requireSecureTransport(s *McpServer) error {
	if s.AuthType == McpAuthNone {
		return nil
	}
	u, err := url.Parse(s.URL)
	if err != nil || u.Scheme != "http" || loopbackHost(u.Hostname()) {
		return nil
	}
	return mcpInvalidf("url must use https when the server carries a credential (auth_type %s): the credential would be sent in clear text over http", s.AuthType)
}

// loopbackHost 主机名是否指向本机回环：localhost（含 .localhost 子域）或回环 IP 字面量。不做 DNS 解析。
func loopbackHost(host string) bool {
	host = strings.ToLower(strings.TrimSuffix(host, "."))
	if host == "localhost" || strings.HasSuffix(host, ".localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// requireCredential 认证方式不是 none 时必须有凭据；是 none 时不保留凭据。
func requireCredential(s *McpServer) error {
	if s.AuthType == McpAuthNone {
		s.Secret = nil
		return nil
	}
	if len(s.Secret) == 0 {
		return mcpInvalidf("credential is required for auth_type %s", s.AuthType)
	}
	return nil
}

// seal 加密凭据明文。
func (uc *McpUsecase) seal(plain string) ([]byte, error) {
	if utf8.RuneCountInString(plain) > maxMcpCredentialLen {
		return nil, mcpInvalidf("credential is too long")
	}
	if uc.d.Sealer == nil {
		return nil, ErrMcpSecretUnavailable
	}
	sealed, err := uc.d.Sealer.Seal(plain)
	if err != nil {
		if isSecretUnavailable(err) {
			return nil, ErrMcpSecretUnavailable
		}
		return nil, err
	}
	return sealed, nil
}

// isSecretUnavailable 主密钥未配置。
func isSecretUnavailable(err error) bool { return errors.Is(err, secretbox.ErrUnavailable) }

// normalizeRoleIDs 校验并规整角色 ID（UUID、去重、升序、上限）。
func normalizeRoleIDs(ids []string) ([]string, error) {
	out := make([]string, 0, len(ids))
	for _, id := range ids {
		id = strings.ToLower(strings.TrimSpace(id))
		if !idgen.IsUUIDFold(id) {
			return nil, mcpInvalidf("role id %q is not a uuid", id)
		}
		out = append(out, id)
	}
	slices.Sort(out)
	out = slices.Compact(out)
	if len(out) > maxMcpRoles {
		return nil, mcpInvalidf("at most %d roles", maxMcpRoles)
	}
	return out, nil
}

// buildToolSnapshot 把数据面发现的工具转成快照：派生模型侧工具名、算哈希；入参结构过大、撞名、数量超限的丢弃并记入
// problems（落到 sync_error 给管理员看）。
func buildToolSnapshot(server string, found []aicontract.MCPToolInfo) ([]McpTool, []string) {
	tools := make([]McpTool, 0, len(found))
	var problems []string
	names := make(map[string]string, len(found))
	for i, t := range found {
		if i >= aicontract.MaxMCPTools {
			problems = append(problems, fmt.Sprintf("more than %d tools; the rest were dropped", aicontract.MaxMCPTools))
			break
		}
		name := strings.TrimSpace(t.Name)
		if name == "" || utf8.RuneCountInString(name) > 128 {
			problems = append(problems, "a tool with an empty or over-long name was dropped")
			continue
		}
		if _, dup := names[name]; dup {
			problems = append(problems, fmt.Sprintf("duplicate tool %q dropped", name))
			continue
		}
		schema := json.RawMessage(`{"type":"object"}`)
		if len(t.InputSchema) > 0 {
			if !json.Valid(t.InputSchema) || len(t.InputSchema) > maxMcpToolSchemaBytes {
				problems = append(problems, fmt.Sprintf("tool %q has an invalid or over-sized input schema and was dropped", name))
				continue
			}
			schema = t.InputSchema
		}
		toolName := aicontract.MCPToolName(server, name)
		if other := slices.IndexFunc(tools, func(x McpTool) bool { return x.ToolName == toolName }); other >= 0 {
			problems = append(problems, fmt.Sprintf("tool %q collides with %q after name normalisation and was dropped", name, tools[other].Name))
			continue
		}
		names[name] = toolName
		desc := truncateRunes(strings.TrimSpace(t.Description), maxMcpToolDescLen)
		tools = append(tools, McpTool{
			Name: name, ToolName: toolName, Title: truncateRunes(strings.TrimSpace(t.Title), 128), Description: desc,
			InputSchema: schema, ReadOnlyHint: t.ReadOnlyHint, Hash: toolHash(name, desc, schema),
		})
	}
	return tools, problems
}

// toolHash sha256(name + description + input_schema)：判定工具是否变化。
func toolHash(name, description string, schema json.RawMessage) string {
	h := sha256.New()
	h.Write([]byte(name))
	h.Write([]byte{0})
	h.Write([]byte(description))
	h.Write([]byte{0})
	h.Write(schema)
	return hex.EncodeToString(h.Sum(nil))
}

// truncateRunes 按字符数截断。
func truncateRunes(s string, n int) string {
	if utf8.RuneCountInString(s) <= n {
		return s
	}
	return string([]rune(s)[:n])
}

// fillMcpNames 补齐修改人显示名。
func (uc *McpUsecase) fillMcpNames(ctx context.Context, items []*McpServer) error {
	if uc.d.Dir == nil || len(items) == 0 {
		return nil
	}
	ids := make([]string, 0, len(items))
	for _, s := range items {
		if s.UpdateUser != "" {
			ids = append(ids, s.UpdateUser)
		}
	}
	if len(ids) == 0 {
		return nil
	}
	slices.Sort(ids)
	names, err := uc.d.Dir.UserNames(ctx, slices.Compact(ids))
	if err != nil {
		return err
	}
	for _, s := range items {
		s.UpdateUserName = names[s.UpdateUser]
	}
	return nil
}
