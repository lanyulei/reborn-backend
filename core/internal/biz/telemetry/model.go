package biz

import (
	"encoding/json"
	"time"

	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
)

// Caller 调用者（service 层从请求上下文取）。
type Caller struct {
	UserID   string
	Username string
	ClientIP string
}

// Datasource 日志 / 链路数据源（telemetry_datasource + telemetry_datasource_health）。不含任何凭据明文与密文。
type Datasource struct {
	ID          string
	Name        string
	Kind        string
	Signal      int32
	Spec        tc.DatasourceSpec
	HasSecret   bool
	Enabled     bool
	Description string
	Version     int32
	// Health* 数据面最近一次探活的结果；从未探活时 HealthStatus=0、HealthTime=nil。
	HealthStatus    int32
	HealthError     string
	HealthLatencyMs int32
	HealthTime      *time.Time
	CreateTime      time.Time
	UpdateTime      time.Time
	UpdateUser      string
	// UpdateUserName 由用例回填（Directory）。
	UpdateUserName string
}

// DatasourceInput 新建 / 编辑 / 测试数据源的输入（来自 proto 的 TelemetryDatasourceSpec）。
type DatasourceInput struct {
	Name        string
	Kind        string
	Spec        tc.DatasourceSpec
	Enabled     bool
	Description string
	// Secret Basic 密码 / Bearer 令牌明文；nil = 未传（编辑 / 测试时沿用已保存的）。
	Secret *string
	// Headers 自定义请求头 {名称: 值}；值为 HeaderMask 表示沿用该请求头已保存的值。
	Headers map[string]string
}

// HeaderMask 响应中请求头值的掩码；请求里原样传回表示沿用已保存的值。
const HeaderMask = "******"

// DatasourceFilter 数据源列表的过滤条件；指针为 nil 表示不过滤。
type DatasourceFilter struct {
	Keyword *string
	Signal  *int32
	Kind    *string
	Enabled *bool
}

// DatasourceSecrets 数据源的凭据两列（data 层原样读写；core 不解密）。
type DatasourceSecrets struct {
	// Secret 密码 / 令牌的密文。
	Secret []byte
	// HeadersSecret 请求头的值：tc.SealedHeaders 的编码（请求头名 → 该值的密文），不是一整块密文。
	HeadersSecret []byte
}

// DatasourceName 数据源名称清单里的一项（配置页的下拉用：全部未删除的数据源，含停用的；不含地址、认证与健康信息）。
type DatasourceName struct {
	ID      string
	Name    string
	Signal  int32
	Kind    string
	Enabled bool
}

// DatasourceOption 数据源下拉选项（不含地址与认证信息）。
type DatasourceOption struct {
	ID           string
	Name         string
	Signal       int32
	Kind         string
	Env          string
	Capabilities tc.Capabilities
	HealthStatus int32
	Limits       tc.Limits
	MappedFields []string
}

// ScopeRule 数据范围规则（telemetry_scope_rule）。
type ScopeRule struct {
	ID     string
	RoleID string
	// DatasourceID 空 = 全部数据源。
	DatasourceID string
	Conditions   []tc.Cond
	Description  string
	Enabled      bool
	Version      int32
	CreateTime   time.Time
	UpdateTime   time.Time
	UpdateUser   string
	// 以下由用例回填。
	RoleName       string
	DatasourceName string
	UpdateUserName string
}

// ScopeRuleFilter 范围规则列表的过滤条件；指针为 nil 表示不过滤。
type ScopeRuleFilter struct {
	RoleID       *string
	DatasourceID *string
	Enabled      *bool
}

// LinkRule 关联规则（telemetry_link_rule）。
type LinkRule struct {
	ID           string
	Name         string
	Signal       int32
	Priority     int32
	Match        []tc.LinkMatch
	DatasourceID string
	// FieldMap 上下文键 → 标准字段键。
	FieldMap   map[string]string
	Enabled    bool
	Version    int32
	CreateTime time.Time
	UpdateTime time.Time
	UpdateUser string
	// 以下由用例回填。
	DatasourceName string
	DatasourceKind string
	UpdateUserName string
}

// LinkRequest 关联解析的输入：其它模块带来的上下文。
type LinkRequest struct {
	Signal  int32
	Context map[string]string
	TraceID string
	FromMs  int64
	ToMs    int64
}

// LinkResult 关联解析的结果。Matched=false 表示没有规则命中（或命中的数据源调用者无权）。
type LinkResult struct {
	Matched      bool
	DatasourceID string
	Kind         string
	Filters      []tc.Filter
	// ExternalURL 命中外链型数据源时渲染好的跳转地址。
	ExternalURL string
}

// MaskRule 脱敏规则（telemetry_mask_rule）。
type MaskRule struct {
	tc.MaskRule
	Builtin        bool
	Version        int32
	CreateTime     time.Time
	UpdateTime     time.Time
	UpdateUser     string
	UpdateUserName string
}

// SavedQuery 保存的查询（telemetry_saved_query）。
type SavedQuery struct {
	ID      string
	OwnerID string
	Shared  bool
	Signal  int32
	Name    string
	// DatasourceID 空 = 不绑定数据源。
	DatasourceID string
	// Query 检索条件（JSON 对象，至多 MaxSavedQueryBytes）；内容由前端定义。
	Query      json.RawMessage
	CreateTime time.Time
	UpdateTime time.Time
	// 以下由用例回填。
	OwnerName      string
	DatasourceName string
	Editable       bool
}

const (
	// MaxSavedQueryBytes 保存的查询内容上限。
	MaxSavedQueryBytes = 16 << 10
	// MaxPersonalSavedQueries 每人的个人查询上限。
	MaxPersonalSavedQueries = 100
	// MaxAuditQueryBytes 审计里查询内容的上限，超出截断并带 truncated 标记。
	MaxAuditQueryBytes = 4 << 10
)

// Setting 模块设置（telemetry_setting 单行）。
type Setting struct {
	Settings       tc.Settings
	Version        int32
	UpdateTime     time.Time
	UpdateUser     string
	UpdateUserName string
}

// QueryAudit 一条查询审计（telemetry_query_audit）。
type QueryAudit struct {
	ID             string
	Time           time.Time
	UserID         string
	Username       string
	ClientIP       string
	DatasourceID   string
	DatasourceName string
	Signal         int32
	Op             string
	Query          json.RawMessage
	FromTime       *time.Time
	ToTime         *time.Time
	Rows           int32
	Dropped        int32
	DurationMs     int32
	Status         int32
	Reason         string
	Export         bool
	Native         bool
	// Unmask 查看了未脱敏内容。
	Unmask bool
}

// AuditFilter 审计列表的过滤条件；指针为 nil 表示不过滤。
type AuditFilter struct {
	Start        *time.Time
	End          *time.Time
	UserID       *string
	DatasourceID *string
	Signal       *int32
	Op           *string
	Status       *int32
	Export       *bool
	Native       *bool
	Unmask       *bool
	Keyword      *string
}

// Status 模块可用状态（GetTelemetryStatus）。
type Status struct {
	Available           bool
	HasLog              bool
	HasTrace            bool
	DefaultRangeMinutes int32
	ExportMaxRows       int32
	TailMaxMinutes      int32
}

// QueryOptions 查询网关的附加选项（来自请求，逐项要对应的接口权限）。
type QueryOptions struct {
	// Unmask 要求不脱敏（Permissions.CanUnmask）。
	Unmask bool
}

// CollectRequest 生成采集接入清单的输入。
type CollectRequest struct {
	Mode               string
	Namespace          string
	TracesEndpoint     string
	LogsEndpoint       string
	MetricsRemoteWrite string
	// SamplingRatio nil = 取缺省 0.1。
	SamplingRatio *float64
	Languages     []string
	CPURequest    string
	CPULimit      string
	MemoryRequest string
	MemoryLimit   string
	ClusterName   string
}

// CollectFile 生成的一个文件 / 片段。
type CollectFile struct {
	Name    string
	Content string
	// Kind helm_values | manifest | annotation | command。
	Kind string
}

// CollectManifest 采集接入清单。
type CollectManifest struct {
	Files []CollectFile
	// Notes 提示的文案键，由前端翻译。
	Notes []string
}

// CoverageQuery 采集覆盖度查询；两个数据源至少给一个。
type CoverageQuery struct {
	LogDatasourceID   string
	TraceDatasourceID string
	FromMs            int64
	ToMs              int64
}

// ServiceCoverage 一个服务的覆盖情况。
type ServiceCoverage struct {
	Name      string
	HasLogs   bool
	HasTraces bool
}

// MaxCoverageServices 覆盖度至多返回的服务数（日志侧一次取这么多个 service 取值，所以不得超过 tc.MaxFieldValues）。
const MaxCoverageServices = tc.MaxFieldValues
