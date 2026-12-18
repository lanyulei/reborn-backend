// Package cmdbcontract 是 core 控制面与 cmdb 数据面（backend/cmdb 采集/对账进程）之间的
// 数据契约：同库不同进程，不跨模块 import 业务代码，只共享"落库长什么样"——状态字面量、
// 来源格式、jsonb 列结构、采集源配置的解码与校验。任何一方改契约必须改
// 这里，由编译器把漂移点全部暴露。
package cmdbcontract

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"strings"
	"time"
)

// 资源状态（cmdb_ci.status）。
const (
	CIStatusPlanning    = "planning"
	CIStatusActive      = "active"
	CIStatusMaintenance = "maintenance"
	CIStatusRetired     = "retired"
)

// 字段归属（cmdb_model_field.owner）：manual 人工 / sync 同步只读 / both 同步写入可人工覆盖。
//
// 同步对账时三者的区别（数据面 cmdb/internal/data/reconcile.go）：
//   - manual：同步既不写也不删；
//   - sync：以采集结果为准——采集到的值覆盖，来源侧不再给出的键从资源属性中删除
//     （采集器这次一个属性都没取到时除外：不凭一次空结果清空）；
//   - both：采集到的值覆盖，来源侧不再给出的键保留（可能是人工维护的值）。
const (
	FieldOwnerManual = "manual"
	FieldOwnerSync   = "sync"
	FieldOwnerBoth   = "both"
)

// 历史动作（cmdb_ci_history.action）。
const (
	ActionCreate     = "create"
	ActionUpdate     = "update"
	ActionTransition = "transition"
	ActionDelete     = "delete"
	ActionLink       = "link"
	ActionUnlink     = "unlink"
	ActionRestore    = "restore"
	// ActionPurge 彻底删除（回收站里的资源被物理删除）：diff.before 只含基本信息，不含属性值。
	ActionPurge = "purge"
)

// 关系端通配（cmdb_relation_type.src_model / dst_model）。
const ModelAny = "*"

// 关系删除策略（cmdb_relation_type.on_delete）：src 退役时对 dst 的处理。
const (
	OnDeleteRestrict      = "restrict"
	OnDeleteCascadeRetire = "cascade_retire"
)

// SourceManual 人工来源（cmdb_ci.source / cmdb_relation.source / cmdb_ci_history.source）。
const SourceManual = "manual"

// 关系方向（相对当前资源）。
const (
	DirectionOutgoing = "outgoing"
	DirectionIncoming = "incoming"
)

// 采集源提供方（cmdb_sync_source.provider）。
const (
	ProviderAliyun  = "aliyun"
	ProviderVMware  = "vmware"
	ProviderTencent = "tencent"
	ProviderAWS     = "aws"
	// 以下六家共用一种配置结构（CloudConfig）。
	ProviderHuawei     = "huawei"
	ProviderBaidu      = "baidu"
	ProviderKsyun      = "ksyun"
	ProviderCtyun      = "ctyun"
	ProviderEcloud     = "ecloud"
	ProviderVolcengine = "volcengine"
	// ProviderPush 推送型：没有采集器，外部系统把全量快照推到数据面（见 PushPath）。
	ProviderPush = "push"
	// ProviderContainer 容器平台：集群与节点来自本平台的容器管理（k8s 域），由控制面按周期生成快照写入
	// cmdb_sync_push，数据面像推送型一样消费；没有凭据、没有外部推送入口。
	ProviderContainer = "container"
)

// 同步任务触发方式（cmdb_sync_task.trigger）。
const (
	TriggerManual   = "manual"
	TriggerSchedule = "schedule"
	TriggerWebhook  = "webhook"
	// TriggerPush 推送型采集源收到一份快照。
	TriggerPush = "push"
)

// 回调触发（数据面入站）：路径 + 令牌头；令牌明文 64 位 hex，库中只存 SHA-256。
const (
	WebhookPathPrefix  = "/webhook/v1/cmdb/sync/"
	WebhookTokenHeader = "X-Cmdb-Webhook-Token" //nolint:gosec // 只是请求头的名称，不是凭据本身
	// WebhookMinInterval 同一采集源两次回调触发的最小间隔。
	WebhookMinInterval = 60 * time.Second
)

// WebhookPath 采集源的回调路径。
func WebhookPath(sourceID string) string { return WebhookPathPrefix + sourceID }

// 推送型采集源（ProviderPush）：没有采集器，由外部系统把全量快照 POST 到数据面（路径 = 回调路径 + PushPathSuffix，
// 令牌同回调），数据面存下快照并入队一次同步；快照按 PluginResource 的形状，类型必须在采集源配置的 models 之内。
const (
	// PushPathSuffix 推送路径相对回调路径的后缀。
	PushPathSuffix = "/resources"
	// PushMaxResources 一份快照最多的资源数（请求体另受数据面的限体约束）。
	PushMaxResources = 20000
	// PushMaxModels 一个推送型采集源最多登记的资源类型数。
	PushMaxModels = 32
	// PushMinInterval 同一采集源两次全量推送的最小间隔（与回调触发共用门闩）。
	PushMinInterval = 10 * time.Second
	// PushModeFull 全量快照（缺省）：这份就是采集源此刻的全部资源，没推的按消失处理；新的全量作废尚未消费的旧快照。
	PushModeFull = "full"
	// PushModeMerge 增量合并：只更新 / 新建快照里列出的资源，不做消失判定；多份增量累积，与之后的全量一起在下一次
	// 同步里按接收顺序合并（后到的同一条资源覆盖先到的）。不受 PushMinInterval 限制，供主机上的脚本各自上报。
	PushModeMerge = "merge"
	// PushMaxPendingMerges 同一采集源尚未消费的增量快照上限，超过拒绝（429）。
	PushMaxPendingMerges = 1000
	// PushRetireRetryInterval 按快照同步的采集源「消失过宽限期后的补跑」失败时，两次补跑的最小间隔（见
	// PushAuthoritativeColumn 的说明与数据面调度器的入队条件）。
	PushRetireRetryInterval = time.Hour
	// PushAuthoritativeColumn cmdb_sync_push 上承载全量快照「权威范围」的列（迁移 0201，text[]，NULL = 不声明）。
	//
	// 权威范围：写入方声明这份全量快照对列出的资源类型是权威的，包括结果为空——对账时这些类型即使一条都没有也做
	// 消失判定（越过「整次为空」「该类型为空」两层空集保护）。只有控制面写得进去（资源编排的登记兜底），数据面的外部
	// 推送入口不接受；只对推送型采集源（ProviderPush）的全量快照生效，声明里不在采集源登记范围内的类型被忽略。
	// 消失之后仍走既有流程：先记 missing_since，过了采集源的宽限期才退役，期间重新出现即恢复。
	PushAuthoritativeColumn = "authoritative_models"
)

// AttrCloudTags 云资源模型上「云上标签」字段的编码（迁移 0197；JSON 对象，键 → 值）：云采集把云厂商侧的资源标签
// 写在这里。
const AttrCloudTags = "cloud_tags"

// PushPath 采集源的推送路径。
func PushPath(sourceID string) string { return WebhookPath(sourceID) + PushPathSuffix }

// PushConfig 推送型采集源的配置：登记它会写入的资源类型（快照里出现别的类型整次拒绝；登记了却没推的类型按
// 「本次一条都没有」处理，走按类型的空集保护）。
type PushConfig struct {
	Models []string `json:"models"`
}

// Validate 校验推送配置。
func (c *PushConfig) Validate() error {
	if len(c.Models) == 0 {
		return fmt.Errorf("%w: models is required for a push source", ErrConfigInvalid)
	}
	if len(c.Models) > PushMaxModels {
		return fmt.Errorf("%w: at most %d models", ErrConfigInvalid, PushMaxModels)
	}
	seen := make(map[string]struct{}, len(c.Models))
	for _, m := range c.Models {
		if !FieldMapKeyPattern.MatchString(m) {
			return fmt.Errorf("%w: invalid model code %q", ErrConfigInvalid, m)
		}
		if _, dup := seen[m]; dup {
			return fmt.Errorf("%w: duplicate model %q", ErrConfigInvalid, m)
		}
		seen[m] = struct{}{}
	}
	return nil
}

// 容器平台采集源（ProviderContainer）：控制面每个同步周期把集群登记与各集群的节点列表做成一份快照写入
// cmdb_sync_push，数据面按推送型的路径消费。
const (
	// ContainerMaxClusters 一个容器平台采集源最多圈定的集群数（空 = 全部已启用的集群）。
	ContainerMaxClusters = 64
	// ContainerNodeExternalIDSep 节点 external_id = <集群 ID> + 分隔符 + <节点名>：节点名只在集群内唯一。
	ContainerNodeExternalIDSep = "/"
)

// ContainerConfig 容器平台采集源的配置。
type ContainerConfig struct {
	// ClusterIDs 只同步这些集群（容器管理里的集群 ID）；空 = 全部已启用的集群。
	ClusterIDs []string `json:"cluster_ids,omitempty"`
}

// Validate 校验容器平台配置。
func (c *ContainerConfig) Validate() error {
	if len(c.ClusterIDs) > ContainerMaxClusters {
		return fmt.Errorf("%w: at most %d clusters", ErrConfigInvalid, ContainerMaxClusters)
	}
	seen := make(map[string]struct{}, len(c.ClusterIDs))
	for _, id := range c.ClusterIDs {
		if id == "" || strings.TrimSpace(id) != id || len(id) > 64 {
			return fmt.Errorf("%w: invalid cluster id %q", ErrConfigInvalid, id)
		}
		if _, dup := seen[id]; dup {
			return fmt.Errorf("%w: duplicate cluster id %q", ErrConfigInvalid, id)
		}
		seen[id] = struct{}{}
	}
	return nil
}

// ContainerNodeExternalID 节点资源的 external_id。
func ContainerNodeExternalID(clusterID, nodeName string) string {
	return clusterID + ContainerNodeExternalIDSep + nodeName
}

// MaskedValue 敏感属性读取时的占位值（写入时遇到该值视为"未修改"）。
const MaskedValue = "******"

// FieldMapKeyPattern 字段映射的值（模型字段编码），也是键里采集器输出键与资源类型编码各自的格式。
// 键的写法见 validateFieldMap：<采集器输出键>，或 <资源类型编码>.<采集器输出键>。
var FieldMapKeyPattern = regexp.MustCompile(`^[a-z][a-z0-9_]{0,63}$`)

// 同步任务状态（cmdb_sync_task.status）：pending → running → succeeded | failed。
const (
	TaskPending   = "pending"
	TaskRunning   = "running"
	TaskSucceeded = "succeeded"
	TaskFailed    = "failed"
)

// 同步运行状态（cmdb_sync_run.status / cmdb_sync_source.last_status）。
const (
	RunRunning   = "running"
	RunSucceeded = "succeeded"
	RunFailed    = "failed"
	// RunNever 采集源尚未运行过（cmdb_sync_source.last_status 缺省）。
	RunNever = "never"
)

// 任务最大尝试次数（租约过期被重领计一次）。
const TaskMaxAttempts = 3

// 分布式锁键（数据面选主）。
const (
	LockScheduler   = "cmdb:scheduler"
	LockMaintenance = "cmdb:maintenance"
)

// 采集源周期与宽限期边界（秒）。
const (
	MinIntervalSeconds = 300
	MaxIntervalSeconds = 7 * 24 * 3600
	MaxGraceSeconds    = 30 * 24 * 3600
)

// 内置类型编码（迁移 0098 预置）；采集器输出固定映射到这些类型。
const (
	ModelPhysicalServer = "physical_server"
	ModelVirtualMachine = "virtual_machine"
	ModelCloudHost      = "cloud_host"
	ModelCloudDatabase  = "cloud_database"
	ModelCloudDisk      = "cloud_disk"
	ModelCloudVPC       = "cloud_vpc"
	ModelCloudSubnet    = "cloud_subnet"
	ModelCloudEIP       = "cloud_eip"
	// ModelCloudSecurityGroup 安全组。
	ModelCloudSecurityGroup = "cloud_security_group"
	// ModelContainerCluster / ModelContainerNode 容器集群与节点（迁移 0179 预置；容器平台采集源写入）。
	ModelContainerCluster = "container_cluster"
	ModelContainerNode    = "container_node"
)

// 内置关系类型编码。
const (
	RelationHostRunsVM   = "host_runs_vm"
	RelationVPCHasSubnet = "vpc_has_subnet"
	// RelationHostBindsEIP 云主机 → 弹性公网 IP。
	RelationHostBindsEIP = "host_binds_eip"
	// RelationSecurityGroupApplies 安全组 → 云主机。
	RelationSecurityGroupApplies = "security_group_applies"
	// RelationHostAttachesDisk 云主机 → 云硬盘（迁移 0098 预置）。
	RelationHostAttachesDisk = "host_attaches_disk"
	// RelationSubnetHasHost 子网 → 云主机（迁移 0098 预置）。
	RelationSubnetHasHost = "subnet_has_host"
	// RelationVPCHasDatabase 专有网络 → 云数据库（迁移 0178 预置）。
	RelationVPCHasDatabase = "vpc_has_database"
	// RelationClusterHasNode 容器集群 → 容器节点（迁移 0179 预置；节点随集群级联退役）。
	RelationClusterHasNode = "cluster_has_node"
)

// Providers 全部提供方（顺序即展示顺序）。
func Providers() []string {
	return []string{
		ProviderAliyun, ProviderTencent, ProviderHuawei, ProviderBaidu, ProviderVolcengine,
		ProviderKsyun, ProviderCtyun, ProviderEcloud, ProviderAWS, ProviderVMware, ProviderContainer, ProviderPush,
	}
}

// SnapshotProviders 不主动采集、只消费 cmdb_sync_push 里快照的提供方：推送型（外部系统推）与容器平台（控制面生成）。
func SnapshotProviders() []string { return []string{ProviderPush, ProviderContainer} }

// IsSnapshotProvider 报告提供方是否按快照同步（没有凭据、由快照到达触发任务）。
func IsSnapshotProvider(provider string) bool {
	return provider == ProviderPush || provider == ProviderContainer
}

// isCloudProvider 报告提供方是否用通用的云配置结构（CloudConfig）。
func isCloudProvider(provider string) bool {
	switch provider {
	case ProviderHuawei, ProviderBaidu, ProviderKsyun, ProviderCtyun, ProviderEcloud, ProviderVolcengine:
		return true
	default:
		return false
	}
}

// ProviderModels 提供方能采集的全部资源类型（顺序即展示顺序）。三朵云的采集源各自从中选一部分
// （配置 resources，缺省只有云主机）：一个采集源实际写入哪些类型取 SourceModels，不是这里。
// 同一类资源各家产品名不同（云主机 = ECS / CVM / EC2，云数据库 = RDS / 云数据库 MySQL / RDS，
// 云硬盘 = 云盘 / CBS / EBS，子网 = 交换机 / 子网 / Subnet），平台里一律按资源类型称呼。
func ProviderModels(provider string) []string {
	switch provider {
	case ProviderAliyun, ProviderTencent, ProviderAWS,
		ProviderHuawei, ProviderBaidu, ProviderKsyun, ProviderCtyun, ProviderEcloud, ProviderVolcengine:
		return []string{
			ModelCloudHost, ModelCloudDatabase, ModelCloudDisk, ModelCloudVPC, ModelCloudSubnet,
			ModelCloudEIP, ModelCloudSecurityGroup,
		}
	case ProviderVMware:
		return []string{ModelPhysicalServer, ModelVirtualMachine}
	case ProviderContainer:
		return []string{ModelContainerCluster, ModelContainerNode}
	default:
		return nil
	}
}

// ConflictStoreLimit 单类型单次对账留存到冲突清单（cmdb_sync_conflict）的条数上限：数据面按它
// 截断写入，控制面据此提示"清单不完整"。
const ConflictStoreLimit = 2000

// SourceOf 采集源的来源字面量（cmdb_ci.source = sync:<源 ID>）。
func SourceOf(sourceID string) string { return "sync:" + sourceID }

// IsSyncSource 报告来源是否同步写入。
func IsSyncSource(source string) bool { return strings.HasPrefix(source, "sync:") }

// 唯一约束契约（migrations 0049）：唯一规则存 cmdb_model_unique_rule，资源的键存
// cmdb_ci_unique，由数据库函数 cmdb_unique_key 计算、cmdb_ci 的触发器维护——两个进程都不在
// 应用侧计算键。数据面对账的冲突预判直接调用同一个数据库函数（见 backend/cmdb reconcile）。

// jsonb 列结构（json 标签即落库 schema；数据面以 DisallowUnknownFields 解码——
// 字段增删必须两端同时发布）。
type (
	// AliyunConfig cmdb_sync_source.config（provider=aliyun）：ECS DescribeInstances。
	// 凭据 AccessKeySecret 单独加密存 credential 列。
	// 地域二选一：RegionID（单地域，沿用至今的写法）或 Regions（多地域，逐个地域拉取）；取用一律走 RegionList。
	AliyunConfig struct {
		RegionID string   `json:"region_id,omitempty"`
		Regions  []string `json:"regions,omitempty"`
		// Resources 要采集的资源类型（ProviderModels 的子集），缺省只采云主机；取用一律走 ResourceList。
		Resources   []string `json:"resources,omitempty"`
		AccessKeyID string   `json:"access_key_id"`
		// Endpoint 可选（测试/私有化接入用），设置后所有地域、所有资源类型的请求都发到这一个地址。缺省：云主机
		// 与云硬盘（ECS 接口）单地域（RegionID）用 https://ecs.aliyuncs.com，多地域（Regions）逐个用
		// https://ecs.<地域>.aliyuncs.com；云数据库、专有网络与子网一律用 https://<rds|vpc>.<地域>.aliyuncs.com。
		Endpoint string `json:"endpoint,omitempty"`
		// FieldMap 采集器输出键 → 模型字段编码的重命名映射，可选。键可以带资源类型前缀只对该类型生效
		// （cloud_database.instance_type），取用一律走 FieldMapFor。
		FieldMap map[string]string `json:"field_map,omitempty"`
	}
	// TencentConfig cmdb_sync_source.config（provider=tencent）：CVM DescribeInstances。
	// 凭据 SecretKey 单独加密存 credential 列。
	// 地域二选一：Region（单地域）或 Regions（多地域），取用一律走 RegionList。
	TencentConfig struct {
		Region  string   `json:"region,omitempty"`
		Regions []string `json:"regions,omitempty"`
		// Resources 要采集的资源类型（ProviderModels 的子集），缺省只采云主机；取用一律走 ResourceList。
		Resources []string `json:"resources,omitempty"`
		SecretID  string   `json:"secret_id"`
		// Endpoint 可选，设置后所有资源类型的请求都发到这一个地址；缺省按产品用
		// https://<cvm|cdb|cbs|vpc>.tencentcloudapi.com（地域由请求头给出，所有地域同一个地址）。
		Endpoint string            `json:"endpoint,omitempty"`
		FieldMap map[string]string `json:"field_map,omitempty"`
	}
	// AWSConfig cmdb_sync_source.config（provider=aws）：EC2 DescribeInstances。
	// 凭据 SecretAccessKey 单独加密存 credential 列。
	// 地域二选一：Region（单地域）或 Regions（多地域），取用一律走 RegionList。
	AWSConfig struct {
		Region  string   `json:"region,omitempty"`
		Regions []string `json:"regions,omitempty"`
		// Resources 要采集的资源类型（ProviderModels 的子集），缺省只采云主机；取用一律走 ResourceList。
		Resources   []string `json:"resources,omitempty"`
		AccessKeyID string   `json:"access_key_id"`
		// Endpoint 可选，设置后所有地域、所有资源类型的请求都发到这一个地址；缺省逐个地域用
		// https://<ec2|rds>.<region>.amazonaws.com（中国区 cn-* 为 .amazonaws.com.cn）。
		Endpoint string            `json:"endpoint,omitempty"`
		FieldMap map[string]string `json:"field_map,omitempty"`
	}
	// CloudConfig cmdb_sync_source.config（provider=huawei / baidu / ksyun / ctyun / ecloud / volcengine）：
	// 六家的配置形状相同。凭据（各家的 Secret Access Key）单独加密存 credential 列。
	CloudConfig struct {
		// Regions 要采集的地域（各家自己的地域标识：华为云 cn-north-4、百度智能云 bj、金山云 cn-beijing-6、
		// 天翼云的资源池 ID、移动云的资源池 ID、火山引擎 cn-beijing），至少一个，逐个地域拉取。
		Regions []string `json:"regions"`
		// Resources 要采集的资源类型（ProviderModels 的子集），缺省只采云主机；取用一律走 ResourceList。
		Resources   []string `json:"resources,omitempty"`
		AccessKeyID string   `json:"access_key_id"`
		// Endpoint 可选（测试 / 私有化接入用），设置后所有地域、所有资源类型的请求都发到这一个地址；
		// 缺省按各家的规则由产品与地域拼出接入地址。
		Endpoint string            `json:"endpoint,omitempty"`
		FieldMap map[string]string `json:"field_map,omitempty"`
	}
	// VMwareConfig cmdb_sync_source.config（provider=vmware）：vCenter SOAP（govmomi）。
	// 凭据 password 单独加密存 credential 列。
	VMwareConfig struct {
		URL      string `json:"url"`
		Username string `json:"username"`
		// Insecure 跳过 TLS 证书校验（自签证书环境）。
		Insecure bool              `json:"insecure,omitempty"`
		FieldMap map[string]string `json:"field_map,omitempty"`
	}
	// StagingRelation cmdb_sync_staging.relations 元素：当前资源与对端（同源同步写入）的关系。
	StagingRelation struct {
		Type           string `json:"type"`
		Direction      string `json:"direction"`
		PeerModel      string `json:"peer_model"`
		PeerExternalID string `json:"peer_external_id"`
	}
	// RunError cmdb_sync_run.errors 元素（样本，最多 50 条）。
	RunError struct {
		ModelCode  string `json:"model_code"`
		ExternalID string `json:"external_id"`
		Name       string `json:"name"`
		Reason     string `json:"reason"`
	}
)

// RunErrorSampleLimit 单次运行记录的错误样本上限。
const RunErrorSampleLimit = 50

// ErrConfigInvalid 采集源配置不合法。
var ErrConfigInvalid = errors.New("cmdbcontract: invalid source config")

// DecodeConfig 解码并校验采集源配置（provider 决定结构）；core 写入前与数据面读取时同用。
func DecodeConfig(provider string, raw []byte) (any, error) {
	switch provider {
	case ProviderAliyun:
		var c AliyunConfig
		if err := strictDecode(raw, &c); err != nil {
			return nil, err
		}
		if err := c.Validate(); err != nil {
			return nil, err
		}
		return &c, nil
	case ProviderVMware:
		var c VMwareConfig
		if err := strictDecode(raw, &c); err != nil {
			return nil, err
		}
		if err := c.Validate(); err != nil {
			return nil, err
		}
		return &c, nil
	case ProviderTencent:
		var c TencentConfig
		if err := strictDecode(raw, &c); err != nil {
			return nil, err
		}
		if err := c.Validate(); err != nil {
			return nil, err
		}
		return &c, nil
	case ProviderAWS:
		var c AWSConfig
		if err := strictDecode(raw, &c); err != nil {
			return nil, err
		}
		if err := c.Validate(); err != nil {
			return nil, err
		}
		return &c, nil
	case ProviderPush:
		var c PushConfig
		if err := strictDecode(raw, &c); err != nil {
			return nil, err
		}
		if err := c.Validate(); err != nil {
			return nil, err
		}
		return &c, nil
	case ProviderContainer:
		var c ContainerConfig
		if err := strictDecode(raw, &c); err != nil {
			return nil, err
		}
		if err := c.Validate(); err != nil {
			return nil, err
		}
		return &c, nil
	default:
		if !isCloudProvider(provider) {
			return nil, fmt.Errorf("%w: unknown provider %q", ErrConfigInvalid, provider)
		}
		var c CloudConfig
		if err := strictDecode(raw, &c); err != nil {
			return nil, err
		}
		if err := c.Validate(provider); err != nil {
			return nil, err
		}
		return &c, nil
	}
}

func strictDecode(raw []byte, out any) error {
	if len(raw) == 0 {
		return fmt.Errorf("%w: config is empty", ErrConfigInvalid)
	}
	dec := json.NewDecoder(strings.NewReader(string(raw)))
	dec.DisallowUnknownFields()
	if err := dec.Decode(out); err != nil {
		return fmt.Errorf("%w: %v", ErrConfigInvalid, err)
	}
	return nil
}

// Validate 校验阿里云配置。
func (c *AliyunConfig) Validate() error {
	if err := validateRegions("region_id", c.RegionID, c.Regions); err != nil {
		return err
	}
	switch {
	case c.AccessKeyID == "" || len(c.AccessKeyID) > 128:
		return fmt.Errorf("%w: access_key_id is required (≤128)", ErrConfigInvalid)
	case c.Endpoint != "":
		if err := validateHTTPURL(c.Endpoint); err != nil {
			return err
		}
	}
	if err := validateResources(ProviderAliyun, c.Resources); err != nil {
		return err
	}
	return validateFieldMap(ProviderAliyun, c.FieldMap)
}

// Validate 校验腾讯云配置。
func (c *TencentConfig) Validate() error {
	if err := validateRegions("region", c.Region, c.Regions); err != nil {
		return err
	}
	switch {
	case c.SecretID == "" || len(c.SecretID) > 128:
		return fmt.Errorf("%w: secret_id is required (≤128)", ErrConfigInvalid)
	case c.Endpoint != "":
		if err := validateHTTPURL(c.Endpoint); err != nil {
			return err
		}
	}
	if err := validateResources(ProviderTencent, c.Resources); err != nil {
		return err
	}
	return validateFieldMap(ProviderTencent, c.FieldMap)
}

// Validate 校验 AWS 配置。
func (c *AWSConfig) Validate() error {
	if err := validateRegions("region", c.Region, c.Regions); err != nil {
		return err
	}
	switch {
	case c.AccessKeyID == "" || len(c.AccessKeyID) > 128:
		return fmt.Errorf("%w: access_key_id is required (≤128)", ErrConfigInvalid)
	case c.Endpoint != "":
		if err := validateHTTPURL(c.Endpoint); err != nil {
			return err
		}
	}
	if err := validateResources(ProviderAWS, c.Resources); err != nil {
		return err
	}
	return validateFieldMap(ProviderAWS, c.FieldMap)
}

// Validate 校验通用云配置（provider 决定可采集的资源类型）。
func (c *CloudConfig) Validate(provider string) error {
	if len(c.Regions) == 0 {
		return fmt.Errorf("%w: regions is required", ErrConfigInvalid)
	}
	if err := validateRegionList(c.Regions, cloudRegionPattern); err != nil {
		return err
	}
	switch {
	case c.AccessKeyID == "" || len(c.AccessKeyID) > 128:
		return fmt.Errorf("%w: access_key_id is required (≤128)", ErrConfigInvalid)
	case !accessKeyPattern.MatchString(c.AccessKeyID):
		// 密钥 ID 会进签名与请求头：夹着空白或不可见字符（多半是复制时带上的）只会换来厂商一句看不懂的鉴权失败。
		return fmt.Errorf("%w: access_key_id must be printable ASCII without spaces", ErrConfigInvalid)
	case c.Endpoint != "":
		if err := validateHTTPURL(c.Endpoint); err != nil {
			return err
		}
		// 接入地址后面要拼接口路径与查询串、路径还要参与签名：自带查询串或片段的地址拼出来的请求是错的。
		if u, err := url.Parse(c.Endpoint); err != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
			return fmt.Errorf("%w: endpoint must not carry a query string or fragment", ErrConfigInvalid)
		}
	}
	// 百度智能云的接口不带地域参数，地域只体现在缺省接入地址的主机名里：自定义接入地址下多个地域的请求
	// 发到同一处、分不出地域，同一批资源会被重复采成各个地域的，所以只允许配一个地域。
	if provider == ProviderBaidu && c.Endpoint != "" && len(c.Regions) > 1 {
		return fmt.Errorf("%w: baidu with a custom endpoint supports a single region only", ErrConfigInvalid)
	}
	if err := validateResources(provider, c.Resources); err != nil {
		return err
	}
	return validateFieldMap(provider, c.FieldMap)
}

// Validate 校验 VMware 配置。
func (c *VMwareConfig) Validate() error {
	if err := validateHTTPURL(c.URL); err != nil {
		return err
	}
	if c.Username == "" || len(c.Username) > 128 {
		return fmt.Errorf("%w: username is required (≤128)", ErrConfigInvalid)
	}
	return validateFieldMap(ProviderVMware, c.FieldMap)
}

// MaxRegions 一个采集源至多配置的地域数（各地域在一次采集里顺序拉取，共用 collect_timeout）。
const MaxRegions = 32

// RegionAttr 云采集器写入地域的属性键（各云资源类型的字段编码）。多地域采集里某个地域的某类资源一条都
// 没采到时，数据面按这个键判断库里该地域是否还有这类资源（见 backend/cmdb 的空地域保护）。
const RegionAttr = "region"

// regionPattern 多地域列表里单个地域的格式（小写字母、数字与连字符，如 cn-hangzhou / ap-guangzhou / us-east-1）：
// 地域会拼进缺省接入地址的主机名，不允许其它字符。
var regionPattern = regexp.MustCompile(`^[a-z0-9]+(-[a-z0-9]+)*$`)

// accessKeyPattern 通用云配置的密钥 ID：可见 ASCII 字符，不含空格。
var accessKeyPattern = regexp.MustCompile(`^[!-~]+$`)

// cloudRegionPattern 通用云配置（CloudConfig）的地域格式：比 regionPattern 多允许大写字母——移动云的资源池 ID
// 是大写的（CIDC-RP-25）。同样只有字母、数字与连字符，可以安全地拼进主机名、路径与请求头。
var cloudRegionPattern = regexp.MustCompile(`^[A-Za-z0-9]+(-[A-Za-z0-9]+)*$`)

// validateRegions 校验「单地域 / 多地域」二选一：两个都给出有歧义，一律拒绝；列表不得为空串、重复或超出上限。
// single 是沿用至今的单地域键（name 为它的 JSON 键名），校验口径不变（非空、≤64）。
func validateRegions(name, single string, list []string) error {
	if len(list) == 0 {
		if single == "" || len(single) > 64 {
			return fmt.Errorf("%w: %s is required (≤64)", ErrConfigInvalid, name)
		}
		return nil
	}
	if single != "" {
		return fmt.Errorf("%w: set either %s or regions, not both", ErrConfigInvalid, name)
	}
	return validateRegionList(list, regionPattern)
}

// validateRegionList 校验地域列表：不得超出上限，每一项符合 pattern（≤64），不得重复。
func validateRegionList(list []string, pattern *regexp.Regexp) error {
	if len(list) > MaxRegions {
		return fmt.Errorf("%w: regions has too many entries (≤%d)", ErrConfigInvalid, MaxRegions)
	}
	seen := make(map[string]struct{}, len(list))
	for _, r := range list {
		if len(r) > 64 || !pattern.MatchString(r) {
			return fmt.Errorf("%w: region %q must match %s (≤64)", ErrConfigInvalid, r, pattern)
		}
		// 不分大小写判重：地域会拼进主机名（不分大小写），bj 与 BJ 是同一个地域，各采一遍会把同一批资源记成两份。
		key := strings.ToLower(r)
		if _, dup := seen[key]; dup {
			return fmt.Errorf("%w: region %q is duplicated", ErrConfigInvalid, r)
		}
		seen[key] = struct{}{}
	}
	return nil
}

// regionList 生效的地域列表：多地域列表优先，否则是那一个单地域。配置须已通过 Validate。
func regionList(single string, list []string) []string {
	if len(list) > 0 {
		return list
	}
	return []string{single}
}

// RegionList 本采集源要采集的地域（按配置顺序）。
func (c *AliyunConfig) RegionList() []string { return regionList(c.RegionID, c.Regions) }

// RegionList 本采集源要采集的地域（按配置顺序）。
func (c *TencentConfig) RegionList() []string { return regionList(c.Region, c.Regions) }

// RegionList 本采集源要采集的地域（按配置顺序）。
func (c *AWSConfig) RegionList() []string { return regionList(c.Region, c.Regions) }

// RegionList 本采集源要采集的地域（按配置顺序）。
func (c *CloudConfig) RegionList() []string { return c.Regions }

// ResourceList 本采集源要采集的资源类型（按配置顺序）；未配置时只采云主机。
func (c *AliyunConfig) ResourceList() []string { return resourceList(c.Resources) }

// ResourceList 本采集源要采集的资源类型（按配置顺序）；未配置时只采云主机。
func (c *TencentConfig) ResourceList() []string { return resourceList(c.Resources) }

// ResourceList 本采集源要采集的资源类型（按配置顺序）；未配置时只采云主机。
func (c *AWSConfig) ResourceList() []string { return resourceList(c.Resources) }

// ResourceList 本采集源要采集的资源类型（按配置顺序）；未配置时只采云主机。
func (c *CloudConfig) ResourceList() []string { return resourceList(c.Resources) }

func resourceList(list []string) []string {
	if len(list) > 0 {
		return list
	}
	return []string{ModelCloudHost}
}

// validateResources 校验要采集的资源类型：必须是该提供方能采集的类型，不得重复。不配置（缺省云主机）合法。
func validateResources(provider string, list []string) error {
	supported := ProviderModels(provider)
	seen := make(map[string]struct{}, len(list))
	for _, m := range list {
		if !containsString(supported, m) {
			return fmt.Errorf("%w: resource %q is not collectable by %s (supported: %s)", ErrConfigInvalid, m, provider, strings.Join(supported, ", "))
		}
		if _, dup := seen[m]; dup {
			return fmt.Errorf("%w: resource %q is duplicated", ErrConfigInvalid, m)
		}
		seen[m] = struct{}{}
	}
	return nil
}

// SourceModels 一个采集源实际写入的资源类型：三朵云取配置里选的（缺省云主机），其余内置提供方取
// ProviderModels；配置非法或不是内置提供方返回 nil。数据面按它确定「本次没有采到也要参与消失判定」的类型范围
// ——没有选的类型不在其中，取消勾选后已采集的该类资源保持原样、不再更新，也不会被判定消失。
func SourceModels(provider string, raw []byte) []string {
	cfg, err := DecodeConfig(provider, raw)
	if err != nil {
		return nil
	}
	switch c := cfg.(type) {
	case *AliyunConfig:
		return c.ResourceList()
	case *TencentConfig:
		return c.ResourceList()
	case *AWSConfig:
		return c.ResourceList()
	case *CloudConfig:
		return c.ResourceList()
	case *PushConfig:
		return append([]string(nil), c.Models...)
	default:
		return ProviderModels(provider)
	}
}

func containsString(list []string, s string) bool {
	for _, x := range list {
		if x == s {
			return true
		}
	}
	return false
}

// FieldMapOf 返回配置中的字段映射（任何提供方）；配置非法返回 nil。键可能带资源类型前缀，按类型取用走 FieldMapFor。
func FieldMapOf(provider string, raw []byte) map[string]string {
	cfg, err := DecodeConfig(provider, raw)
	if err != nil {
		return nil
	}
	switch c := cfg.(type) {
	case *AliyunConfig:
		return c.FieldMap
	case *TencentConfig:
		return c.FieldMap
	case *AWSConfig:
		return c.FieldMap
	case *CloudConfig:
		return c.FieldMap
	case *VMwareConfig:
		return c.FieldMap
	default:
		return nil
	}
}

// FieldMapFor 字段映射里对资源类型 modelCode 生效的部分（采集器输出键 → 模型字段编码）。
// 带类型前缀的键（<类型编码>.<输出键>）只对该类型生效；不带前缀的键对所有类型生效。同一个输出键两种写法
// 都有时，以带前缀的为准——一个采集源采集多类资源时，同名的输出键可以按类型落到不同的字段上。
func FieldMapFor(m map[string]string, modelCode string) map[string]string {
	if len(m) == 0 {
		return nil
	}
	out := make(map[string]string, len(m))
	for k, v := range m {
		if !strings.Contains(k, ".") {
			out[k] = v
		}
	}
	prefix := modelCode + "."
	for k, v := range m {
		if strings.HasPrefix(k, prefix) {
			out[strings.TrimPrefix(k, prefix)] = v
		}
	}
	return out
}

// validateFieldMap 校验字段映射。键是采集器输出键，或 <资源类型编码>.<采集器输出键>（前缀必须是该提供方
// 能采集的类型：写错的前缀不会对任何资源生效，直接拒绝好过悄悄不起作用）；值是模型字段编码。
func validateFieldMap(provider string, m map[string]string) error {
	if len(m) > 64 {
		return fmt.Errorf("%w: field_map has too many entries (≤64)", ErrConfigInvalid)
	}
	for k, v := range m {
		key := k
		if model, attr, scoped := strings.Cut(k, "."); scoped {
			if !containsString(ProviderModels(provider), model) {
				return fmt.Errorf("%w: field_map entry %q: %q is not a resource type collectable by %s", ErrConfigInvalid, k, model, provider)
			}
			key = attr
		}
		if !FieldMapKeyPattern.MatchString(key) || !FieldMapKeyPattern.MatchString(v) {
			return fmt.Errorf("%w: field_map entry %q → %q must match %s (the key may carry a resource type prefix)", ErrConfigInvalid, k, v, FieldMapKeyPattern)
		}
	}
	return nil
}

func validateHTTPURL(raw string) error {
	if raw == "" || len(raw) > 512 {
		return fmt.Errorf("%w: url is required (≤512)", ErrConfigInvalid)
	}
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil {
		return fmt.Errorf("%w: url must be http(s) without embedded credentials", ErrConfigInvalid)
	}
	return nil
}

// ModelLockPrefix 资源类型级咨询锁的键前缀（事务级；键 = 前缀 + 类型编码，经 hashtextextended 取整数）：
// core 删除类型时持排它锁，core 与采集服务在该类型下新建资源时持共享锁——类型的占用检查与并发新建之间
// 因此互斥，不会留下挂在已删除类型下的资源。
const ModelLockPrefix = "cmdb:model:"
