package biz

import (
	"fmt"
	"regexp"
	"slices"
	"strings"
	"time"
)

// Config 资源编排控制面的配置（conf.Provision 解析后的值；由组合根经 NewConfig 构造后注入）。构造后只读。
type Config struct {
	// PlanTTL 计划的有效期；PermitTTL 销毁许可的缺省有效期；Cooling 生产环境整栈销毁批准后的冷静期；
	// RunTimeout 运行的最长时限。
	PlanTTL, PermitTTL, Cooling, RunTimeout time.Duration
	// BlastCount / BlastPercent 爆炸半径阈值；WarnResources / MaxResources 栈大小的提示与拦截阈值。
	BlastCount, BlastPercent, WarnResources, MaxResources int32
	// ProtectedTypes 平台内置的有状态资源类型；DeletionGuardAttrs 云上删除保护属性的名字；
	// TaggableTypes 支持标签的资源类型的平台内置清单（计划里这些类型的资源没有设置标签即拦截）。
	ProtectedTypes, DeletionGuardAttrs, TaggableTypes []string
	// CheckInterval 定时只读核对的周期（缺省 1 小时）；CheckOff 为真时不做定时核对（事件触发的照常）。
	CheckInterval time.Duration
	CheckOff      bool
	// CheckMaxQueued 系统发起、仍在排队的运行达到这么多个时暂不再提交新的核对（缺省 20）。
	CheckMaxQueued int32
	// OrphanGrace 平台身份的创建事件在它所属的运行落账后，过了这么久资源仍不在状态里才算孤儿资源（缺省 30 分钟）。
	OrphanGrace time.Duration
	// RequireAudit 为真时，新建栈与提交计划 / 执行前都要求栈所用的云账号已接入操作审计日志（设计 2.2：标准档也
	// 须接入审计日志）。缺省为假：保持升级前的行为，只在页面上提示。
	RequireAudit bool
	// InventoryOff 为真时不做登记兜底（没有关联云采集源的云账号，其栈管着的资源不写进资源管理）。
	InventoryOff bool
	// ValidateRequired 为真时，新建栈与保存修订只接受执行器校验通过的模板版本；缺省为假：校验结果只是提示。
	ValidateRequired bool
	// ExportRatePerHour 每个用户每小时至多导出几次状态文件（缺省 10）。
	ExportRatePerHour int32
	// ProviderSources 平台级的 provider 来源允许清单（规范化后的来源地址前缀：主机名小写、省略主机名的补
	// registry.opentofu.org、不带结尾的斜杠）。模板版本声明的每个 provider 必须与某一项相等，或以「某一项 + /」开头。
	// 空 = 不限制（与升级前一致）。
	ProviderSources []string
	// Phase3Enabled 三期功能（迁出平台、状态导入 / 移出、栈拆分合并、状态迁入）的总开关；缺省为假。
	Phase3Enabled bool
}

// defaultProviderHost provider 来源地址省略主机名时的缺省主机。
const defaultProviderHost = "registry.opentofu.org"

// maxProviderSources 平台级 provider 来源清单的条数上限。
const maxProviderSources = 200

var (
	providerHostPattern    = regexp.MustCompile(`^[a-z0-9-]+(\.[a-z0-9-]+)+$`)
	providerSegmentPattern = regexp.MustCompile(`^[a-z0-9-]+$`)
)

// normalizeProviderSource 规范化平台级清单里的一项：去空白、转小写、去掉结尾的斜杠；第一段不是主机名（不含点）时
// 补上缺省主机。合法的形状：主机、主机/命名空间、主机/命名空间/类型，以及省略主机的 命名空间、命名空间/类型。
func normalizeProviderSource(raw string) (string, error) {
	s := strings.TrimSuffix(strings.ToLower(strings.TrimSpace(raw)), "/")
	if s == "" {
		return "", fmt.Errorf("empty entry")
	}
	segs := strings.Split(s, "/")
	if !strings.Contains(segs[0], ".") {
		segs = append([]string{defaultProviderHost}, segs...)
	}
	if len(segs) > 3 {
		return "", fmt.Errorf("%q has more than host/namespace/type", raw)
	}
	if !providerHostPattern.MatchString(segs[0]) {
		return "", fmt.Errorf("%q: invalid registry host", raw)
	}
	for _, seg := range segs[1:] {
		if !providerSegmentPattern.MatchString(seg) {
			return "", fmt.Errorf("%q: invalid namespace or provider type", raw)
		}
	}
	return strings.Join(segs, "/"), nil
}

// providerSourceAllowed 报告一个 provider 来源地址是否落在清单内：与某一项相等，或以「某一项 + /」开头
// （前缀只在 / 边界上结束：registry.opentofu.org/hashi 不放行 registry.opentofu.org/hashicorp/aws）。
func providerSourceAllowed(allowed []string, source string) bool {
	source = strings.ToLower(source)
	for _, a := range allowed {
		if source == a || strings.HasPrefix(source, a+"/") {
			return true
		}
	}
	return false
}

// phase3Enabled 三期功能的总开关（配置 provision.phase3_enabled）。滚动升级期间保持关闭：旧版本的引擎与节点
// 不认识三期的运行类型与契约，全部 core / 引擎 / 节点升级完成后再打开。
func (k *Kernel) phase3Enabled() bool { return k.Config.Phase3Enabled }

// MaxPermitTTL 销毁许可有效期的上限。
const MaxPermitTTL = 7 * 24 * time.Hour

// defaultExportRate 每个用户每小时导出状态文件的缺省次数上限。
const defaultExportRate = 10

// MaxExportRate 导出次数上限的最大取值。
const MaxExportRate = 1000

// defaultProtectedTypes 有状态资源类型的内置缺省。类型名按各 provider 的命名习惯给出，尚未逐个对照 provider 的
// 实际资源类型核实（设计文档第 15 节）：上线前按所用 provider 校对，并用配置 provision.protected_types 覆盖。
var defaultProtectedTypes = []string{
	"alicloud_db_instance", "alicloud_disk", "alicloud_ecs_disk", "alicloud_oss_bucket", "alicloud_kvstore_instance",
	"alicloud_nas_file_system", "alicloud_kms_key", "alicloud_mongodb_instance", "alicloud_polardb_cluster",
	"tencentcloud_mysql_instance", "tencentcloud_cbs_storage", "tencentcloud_cos_bucket", "tencentcloud_redis_instance",
	"tencentcloud_postgresql_instance", "tencentcloud_cfs_file_system", "tencentcloud_kms_key", "tencentcloud_mongodb_instance",
}

// defaultTaggableTypes 支持标签的资源类型的内置缺省（一期支持的阿里云、腾讯云；标签属性名都是 tags）。
// 类型名同样尚未逐个对照 provider 的实际资源类型核实：上线前按所用 provider 校对，并用配置 provision.taggable_types 覆盖；
// 清单外的类型照旧只在「设了标签却没带栈标签」时拦截。
var defaultTaggableTypes = []string{
	"alicloud_instance", "alicloud_security_group", "alicloud_vpc", "alicloud_vswitch", "alicloud_subnet", "alicloud_slb",
	"alicloud_alb_load_balancer", "alicloud_nat_gateway", "alicloud_eip", "alicloud_disk", "alicloud_ecs_disk",
	"alicloud_db_instance", "alicloud_polardb_cluster", "alicloud_kvstore_instance", "alicloud_mongodb_instance",
	"alicloud_oss_bucket", "alicloud_nas_file_system", "alicloud_kms_key", "alicloud_ram_role",
	"tencentcloud_instance", "tencentcloud_security_group", "tencentcloud_vpc", "tencentcloud_subnet",
	"tencentcloud_clb_instance", "tencentcloud_nat_gateway", "tencentcloud_eip", "tencentcloud_cbs_storage",
	"tencentcloud_mysql_instance", "tencentcloud_postgresql_instance", "tencentcloud_redis_instance",
	"tencentcloud_mongodb_instance", "tencentcloud_cos_bucket", "tencentcloud_cfs_file_system", "tencentcloud_kms_key",
}

// DefaultConfig 全部取缺省值的配置。
func DefaultConfig() Config {
	return Config{
		PlanTTL: 24 * time.Hour, PermitTTL: 24 * time.Hour, Cooling: 30 * time.Minute, RunTimeout: 2 * time.Hour,
		BlastCount: 5, BlastPercent: 30, WarnResources: 200, MaxResources: 500,
		ProtectedTypes:     slices.Clone(defaultProtectedTypes),
		DeletionGuardAttrs: []string{"deletion_protection", "delete_protection"},
		TaggableTypes:      slices.Clone(defaultTaggableTypes),
		CheckInterval:      time.Hour, CheckMaxQueued: 20, OrphanGrace: 30 * time.Minute, ExportRatePerHour: defaultExportRate,
	}
}

// NewConfig 补齐缺省值并校验：零值的项取缺省；取值越界返回错误（装配失败，进程不启动）。传入的切片被克隆。
func NewConfig(in Config) (Config, error) {
	c := DefaultConfig()
	setDur := func(dst *time.Duration, v time.Duration) {
		if v != 0 {
			*dst = v
		}
	}
	setInt := func(dst *int32, v int32) {
		if v != 0 {
			*dst = v
		}
	}
	setDur(&c.PlanTTL, in.PlanTTL)
	setDur(&c.PermitTTL, in.PermitTTL)
	setDur(&c.Cooling, in.Cooling)
	setDur(&c.RunTimeout, in.RunTimeout)
	setInt(&c.BlastCount, in.BlastCount)
	setInt(&c.BlastPercent, in.BlastPercent)
	setInt(&c.WarnResources, in.WarnResources)
	setInt(&c.MaxResources, in.MaxResources)
	setDur(&c.CheckInterval, in.CheckInterval)
	setDur(&c.OrphanGrace, in.OrphanGrace)
	setInt(&c.CheckMaxQueued, in.CheckMaxQueued)
	setInt(&c.ExportRatePerHour, in.ExportRatePerHour)
	c.CheckOff, c.RequireAudit, c.InventoryOff, c.ValidateRequired = in.CheckOff, in.RequireAudit, in.InventoryOff, in.ValidateRequired
	c.Phase3Enabled = in.Phase3Enabled
	// 每一项可以再用逗号分隔（环境变量 REBORN_PROVISION_PROVIDER_SOURCES 只能给一个字符串），空段跳过：
	// 没设置变量时配置里是一个空串，等于不配置。
	var sources []string
	for _, item := range in.ProviderSources {
		for _, part := range strings.Split(item, ",") {
			if strings.TrimSpace(part) != "" {
				sources = append(sources, part)
			}
		}
	}
	if len(sources) > maxProviderSources {
		return Config{}, fmt.Errorf("provision.provider_sources: at most %d entries", maxProviderSources)
	}
	for _, raw := range sources {
		src, err := normalizeProviderSource(raw)
		if err != nil {
			return Config{}, fmt.Errorf("provision.provider_sources: %w", err)
		}
		if !slices.Contains(c.ProviderSources, src) {
			c.ProviderSources = append(c.ProviderSources, src)
		}
	}
	if len(in.ProtectedTypes) > 0 {
		c.ProtectedTypes = slices.Clone(in.ProtectedTypes)
	}
	if len(in.DeletionGuardAttrs) > 0 {
		c.DeletionGuardAttrs = slices.Clone(in.DeletionGuardAttrs)
	}
	if len(in.TaggableTypes) > 0 {
		c.TaggableTypes = slices.Clone(in.TaggableTypes)
	}
	switch {
	case c.PlanTTL < 10*time.Minute || c.PlanTTL > 7*24*time.Hour:
		return Config{}, fmt.Errorf("provision.plan_ttl must be between 10m and 168h, got %s", c.PlanTTL)
	case c.PermitTTL < time.Minute || c.PermitTTL > MaxPermitTTL:
		return Config{}, fmt.Errorf("provision.permit_ttl must be between 1m and 168h, got %s", c.PermitTTL)
	case c.Cooling < 0 || c.Cooling >= c.PlanTTL:
		return Config{}, fmt.Errorf("provision.cooling must be shorter than plan_ttl (%s), got %s", c.PlanTTL, c.Cooling)
	case c.RunTimeout < time.Minute || c.RunTimeout > 24*time.Hour:
		return Config{}, fmt.Errorf("provision.run_timeout must be between 1m and 24h, got %s", c.RunTimeout)
	case c.BlastCount < 0 || c.BlastPercent < 0 || c.BlastPercent > 100:
		return Config{}, fmt.Errorf("provision.blast_count / blast_percent out of range")
	case c.CheckInterval < 5*time.Minute || c.CheckInterval > 30*24*time.Hour:
		return Config{}, fmt.Errorf("provision.check_interval must be 0 (off) or between 5m and 720h, got %s", c.CheckInterval)
	case c.CheckMaxQueued < 1 || c.CheckMaxQueued > 1000:
		return Config{}, fmt.Errorf("provision.check_max_queued must be between 1 and 1000, got %d", c.CheckMaxQueued)
	case c.OrphanGrace < time.Minute || c.OrphanGrace > 24*time.Hour:
		return Config{}, fmt.Errorf("provision.orphan_grace must be between 1m and 24h, got %s", c.OrphanGrace)
	case c.ExportRatePerHour < 1 || c.ExportRatePerHour > MaxExportRate:
		return Config{}, fmt.Errorf("provision.export_rate_per_hour must be between 1 and %d, got %d", MaxExportRate, c.ExportRatePerHour)
	case c.WarnResources < 1 || c.MaxResources < c.WarnResources:
		return Config{}, fmt.Errorf("provision.max_resources (%d) must not be less than warn_resources (%d)", c.MaxResources, c.WarnResources)
	}
	for _, t := range c.ProtectedTypes {
		if !resourceTypePattern.MatchString(t) {
			return Config{}, fmt.Errorf("provision.protected_types: invalid resource type %q", t)
		}
	}
	for _, a := range c.DeletionGuardAttrs {
		if !varNamePattern.MatchString(a) {
			return Config{}, fmt.Errorf("provision.deletion_guard_attrs: invalid attribute name %q", a)
		}
	}
	for _, t := range c.TaggableTypes {
		if !resourceTypePattern.MatchString(t) {
			return Config{}, fmt.Errorf("provision.taggable_types: invalid resource type %q", t)
		}
	}
	return c, nil
}

// taggableSet 可打标签的资源类型清单（平台内置清单；模板版本目前不能追加）。
func (c Config) taggableSet() map[string]struct{} {
	set := make(map[string]struct{}, len(c.TaggableTypes))
	for _, t := range c.TaggableTypes {
		set[t] = struct{}{}
	}
	return set
}

// limits 计划守卫用到的阈值。
func (c Config) limits() GuardLimits {
	return GuardLimits{
		BlastCount: c.BlastCount, BlastPercent: c.BlastPercent, WarnResources: c.WarnResources, MaxResources: c.MaxResources,
		DeletionGuardAttrs: c.DeletionGuardAttrs,
	}
}

// protectedSet 平台内置清单与模板版本登记的有状态类型的并集。
func (c Config) protectedSet(extra []string) map[string]struct{} {
	set := make(map[string]struct{}, len(c.ProtectedTypes)+len(extra))
	for _, t := range c.ProtectedTypes {
		set[t] = struct{}{}
	}
	for _, t := range extra {
		set[t] = struct{}{}
	}
	return set
}

// runTimeoutS 一次运行的时限（秒）：模板版本自定的优先，没有就取平台配置。
func (k *Kernel) runTimeoutS(v *TemplateVersion) int32 {
	if v != nil && v.RunTimeoutS > 0 {
		return v.RunTimeoutS
	}
	return int32(k.Config.RunTimeout.Seconds())
}
