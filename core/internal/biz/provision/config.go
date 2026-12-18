package biz

import (
	"fmt"
	"slices"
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
}

// MaxPermitTTL 销毁许可有效期的上限。
const MaxPermitTTL = 7 * 24 * time.Hour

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
		CheckInterval:      time.Hour, CheckMaxQueued: 20, OrphanGrace: 30 * time.Minute,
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
	c.CheckOff, c.RequireAudit, c.InventoryOff = in.CheckOff, in.RequireAudit, in.InventoryOff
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
