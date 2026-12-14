package baidu

import (
	"context"
	"encoding/json"
	"net/netip"
	"slices"
	"strings"
	"time"

	"github.com/lanyulei/reborn/backend/cmdb/internal/biz"
	"github.com/lanyulei/reborn/backend/cmdb/internal/data/collector/attrs"
	"github.com/lanyulei/reborn/backend/kit/cmdbcontract"
)

// listers 资源类型 → 拉取一个地域里这类资源并写入 sink 的函数（返回条数）。键集须与
// cmdbcontract.ProviderModels(baidu) 一致（TestListersCoverProviderModels 守着）。
var listers = map[string]func(ctx context.Context, c *Collector, cfg *cmdbcontract.CloudConfig, region, secret string, sink biz.Sink) (int, error){
	cmdbcontract.ModelCloudHost: func(ctx context.Context, c *Collector, cfg *cmdbcontract.CloudConfig, region, secret string, sink biz.Sink) (int, error) {
		l := hostListing
		// 同一个采集源也采集安全组时，云主机声明自己关联的安全组（关系 security_group_applies）；没有选安全组的
		// 采集源不声明（对端不是本采集源写入的资源，声明了也落空）。
		if slices.Contains(cfg.ResourceList(), cmdbcontract.ModelCloudSecurityGroup) {
			l.convert = func(in *instance, region string) *biz.Resource {
				res := toHost(in, region)
				res.Relations = append(res.Relations, securityGroupRelations(in.NicInfo.SecurityGroups)...)
				return res
			}
		}
		return run(ctx, c, l, cfg, region, secret, sink)
	},
	cmdbcontract.ModelCloudDatabase: func(ctx context.Context, c *Collector, cfg *cmdbcontract.CloudConfig, region, secret string, sink biz.Sink) (int, error) {
		return run(ctx, c, databaseListing, cfg, region, secret, sink)
	},
	cmdbcontract.ModelCloudDisk: func(ctx context.Context, c *Collector, cfg *cmdbcontract.CloudConfig, region, secret string, sink biz.Sink) (int, error) {
		return run(ctx, c, diskListing, cfg, region, secret, sink)
	},
	cmdbcontract.ModelCloudVPC: func(ctx context.Context, c *Collector, cfg *cmdbcontract.CloudConfig, region, secret string, sink biz.Sink) (int, error) {
		return run(ctx, c, vpcListing, cfg, region, secret, sink)
	},
	cmdbcontract.ModelCloudSubnet: func(ctx context.Context, c *Collector, cfg *cmdbcontract.CloudConfig, region, secret string, sink biz.Sink) (int, error) {
		return run(ctx, c, subnetListing, cfg, region, secret, sink)
	},
	cmdbcontract.ModelCloudEIP: func(ctx context.Context, c *Collector, cfg *cmdbcontract.CloudConfig, region, secret string, sink biz.Sink) (int, error) {
		return run(ctx, c, eipListing, cfg, region, secret, sink)
	},
	cmdbcontract.ModelCloudSecurityGroup: func(ctx context.Context, c *Collector, cfg *cmdbcontract.CloudConfig, region, secret string, sink biz.Sink) (int, error) {
		return run(ctx, c, securityGroupListing, cfg, region, secret, sink)
	},
}

// 各类资源的响应结构只声明用到的字段；数值与布尔一律宽松解码（attrs.Int / attrs.Bool / attrs.String）：
// 百度智能云的响应里没有值的字段常给 null，个别数值给成字符串或小数，一个次要字段的类型出入不该让整次采集失败。
// 地域一律写配置里的那个：接口不返回地域（或只在部分接口返回），空地域保护按配置的地域比对。

// 云主机：BCC GET /v2/instance。
type instance struct {
	ID            string    `json:"id"`
	Name          string    `json:"name"`
	Spec          string    `json:"spec"`
	InstanceType  string    `json:"instanceType"` // 规格族（N6 等）；专属服务器为空
	Status        string    `json:"status"`
	PaymentTiming string    `json:"paymentTiming"`
	CreateTime    string    `json:"createTime"`
	ExpireTime    string    `json:"expireTime"`
	PublicIP      string    `json:"publicIp"`
	InternalIP    string    `json:"internalIp"`
	CPUCount      attrs.Int `json:"cpuCount"`
	MemoryGB      attrs.Int `json:"memoryCapacityInGB"`
	ZoneName      string    `json:"zoneName"`
	SubnetID      string    `json:"subnetId"`
	VpcID         string    `json:"vpcId"`
	OSName        string    `json:"osName"`
	OSVersion     string    `json:"osVersion"`
	NicInfo       struct {
		// SecurityGroups 实例各网卡关联的普通安全组短 ID（只在采集源也采集安全组时用来声明关系）。
		SecurityGroups []string `json:"securityGroups"`
	} `json:"nicInfo"`
}

var hostListing = listing[instance]{
	product: bcc, path: "/v2/instance", key: "instances",
	convert: toHost,
}

func toHost(in *instance, region string) *biz.Resource {
	a := attrs.Map{"provider": cmdbcontract.ProviderBaidu, "instance_id": in.ID, "region": region}
	a.Str("zone", in.ZoneName)
	a.Str("instance_type", firstNonEmpty(in.Spec, in.InstanceType))
	a.Int("cpu_cores", int(in.CPUCount))
	a.Int("memory_gb", int(in.MemoryGB))
	a.Str("os", strings.TrimSpace(in.OSName+" "+in.OSVersion))
	a.Str("power_state", in.Status)
	a.Str("private_ip", ipOrEmpty(in.InternalIP))
	a.Str("public_ip", ipOrEmpty(in.PublicIP))
	a.Str("vpc_id", in.VpcID)
	a.Str("subnet_id", in.SubnetID)
	a.Str("charge_type", chargeType(in.PaymentTiming))
	a.Time("created_at", in.CreateTime, time.UTC, time.RFC3339)
	a.Time("expire_at", in.ExpireTime, time.UTC, time.RFC3339)
	return &biz.Resource{
		ModelCode: cmdbcontract.ModelCloudHost, ExternalID: in.ID, Name: firstNonEmpty(in.Name, in.ID), Attrs: a,
		// 所在子网（关系 subnet_has_host）：同一个采集源也采集了子网时才会生效。
		Relations: boundTo(cmdbcontract.RelationSubnetHasHost, cmdbcontract.ModelCloudSubnet, in.SubnetID),
	}
}

// ipOrEmpty 是合法 IP 才返回：没有公网 IP 时接口给空串，个别字段给的是字符串 "null"，都不能写进 IP 类型的属性。
func ipOrEmpty(s string) string {
	if _, err := netip.ParseAddr(s); err != nil {
		return ""
	}
	return s
}

// chargeType 付费方式（Prepaid / Postpaid，云数据库的示例里是 prepay / postpay；竞价实例是 Spotpaid / bidding）
// → 模型枚举；其余不写。
func chargeType(v string) string {
	switch strings.ToLower(v) {
	case "prepaid", "prepay":
		return "prepaid"
	case "postpaid", "postpay":
		return "postpaid"
	case "spotpaid", "bidding":
		return "spot"
	default:
		return ""
	}
}

// 云数据库：RDS GET /v1/instance（MySQL / SQL Server / PostgreSQL 的主实例与只读实例）。接口按主实例分页，
// 每个主实例连同它的只读实例、代理实例一起返回，一页的条数可以多于 maxKeys。
type dbInstance struct {
	ID            string       `json:"instanceId"`
	Name          string       `json:"instanceName"`
	Engine        string       `json:"engine"`
	Version       attrs.String `json:"engineVersion"`
	Status        string       `json:"instanceStatus"`
	InstanceType  string       `json:"instanceType"` // Master / ReadReplica / RdsProxy / financial
	Category      string       `json:"category"`     // Basic、Singleton：单机基础版；Standard：双机高可用版
	CPUCount      attrs.Int    `json:"cpuCount"`
	MemoryGB      attrs.Int    `json:"memoryCapacity"`
	VolumeGB      attrs.Int    `json:"volumeCapacity"`
	DiskIOType    string       `json:"diskIoType"`
	ZoneNames     []string     `json:"zoneNames"`
	VpcID         string       `json:"vpcId"`
	PaymentTiming string       `json:"paymentTiming"`
	CreateTime    string       `json:"instanceCreateTime"`
	ExpireTime    string       `json:"instanceExpireTime"`
	Endpoint      struct {
		Address string    `json:"address"`
		Port    attrs.Int `json:"port"`
	} `json:"endpoint"`
}

var databaseListing = listing[dbInstance]{
	product: rds, path: "/v1/instance", key: "instances",
	convert: func(in *dbInstance, region string) *biz.Resource {
		// 代理实例是主实例前面的读写分离代理，不是数据库，不采集。
		if strings.EqualFold(in.InstanceType, "RdsProxy") {
			return nil
		}
		a := attrs.Map{"provider": cmdbcontract.ProviderBaidu, "instance_id": in.ID, "db_type": dbType(in.Engine), "region": region}
		a.Str("zone", strings.Join(in.ZoneNames, ","))
		a.Str("engine_version", string(in.Version))
		a.Str("run_state", in.Status)
		a.Str("arch_type", archType(in.InstanceType, in.Category))
		a.Int("cpu_cores", int(in.CPUCount))
		a.Int("memory_gb", int(in.MemoryGB))
		a.Int("storage_gb", int(in.VolumeGB))
		a.Str("storage_type", in.DiskIOType)
		a.Str("endpoint", in.Endpoint.Address)
		if p := int(in.Endpoint.Port); p <= 65535 {
			a.Int("port", p)
		}
		a.Str("vpc_id", in.VpcID)
		a.Str("charge_type", chargeType(in.PaymentTiming))
		a.Time("created_at", in.CreateTime, time.UTC, time.RFC3339)
		a.Time("expire_at", in.ExpireTime, time.UTC, time.RFC3339)
		return &biz.Resource{
			ModelCode: cmdbcontract.ModelCloudDatabase, ExternalID: in.ID, Name: firstNonEmpty(in.Name, in.ID), Attrs: a,
			Relations: boundTo(cmdbcontract.RelationVPCHasDatabase, cmdbcontract.ModelCloudVPC, in.VpcID),
		}
	},
}

// dbType RDS 的引擎名 → 模型的数据库类型枚举；不认识的归 other。
func dbType(engine string) string {
	switch e := strings.ToLower(engine); e {
	case "mysql", "postgresql", "sqlserver":
		return e
	default:
		return "other"
	}
}

// archType 实例类型与所属系列 → 模型的部署架构枚举；判断不了的不写（列表接口里双机高可用版的系列常是 null，
// 不能把「没给」当成高可用）。
func archType(instanceType, category string) string {
	if strings.EqualFold(instanceType, "ReadReplica") {
		return "readonly"
	}
	switch strings.ToLower(category) {
	case "basic", "singleton":
		return "standalone"
	case "standard":
		return "ha"
	default:
		return ""
	}
}

// 云硬盘：CDS GET /v2/volume（云磁盘、弹性临时盘与本地盘）。
type volume struct {
	ID             string      `json:"id"`
	Name           string      `json:"name"`
	Type           string      `json:"type"` // System / Ephemeral / Cds
	StorageType    string      `json:"storageType"`
	SizeGB         attrs.Int   `json:"diskSizeInGB"`
	Status         string      `json:"status"`
	PaymentTiming  string      `json:"paymentTiming"`
	CreateTime     string      `json:"createTime"`
	ExpireTime     string      `json:"expireTime"`
	ZoneName       string      `json:"zoneName"`
	IsSystemVolume attrs.Bool  `json:"isSystemVolume"`
	Encrypted      *attrs.Bool `json:"encrypted"`
	Attachments    []struct {
		InstanceID string `json:"instanceId"`
		Device     string `json:"device"`
	} `json:"attachments"`
}

var diskListing = listing[volume]{
	product: bcc, path: "/v2/volume", key: "volumes",
	convert: func(in *volume, region string) *biz.Resource {
		a := attrs.Map{"provider": cmdbcontract.ProviderBaidu, "instance_id": in.ID, "region": region}
		a.Str("zone", in.ZoneName)
		switch {
		case bool(in.IsSystemVolume), strings.EqualFold(in.Type, "System"):
			a["disk_type"] = "system"
		case strings.EqualFold(in.Type, "Cds"):
			a["disk_type"] = "data"
		}
		a.Str("category", in.StorageType)
		a.Int("size_gb", int(in.SizeGB))
		a.Str("run_state", in.Status)
		var attached string
		if len(in.Attachments) > 0 {
			attached = in.Attachments[0].InstanceID
			a.Str("attached_instance_id", attached)
			a.Str("device", in.Attachments[0].Device)
		}
		if in.Encrypted != nil {
			a["encrypted"] = bool(*in.Encrypted)
		}
		a.Str("charge_type", chargeType(in.PaymentTiming))
		a.Time("created_at", in.CreateTime, time.UTC, time.RFC3339)
		a.Time("expire_at", in.ExpireTime, time.UTC, time.RFC3339)
		return &biz.Resource{
			ModelCode: cmdbcontract.ModelCloudDisk, ExternalID: in.ID, Name: firstNonEmpty(in.Name, in.ID), Attrs: a,
			Relations: boundTo(cmdbcontract.RelationHostAttachesDisk, cmdbcontract.ModelCloudHost, attached),
		}
	},
}

// 专有网络：VPC GET /v1/vpc（接口不返回状态）。
type vpcItem struct {
	ID          string      `json:"vpcId"`
	Name        string      `json:"name"`
	CIDR        string      `json:"cidr"`
	IPv6CIDR    string      `json:"ipv6Cidr"`
	IsDefault   *attrs.Bool `json:"isDefault"`
	CreatedTime string      `json:"createdTime"`
}

var vpcListing = listing[vpcItem]{
	product: bcc, path: "/v1/vpc", key: "vpcs",
	convert: func(in *vpcItem, region string) *biz.Resource {
		a := attrs.Map{"provider": cmdbcontract.ProviderBaidu, "instance_id": in.ID, "region": region}
		a.Str("cidr", in.CIDR)
		a.Str("ipv6_cidr", in.IPv6CIDR)
		if in.IsDefault != nil {
			a["is_default"] = bool(*in.IsDefault)
		}
		a.Time("created_at", in.CreatedTime, time.UTC, time.RFC3339)
		return &biz.Resource{ModelCode: cmdbcontract.ModelCloudVPC, ExternalID: in.ID, Name: firstNonEmpty(in.Name, in.ID), Attrs: a}
	},
}

// 子网：VPC GET /v1/subnet（接口不返回是否默认子网）。
type subnet struct {
	ID           string     `json:"subnetId"`
	Name         string     `json:"name"`
	ZoneName     string     `json:"zoneName"`
	CIDR         string     `json:"cidr"`
	IPv6CIDR     string     `json:"ipv6Cidr"`
	VpcID        string     `json:"vpcId"`
	AvailableIPs *attrs.Int `json:"availableIp"`
	CreatedTime  string     `json:"createdTime"`
}

var subnetListing = listing[subnet]{
	product: bcc, path: "/v1/subnet", key: "subnets",
	convert: func(in *subnet, region string) *biz.Resource {
		a := attrs.Map{"provider": cmdbcontract.ProviderBaidu, "instance_id": in.ID, "region": region}
		a.Str("zone", in.ZoneName)
		a.Str("vpc_id", in.VpcID)
		a.Str("cidr", in.CIDR)
		a.Str("ipv6_cidr", in.IPv6CIDR)
		// 可用 IP 数 0 有含义（子网用满了），给出了就写。
		if in.AvailableIPs != nil {
			a["available_ips"] = max(int(*in.AvailableIPs), 0)
		}
		a.Time("created_at", in.CreatedTime, time.UTC, time.RFC3339)
		res := &biz.Resource{ModelCode: cmdbcontract.ModelCloudSubnet, ExternalID: in.ID, Name: firstNonEmpty(in.Name, in.ID), Attrs: a}
		res.Relations = subnetRelations(in.VpcID)
		return res
	},
}

// subnetRelations 子网所属的专有网络（关系 vpc_has_subnet）。同一个采集源也采集了专有网络时才会生效：
// 关系两端都得是本采集源写入的资源，对端不存在的声明在对账时自然落空。
func subnetRelations(vpcID string) []cmdbcontract.StagingRelation {
	if vpcID == "" {
		return nil
	}
	return []cmdbcontract.StagingRelation{{
		Type: cmdbcontract.RelationVPCHasSubnet, Direction: cmdbcontract.DirectionIncoming,
		PeerModel: cmdbcontract.ModelCloudVPC, PeerExternalID: vpcID,
	}}
}

// securityGroupRelations 云主机关联的安全组（关系 security_group_applies，安全组 → 云主机）。对端（安全组）不是本
// 采集源写入的资源时声明在对账时自然落空。
func securityGroupRelations(ids []string) []cmdbcontract.StagingRelation {
	out := make([]cmdbcontract.StagingRelation, 0, len(ids))
	for _, id := range ids {
		if id != "" {
			out = append(out, cmdbcontract.StagingRelation{
				Type: cmdbcontract.RelationSecurityGroupApplies, Direction: cmdbcontract.DirectionIncoming,
				PeerModel: cmdbcontract.ModelCloudSecurityGroup, PeerExternalID: id,
			})
		}
	}
	return out
}

// boundTo 当前资源作为 dst 端、对端作为 src 端的一条关系声明（弹性公网 IP → 云主机 host_binds_eip、云硬盘 → 云主机
// host_attaches_disk、云主机 → 子网 subnet_has_host、云数据库 → 专有网络 vpc_has_database）。同一个采集源也采集了
// 对端那类资源时才会生效，对端不存在的声明在对账时自然落空。
func boundTo(relation, peerModel, peerID string) []cmdbcontract.StagingRelation {
	if peerID == "" {
		return nil
	}
	return []cmdbcontract.StagingRelation{{Type: relation, Direction: cmdbcontract.DirectionIncoming, PeerModel: peerModel, PeerExternalID: peerID}}
}

// 弹性公网 IP：EIP GET /v1/eip（不带 ipVersion 参数，接口缺省只返回 IPv4 的）。
type eipItem struct {
	ID            string    `json:"eipId"`
	Name          string    `json:"name"`
	IP            string    `json:"eip"`
	Status        string    `json:"status"`
	InstanceType  string    `json:"instanceType"` // BCC / BBC / DCC / ENI / BLB / NAT / VPN；未绑定为空
	InstanceID    string    `json:"instanceId"`
	Bandwidth     attrs.Int `json:"bandwidthInMbps"`
	PaymentTiming string    `json:"paymentTiming"`
	BillingMethod string    `json:"billingMethod"` // ByTraffic / ByBandwidth
	RouteType     string    `json:"routeType"`
	CreateTime    string    `json:"createTime"`
	ExpireTime    string    `json:"expireTime"`
}

var eipListing = listing[eipItem]{
	product: eip, path: "/v1/eip", key: "eipList",
	convert: func(in *eipItem, region string) *biz.Resource {
		// 标识用 EIP 的短 ID；万一没给，地址本身在一个账号里也是唯一的。
		id := firstNonEmpty(in.ID, in.IP)
		a := attrs.Map{"provider": cmdbcontract.ProviderBaidu, "instance_id": id, "region": region}
		a.Str("ip_address", ipOrEmpty(in.IP))
		a.Int("bandwidth_mbps", int(in.Bandwidth))
		a.Str("isp", in.RouteType)
		switch strings.ToLower(in.BillingMethod) {
		case "bybandwidth":
			a["internet_charge_type"] = "bandwidth"
		case "bytraffic":
			a["internet_charge_type"] = "traffic"
		}
		a.Str("bound_instance_type", in.InstanceType)
		a.Str("bound_instance_id", in.InstanceID)
		a.Str("run_state", in.Status)
		a.Str("charge_type", chargeType(in.PaymentTiming))
		a.Time("created_at", in.CreateTime, time.UTC, time.RFC3339)
		a.Time("expire_at", in.ExpireTime, time.UTC, time.RFC3339)
		res := &biz.Resource{ModelCode: cmdbcontract.ModelCloudEIP, ExternalID: id, Name: firstNonEmpty(in.Name, in.IP, id), Attrs: a}
		if in.InstanceType == "BCC" {
			res.Relations = boundTo(cmdbcontract.RelationHostBindsEIP, cmdbcontract.ModelCloudHost, in.InstanceID)
		}
		return res
	},
}

// 安全组：BCC GET /v2/securityGroup（普通安全组；企业安全组是另一个接口，未采集）。列表里带着规则，只记条数。
type securityGroup struct {
	ID          string             `json:"id"`
	Name        string             `json:"name"`
	VpcID       string             `json:"vpcId"`
	Rules       *[]json.RawMessage `json:"rules"`
	CreatedTime string             `json:"createdTime"`
}

var securityGroupListing = listing[securityGroup]{
	product: bcc, path: "/v2/securityGroup", key: "securityGroups",
	convert: func(in *securityGroup, region string) *biz.Resource {
		a := attrs.Map{"provider": cmdbcontract.ProviderBaidu, "instance_id": in.ID, "region": region}
		a.Str("vpc_id", in.VpcID)
		// 规则数 0 有含义，给出了规则列表就写；没给的不写。
		if in.Rules != nil {
			a["rule_count"] = len(*in.Rules)
		}
		a.Time("created_at", in.CreatedTime, time.UTC, time.RFC3339)
		return &biz.Resource{ModelCode: cmdbcontract.ModelCloudSecurityGroup, ExternalID: in.ID, Name: firstNonEmpty(in.Name, in.ID), Attrs: a}
	},
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if v != "" {
			return v
		}
	}
	return ""
}
