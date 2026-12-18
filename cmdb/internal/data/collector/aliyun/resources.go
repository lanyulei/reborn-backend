package aliyun

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
	"time"

	"github.com/lanyulei/reborn/backend/cmdb/internal/biz"
	"github.com/lanyulei/reborn/backend/cmdb/internal/data/collector/attrs"
	"github.com/lanyulei/reborn/backend/kit/cmdbcontract"
)

// listers 资源类型 → 拉取一个地域里这类资源并写入 sink 的函数（返回条数）。键集须与
// cmdbcontract.ProviderModels(aliyun) 一致（TestListersCoverProviderModels 守着）。
var listers = map[string]func(ctx context.Context, c *Collector, cfg *cmdbcontract.AliyunConfig, region, secret string, sink biz.Sink) (int, error){
	cmdbcontract.ModelCloudHost: func(ctx context.Context, c *Collector, cfg *cmdbcontract.AliyunConfig, region, secret string, sink biz.Sink) (int, error) {
		l := hostListing
		// 同一个采集源也采集安全组时，云主机声明自己关联的安全组（关系 security_group_applies）；没有选安全组的
		// 采集源云主机的输出与以前完全一样。
		if slices.Contains(cfg.ResourceList(), cmdbcontract.ModelCloudSecurityGroup) {
			l.convert = func(in *instance, region string) *biz.Resource {
				res := toResource(in, region)
				res.Relations = append(res.Relations, securityGroupRelations(in.SecurityGroupIDs.SecurityGroupID)...)
				return res
			}
		}
		return run(ctx, c, l, cfg, region, secret, sink)
	},
	cmdbcontract.ModelCloudDatabase: func(ctx context.Context, c *Collector, cfg *cmdbcontract.AliyunConfig, region, secret string, sink biz.Sink) (int, error) {
		return run(ctx, c, databaseListing, cfg, region, secret, sink)
	},
	cmdbcontract.ModelCloudDisk: func(ctx context.Context, c *Collector, cfg *cmdbcontract.AliyunConfig, region, secret string, sink biz.Sink) (int, error) {
		return run(ctx, c, diskListing, cfg, region, secret, sink)
	},
	cmdbcontract.ModelCloudVPC: func(ctx context.Context, c *Collector, cfg *cmdbcontract.AliyunConfig, region, secret string, sink biz.Sink) (int, error) {
		return run(ctx, c, vpcListing, cfg, region, secret, sink)
	},
	cmdbcontract.ModelCloudSubnet: func(ctx context.Context, c *Collector, cfg *cmdbcontract.AliyunConfig, region, secret string, sink biz.Sink) (int, error) {
		return run(ctx, c, subnetListing, cfg, region, secret, sink)
	},
	cmdbcontract.ModelCloudEIP: func(ctx context.Context, c *Collector, cfg *cmdbcontract.AliyunConfig, region, secret string, sink biz.Sink) (int, error) {
		return run(ctx, c, eipListing, cfg, region, secret, sink)
	},
	cmdbcontract.ModelCloudSecurityGroup: func(ctx context.Context, c *Collector, cfg *cmdbcontract.AliyunConfig, region, secret string, sink biz.Sink) (int, error) {
		return run(ctx, c, securityGroupListing, cfg, region, secret, sink)
	},
}

// timeLayouts 阿里云各接口的时间写法：都是 UTC，ECS 的部分字段不带秒。
var timeLayouts = []string{time.RFC3339, "2006-01-02T15:04Z"}

// 云主机：ECS DescribeInstances。
var hostListing = listing[instance]{
	product: ecs, action: "DescribeInstances", size: pageSize,
	items: func(raw []byte) ([]instance, int, error) {
		var out describeResponse
		err := json.Unmarshal(raw, &out)
		return out.Instances.Instance, out.TotalCount, err
	},
	convert: toResource,
}

// 以下各类资源的响应结构只声明用到的字段；数值与布尔一律宽松解码（attrs.Int / attrs.Bool）：
// 同一个字段阿里云有时给数字、有时给字符串，一个次要字段的类型出入不该让整次采集失败。

// 云数据库：RDS DescribeDBInstances（MySQL / SQL Server / PostgreSQL / MariaDB 实例）。
type dbInstance struct {
	// Tags 云上标签（各产品返回的形状不一，宽松解码）。
	Tags        attrs.Tags   `json:"Tags"`
	ID          string       `json:"DBInstanceId"`
	Description string       `json:"DBInstanceDescription"`
	Engine      string       `json:"Engine"`
	Version     attrs.String `json:"EngineVersion"`
	Status      string       `json:"DBInstanceStatus"`
	// Type 实例角色：Primary / Readonly / Guard / Temp。
	Type string `json:"DBInstanceType"`
	// Category 系列：Basic / HighAvailability / AlwaysOn / Finance / cluster / serverless_*。
	Category    string    `json:"Category"`
	Class       string    `json:"DBInstanceClass"`
	CPU         attrs.Int `json:"DBInstanceCPU"`
	MemoryMB    attrs.Int `json:"DBInstanceMemory"`
	StorageType string    `json:"DBInstanceStorageType"`
	Connection  string    `json:"ConnectionString"`
	RegionID    string    `json:"RegionId"`
	ZoneID      string    `json:"ZoneId"`
	VpcID       string    `json:"VpcId"`
	VSwitchID   string    `json:"VSwitchId"`
	PayType     string    `json:"PayType"`
	CreateTime  string    `json:"CreateTime"`
	ExpireTime  string    `json:"ExpireTime"`
}

var databaseListing = listing[dbInstance]{
	product: rds, action: "DescribeDBInstances", size: pageSize,
	items: func(raw []byte) ([]dbInstance, int, error) {
		var out struct {
			Total attrs.Int `json:"TotalRecordCount"`
			Items struct {
				List []dbInstance `json:"DBInstance"`
			} `json:"Items"`
		}
		err := json.Unmarshal(raw, &out)
		return out.Items.List, int(out.Total), err
	},
	convert: func(in *dbInstance, region string) *biz.Resource {
		a := attrs.Map{"provider": cmdbcontract.ProviderAliyun, "instance_id": in.ID, "db_type": dbType(in.Engine)}
		a.Tags(cmdbcontract.AttrCloudTags, in.Tags)
		a.Str("region", firstNonEmpty(in.RegionID, region))
		a.Str("zone", in.ZoneID)
		a.Str("engine_version", string(in.Version))
		a.Str("run_state", in.Status)
		a.Str("arch_type", archType(in.Type, in.Category))
		a.Str("instance_type", in.Class)
		a.Int("cpu_cores", int(in.CPU))
		a.Int("memory_gb", int(in.MemoryMB)/1024)
		a.Str("storage_type", in.StorageType)
		a.Str("endpoint", in.Connection)
		a.Str("vpc_id", in.VpcID)
		a.Str("subnet_id", in.VSwitchID)
		a.Str("charge_type", chargeType(in.PayType))
		a.Time("created_at", in.CreateTime, time.UTC, timeLayouts...)
		a.Time("expire_at", in.ExpireTime, time.UTC, timeLayouts...)
		return &biz.Resource{
			ModelCode: cmdbcontract.ModelCloudDatabase, ExternalID: in.ID, Name: firstNonEmpty(in.Description, in.ID), Attrs: a,
			Relations: boundTo(cmdbcontract.RelationVPCHasDatabase, cmdbcontract.ModelCloudVPC, in.VpcID),
		}
	},
}

// dbType RDS 的引擎名 → 模型的数据库类型枚举；不认识的归 other。
func dbType(engine string) string {
	switch e := strings.ToLower(engine); e {
	case "mysql", "postgresql", "sqlserver", "mariadb":
		return e
	default:
		return "other"
	}
}

// archType 实例角色与系列 → 模型的部署架构枚举；判断不了的不写。
func archType(role, category string) string {
	if strings.EqualFold(role, "Readonly") {
		return "readonly"
	}
	switch c := strings.ToLower(category); {
	case c == "basic":
		return "standalone"
	case c == "highavailability", c == "alwayson", c == "finance":
		return "ha"
	case c == "cluster":
		return "cluster"
	case strings.HasPrefix(c, "serverless"):
		return "serverless"
	default:
		return ""
	}
}

// chargeType 付费方式（Prepaid / PostPaid，负载均衡是 PrePay / PayOnDemand，各接口大小写不一）→ 模型枚举；其余不写。
func chargeType(v string) string {
	switch strings.ToLower(v) {
	case "prepaid", "prepay":
		return "prepaid"
	case "postpaid", "payondemand":
		return "postpaid"
	default:
		return ""
	}
}

// 云硬盘：ECS DescribeDisks（云盘与本地盘）。
type disk struct {
	// Tags 云上标签（各产品返回的形状不一，宽松解码）。
	Tags               attrs.Tags `json:"Tags"`
	ID                 string     `json:"DiskId"`
	Name               string     `json:"DiskName"`
	Type               string     `json:"Type"` // system / data
	Category           string     `json:"Category"`
	Size               attrs.Int  `json:"Size"`
	Status             string     `json:"Status"`
	InstanceID         string     `json:"InstanceId"`
	Device             string     `json:"Device"`
	IOPS               attrs.Int  `json:"IOPS"`
	Encrypted          attrs.Bool `json:"Encrypted"`
	DeleteWithInstance attrs.Bool `json:"DeleteWithInstance"`
	ChargeType         string     `json:"DiskChargeType"`
	RegionID           string     `json:"RegionId"`
	ZoneID             string     `json:"ZoneId"`
	CreationTime       string     `json:"CreationTime"`
	ExpiredTime        string     `json:"ExpiredTime"`
}

var diskListing = listing[disk]{
	product: ecs, action: "DescribeDisks", size: pageSize,
	items: func(raw []byte) ([]disk, int, error) {
		var out struct {
			Total attrs.Int `json:"TotalCount"`
			Disks struct {
				List []disk `json:"Disk"`
			} `json:"Disks"`
		}
		err := json.Unmarshal(raw, &out)
		return out.Disks.List, int(out.Total), err
	},
	convert: func(in *disk, region string) *biz.Resource {
		a := attrs.Map{
			"provider": cmdbcontract.ProviderAliyun, "instance_id": in.ID,
			"encrypted": bool(in.Encrypted), "delete_with_instance": bool(in.DeleteWithInstance),
		}
		a.Tags(cmdbcontract.AttrCloudTags, in.Tags)
		a.Str("region", firstNonEmpty(in.RegionID, region))
		a.Str("zone", in.ZoneID)
		if t := strings.ToLower(in.Type); t == "system" || t == "data" {
			a["disk_type"] = t
		}
		a.Str("category", in.Category)
		a.Int("size_gb", int(in.Size))
		a.Str("run_state", in.Status)
		a.Str("attached_instance_id", in.InstanceID)
		a.Str("device", in.Device)
		a.Int("iops", int(in.IOPS))
		a.Str("charge_type", chargeType(in.ChargeType))
		a.Time("created_at", in.CreationTime, time.UTC, timeLayouts...)
		a.Time("expire_at", in.ExpiredTime, time.UTC, timeLayouts...)
		return &biz.Resource{
			ModelCode: cmdbcontract.ModelCloudDisk, ExternalID: in.ID, Name: firstNonEmpty(in.Name, in.ID), Attrs: a,
			Relations: boundTo(cmdbcontract.RelationHostAttachesDisk, cmdbcontract.ModelCloudHost, in.InstanceID),
		}
	},
}

// vpcPageSize VPC 接口的每页上限是 50。
const vpcPageSize = 50

// 专有网络：VPC DescribeVpcs。
type vpcItem struct {
	// Tags 云上标签（各产品返回的形状不一，宽松解码）。
	Tags         attrs.Tags `json:"Tags"`
	ID           string     `json:"VpcId"`
	Name         string     `json:"VpcName"`
	CIDR         string     `json:"CidrBlock"`
	IPv6CIDR     string     `json:"Ipv6CidrBlock"`
	IsDefault    attrs.Bool `json:"IsDefault"`
	Status       string     `json:"Status"`
	RegionID     string     `json:"RegionId"`
	CreationTime string     `json:"CreationTime"`
}

var vpcListing = listing[vpcItem]{
	product: vpc, action: "DescribeVpcs", size: vpcPageSize,
	items: func(raw []byte) ([]vpcItem, int, error) {
		var out struct {
			Total attrs.Int `json:"TotalCount"`
			Vpcs  struct {
				List []vpcItem `json:"Vpc"`
			} `json:"Vpcs"`
		}
		err := json.Unmarshal(raw, &out)
		return out.Vpcs.List, int(out.Total), err
	},
	convert: func(in *vpcItem, region string) *biz.Resource {
		a := attrs.Map{"provider": cmdbcontract.ProviderAliyun, "instance_id": in.ID, "is_default": bool(in.IsDefault)}
		a.Tags(cmdbcontract.AttrCloudTags, in.Tags)
		a.Str("region", firstNonEmpty(in.RegionID, region))
		a.Str("cidr", in.CIDR)
		a.Str("ipv6_cidr", in.IPv6CIDR)
		a.Str("run_state", in.Status)
		a.Time("created_at", in.CreationTime, time.UTC, timeLayouts...)
		return &biz.Resource{ModelCode: cmdbcontract.ModelCloudVPC, ExternalID: in.ID, Name: firstNonEmpty(in.Name, in.ID), Attrs: a}
	},
}

// 子网：VPC DescribeVSwitches（阿里云叫交换机）。
type vSwitch struct {
	// Tags 云上标签（各产品返回的形状不一，宽松解码）。
	Tags         attrs.Tags `json:"Tags"`
	ID           string     `json:"VSwitchId"`
	Name         string     `json:"VSwitchName"`
	VpcID        string     `json:"VpcId"`
	CIDR         string     `json:"CidrBlock"`
	IPv6CIDR     string     `json:"Ipv6CidrBlock"`
	ZoneID       string     `json:"ZoneId"`
	AvailableIPs attrs.Int  `json:"AvailableIpAddressCount"`
	IsDefault    attrs.Bool `json:"IsDefault"`
	CreationTime string     `json:"CreationTime"`
}

var subnetListing = listing[vSwitch]{
	product: vpc, action: "DescribeVSwitches", size: vpcPageSize,
	items: func(raw []byte) ([]vSwitch, int, error) {
		var out struct {
			Total     attrs.Int `json:"TotalCount"`
			VSwitches struct {
				List []vSwitch `json:"VSwitch"`
			} `json:"VSwitches"`
		}
		err := json.Unmarshal(raw, &out)
		return out.VSwitches.List, int(out.Total), err
	},
	convert: func(in *vSwitch, region string) *biz.Resource {
		a := attrs.Map{"provider": cmdbcontract.ProviderAliyun, "instance_id": in.ID, "region": region, "is_default": bool(in.IsDefault)}
		a.Tags(cmdbcontract.AttrCloudTags, in.Tags)
		a.Str("zone", in.ZoneID)
		a.Str("vpc_id", in.VpcID)
		a.Str("cidr", in.CIDR)
		a.Str("ipv6_cidr", in.IPv6CIDR)
		a["available_ips"] = max(int(in.AvailableIPs), 0)
		a.Time("created_at", in.CreationTime, time.UTC, timeLayouts...)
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

// 弹性公网 IP：VPC DescribeEipAddresses。
type eipAddress struct {
	// Tags 云上标签（各产品返回的形状不一，宽松解码）。
	Tags               attrs.Tags `json:"Tags"`
	ID                 string     `json:"AllocationId"`
	Name               string     `json:"Name"`
	IP                 string     `json:"IpAddress"`
	Status             string     `json:"Status"`
	Bandwidth          attrs.Int  `json:"Bandwidth"`
	ISP                string     `json:"ISP"`
	InternetChargeType string     `json:"InternetChargeType"` // PayByBandwidth / PayByTraffic
	ChargeType         string     `json:"ChargeType"`
	InstanceType       string     `json:"InstanceType"` // EcsInstance / SlbInstance / Nat / HaVip / NetworkInterface …
	InstanceID         string     `json:"InstanceId"`
	RegionID           string     `json:"RegionId"`
	AllocationTime     string     `json:"AllocationTime"`
	ExpiredTime        string     `json:"ExpiredTime"`
}

var eipListing = listing[eipAddress]{
	product: vpc, action: "DescribeEipAddresses", size: vpcPageSize,
	items: func(raw []byte) ([]eipAddress, int, error) {
		var out struct {
			Total attrs.Int `json:"TotalCount"`
			List  struct {
				List []eipAddress `json:"EipAddress"`
			} `json:"EipAddresses"`
		}
		err := json.Unmarshal(raw, &out)
		return out.List.List, int(out.Total), err
	},
	convert: func(in *eipAddress, region string) *biz.Resource {
		a := attrs.Map{"provider": cmdbcontract.ProviderAliyun, "instance_id": in.ID}
		a.Tags(cmdbcontract.AttrCloudTags, in.Tags)
		a.Str("region", firstNonEmpty(in.RegionID, region))
		a.Str("ip_address", in.IP)
		a.Int("bandwidth_mbps", int(in.Bandwidth))
		a.Str("isp", in.ISP)
		switch strings.ToLower(in.InternetChargeType) {
		case "paybybandwidth":
			a["internet_charge_type"] = "bandwidth"
		case "paybytraffic":
			a["internet_charge_type"] = "traffic"
		}
		a.Str("bound_instance_type", in.InstanceType)
		a.Str("bound_instance_id", in.InstanceID)
		a.Str("run_state", in.Status)
		a.Str("charge_type", chargeType(in.ChargeType))
		a.Time("created_at", in.AllocationTime, time.UTC, timeLayouts...)
		a.Time("expire_at", in.ExpiredTime, time.UTC, timeLayouts...)
		res := &biz.Resource{ModelCode: cmdbcontract.ModelCloudEIP, ExternalID: in.ID, Name: firstNonEmpty(in.Name, in.IP, in.ID), Attrs: a}
		if in.InstanceType == "EcsInstance" {
			res.Relations = boundTo(cmdbcontract.RelationHostBindsEIP, cmdbcontract.ModelCloudHost, in.InstanceID)
		}
		return res
	},
}

// 安全组：ECS DescribeSecurityGroups（只有概要；规则明细要逐个安全组再查一次，未采集）。
type securityGroup struct {
	// Tags 云上标签（各产品返回的形状不一，宽松解码）。
	Tags         attrs.Tags `json:"Tags"`
	ID           string     `json:"SecurityGroupId"`
	Name         string     `json:"SecurityGroupName"`
	VpcID        string     `json:"VpcId"`
	RuleCount    *attrs.Int `json:"RuleCount"`
	CreationTime string     `json:"CreationTime"`
}

var securityGroupListing = listing[securityGroup]{
	// 这个接口的每页上限是 50。
	product: ecs, action: "DescribeSecurityGroups", size: vpcPageSize,
	items: func(raw []byte) ([]securityGroup, int, error) {
		var out struct {
			Total attrs.Int `json:"TotalCount"`
			List  struct {
				List []securityGroup `json:"SecurityGroup"`
			} `json:"SecurityGroups"`
		}
		err := json.Unmarshal(raw, &out)
		return out.List.List, int(out.Total), err
	},
	convert: func(in *securityGroup, region string) *biz.Resource {
		a := attrs.Map{"provider": cmdbcontract.ProviderAliyun, "instance_id": in.ID, "region": region}
		a.Tags(cmdbcontract.AttrCloudTags, in.Tags)
		a.Str("vpc_id", in.VpcID)
		if in.RuleCount != nil {
			a["rule_count"] = max(int(*in.RuleCount), 0)
		}
		a.Time("created_at", in.CreationTime, time.UTC, timeLayouts...)
		return &biz.Resource{ModelCode: cmdbcontract.ModelCloudSecurityGroup, ExternalID: in.ID, Name: firstNonEmpty(in.Name, in.ID), Attrs: a}
	},
}
