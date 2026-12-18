package tencent

import (
	"context"
	"encoding/json"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/lanyulei/reborn/backend/cmdb/internal/biz"
	"github.com/lanyulei/reborn/backend/cmdb/internal/data/collector/attrs"
	"github.com/lanyulei/reborn/backend/kit/cmdbcontract"
)

// listers 资源类型 → 拉取一个地域里这类资源并写入 sink 的函数（返回条数）。键集须与
// cmdbcontract.ProviderModels(tencent) 一致（TestListersCoverProviderModels 守着）。
var listers = map[string]func(ctx context.Context, c *Collector, cfg *cmdbcontract.TencentConfig, region, secret string, sink biz.Sink) (int, error){
	cmdbcontract.ModelCloudHost: func(ctx context.Context, c *Collector, cfg *cmdbcontract.TencentConfig, region, secret string, sink biz.Sink) (int, error) {
		l := hostListing
		// 同一个采集源也采集安全组时，云主机声明自己关联的安全组（关系 security_group_applies）；没有选安全组的
		// 采集源云主机的输出与以前完全一样。
		if slices.Contains(cfg.ResourceList(), cmdbcontract.ModelCloudSecurityGroup) {
			l.convert = func(in *instance, region string) *biz.Resource {
				res := toResource(in, region)
				res.Relations = append(res.Relations, securityGroupRelations(in.SecurityGroupIDs)...)
				return res
			}
		}
		return run(ctx, c, l, cfg, region, secret, sink)
	},
	cmdbcontract.ModelCloudDatabase: func(ctx context.Context, c *Collector, cfg *cmdbcontract.TencentConfig, region, secret string, sink biz.Sink) (int, error) {
		return run(ctx, c, databaseListing, cfg, region, secret, sink)
	},
	cmdbcontract.ModelCloudDisk: func(ctx context.Context, c *Collector, cfg *cmdbcontract.TencentConfig, region, secret string, sink biz.Sink) (int, error) {
		return run(ctx, c, diskListing, cfg, region, secret, sink)
	},
	cmdbcontract.ModelCloudVPC: func(ctx context.Context, c *Collector, cfg *cmdbcontract.TencentConfig, region, secret string, sink biz.Sink) (int, error) {
		return run(ctx, c, vpcListing, cfg, region, secret, sink)
	},
	cmdbcontract.ModelCloudSubnet: func(ctx context.Context, c *Collector, cfg *cmdbcontract.TencentConfig, region, secret string, sink biz.Sink) (int, error) {
		return run(ctx, c, subnetListing, cfg, region, secret, sink)
	},
	cmdbcontract.ModelCloudEIP: func(ctx context.Context, c *Collector, cfg *cmdbcontract.TencentConfig, region, secret string, sink biz.Sink) (int, error) {
		return run(ctx, c, eipListing, cfg, region, secret, sink)
	},
	cmdbcontract.ModelCloudSecurityGroup: func(ctx context.Context, c *Collector, cfg *cmdbcontract.TencentConfig, region, secret string, sink biz.Sink) (int, error) {
		return run(ctx, c, securityGroupListing, cfg, region, secret, sink)
	},
}

// 云数据库、云硬盘、私有网络接口的时间是不带时区的「年-月-日 时:分:秒」，按北京时间解释；带时区的写法照常解析。
var (
	beijing     = time.FixedZone("CST", 8*3600)
	timeLayouts = []string{time.RFC3339, time.DateTime}
)

// 云主机：CVM DescribeInstances。
var hostListing = listing[instance]{
	product: cvm, action: "DescribeInstances",
	items: func(raw []byte) ([]instance, int, error) {
		var out describeResponse
		err := json.Unmarshal(raw, &out)
		return out.Response.InstanceSet, out.Response.TotalCount, err
	},
	convert: toResource,
}

// 以下各类资源的响应结构只声明用到的字段；数值与布尔宽松解码（attrs.Int / attrs.Bool），一个次要字段的
// 类型出入不该让整次采集失败。取值 0 有含义的字段（状态、付费方式）用指针区分「没给」。

// 云数据库：云数据库 MySQL DescribeDBInstances。
type dbInstance struct {
	// Tags 云上标签（各产品返回的形状不一，宽松解码）。
	Tags    attrs.Tags `json:"TagList"`
	ID      string     `json:"InstanceId"`
	Name    string     `json:"InstanceName"`
	Status  *attrs.Int `json:"Status"` // 0 创建中 / 1 运行中 / 4 隔离中 / 5 已隔离
	Version string     `json:"EngineVersion"`
	// InstanceType 实例角色：1 主实例 / 2 灾备实例 / 3 只读实例。
	InstanceType attrs.Int `json:"InstanceType"`
	// DeviceType 实例形态：UNIVERSAL / EXCLUSIVE（双节点、三节点）/ BASIC*（单节点）/ CLOUD_NATIVE_CLUSTER*（集群版）。
	DeviceType string     `json:"DeviceType"`
	CPU        attrs.Int  `json:"Cpu"`
	MemoryMB   attrs.Int  `json:"Memory"`
	VolumeGB   attrs.Int  `json:"Volume"`
	DiskType   string     `json:"DiskType"`
	Vip        string     `json:"Vip"`
	Vport      attrs.Int  `json:"Vport"`
	WanStatus  attrs.Int  `json:"WanStatus"` // 1 已开通外网
	WanDomain  string     `json:"WanDomain"`
	Zone       string     `json:"Zone"`
	VpcID      string     `json:"UniqVpcId"`
	SubnetID   string     `json:"UniqSubnetId"`
	PayType    *attrs.Int `json:"PayType"` // 0 包年包月 / 1 按量计费
	CreateTime string     `json:"CreateTime"`
	Deadline   string     `json:"DeadlineTime"`
}

var databaseListing = listing[dbInstance]{
	product: cdb, action: "DescribeDBInstances",
	items: func(raw []byte) ([]dbInstance, int, error) {
		var out struct {
			Response struct {
				Total attrs.Int    `json:"TotalCount"`
				Items []dbInstance `json:"Items"`
			} `json:"Response"`
		}
		err := json.Unmarshal(raw, &out)
		return out.Response.Items, int(out.Response.Total), err
	},
	convert: func(in *dbInstance, region string) *biz.Resource {
		a := attrs.Map{"provider": cmdbcontract.ProviderTencent, "instance_id": in.ID, "region": region, "db_type": "mysql"}
		a.Tags(cmdbcontract.AttrCloudTags, in.Tags)
		a.Str("zone", in.Zone)
		a.Str("engine_version", in.Version)
		if in.Status != nil {
			a["run_state"] = dbState(int(*in.Status))
		}
		a.Str("arch_type", archType(int(in.InstanceType), in.DeviceType))
		a.Str("instance_type", in.DeviceType)
		a.Int("cpu_cores", int(in.CPU))
		// 规格里的内存按千进位（1000 / 2000 / 4000 … MB），四舍五入到 GB。
		a.Int("memory_gb", (int(in.MemoryMB)+500)/1000)
		a.Int("storage_gb", int(in.VolumeGB))
		a.Str("storage_type", in.DiskType)
		a.Str("endpoint", in.Vip)
		a.Int("port", int(in.Vport))
		if in.WanStatus == 1 {
			a.Str("public_endpoint", in.WanDomain)
		}
		a.Str("vpc_id", in.VpcID)
		a.Str("subnet_id", in.SubnetID)
		if in.PayType != nil {
			switch *in.PayType {
			case 0:
				a["charge_type"] = "prepaid"
			case 1:
				a["charge_type"] = "postpaid"
			}
		}
		a.Time("created_at", in.CreateTime, beijing, timeLayouts...)
		a.Time("expire_at", in.Deadline, beijing, timeLayouts...)
		return &biz.Resource{
			ModelCode: cmdbcontract.ModelCloudDatabase, ExternalID: in.ID, Name: firstNonEmpty(in.Name, in.ID), Attrs: a,
			Relations: boundTo(cmdbcontract.RelationVPCHasDatabase, cmdbcontract.ModelCloudVPC, in.VpcID),
		}
	},
}

// dbState 实例状态码 → 文字；不认识的原样给出数字。
func dbState(code int) string {
	switch code {
	case 0:
		return "creating"
	case 1:
		return "running"
	case 4:
		return "isolating"
	case 5:
		return "isolated"
	default:
		return strconv.Itoa(code)
	}
}

// archType 实例角色与形态 → 模型的部署架构枚举；判断不了的不写。
func archType(role int, deviceType string) string {
	if role == 3 {
		return "readonly"
	}
	switch d := strings.ToUpper(deviceType); {
	case strings.HasPrefix(d, "BASIC"):
		return "standalone"
	case strings.HasPrefix(d, "CLOUD_NATIVE_CLUSTER"):
		return "cluster"
	case d == "UNIVERSAL", d == "EXCLUSIVE":
		return "ha"
	default:
		return ""
	}
}

// 云硬盘：CBS DescribeDisks。
type disk struct {
	// Tags 云上标签（各产品返回的形状不一，宽松解码）。
	Tags               attrs.Tags `json:"Tags"`
	ID                 string     `json:"DiskId"`
	Name               string     `json:"DiskName"`
	Usage              string     `json:"DiskUsage"` // SYSTEM_DISK / DATA_DISK
	Type               string     `json:"DiskType"`
	Size               attrs.Int  `json:"DiskSize"`
	State              string     `json:"DiskState"`
	InstanceID         string     `json:"InstanceId"`
	Encrypt            attrs.Bool `json:"Encrypt"`
	DeleteWithInstance attrs.Bool `json:"DeleteWithInstance"`
	ChargeType         string     `json:"DiskChargeType"` // PREPAID / POSTPAID_BY_HOUR / CDCPAID …
	CreateTime         string     `json:"CreateTime"`
	Deadline           string     `json:"DeadlineTime"`
	Placement          struct {
		Zone string `json:"Zone"`
	} `json:"Placement"`
}

var diskListing = listing[disk]{
	product: cbs, action: "DescribeDisks",
	items: func(raw []byte) ([]disk, int, error) {
		var out struct {
			Response struct {
				Total attrs.Int `json:"TotalCount"`
				Disks []disk    `json:"DiskSet"`
			} `json:"Response"`
		}
		err := json.Unmarshal(raw, &out)
		return out.Response.Disks, int(out.Response.Total), err
	},
	convert: func(in *disk, region string) *biz.Resource {
		a := attrs.Map{
			"provider": cmdbcontract.ProviderTencent, "instance_id": in.ID, "region": region,
			"encrypted": bool(in.Encrypt), "delete_with_instance": bool(in.DeleteWithInstance),
		}
		a.Tags(cmdbcontract.AttrCloudTags, in.Tags)
		a.Str("zone", in.Placement.Zone)
		switch in.Usage {
		case "SYSTEM_DISK":
			a["disk_type"] = "system"
		case "DATA_DISK":
			a["disk_type"] = "data"
		}
		a.Str("category", in.Type)
		a.Int("size_gb", int(in.Size))
		a.Str("run_state", in.State)
		a.Str("attached_instance_id", in.InstanceID)
		a.Str("charge_type", chargeType(in.ChargeType))
		a.Time("created_at", in.CreateTime, beijing, timeLayouts...)
		a.Time("expire_at", in.Deadline, beijing, timeLayouts...)
		return &biz.Resource{
			ModelCode: cmdbcontract.ModelCloudDisk, ExternalID: in.ID, Name: firstNonEmpty(in.Name, in.ID), Attrs: a,
			Relations: boundTo(cmdbcontract.RelationHostAttachesDisk, cmdbcontract.ModelCloudHost, in.InstanceID),
		}
	},
}

// 专有网络：VPC DescribeVpcs（腾讯云叫私有网络）。
type vpcItem struct {
	// Tags 云上标签（各产品返回的形状不一，宽松解码）。
	Tags        attrs.Tags `json:"TagSet"`
	ID          string     `json:"VpcId"`
	Name        string     `json:"VpcName"`
	CIDR        string     `json:"CidrBlock"`
	IPv6CIDR    string     `json:"Ipv6CidrBlock"`
	IsDefault   attrs.Bool `json:"IsDefault"`
	CreatedTime string     `json:"CreatedTime"`
}

var vpcListing = listing[vpcItem]{
	product: vpc, action: "DescribeVpcs", stringPaging: true,
	items: func(raw []byte) ([]vpcItem, int, error) {
		var out struct {
			Response struct {
				Total attrs.Int `json:"TotalCount"`
				Vpcs  []vpcItem `json:"VpcSet"`
			} `json:"Response"`
		}
		err := json.Unmarshal(raw, &out)
		return out.Response.Vpcs, int(out.Response.Total), err
	},
	convert: func(in *vpcItem, region string) *biz.Resource {
		a := attrs.Map{"provider": cmdbcontract.ProviderTencent, "instance_id": in.ID, "region": region, "is_default": bool(in.IsDefault)}
		a.Tags(cmdbcontract.AttrCloudTags, in.Tags)
		a.Str("cidr", in.CIDR)
		a.Str("ipv6_cidr", in.IPv6CIDR)
		a.Time("created_at", in.CreatedTime, beijing, timeLayouts...)
		return &biz.Resource{ModelCode: cmdbcontract.ModelCloudVPC, ExternalID: in.ID, Name: firstNonEmpty(in.Name, in.ID), Attrs: a}
	},
}

// 子网：VPC DescribeSubnets。
type subnet struct {
	// Tags 云上标签（各产品返回的形状不一，宽松解码）。
	Tags         attrs.Tags `json:"TagSet"`
	ID           string     `json:"SubnetId"`
	Name         string     `json:"SubnetName"`
	VpcID        string     `json:"VpcId"`
	CIDR         string     `json:"CidrBlock"`
	IPv6CIDR     string     `json:"Ipv6CidrBlock"`
	Zone         string     `json:"Zone"`
	AvailableIPs attrs.Int  `json:"AvailableIpAddressCount"`
	IsDefault    attrs.Bool `json:"IsDefault"`
	CreatedTime  string     `json:"CreatedTime"`
}

var subnetListing = listing[subnet]{
	product: vpc, action: "DescribeSubnets", stringPaging: true,
	items: func(raw []byte) ([]subnet, int, error) {
		var out struct {
			Response struct {
				Total   attrs.Int `json:"TotalCount"`
				Subnets []subnet  `json:"SubnetSet"`
			} `json:"Response"`
		}
		err := json.Unmarshal(raw, &out)
		return out.Response.Subnets, int(out.Response.Total), err
	},
	convert: func(in *subnet, region string) *biz.Resource {
		a := attrs.Map{
			"provider": cmdbcontract.ProviderTencent, "instance_id": in.ID, "region": region,
			"is_default": bool(in.IsDefault), "available_ips": max(int(in.AvailableIPs), 0),
		}
		a.Tags(cmdbcontract.AttrCloudTags, in.Tags)
		a.Str("zone", in.Zone)
		a.Str("vpc_id", in.VpcID)
		a.Str("cidr", in.CIDR)
		a.Str("ipv6_cidr", in.IPv6CIDR)
		a.Time("created_at", in.CreatedTime, beijing, timeLayouts...)
		res := &biz.Resource{ModelCode: cmdbcontract.ModelCloudSubnet, ExternalID: in.ID, Name: firstNonEmpty(in.Name, in.ID), Attrs: a}
		// 所属的专有网络（关系 vpc_has_subnet）：同一个采集源也采集了专有网络时才会生效，对端不存在的声明在对账时落空。
		if in.VpcID != "" {
			res.Relations = []cmdbcontract.StagingRelation{{
				Type: cmdbcontract.RelationVPCHasSubnet, Direction: cmdbcontract.DirectionIncoming,
				PeerModel: cmdbcontract.ModelCloudVPC, PeerExternalID: in.VpcID,
			}}
		}
		return res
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

// chargeType 付费方式（PREPAID / POSTPAID_BY_HOUR / BANDWIDTH_PREPAID_BY_MONTH …）→ 模型枚举；判断不了的不写。
func chargeType(v string) string {
	switch {
	case strings.Contains(v, "POSTPAID"):
		return "postpaid"
	case strings.Contains(v, "PREPAID"):
		return "prepaid"
	default:
		return ""
	}
}

// 弹性公网 IP：VPC DescribeAddresses。
type address struct {
	// Tags 云上标签（各产品返回的形状不一，宽松解码）。
	Tags               attrs.Tags `json:"TagSet"`
	ID                 string     `json:"AddressId"`
	Name               string     `json:"AddressName"`
	IP                 string     `json:"AddressIp"`
	Status             string     `json:"AddressStatus"`
	Bandwidth          attrs.Int  `json:"Bandwidth"`
	ISP                string     `json:"InternetServiceProvider"`
	InternetChargeType string     `json:"InternetChargeType"` // BANDWIDTH_PREPAID_BY_MONTH / TRAFFIC_POSTPAID_BY_HOUR / BANDWIDTH_PACKAGE …
	InstanceType       string     `json:"InstanceType"`
	InstanceID         string     `json:"InstanceId"`
	CreatedTime        string     `json:"CreatedTime"`
	Deadline           string     `json:"DeadlineDate"`
}

var eipListing = listing[address]{
	product: vpc, action: "DescribeAddresses",
	items: func(raw []byte) ([]address, int, error) {
		var out struct {
			Response struct {
				Total attrs.Int `json:"TotalCount"`
				List  []address `json:"AddressSet"`
			} `json:"Response"`
		}
		err := json.Unmarshal(raw, &out)
		return out.Response.List, int(out.Response.Total), err
	},
	convert: func(in *address, region string) *biz.Resource {
		a := attrs.Map{"provider": cmdbcontract.ProviderTencent, "instance_id": in.ID, "region": region}
		a.Tags(cmdbcontract.AttrCloudTags, in.Tags)
		a.Str("ip_address", in.IP)
		a.Int("bandwidth_mbps", int(in.Bandwidth))
		a.Str("isp", in.ISP)
		switch {
		case strings.HasPrefix(in.InternetChargeType, "BANDWIDTH_PACKAGE"):
			a["internet_charge_type"] = "other"
		case strings.HasPrefix(in.InternetChargeType, "BANDWIDTH"):
			a["internet_charge_type"] = "bandwidth"
		case strings.HasPrefix(in.InternetChargeType, "TRAFFIC"):
			a["internet_charge_type"] = "traffic"
		}
		a.Str("bound_instance_type", in.InstanceType)
		a.Str("bound_instance_id", in.InstanceID)
		a.Str("run_state", in.Status)
		a.Str("charge_type", chargeType(in.InternetChargeType))
		a.Time("created_at", in.CreatedTime, beijing, timeLayouts...)
		a.Time("expire_at", in.Deadline, beijing, timeLayouts...)
		res := &biz.Resource{ModelCode: cmdbcontract.ModelCloudEIP, ExternalID: in.ID, Name: firstNonEmpty(in.Name, in.IP, in.ID), Attrs: a}
		// 绑定的是云主机（实例 ID 以 ins- 开头）时声明关系。
		if strings.HasPrefix(in.InstanceID, "ins-") {
			res.Relations = boundTo(cmdbcontract.RelationHostBindsEIP, cmdbcontract.ModelCloudHost, in.InstanceID)
		}
		return res
	},
}

// 安全组：VPC DescribeSecurityGroups（只有概要；规则明细要逐个安全组再查一次，未采集）。腾讯云的安全组不属于某个私有网络。
type securityGroup struct {
	// Tags 云上标签（各产品返回的形状不一，宽松解码）。
	Tags        attrs.Tags `json:"TagSet"`
	ID          string     `json:"SecurityGroupId"`
	Name        string     `json:"SecurityGroupName"`
	CreatedTime string     `json:"CreatedTime"`
}

var securityGroupListing = listing[securityGroup]{
	product: vpc, action: "DescribeSecurityGroups", stringPaging: true,
	items: func(raw []byte) ([]securityGroup, int, error) {
		var out struct {
			Response struct {
				Total attrs.Int       `json:"TotalCount"`
				List  []securityGroup `json:"SecurityGroupSet"`
			} `json:"Response"`
		}
		err := json.Unmarshal(raw, &out)
		return out.Response.List, int(out.Response.Total), err
	},
	convert: func(in *securityGroup, region string) *biz.Resource {
		a := attrs.Map{"provider": cmdbcontract.ProviderTencent, "instance_id": in.ID, "region": region}
		a.Tags(cmdbcontract.AttrCloudTags, in.Tags)
		a.Time("created_at", in.CreatedTime, beijing, timeLayouts...)
		return &biz.Resource{ModelCode: cmdbcontract.ModelCloudSecurityGroup, ExternalID: in.ID, Name: firstNonEmpty(in.Name, in.ID), Attrs: a}
	},
}
