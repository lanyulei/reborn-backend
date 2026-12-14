package volcengine

import (
	"context"
	"encoding/json"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/lanyulei/reborn/backend/cmdb/internal/biz"
	"github.com/lanyulei/reborn/backend/cmdb/internal/data/collector/attrs"
	"github.com/lanyulei/reborn/backend/kit/cmdbcontract"
)

// listers 资源类型 → 拉取一个地域里这类资源并写入 sink 的函数（返回条数）。键集须与
// cmdbcontract.ProviderModels(volcengine) 一致（TestListersCoverProviderModels 守着）。
var listers = map[string]func(ctx context.Context, c *Collector, cfg *cmdbcontract.CloudConfig, region, secret string, sink biz.Sink) (int, error){
	cmdbcontract.ModelCloudHost: func(ctx context.Context, c *Collector, cfg *cmdbcontract.CloudConfig, region, secret string, sink biz.Sink) (int, error) {
		l := hostListing
		// 同一个采集源也采集安全组时，云主机声明自己关联的安全组（关系 security_group_applies）；没有选安全组的
		// 采集源不声明——对端不是本采集源写入的资源，声明了也只会落空。
		if slices.Contains(cfg.ResourceList(), cmdbcontract.ModelCloudSecurityGroup) {
			l.convert = func(in *instance, region string) *biz.Resource {
				res := toHost(in, region)
				res.Relations = append(res.Relations, securityGroupRelations(in.securityGroupIDs())...)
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

// timeLayouts 各接口的时间大多带时区（ECS / EBS / VPC 是 +08:00，RDS 是 UTC 且带毫秒），RFC 3339 都能解析。
// 公网 IP 的 ExpiredTime 在官方文档的返回示例里是「2021-05-07 23:59:59」这种不带时区的写法，文档没说是哪个
// 时区：这种写法不解析，对应的到期时间不写（宁可缺，不写一个可能差 8 小时的值）。
var timeLayouts = []string{time.RFC3339}

// 各类资源的响应结构只声明用到的字段；数值与布尔一律宽松解码（attrs.Int / attrs.Bool）：同一个数值有的接口
// 给数字、有的给字符串（云硬盘的容量就是字符串），一个次要字段的类型出入不该让整次采集失败。
// 属性里的 region 一律写配置里的地域：执行器按它做空范围保护，得和配置逐字相同。

// 云主机：ECS DescribeInstances。
type instance struct {
	ID       string    `json:"InstanceId"`
	Name     string    `json:"InstanceName"`
	ZoneID   string    `json:"ZoneId"`
	TypeID   string    `json:"InstanceTypeId"`
	CPUs     attrs.Int `json:"Cpus"`
	MemoryMB attrs.Int `json:"MemorySize"`
	OSName   string    `json:"OsName"`
	Status   string    `json:"Status"`
	VpcID    string    `json:"VpcId"`
	// ChargeType PostPaid / PrePaid；SpotStrategy 是按量计费下的抢占式策略（NoSpot / SpotAsPriceGo / SpotWithPriceLimit）。
	ChargeType   string `json:"InstanceChargeType"`
	SpotStrategy string `json:"SpotStrategy"`
	CreatedAt    string `json:"CreatedAt"`
	ExpiredAt    string `json:"ExpiredAt"` // 只有包年包月的实例有
	// NetworkInterfaces 实例挂载的网卡：内网 IP 与安全组都挂在网卡上。
	NetworkInterfaces []struct {
		Type             string   `json:"Type"` // primary / secondary
		PrimaryIP        string   `json:"PrimaryIpAddress"`
		SubnetID         string   `json:"SubnetId"`
		SecurityGroupIDs []string `json:"SecurityGroupIds"`
	} `json:"NetworkInterfaces"`
	EipAddress struct {
		IP string `json:"IpAddress"`
	} `json:"EipAddress"`
}

// primary 主网卡上的内网 IP 与子网；没有标出主网卡时取第一个有地址的网卡。
func (in *instance) primary() (ip, subnetID string) {
	found := false
	for _, ni := range in.NetworkInterfaces {
		if strings.EqualFold(ni.Type, "primary") {
			return ni.PrimaryIP, ni.SubnetID
		}
		if !found && ni.PrimaryIP != "" {
			ip, subnetID, found = ni.PrimaryIP, ni.SubnetID, true
		}
	}
	return ip, subnetID
}

// securityGroupIDs 各网卡关联的安全组（去重，保持出现顺序）。
func (in *instance) securityGroupIDs() []string {
	var out []string
	for _, ni := range in.NetworkInterfaces {
		for _, id := range ni.SecurityGroupIDs {
			if id != "" && !slices.Contains(out, id) {
				out = append(out, id)
			}
		}
	}
	return out
}

var hostListing = listing[instance]{
	product: ecs, action: "DescribeInstances", method: http.MethodGet, paging: byToken,
	items: func(result []byte) (page[instance], error) {
		var out struct {
			Instances *[]instance `json:"Instances"`
			NextToken string      `json:"NextToken"`
			Total     *int        `json:"TotalCount"`
		}
		err := json.Unmarshal(result, &out)
		return page[instance]{items: out.Instances, next: out.NextToken, total: out.Total}, err
	},
	convert: toHost,
}

func toHost(in *instance, region string) *biz.Resource {
	a := attrs.Map{"provider": cmdbcontract.ProviderVolcengine, "instance_id": in.ID, "region": region}
	a.Str("zone", in.ZoneID)
	a.Str("instance_type", in.TypeID)
	a.Int("cpu_cores", int(in.CPUs))
	// 内存的单位是 MiB；不足 1 GiB 的零头舍去（与阿里云采集器对同一字段的做法一致）。
	a.Int("memory_gb", int(in.MemoryMB)/1024)
	a.Str("os", in.OSName)
	a.Str("power_state", in.Status)
	ip, subnetID := in.primary()
	a.Str("private_ip", ip)
	a.Str("public_ip", in.EipAddress.IP)
	a.Str("vpc_id", in.VpcID)
	a.Str("subnet_id", subnetID)
	if s := strings.ToLower(in.SpotStrategy); s == "spotaspricego" || s == "spotwithpricelimit" {
		a["charge_type"] = "spot"
	} else {
		a.Str("charge_type", chargeType(in.ChargeType))
	}
	a.Time("created_at", in.CreatedAt, time.UTC, timeLayouts...)
	a.Time("expire_at", in.ExpiredAt, time.UTC, timeLayouts...)
	return &biz.Resource{
		ModelCode: cmdbcontract.ModelCloudHost, ExternalID: in.ID, Name: firstNonEmpty(in.Name, in.ID), Attrs: a,
		// 所在子网（关系 subnet_has_host，取主网卡的子网）：同一个采集源也采集了子网时才会生效。
		Relations: boundTo(cmdbcontract.RelationSubnetHasHost, cmdbcontract.ModelCloudSubnet, subnetID),
	}
}

// 云数据库：RDS MySQL DescribeDBInstances（只有 MySQL；其它引擎是各自独立的产品接口，未采集）。
type dbInstance struct {
	ID      string `json:"InstanceId"`
	Name    string `json:"InstanceName"`
	Version string `json:"DBEngineVersion"` // MySQL_5_7 / MySQL_8_0 / MySQL 8.4
	Status  string `json:"InstanceStatus"`
	// Type 实例形态：SingleNode / DoubleNode / MultiNode。
	Type        string    `json:"InstanceType"`
	NodeSpec    string    `json:"NodeSpec"`
	StorageGB   attrs.Int `json:"StorageSpace"`
	StorageType string    `json:"StorageType"`
	ZoneID      string    `json:"ZoneId"`
	VpcID       string    `json:"VpcId"`
	SubnetID    string    `json:"SubnetId"`
	CreateTime  string    `json:"CreateTime"`
	// Addresses 默认终端的连接地址：私网、公网各一条。
	Addresses []struct {
		NetworkType string    `json:"NetworkType"` // Private / Public
		Domain      string    `json:"Domain"`
		IP          string    `json:"IPAddress"`
		Port        attrs.Int `json:"Port"`
	} `json:"AddressObject"`
	Charge struct {
		Type    string `json:"ChargeType"`
		EndTime string `json:"ChargeEndTime"`
	} `json:"ChargeDetail"`
}

var databaseListing = listing[dbInstance]{
	product: rds, action: "DescribeDBInstances", method: http.MethodPost, paging: byPage,
	items: func(result []byte) (page[dbInstance], error) {
		var out struct {
			Total     *int          `json:"Total"`
			Instances *[]dbInstance `json:"Instances"`
		}
		err := json.Unmarshal(result, &out)
		return page[dbInstance]{items: out.Instances, total: out.Total}, err
	},
	convert: func(in *dbInstance, region string) *biz.Resource {
		a := attrs.Map{"provider": cmdbcontract.ProviderVolcengine, "instance_id": in.ID, "region": region, "db_type": "mysql"}
		a.Str("zone", in.ZoneID)
		a.Str("engine_version", engineVersion(in.Version))
		a.Str("run_state", in.Status)
		a.Str("arch_type", archType(in.Type))
		a.Str("instance_type", in.NodeSpec)
		a.Int("storage_gb", int(in.StorageGB))
		a.Str("storage_type", in.StorageType)
		for _, addr := range in.Addresses {
			host := firstNonEmpty(addr.Domain, addr.IP)
			switch {
			case strings.EqualFold(addr.NetworkType, "Private") && a["endpoint"] == nil:
				a.Str("endpoint", host)
				if p := int(addr.Port); host != "" && p <= 65535 {
					a.Int("port", p)
				}
			case strings.EqualFold(addr.NetworkType, "Public") && a["public_endpoint"] == nil:
				a.Str("public_endpoint", host)
			}
		}
		a.Str("vpc_id", in.VpcID)
		a.Str("subnet_id", in.SubnetID)
		a.Str("charge_type", chargeType(in.Charge.Type))
		a.Time("created_at", in.CreateTime, time.UTC, timeLayouts...)
		a.Time("expire_at", in.Charge.EndTime, time.UTC, timeLayouts...)
		return &biz.Resource{
			ModelCode: cmdbcontract.ModelCloudDatabase, ExternalID: in.ID, Name: firstNonEmpty(in.Name, in.ID), Attrs: a,
			Relations: boundTo(cmdbcontract.RelationVPCHasDatabase, cmdbcontract.ModelCloudVPC, in.VpcID),
		}
	},
}

// engineVersion 兼容版本（MySQL_8_0、MySQL 8.4）→ 版本号（8.0、8.4），与其它云的写法对齐；不是这种写法的原样返回。
func engineVersion(v string) string {
	rest, ok := strings.CutPrefix(v, "MySQL")
	if !ok {
		return v
	}
	if rest = strings.TrimLeft(rest, "_ "); rest == "" {
		return v
	}
	return strings.ReplaceAll(rest, "_", ".")
}

// archType 实例形态 → 模型的部署架构枚举；不认识的不写。
func archType(instanceType string) string {
	switch strings.ToLower(instanceType) {
	case "singlenode":
		return "standalone"
	case "doublenode":
		return "ha"
	case "multinode":
		return "cluster"
	default:
		return ""
	}
}

// chargeType 付费方式（PrePaid / PostPaid，云硬盘是 Pre / Post）→ 模型枚举；其余不写。
func chargeType(v string) string {
	switch strings.ToLower(v) {
	case "prepaid", "pre":
		return "prepaid"
	case "postpaid", "post":
		return "postpaid"
	default:
		return ""
	}
}

// 云硬盘：EBS DescribeVolumes。接口不返回设备名与是否加密，这两个属性不写。
type volume struct {
	ID                 string      `json:"VolumeId"`
	Name               string      `json:"VolumeName"`
	Kind               string      `json:"Kind"` // system / data
	Type               string      `json:"VolumeType"`
	Size               attrs.Int   `json:"Size"`
	Status             string      `json:"Status"`
	InstanceID         string      `json:"InstanceId"`
	DeleteWithInstance *attrs.Bool `json:"DeleteWithInstance"`
	PayType            string      `json:"PayType"` // Pre / Post
	ZoneID             string      `json:"ZoneId"`
	CreatedAt          string      `json:"CreatedAt"`
	ExpiredTime        string      `json:"ExpiredTime"`
	// TotalPerformance 总性能：基准与额外性能之和。
	TotalPerformance struct {
		IOPS attrs.Int `json:"IOPS"`
	} `json:"TotalPerformance"`
}

var diskListing = listing[volume]{
	product: ebs, action: "DescribeVolumes", method: http.MethodGet, paging: byPage,
	items: func(result []byte) (page[volume], error) {
		var out struct {
			Total   *int      `json:"TotalCount"`
			Volumes *[]volume `json:"Volumes"`
		}
		err := json.Unmarshal(result, &out)
		return page[volume]{items: out.Volumes, total: out.Total}, err
	},
	convert: func(in *volume, region string) *biz.Resource {
		a := attrs.Map{"provider": cmdbcontract.ProviderVolcengine, "instance_id": in.ID, "region": region}
		a.Str("zone", in.ZoneID)
		if k := strings.ToLower(in.Kind); k == "system" || k == "data" {
			a["disk_type"] = k
		}
		a.Str("category", in.Type)
		a.Int("size_gb", int(in.Size))
		a.Str("run_state", in.Status)
		a.Str("attached_instance_id", in.InstanceID)
		a.Int("iops", int(in.TotalPerformance.IOPS))
		if in.DeleteWithInstance != nil {
			a["delete_with_instance"] = bool(*in.DeleteWithInstance)
		}
		a.Str("charge_type", chargeType(in.PayType))
		a.Time("created_at", in.CreatedAt, time.UTC, timeLayouts...)
		a.Time("expire_at", in.ExpiredTime, time.UTC, timeLayouts...)
		return &biz.Resource{
			ModelCode: cmdbcontract.ModelCloudDisk, ExternalID: in.ID, Name: firstNonEmpty(in.Name, in.ID), Attrs: a,
			Relations: boundTo(cmdbcontract.RelationHostAttachesDisk, cmdbcontract.ModelCloudHost, in.InstanceID),
		}
	},
}

// 专有网络：VPC DescribeVpcs。
type vpcItem struct {
	ID           string      `json:"VpcId"`
	Name         string      `json:"VpcName"`
	CIDR         string      `json:"CidrBlock"`
	IPv6CIDR     string      `json:"Ipv6CidrBlock"`
	IsDefault    *attrs.Bool `json:"IsDefault"`
	Status       string      `json:"Status"`
	CreationTime string      `json:"CreationTime"`
}

var vpcListing = listing[vpcItem]{
	product: vpc, action: "DescribeVpcs", method: http.MethodGet, paging: byToken,
	items: func(result []byte) (page[vpcItem], error) {
		var out struct {
			Vpcs      *[]vpcItem `json:"Vpcs"`
			NextToken string     `json:"NextToken"`
			Total     *int       `json:"TotalCount"`
		}
		err := json.Unmarshal(result, &out)
		return page[vpcItem]{items: out.Vpcs, next: out.NextToken, total: out.Total}, err
	},
	convert: func(in *vpcItem, region string) *biz.Resource {
		a := attrs.Map{"provider": cmdbcontract.ProviderVolcengine, "instance_id": in.ID, "region": region}
		a.Str("cidr", in.CIDR)
		a.Str("ipv6_cidr", in.IPv6CIDR)
		if in.IsDefault != nil {
			a["is_default"] = bool(*in.IsDefault)
		}
		a.Str("run_state", in.Status)
		a.Time("created_at", in.CreationTime, time.UTC, timeLayouts...)
		return &biz.Resource{ModelCode: cmdbcontract.ModelCloudVPC, ExternalID: in.ID, Name: firstNonEmpty(in.Name, in.ID), Attrs: a}
	},
}

// 子网：VPC DescribeSubnets。
type subnet struct {
	ID           string      `json:"SubnetId"`
	Name         string      `json:"SubnetName"`
	VpcID        string      `json:"VpcId"`
	CIDR         string      `json:"CidrBlock"`
	IPv6CIDR     string      `json:"Ipv6CidrBlock"`
	ZoneID       string      `json:"ZoneId"`
	AvailableIPs *attrs.Int  `json:"AvailableIpAddressCount"`
	IsDefault    *attrs.Bool `json:"IsDefault"`
	CreationTime string      `json:"CreationTime"`
}

var subnetListing = listing[subnet]{
	product: vpc, action: "DescribeSubnets", method: http.MethodGet, paging: byToken,
	items: func(result []byte) (page[subnet], error) {
		var out struct {
			Subnets   *[]subnet `json:"Subnets"`
			NextToken string    `json:"NextToken"`
			Total     *int      `json:"TotalCount"`
		}
		err := json.Unmarshal(result, &out)
		return page[subnet]{items: out.Subnets, next: out.NextToken, total: out.Total}, err
	},
	convert: func(in *subnet, region string) *biz.Resource {
		a := attrs.Map{"provider": cmdbcontract.ProviderVolcengine, "instance_id": in.ID, "region": region}
		a.Str("zone", in.ZoneID)
		a.Str("vpc_id", in.VpcID)
		a.Str("cidr", in.CIDR)
		a.Str("ipv6_cidr", in.IPv6CIDR)
		// 可用 IP 数为 0 是有意义的值（子网用满了），给了就写。
		if in.AvailableIPs != nil {
			a["available_ips"] = max(int(*in.AvailableIPs), 0)
		}
		if in.IsDefault != nil {
			a["is_default"] = bool(*in.IsDefault)
		}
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

// 弹性公网 IP：VPC DescribeEipAddresses（公网 IP 的接口挂在 vpc 服务下）。
type eipAddress struct {
	ID        string    `json:"AllocationId"`
	Name      string    `json:"Name"`
	IP        string    `json:"EipAddress"`
	Status    string    `json:"Status"`
	Bandwidth attrs.Int `json:"Bandwidth"`
	ISP       string    `json:"ISP"`
	// BillingType 1 包年包月；2 按量、按带宽上限；3 按量、按实际流量。
	BillingType    attrs.Int `json:"BillingType"`
	InstanceType   string    `json:"InstanceType"` // EcsInstance / ClbInstance / Nat / NetworkInterface / HaVip
	InstanceID     string    `json:"InstanceId"`
	AllocationTime string    `json:"AllocationTime"`
	ExpiredTime    string    `json:"ExpiredTime"`
}

var eipListing = listing[eipAddress]{
	product: vpc, action: "DescribeEipAddresses", method: http.MethodGet, paging: byToken,
	items: func(result []byte) (page[eipAddress], error) {
		var out struct {
			List      *[]eipAddress `json:"EipAddresses"`
			NextToken string        `json:"NextToken"`
			Total     *int          `json:"TotalCount"`
		}
		err := json.Unmarshal(result, &out)
		return page[eipAddress]{items: out.List, next: out.NextToken, total: out.Total}, err
	},
	convert: func(in *eipAddress, region string) *biz.Resource {
		a := attrs.Map{"provider": cmdbcontract.ProviderVolcengine, "instance_id": in.ID, "region": region}
		a.Str("ip_address", in.IP)
		a.Int("bandwidth_mbps", int(in.Bandwidth))
		a.Str("isp", in.ISP)
		// 包年包月的公网 IP 接口没有说明流量怎么计，流量计费方式不写。
		switch int(in.BillingType) {
		case 1:
			a["charge_type"] = "prepaid"
		case 2:
			a["charge_type"], a["internet_charge_type"] = "postpaid", "bandwidth"
		case 3:
			a["charge_type"], a["internet_charge_type"] = "postpaid", "traffic"
		}
		a.Str("bound_instance_type", in.InstanceType)
		a.Str("bound_instance_id", in.InstanceID)
		a.Str("run_state", in.Status)
		a.Time("created_at", in.AllocationTime, time.UTC, timeLayouts...)
		a.Time("expire_at", in.ExpiredTime, time.UTC, timeLayouts...)
		res := &biz.Resource{ModelCode: cmdbcontract.ModelCloudEIP, ExternalID: in.ID, Name: firstNonEmpty(in.Name, in.IP, in.ID), Attrs: a}
		if in.InstanceType == "EcsInstance" {
			res.Relations = boundTo(cmdbcontract.RelationHostBindsEIP, cmdbcontract.ModelCloudHost, in.InstanceID)
		}
		return res
	},
}

// 安全组：VPC DescribeSecurityGroups（只有概要，不含规则数；规则明细要逐个安全组再查一次，未采集）。
type securityGroup struct {
	ID           string `json:"SecurityGroupId"`
	Name         string `json:"SecurityGroupName"`
	VpcID        string `json:"VpcId"`
	CreationTime string `json:"CreationTime"`
}

var securityGroupListing = listing[securityGroup]{
	product: vpc, action: "DescribeSecurityGroups", method: http.MethodGet, paging: byToken,
	items: func(result []byte) (page[securityGroup], error) {
		var out struct {
			List      *[]securityGroup `json:"SecurityGroups"`
			NextToken string           `json:"NextToken"`
			Total     *int             `json:"TotalCount"`
		}
		err := json.Unmarshal(result, &out)
		return page[securityGroup]{items: out.List, next: out.NextToken, total: out.Total}, err
	},
	convert: func(in *securityGroup, region string) *biz.Resource {
		a := attrs.Map{"provider": cmdbcontract.ProviderVolcengine, "instance_id": in.ID, "region": region}
		a.Str("vpc_id", in.VpcID)
		a.Time("created_at", in.CreationTime, time.UTC, timeLayouts...)
		return &biz.Resource{ModelCode: cmdbcontract.ModelCloudSecurityGroup, ExternalID: in.ID, Name: firstNonEmpty(in.Name, in.ID), Attrs: a}
	},
}
