package ksyun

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
// cmdbcontract.ProviderModels(ksyun) 一致（TestListersCoverProviderModels 守着）。
var listers = map[string]func(ctx context.Context, s *session, region string) (int, error){
	cmdbcontract.ModelCloudHost: func(ctx context.Context, s *session, region string) (int, error) {
		l := hostListing
		// 同一个采集源也采集安全组时，云主机声明自己关联的安全组（关系 security_group_applies）；没有选安全组的
		// 采集源不声明（对端不是本采集源写入的资源，声明了也落空）。
		if slices.Contains(s.cfg.ResourceList(), cmdbcontract.ModelCloudSecurityGroup) {
			l.convert = func(in *instance, region string) *biz.Resource {
				res := toHost(in, region)
				res.Relations = append(res.Relations, securityGroupRelations(in.securityGroupIDs())...)
				return res
			}
		}
		return listAcrossProjects(ctx, s, l, region)
	},
	cmdbcontract.ModelCloudDatabase: func(ctx context.Context, s *session, region string) (int, error) {
		return list(ctx, s, databaseListing, region)
	},
	cmdbcontract.ModelCloudDisk: func(ctx context.Context, s *session, region string) (int, error) {
		return list(ctx, s, diskListing, region)
	},
	cmdbcontract.ModelCloudVPC: func(ctx context.Context, s *session, region string) (int, error) {
		return list(ctx, s, vpcListing, region)
	},
	cmdbcontract.ModelCloudSubnet: func(ctx context.Context, s *session, region string) (int, error) {
		return list(ctx, s, subnetListing, region)
	},
	cmdbcontract.ModelCloudEIP: func(ctx context.Context, s *session, region string) (int, error) {
		return listAcrossProjects(ctx, s, eipListing, region)
	},
	cmdbcontract.ModelCloudSecurityGroup: func(ctx context.Context, s *session, region string) (int, error) {
		return list(ctx, s, securityGroupListing, region)
	},
}

// 各类资源的响应结构只声明用到的字段；数值与布尔一律宽松解码（attrs.Int / attrs.Bool / attrs.String）：
// 金山云的响应里同一个数值有时是数字、有时是字符串或小数（云硬盘大小的示例是 20.000000，子网可用 IP 数是字符串），
// 一个次要字段的类型出入不该让整次采集失败。
// 地域一律写配置里的那个：接口基本不返回地域，空地域保护按配置的地域比对。

// beijing 不带时区的时间按北京时间解释：金山云带时区的时间字段（云数据库的创建时间）都是 +0800。
var beijing = time.FixedZone("UTC+8", 8*3600)

// timeLayouts 金山云各接口的时间写法：云主机是 RFC3339（2023-09-21T14:43:18Z），云数据库的时区不带冒号
// （2021-07-28T17:29:32+0800），云硬盘、专有网络、弹性公网 IP 不带时区（2016-05-05 18:27:36）。
var timeLayouts = []string{time.RFC3339, "2006-01-02T15:04:05Z0700", "2006-01-02 15:04:05"}

// 云主机：KEC DescribeInstances。带项目维度，按 listAcrossProjects 的办法查全部项目。
type (
	instance struct {
		ID        string `json:"InstanceId"`
		Name      string `json:"InstanceName"`
		Type      string `json:"InstanceType"`
		Configure struct {
			VCPU     attrs.Int `json:"VCPU"`
			MemoryGB attrs.Int `json:"MemoryGb"`
		} `json:"InstanceConfigure"`
		SubnetID  string `json:"SubnetId"`
		PrivateIP string `json:"PrivateIpAddress"`
		State     struct {
			Name string `json:"Name"`
		} `json:"InstanceState"`
		NICs         []networkInterface `json:"NetworkInterfaceSet"`
		CreationDate string             `json:"CreationDate"`
		Zone         string             `json:"AvailabilityZone"`
		ChargeType   string             `json:"ChargeType"`
		// Platform 镜像版本（如 windows-server_2016_datacenter_64_en），接口里最接近操作系统的字段。
		Platform string `json:"Platform"`
	}
	networkInterface struct {
		Type      string `json:"NetworkInterfaceType"` // primary / extension
		VpcID     string `json:"VpcId"`
		SubnetID  string `json:"SubnetId"`
		PrivateIP string `json:"PrivateIpAddress"`
		PublicIP  string `json:"PublicIp"`
		// 网卡关联的安全组：两个字段都可能出现（GroupSet 用于多安全组），只在采集源也采集安全组时用来声明关系。
		GroupSet []struct {
			ID string `json:"GroupId"`
		} `json:"GroupSet"`
		SecurityGroupSet []struct {
			ID string `json:"SecurityGroupId"`
		} `json:"SecurityGroupSet"`
	}
)

// primaryNIC 主网卡；没有标成 primary 的就取第一块，一块都没有返回零值。
func (in *instance) primaryNIC() networkInterface {
	for _, nic := range in.NICs {
		if strings.EqualFold(nic.Type, "primary") {
			return nic
		}
	}
	if len(in.NICs) > 0 {
		return in.NICs[0]
	}
	return networkInterface{}
}

// securityGroupIDs 实例各网卡关联的安全组 ID（去重，保持出现的顺序）。
func (in *instance) securityGroupIDs() []string {
	var ids []string
	add := func(id string) {
		if id != "" && !slices.Contains(ids, id) {
			ids = append(ids, id)
		}
	}
	for _, nic := range in.NICs {
		for _, g := range nic.SecurityGroupSet {
			add(g.ID)
		}
		for _, g := range nic.GroupSet {
			add(g.ID)
		}
	}
	return ids
}

var hostListing = listing[instance]{
	product: kec, action: "DescribeInstances", listKey: "InstancesSet", sizeParam: "MaxResults", hasTotal: true,
	items: func(raw []byte) (page[instance], error) {
		var out struct {
			Total *count      `json:"InstanceCount"`
			List  *[]instance `json:"InstancesSet"`
		}
		err := json.Unmarshal(raw, &out)
		return page[instance]{list: out.List, total: out.Total}, err
	},
	id:      func(in *instance) string { return in.ID },
	convert: toHost,
}

func toHost(in *instance, region string) *biz.Resource {
	nic := in.primaryNIC()
	a := attrs.Map{"provider": cmdbcontract.ProviderKsyun, "instance_id": in.ID, "region": region}
	a.Str("zone", in.Zone)
	a.Str("instance_type", in.Type)
	a.Int("cpu_cores", int(in.Configure.VCPU))
	a.Int("memory_gb", int(in.Configure.MemoryGB))
	a.Str("os", in.Platform)
	a.Str("power_state", in.State.Name)
	a.Str("private_ip", firstNonEmpty(ipOrEmpty(in.PrivateIP), ipOrEmpty(nic.PrivateIP)))
	for _, n := range append([]networkInterface{nic}, in.NICs...) {
		if ip := ipOrEmpty(n.PublicIP); ip != "" {
			a["public_ip"] = ip
			break
		}
	}
	a.Str("vpc_id", nic.VpcID)
	subnetID := firstNonEmpty(in.SubnetID, nic.SubnetID)
	a.Str("subnet_id", subnetID)
	a.Str("charge_type", chargeType(in.ChargeType))
	a.Time("created_at", in.CreationDate, beijing, timeLayouts...)
	return &biz.Resource{
		ModelCode: cmdbcontract.ModelCloudHost, ExternalID: in.ID, Name: firstNonEmpty(in.Name, in.ID), Attrs: a,
		// 所在子网（关系 subnet_has_host）：同一个采集源也采集了子网时才会生效。
		Relations: boundTo(cmdbcontract.RelationSubnetHasHost, cmdbcontract.ModelCloudSubnet, subnetID),
	}
}

// ipOrEmpty 是合法 IP 才返回：没有地址时接口给空串或不给，不能把别的东西写进 IP 类型的属性。
func ipOrEmpty(s string) string {
	if _, err := netip.ParseAddr(s); err != nil {
		return ""
	}
	return s
}

// chargeType 各产品的计费类型 → 模型的付费方式枚举；不认识的不写。
// 包年包月：Monthly（云主机 / 云硬盘 / 弹性公网 IP，后者也写作 PrePaidByMonth）、YEAR_MONTH（云数据库）。
// 按量付费：Daily（按日月结）、HourlyInstantSettlement / HourlySettlement（按小时）、DAY（云数据库），以及弹性公网 IP 的
// Peak（月峰值）、TrafficMonthly / DailyPaidByTransfer（流量）和它们的旧写法 PostPaidBy*。
func chargeType(v string) string {
	switch strings.ToLower(v) {
	case "monthly", "prepaidbymonth", "year_month":
		return "prepaid"
	case "daily", "day", "hourlyinstantsettlement", "hourlysettlement", "peak", "trafficmonthly", "dailypaidbytransfer",
		"postpaidbypeak", "postpaidbyday", "postpaidbytransfer", "postpaidbyhour", "postpaidbytime":
		return "postpaid"
	default:
		return ""
	}
}

// 云数据库：KRDS DescribeDBInstances（MySQL 系的主实例、只读实例与临时实例；PostgreSQL 等是另外的产品，未采集）。
type dbInstance struct {
	ID      string       `json:"DBInstanceIdentifier"`
	Name    string       `json:"DBInstanceName"`
	Status  string       `json:"DBInstanceStatus"`
	Type    string       `json:"DBInstanceType"` // HRDS / RR / TRDS / SINGLERDS / ERDS / CDS_HRDS / CDS_TRDS
	Engine  string       `json:"Engine"`
	Version attrs.String `json:"EngineVersion"`
	Class   struct {
		Vcpus   attrs.Int `json:"Vcpus"`
		RAMGB   attrs.Int `json:"Ram"`
		DiskGB  attrs.Int `json:"Disk"`
		IOPS    attrs.Int `json:"Iops"`
		MaxConn attrs.Int `json:"MaxConn"`
	} `json:"DBInstanceClass"`
	VIP        string    `json:"Vip"`
	Port       attrs.Int `json:"Port"`
	VpcID      string    `json:"VpcId"`
	SubnetID   string    `json:"SubnetId"`
	BillType   string    `json:"BillType"`
	CreateTime string    `json:"InstanceCreateTime"`
	EndTime    string    `json:"ServiceEndTime"`
	// 可用区：新版响应是 MasterAvailabilityZone，文档示例里是 AvailabilityZone，两个都认。
	MasterZone string `json:"MasterAvailabilityZone"`
	Zone       string `json:"AvailabilityZone"`
}

var databaseListing = listing[dbInstance]{
	product: krds, action: "DescribeDBInstances", listKey: "Data.Instances", sizeParam: "MaxRecords", hasTotal: true,
	items: func(raw []byte) (page[dbInstance], error) {
		var out struct {
			Data struct {
				List  *[]dbInstance `json:"Instances"`
				Total *count        `json:"TotalCount"`
			} `json:"Data"`
		}
		err := json.Unmarshal(raw, &out)
		return page[dbInstance]{list: out.Data.List, total: out.Data.Total}, err
	},
	id: func(in *dbInstance) string { return in.ID },
	convert: func(in *dbInstance, region string) *biz.Resource {
		a := attrs.Map{"provider": cmdbcontract.ProviderKsyun, "instance_id": in.ID, "db_type": dbType(in.Engine), "region": region}
		a.Str("zone", firstNonEmpty(in.MasterZone, in.Zone))
		a.Str("engine_version", string(in.Version))
		a.Str("run_state", in.Status)
		a.Str("arch_type", archType(in.Type))
		a.Int("cpu_cores", int(in.Class.Vcpus))
		a.Int("memory_gb", int(in.Class.RAMGB))
		a.Int("storage_gb", int(in.Class.DiskGB))
		a.Int("max_connections", int(in.Class.MaxConn))
		a.Int("iops", int(in.Class.IOPS))
		a.Str("endpoint", in.VIP)
		if p := int(in.Port); p <= 65535 {
			a.Int("port", p)
		}
		a.Str("vpc_id", in.VpcID)
		a.Str("subnet_id", in.SubnetID)
		a.Str("charge_type", chargeType(in.BillType))
		a.Time("created_at", in.CreateTime, beijing, timeLayouts...)
		a.Time("expire_at", in.EndTime, beijing, timeLayouts...)
		return &biz.Resource{
			ModelCode: cmdbcontract.ModelCloudDatabase, ExternalID: in.ID, Name: firstNonEmpty(in.Name, in.ID), Attrs: a,
			Relations: boundTo(cmdbcontract.RelationVPCHasDatabase, cmdbcontract.ModelCloudVPC, in.VpcID),
		}
	},
}

// dbType KRDS 的引擎名 → 模型的数据库类型枚举；不认识的（如 percona）归 other。
func dbType(engine string) string {
	switch e := strings.ToLower(engine); e {
	case "mysql", "postgresql", "sqlserver", "mariadb":
		return e
	default:
		return "other"
	}
}

// archType 实例类型 → 模型的部署架构枚举：HRDS / CDS_HRDS 高可用、ERDS 三节点企业版都算高可用，RR 只读，
// SINGLERDS 单机版；临时实例（TRDS / CDS_TRDS）等判断不了的不写。
func archType(instanceType string) string {
	switch strings.ToUpper(instanceType) {
	case "HRDS", "CDS_HRDS", "ERDS":
		return "ha"
	case "RR":
		return "readonly"
	case "SINGLERDS":
		return "standalone"
	default:
		return ""
	}
}

// 云硬盘：EBS DescribeVolumes（接口不返回总数，翻到空页为止）。
type volume struct {
	ID         string      `json:"VolumeId"`
	Name       string      `json:"VolumeName"`
	SizeGB     attrs.Int   `json:"Size"`
	Status     string      `json:"VolumeStatus"`
	Type       string      `json:"VolumeType"`     // SSD3.0 / EHDD / ESSD_PL1 …
	Category   string      `json:"VolumeCategory"` // system / data
	InstanceID string      `json:"InstanceId"`
	Zone       string      `json:"AvailabilityZone"`
	ChargeType string      `json:"ChargeType"`
	CreateTime string      `json:"CreateTime"`
	ExpireTime string      `json:"ExpireTime"`
	Encrypted  *attrs.Bool `json:"Encrypted"`
	Attachment []struct {
		InstanceID         string      `json:"InstanceId"`
		MountPoint         string      `json:"MountPoint"`
		DeleteWithInstance *attrs.Bool `json:"DeleteWithInstance"`
	} `json:"Attachment"`
}

var diskListing = listing[volume]{
	product: ebs, action: "DescribeVolumes", listKey: "Volumes", sizeParam: "MaxResults",
	items: func(raw []byte) (page[volume], error) {
		var out struct {
			List *[]volume `json:"Volumes"`
		}
		err := json.Unmarshal(raw, &out)
		return page[volume]{list: out.List}, err
	},
	id: func(in *volume) string { return in.ID },
	convert: func(in *volume, region string) *biz.Resource {
		a := attrs.Map{"provider": cmdbcontract.ProviderKsyun, "instance_id": in.ID, "region": region}
		a.Str("zone", in.Zone)
		if c := strings.ToLower(in.Category); c == "system" || c == "data" {
			a["disk_type"] = c
		}
		a.Str("category", in.Type)
		a.Int("size_gb", int(in.SizeGB))
		a.Str("run_state", in.Status)
		attached := in.InstanceID
		if len(in.Attachment) > 0 {
			at := in.Attachment[0]
			attached = firstNonEmpty(attached, at.InstanceID)
			a.Str("device", at.MountPoint)
			if at.DeleteWithInstance != nil {
				a["delete_with_instance"] = bool(*at.DeleteWithInstance)
			}
		}
		a.Str("attached_instance_id", attached)
		if in.Encrypted != nil {
			a["encrypted"] = bool(*in.Encrypted)
		}
		a.Str("charge_type", chargeType(in.ChargeType))
		a.Time("created_at", in.CreateTime, beijing, timeLayouts...)
		a.Time("expire_at", in.ExpireTime, beijing, timeLayouts...)
		return &biz.Resource{
			ModelCode: cmdbcontract.ModelCloudDisk, ExternalID: in.ID, Name: firstNonEmpty(in.Name, in.ID), Attrs: a,
			Relations: boundTo(cmdbcontract.RelationHostAttachesDisk, cmdbcontract.ModelCloudHost, attached),
		}
	},
}

// ipv6Association 专有网络 / 子网关联的 IPv6 网段。
type ipv6Association struct {
	CIDR string `json:"Ipv6CidrBlock"`
}

func firstIPv6CIDR(set []ipv6Association) string {
	for _, s := range set {
		if s.CIDR != "" {
			return s.CIDR
		}
	}
	return ""
}

// 专有网络：VPC DescribeVpcs（接口不返回状态）。TotalCount 只在官方 SDK 的响应结构里有，给了就用来核对是否拉全。
type vpcItem struct {
	ID         string            `json:"VpcId"`
	Name       string            `json:"VpcName"`
	CIDR       string            `json:"CidrBlock"`
	IsDefault  *attrs.Bool       `json:"IsDefault"`
	IPv6       []ipv6Association `json:"Ipv6CidrBlockAssociationSet"`
	CreateTime string            `json:"CreateTime"`
}

var vpcListing = listing[vpcItem]{
	product: vpc, action: "DescribeVpcs", listKey: "VpcSet", sizeParam: "MaxResults", byToken: true,
	items: func(raw []byte) (page[vpcItem], error) {
		var out struct {
			Next  token      `json:"NextToken"`
			Total *count     `json:"TotalCount"`
			List  *[]vpcItem `json:"VpcSet"`
		}
		err := json.Unmarshal(raw, &out)
		return page[vpcItem]{list: out.List, next: out.Next, total: out.Total}, err
	},
	id: func(in *vpcItem) string { return in.ID },
	convert: func(in *vpcItem, region string) *biz.Resource {
		a := attrs.Map{"provider": cmdbcontract.ProviderKsyun, "instance_id": in.ID, "region": region}
		a.Str("cidr", in.CIDR)
		a.Str("ipv6_cidr", firstIPv6CIDR(in.IPv6))
		if in.IsDefault != nil {
			a["is_default"] = bool(*in.IsDefault)
		}
		a.Time("created_at", in.CreateTime, beijing, timeLayouts...)
		return &biz.Resource{ModelCode: cmdbcontract.ModelCloudVPC, ExternalID: in.ID, Name: firstNonEmpty(in.Name, in.ID), Attrs: a}
	},
}

// 子网：VPC DescribeSubnets（云服务器子网、终端子网、裸金属子网都采集；接口不返回是否默认子网）。
type subnet struct {
	ID           string            `json:"SubnetId"`
	Name         string            `json:"SubnetName"`
	VpcID        string            `json:"VpcId"`
	CIDR         string            `json:"CidrBlock"`
	Zone         string            `json:"AvailabilityZoneName"`
	AvailableIPs *attrs.Int        `json:"AvailableIpNumber"`
	IPv6         []ipv6Association `json:"Ipv6CidrBlockAssociationSet"`
	CreateTime   string            `json:"CreateTime"`
}

var subnetListing = listing[subnet]{
	product: vpc, action: "DescribeSubnets", listKey: "SubnetSet", sizeParam: "MaxResults", byToken: true,
	items: func(raw []byte) (page[subnet], error) {
		var out struct {
			Next token     `json:"NextToken"`
			List *[]subnet `json:"SubnetSet"`
		}
		err := json.Unmarshal(raw, &out)
		return page[subnet]{list: out.List, next: out.Next}, err
	},
	id: func(in *subnet) string { return in.ID },
	convert: func(in *subnet, region string) *biz.Resource {
		a := attrs.Map{"provider": cmdbcontract.ProviderKsyun, "instance_id": in.ID, "region": region}
		a.Str("zone", in.Zone)
		a.Str("vpc_id", in.VpcID)
		a.Str("cidr", in.CIDR)
		a.Str("ipv6_cidr", firstIPv6CIDR(in.IPv6))
		// 可用 IP 数 0 有含义（子网用满了），给出了就写。
		if in.AvailableIPs != nil {
			a["available_ips"] = max(int(*in.AvailableIPs), 0)
		}
		a.Time("created_at", in.CreateTime, beijing, timeLayouts...)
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

// eipBoundToHost 弹性公网 IP 绑定到主机时的实例类型（另有 Slb 负载均衡、Havip 高可用虚拟 IP）。
const eipBoundToHost = "Ipfwd"

// 弹性公网 IP：EIP DescribeAddresses。接口只返回线路的 ID、不返回线路名称，线路（isp）不写。
// 带项目维度（同云主机，见 listAcrossProjects）。
type address struct {
	ID           string    `json:"AllocationId"`
	IP           string    `json:"PublicIp"`
	State        string    `json:"State"` // associate / disassociate
	Bandwidth    attrs.Int `json:"BandWidth"`
	InstanceType string    `json:"InstanceType"` // Ipfwd / Slb / Havip；未绑定为空
	InstanceID   string    `json:"InstanceId"`
	ChargeType   string    `json:"ChargeType"`
	CreateTime   string    `json:"CreateTime"`
	EndTime      string    `json:"ServiceEndTime"`
}

var eipListing = listing[address]{
	product: eip, action: "DescribeAddresses", listKey: "AddressesSet", sizeParam: "MaxResults", byToken: true,
	items: func(raw []byte) (page[address], error) {
		var out struct {
			Next token      `json:"NextToken"`
			List *[]address `json:"AddressesSet"`
		}
		err := json.Unmarshal(raw, &out)
		return page[address]{list: out.List, next: out.Next}, err
	},
	id: func(in *address) string { return firstNonEmpty(in.ID, in.IP) },
	convert: func(in *address, region string) *biz.Resource {
		// 标识用弹性 IP 的 ID；万一没给，地址本身在一个账号里也是唯一的。
		id := firstNonEmpty(in.ID, in.IP)
		a := attrs.Map{"provider": cmdbcontract.ProviderKsyun, "instance_id": id, "region": region}
		a.Str("ip_address", ipOrEmpty(in.IP))
		a.Int("bandwidth_mbps", int(in.Bandwidth))
		a.Str("internet_charge_type", internetChargeType(in.ChargeType))
		a.Str("bound_instance_type", in.InstanceType)
		a.Str("bound_instance_id", in.InstanceID)
		a.Str("run_state", in.State)
		a.Str("charge_type", chargeType(in.ChargeType))
		a.Time("created_at", in.CreateTime, beijing, timeLayouts...)
		a.Time("expire_at", in.EndTime, beijing, timeLayouts...)
		res := &biz.Resource{ModelCode: cmdbcontract.ModelCloudEIP, ExternalID: id, Name: firstNonEmpty(in.IP, id), Attrs: a}
		if in.InstanceType == eipBoundToHost {
			res.Relations = boundTo(cmdbcontract.RelationHostBindsEIP, cmdbcontract.ModelCloudHost, in.InstanceID)
		}
		return res
	},
}

// internetChargeType 弹性公网 IP 的计费类型里能看出流量计费方式的那几种 → 模型枚举：按流量（TrafficMonthly /
// DailyPaidByTransfer / PostPaidByTransfer）、按带宽峰值（Peak / PostPaidByPeak）；其余（包年包月、按日、按小时）看不出，不写。
func internetChargeType(v string) string {
	switch strings.ToLower(v) {
	case "trafficmonthly", "dailypaidbytransfer", "postpaidbytransfer":
		return "traffic"
	case "peak", "postpaidbypeak":
		return "bandwidth"
	default:
		return ""
	}
}

// 安全组：VPC DescribeSecurityGroups。列表里带着规则，只记条数。
type securityGroup struct {
	ID         string             `json:"SecurityGroupId"`
	Name       string             `json:"SecurityGroupName"`
	VpcID      string             `json:"VpcId"`
	Entries    *[]json.RawMessage `json:"SecurityGroupEntrySet"`
	CreateTime string             `json:"CreateTime"`
}

var securityGroupListing = listing[securityGroup]{
	product: vpc, action: "DescribeSecurityGroups", listKey: "SecurityGroupSet", sizeParam: "MaxResults", byToken: true,
	items: func(raw []byte) (page[securityGroup], error) {
		var out struct {
			Next  token            `json:"NextToken"`
			Total *count           `json:"TotalCount"`
			List  *[]securityGroup `json:"SecurityGroupSet"`
		}
		err := json.Unmarshal(raw, &out)
		return page[securityGroup]{list: out.List, next: out.Next, total: out.Total}, err
	},
	id: func(in *securityGroup) string { return in.ID },
	convert: func(in *securityGroup, region string) *biz.Resource {
		a := attrs.Map{"provider": cmdbcontract.ProviderKsyun, "instance_id": in.ID, "region": region}
		a.Str("vpc_id", in.VpcID)
		// 规则数 0 有含义，给出了规则列表就写；没给的不写。
		if in.Entries != nil {
			a["rule_count"] = len(*in.Entries)
		}
		a.Time("created_at", in.CreateTime, beijing, timeLayouts...)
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
