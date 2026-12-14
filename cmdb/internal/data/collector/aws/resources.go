package aws

import (
	"context"
	"encoding/xml"
	"slices"
	"strings"
	"time"

	"github.com/lanyulei/reborn/backend/cmdb/internal/biz"
	"github.com/lanyulei/reborn/backend/cmdb/internal/data/collector/attrs"
	"github.com/lanyulei/reborn/backend/kit/cmdbcontract"
)

// listers 资源类型 → 拉取一个地域里这类资源并写入 sink 的函数（返回条数）。键集须与
// cmdbcontract.ProviderModels(aws) 一致（TestListersCoverProviderModels 守着）。
var listers = map[string]func(ctx context.Context, c *Collector, cfg *cmdbcontract.AWSConfig, region, secret string, sink biz.Sink) (int, error){
	cmdbcontract.ModelCloudHost: func(ctx context.Context, c *Collector, cfg *cmdbcontract.AWSConfig, region, secret string, sink biz.Sink) (int, error) {
		l := hostListing
		// 同一个采集源也采集安全组时，云主机声明自己关联的安全组（关系 security_group_applies）；没有选安全组的
		// 采集源云主机的输出与以前完全一样。
		if slices.Contains(cfg.ResourceList(), cmdbcontract.ModelCloudSecurityGroup) {
			l.convert = func(in *instanceItem, region string) *biz.Resource {
				res := toResource(in, region)
				res.Relations = append(res.Relations, securityGroupRelations(groupIDs(in))...)
				return res
			}
		}
		return run(ctx, c, l, cfg, region, secret, sink)
	},
	cmdbcontract.ModelCloudDatabase: func(ctx context.Context, c *Collector, cfg *cmdbcontract.AWSConfig, region, secret string, sink biz.Sink) (int, error) {
		return run(ctx, c, databaseListing, cfg, region, secret, sink)
	},
	cmdbcontract.ModelCloudDisk: func(ctx context.Context, c *Collector, cfg *cmdbcontract.AWSConfig, region, secret string, sink biz.Sink) (int, error) {
		return run(ctx, c, diskListing, cfg, region, secret, sink)
	},
	cmdbcontract.ModelCloudVPC: func(ctx context.Context, c *Collector, cfg *cmdbcontract.AWSConfig, region, secret string, sink biz.Sink) (int, error) {
		return run(ctx, c, vpcListing, cfg, region, secret, sink)
	},
	cmdbcontract.ModelCloudSubnet: func(ctx context.Context, c *Collector, cfg *cmdbcontract.AWSConfig, region, secret string, sink biz.Sink) (int, error) {
		return run(ctx, c, subnetListing, cfg, region, secret, sink)
	},
	cmdbcontract.ModelCloudEIP: func(ctx context.Context, c *Collector, cfg *cmdbcontract.AWSConfig, region, secret string, sink biz.Sink) (int, error) {
		return run(ctx, c, eipListing, cfg, region, secret, sink)
	},
	cmdbcontract.ModelCloudSecurityGroup: func(ctx context.Context, c *Collector, cfg *cmdbcontract.AWSConfig, region, secret string, sink biz.Sink) (int, error) {
		return run(ctx, c, securityGroupListing, cfg, region, secret, sink)
	},
}

// 云主机：EC2 DescribeInstances。
var hostListing = listing[instanceItem]{
	product: ec2, action: "DescribeInstances", sizeParam: "MaxResults", size: pageSize, tokenParam: "NextToken",
	items: func(raw []byte) ([]instanceItem, string, error) {
		var out describeResponse
		if err := xml.Unmarshal(raw, &out); err != nil {
			return nil, "", err
		}
		var list []instanceItem
		for i := range out.Reservations {
			list = append(list, out.Reservations[i].Instances...)
		}
		return list, out.NextToken, nil
	},
	convert: toResource,
}

// 以下各类资源的响应结构只声明用到的字段；数值与布尔都按字符串读、再宽松转换：空元素、类型出入不该让整次
// 采集失败。时间是带毫秒的 RFC3339。

// nameTag 标签里的 Name（没有或为空时返回 fallback）。
func nameTag(tags []tagItem, fallback string) string {
	for _, tag := range tags {
		if tag.Key == "Name" && tag.Value != "" {
			return tag.Value
		}
	}
	return fallback
}

// ec2PageSize 云硬盘 / 专有网络 / 子网列表的每页条数（三个接口允许的上限里最小的是 500）。
const ec2PageSize = "500"

// 云数据库：RDS DescribeDBInstances（含 Aurora 集群的成员实例）。
type dbInstance struct {
	Identifier string `xml:"DBInstanceIdentifier"`
	// ResourceID 实例在地域内不变的标识（db-…）。实例名可以改、不同地域还可以重名，资源标识取它。
	ResourceID      string `xml:"DbiResourceId"`
	Class           string `xml:"DBInstanceClass"`
	Engine          string `xml:"Engine"`
	EngineVersion   string `xml:"EngineVersion"`
	Status          string `xml:"DBInstanceStatus"`
	Zone            string `xml:"AvailabilityZone"`
	MultiAZ         string `xml:"MultiAZ"`
	ReplicaSource   string `xml:"ReadReplicaSourceDBInstanceIdentifier"`
	Cluster         string `xml:"DBClusterIdentifier"`
	Storage         string `xml:"AllocatedStorage"`
	StorageType     string `xml:"StorageType"`
	IOPS            string `xml:"Iops"`
	BackupRetention string `xml:"BackupRetentionPeriod"`
	CreateTime      string `xml:"InstanceCreateTime"`
	Endpoint        struct {
		Address string `xml:"Address"`
		Port    string `xml:"Port"`
	} `xml:"Endpoint"`
	SubnetGroup struct {
		VpcID string `xml:"VpcId"`
	} `xml:"DBSubnetGroup"`
}

var databaseListing = listing[dbInstance]{
	product: rds, action: "DescribeDBInstances", sizeParam: "MaxRecords", size: "100", tokenParam: "Marker",
	items: func(raw []byte) ([]dbInstance, string, error) {
		var out struct {
			XMLName xml.Name     `xml:"DescribeDBInstancesResponse"`
			List    []dbInstance `xml:"DescribeDBInstancesResult>DBInstances>DBInstance"`
			Marker  string       `xml:"DescribeDBInstancesResult>Marker"`
		}
		err := xml.Unmarshal(raw, &out)
		return out.List, out.Marker, err
	},
	convert: func(in *dbInstance, region string) *biz.Resource {
		id := firstNonEmpty(in.ResourceID, in.Identifier)
		a := attrs.Map{"provider": cmdbcontract.ProviderAWS, "instance_id": id, "region": region, "db_type": dbType(in.Engine)}
		a.Str("zone", in.Zone)
		a.Str("engine_version", in.EngineVersion)
		a.Str("run_state", in.Status)
		a.Str("arch_type", archType(in))
		a.Str("instance_type", in.Class)
		a.Int("storage_gb", attrs.Atoi(in.Storage))
		a.Str("storage_type", in.StorageType)
		a.Int("iops", attrs.Atoi(in.IOPS))
		a.Str("endpoint", in.Endpoint.Address)
		a.Int("port", attrs.Atoi(in.Endpoint.Port))
		a.Str("vpc_id", in.SubnetGroup.VpcID)
		// 0 有含义（关闭了自动备份）：给出了就写。
		if in.BackupRetention != "" {
			a["backup_retention_days"] = max(attrs.Atoi(in.BackupRetention), 0)
		}
		a.Time("created_at", in.CreateTime, time.UTC, time.RFC3339)
		return &biz.Resource{
			ModelCode: cmdbcontract.ModelCloudDatabase, ExternalID: id, Name: firstNonEmpty(in.Identifier, id), Attrs: a,
			Relations: boundTo(cmdbcontract.RelationVPCHasDatabase, cmdbcontract.ModelCloudVPC, in.SubnetGroup.VpcID),
		}
	},
}

// dbType RDS 的引擎名 → 模型的数据库类型枚举（aurora-mysql、oracle-ee、sqlserver-se 等归到各自的引擎）；不认识的归 other。
func dbType(engine string) string {
	e := strings.ToLower(engine)
	switch {
	case e == "mysql", e == "aurora-mysql", e == "aurora":
		return "mysql"
	case e == "postgres", e == "aurora-postgresql":
		return "postgresql"
	case e == "mariadb":
		return "mariadb"
	case strings.HasPrefix(e, "oracle"):
		return "oracle"
	case strings.HasPrefix(e, "sqlserver"):
		return "sqlserver"
	default:
		return "other"
	}
}

// archType 部署架构：只读副本 / 集群成员 / 多可用区 / 单机。
func archType(in *dbInstance) string {
	switch {
	case in.ReplicaSource != "":
		return "readonly"
	case in.Cluster != "":
		return "cluster"
	case in.MultiAZ == "true":
		return "ha"
	case in.MultiAZ == "false":
		return "standalone"
	default:
		return ""
	}
}

// 云硬盘：EC2 DescribeVolumes（EBS 卷）。
type volume struct {
	ID          string `xml:"volumeId"`
	Size        string `xml:"size"`
	Status      string `xml:"status"`
	Type        string `xml:"volumeType"`
	IOPS        string `xml:"iops"`
	Encrypted   string `xml:"encrypted"`
	Zone        string `xml:"availabilityZone"`
	CreateTime  string `xml:"createTime"`
	Attachments []struct {
		InstanceID          string `xml:"instanceId"`
		Device              string `xml:"device"`
		DeleteOnTermination string `xml:"deleteOnTermination"`
	} `xml:"attachmentSet>item"`
	Tags []tagItem `xml:"tagSet>item"`
}

var diskListing = listing[volume]{
	product: ec2, action: "DescribeVolumes", sizeParam: "MaxResults", size: ec2PageSize, tokenParam: "NextToken",
	items: func(raw []byte) ([]volume, string, error) {
		var out struct {
			XMLName   xml.Name `xml:"DescribeVolumesResponse"`
			List      []volume `xml:"volumeSet>item"`
			NextToken string   `xml:"nextToken"`
		}
		err := xml.Unmarshal(raw, &out)
		return out.List, out.NextToken, err
	},
	convert: func(in *volume, region string) *biz.Resource {
		a := attrs.Map{"provider": cmdbcontract.ProviderAWS, "instance_id": in.ID, "region": region}
		a.Str("zone", in.Zone)
		a.Str("category", in.Type)
		a.Int("size_gb", attrs.Atoi(in.Size))
		a.Str("run_state", in.Status)
		a.Int("iops", attrs.Atoi(in.IOPS))
		if in.Encrypted != "" {
			a["encrypted"] = in.Encrypted == "true"
		}
		var attached string
		if len(in.Attachments) > 0 {
			at := in.Attachments[0]
			attached = at.InstanceID
			a.Str("attached_instance_id", attached)
			a.Str("device", at.Device)
			if at.DeleteOnTermination != "" {
				a["delete_with_instance"] = at.DeleteOnTermination == "true"
			}
		}
		a.Time("created_at", in.CreateTime, time.UTC, time.RFC3339)
		return &biz.Resource{
			ModelCode: cmdbcontract.ModelCloudDisk, ExternalID: in.ID, Name: nameTag(in.Tags, in.ID), Attrs: a,
			Relations: boundTo(cmdbcontract.RelationHostAttachesDisk, cmdbcontract.ModelCloudHost, attached),
		}
	},
}

type ipv6Association struct {
	CIDR string `xml:"ipv6CidrBlock"`
}

func firstIPv6(list []ipv6Association) string {
	for _, a := range list {
		if a.CIDR != "" {
			return a.CIDR
		}
	}
	return ""
}

// 专有网络：EC2 DescribeVpcs。
type vpcItem struct {
	ID        string            `xml:"vpcId"`
	CIDR      string            `xml:"cidrBlock"`
	State     string            `xml:"state"`
	IsDefault string            `xml:"isDefault"`
	IPv6      []ipv6Association `xml:"ipv6CidrBlockAssociationSet>item"`
	Tags      []tagItem         `xml:"tagSet>item"`
}

var vpcListing = listing[vpcItem]{
	product: ec2, action: "DescribeVpcs", sizeParam: "MaxResults", size: ec2PageSize, tokenParam: "NextToken",
	items: func(raw []byte) ([]vpcItem, string, error) {
		var out struct {
			XMLName   xml.Name  `xml:"DescribeVpcsResponse"`
			List      []vpcItem `xml:"vpcSet>item"`
			NextToken string    `xml:"nextToken"`
		}
		err := xml.Unmarshal(raw, &out)
		return out.List, out.NextToken, err
	},
	convert: func(in *vpcItem, region string) *biz.Resource {
		a := attrs.Map{"provider": cmdbcontract.ProviderAWS, "instance_id": in.ID, "region": region}
		a.Str("cidr", in.CIDR)
		a.Str("ipv6_cidr", firstIPv6(in.IPv6))
		a.Str("run_state", in.State)
		if in.IsDefault != "" {
			a["is_default"] = in.IsDefault == "true"
		}
		return &biz.Resource{ModelCode: cmdbcontract.ModelCloudVPC, ExternalID: in.ID, Name: nameTag(in.Tags, in.ID), Attrs: a}
	},
}

// 子网：EC2 DescribeSubnets。
type subnet struct {
	ID           string            `xml:"subnetId"`
	VpcID        string            `xml:"vpcId"`
	CIDR         string            `xml:"cidrBlock"`
	Zone         string            `xml:"availabilityZone"`
	AvailableIPs string            `xml:"availableIpAddressCount"`
	DefaultForAZ string            `xml:"defaultForAz"`
	IPv6         []ipv6Association `xml:"ipv6CidrBlockAssociationSet>item"`
	Tags         []tagItem         `xml:"tagSet>item"`
}

var subnetListing = listing[subnet]{
	product: ec2, action: "DescribeSubnets", sizeParam: "MaxResults", size: ec2PageSize, tokenParam: "NextToken",
	items: func(raw []byte) ([]subnet, string, error) {
		var out struct {
			XMLName   xml.Name `xml:"DescribeSubnetsResponse"`
			List      []subnet `xml:"subnetSet>item"`
			NextToken string   `xml:"nextToken"`
		}
		err := xml.Unmarshal(raw, &out)
		return out.List, out.NextToken, err
	},
	convert: func(in *subnet, region string) *biz.Resource {
		a := attrs.Map{"provider": cmdbcontract.ProviderAWS, "instance_id": in.ID, "region": region}
		a.Str("zone", in.Zone)
		a.Str("vpc_id", in.VpcID)
		a.Str("cidr", in.CIDR)
		a.Str("ipv6_cidr", firstIPv6(in.IPv6))
		if in.AvailableIPs != "" {
			a["available_ips"] = max(attrs.Atoi(in.AvailableIPs), 0)
		}
		if in.DefaultForAZ != "" {
			a["is_default"] = in.DefaultForAZ == "true"
		}
		res := &biz.Resource{ModelCode: cmdbcontract.ModelCloudSubnet, ExternalID: in.ID, Name: nameTag(in.Tags, in.ID), Attrs: a}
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

func groupIDs(in *instanceItem) []string {
	ids := make([]string, 0, len(in.Groups))
	for _, g := range in.Groups {
		ids = append(ids, g.ID)
	}
	return ids
}

// 弹性公网 IP：EC2 DescribeAddresses（不分页，一次返回全部）。
type address struct {
	AllocationID       string    `xml:"allocationId"`
	PublicIP           string    `xml:"publicIp"`
	InstanceID         string    `xml:"instanceId"`
	NetworkInterfaceID string    `xml:"networkInterfaceId"`
	AssociationID      string    `xml:"associationId"`
	Tags               []tagItem `xml:"tagSet>item"`
}

var eipListing = listing[address]{
	product: ec2, action: "DescribeAddresses",
	items: func(raw []byte) ([]address, string, error) {
		var out struct {
			XMLName xml.Name  `xml:"DescribeAddressesResponse"`
			List    []address `xml:"addressesSet>item"`
		}
		err := xml.Unmarshal(raw, &out)
		return out.List, "", err
	},
	convert: func(in *address, region string) *biz.Resource {
		id := firstNonEmpty(in.AllocationID, in.PublicIP)
		a := attrs.Map{"provider": cmdbcontract.ProviderAWS, "instance_id": id, "region": region}
		a.Str("ip_address", in.PublicIP)
		// AWS 的地址没有状态字段：按有没有关联对象给出 associated / unassociated（闲置识别靠它，解绑后
		// bound_instance_id 会保留旧值，不能拿来判断）。
		a["run_state"] = "unassociated"
		switch {
		case in.InstanceID != "":
			a["bound_instance_type"], a["bound_instance_id"], a["run_state"] = "instance", in.InstanceID, "associated"
		case in.NetworkInterfaceID != "":
			a["bound_instance_type"], a["bound_instance_id"], a["run_state"] = "network-interface", in.NetworkInterfaceID, "associated"
		case in.AssociationID != "":
			a["run_state"] = "associated"
		}
		res := &biz.Resource{ModelCode: cmdbcontract.ModelCloudEIP, ExternalID: id, Name: nameTag(in.Tags, firstNonEmpty(in.PublicIP, id)), Attrs: a}
		res.Relations = boundTo(cmdbcontract.RelationHostBindsEIP, cmdbcontract.ModelCloudHost, in.InstanceID)
		return res
	},
}

// 安全组：EC2 DescribeSecurityGroups。规则数是入方向与出方向的规则条目之和；规则明细未采集。
type securityGroup struct {
	ID      string     `xml:"groupId"`
	Name    string     `xml:"groupName"`
	VpcID   string     `xml:"vpcId"`
	Ingress []struct{} `xml:"ipPermissions>item"`
	Egress  []struct{} `xml:"ipPermissionsEgress>item"`
}

var securityGroupListing = listing[securityGroup]{
	product: ec2, action: "DescribeSecurityGroups", sizeParam: "MaxResults", size: ec2PageSize, tokenParam: "NextToken",
	items: func(raw []byte) ([]securityGroup, string, error) {
		var out struct {
			XMLName   xml.Name        `xml:"DescribeSecurityGroupsResponse"`
			List      []securityGroup `xml:"securityGroupInfo>item"`
			NextToken string          `xml:"nextToken"`
		}
		err := xml.Unmarshal(raw, &out)
		return out.List, out.NextToken, err
	},
	convert: func(in *securityGroup, region string) *biz.Resource {
		a := attrs.Map{"provider": cmdbcontract.ProviderAWS, "instance_id": in.ID, "region": region, "rule_count": len(in.Ingress) + len(in.Egress)}
		a.Str("vpc_id", in.VpcID)
		return &biz.Resource{ModelCode: cmdbcontract.ModelCloudSecurityGroup, ExternalID: in.ID, Name: firstNonEmpty(in.Name, in.ID), Attrs: a}
	},
}
