package ctyun

import (
	"context"
	"encoding/json"
	"net/http"
	"net/netip"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/lanyulei/reborn/backend/cmdb/internal/biz"
	"github.com/lanyulei/reborn/backend/cmdb/internal/data/collector/attrs"
	"github.com/lanyulei/reborn/backend/kit/cmdbcontract"
)

// listers 资源类型 → 拉取一个资源池里这类资源并写入 sink 的函数（返回条数）。键集须与
// cmdbcontract.ProviderModels(ctyun) 一致（TestListersCoverProviderModels 守着）。
var listers = map[string]func(ctx context.Context, c *Collector, cfg *cmdbcontract.CloudConfig, region, secret string, sink biz.Sink) (int, error){
	cmdbcontract.ModelCloudHost: func(ctx context.Context, c *Collector, cfg *cmdbcontract.CloudConfig, region, secret string, sink biz.Sink) (int, error) {
		l := hostListing
		// 同一个采集源也采集安全组时，云主机声明自己关联的安全组（关系 security_group_applies）；没有选安全组的
		// 采集源不声明（对端不是本采集源写入的资源，声明了也落空）。
		if slices.Contains(cfg.ResourceList(), cmdbcontract.ModelCloudSecurityGroup) {
			l.convert = func(in *instance, region string) *biz.Resource {
				res := toHost(in, region)
				ids := make([]string, 0, len(in.SecGroupList))
				for _, g := range in.SecGroupList {
					ids = append(ids, g.ID)
				}
				res.Relations = append(res.Relations, securityGroupRelations(ids)...)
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
// 一个次要字段的类型出入不该让整次采集失败。地域一律写配置里的资源池 ID：多数接口不返回它，空地域保护按配置的值比对。

// vpcPageSize 网络类接口（专有网络、子网、弹性公网 IP、安全组）与云主机接口的每页上限都是 50。
const vpcPageSize = 50

// timeLayouts 字符串时间的几种写法。官方文档说这些时间是 UTC，没有给出确切格式：带时区的按它自己的时区，
// 不带的按 UTC；都解析不了就不写。
var timeLayouts = []string{time.RFC3339, "2006-01-02T15:04:05", "2006-01-02 15:04:05", "2006-01-02 15:04:05.000000Z"}

// epochTime 写入 epoch 时间戳表示的时间（毫秒；10 位及以下按秒）；0、负数与离谱的值视为没有（按量付费的资源没有到期时间）。
func epochTime(a attrs.Map, key string, v attrs.Int) {
	ts := int64(v)
	if ts <= 0 || ts > 3_000_000_000_000 {
		return
	}
	t := time.UnixMilli(ts)
	if ts <= 9_999_999_999 {
		t = time.Unix(ts, 0)
	}
	a[key] = t.UTC().Format(time.RFC3339)
}

// ipv4OrEmpty 是合法的 IPv4 地址才返回：IP 类型的属性不能写进别的东西。
func ipv4OrEmpty(s string) string {
	if addr, err := netip.ParseAddr(s); err != nil || !addr.Is4() {
		return ""
	}
	return s
}

// 云主机：ECS POST /v4/ecs/describe-instances（接口不返回专有网络 ID，只有名称；规格里的内存 flavorRAM 官方没有
// 写明这个接口的单位，不采集——猜错单位会差 1024 倍）。
type instance struct {
	ID          string `json:"instanceID"`
	DisplayName string `json:"displayName"`
	Name        string `json:"instanceName"`
	AzName      string `json:"azName"`
	// OSType 操作系统类型：1 linux、2 windows、3 redhat、4 ubuntu、5 centos、6 oracle。
	OSType      attrs.Int `json:"osType"`
	Status      string    `json:"instanceStatus"`
	CreatedTime string    `json:"createdTime"`
	ExpiredTime string    `json:"expiredTime"`
	// OnDemand true 按量付费，false 包周期。
	OnDemand *attrs.Bool `json:"onDemand"`
	Image    struct {
		Name string `json:"imageName"`
	} `json:"image"`
	Flavor struct {
		Name string    `json:"flavorName"`
		CPU  attrs.Int `json:"flavorCPU"`
	} `json:"flavor"`
	Addresses []struct {
		AddressList []struct {
			Addr     string     `json:"addr"`
			Type     string     `json:"type"` // fixed 内网 / floating 弹性公网
			IsMaster attrs.Bool `json:"isMaster"`
		} `json:"addressList"`
	} `json:"addresses"`
	NetworkInfo []struct {
		SubnetID  string `json:"subnetID"`
		IPAddress string `json:"ipAddress"`
	} `json:"networkInfo"`
	// SecGroupList 实例关联的安全组（只在采集源也采集安全组时用来声明关系）。
	SecGroupList []struct {
		ID string `json:"securityGroupID"`
	} `json:"secGroupList"`
}

var hostListing = listing[instance]{
	api:     api{product: ecs, method: http.MethodPost, path: "/v4/ecs/describe-instances", pageKey: "pageNo"},
	size:    vpcPageSize,
	listKey: "results", totalKey: "totalCount", pagesKey: "totalPage",
	id:      func(in *instance) string { return in.ID },
	convert: toHost,
}

func toHost(in *instance, region string) *biz.Resource {
	a := attrs.Map{"provider": cmdbcontract.ProviderCtyun, "instance_id": in.ID, "region": region}
	a.Str("zone", in.AzName)
	a.Str("instance_type", in.Flavor.Name)
	a.Int("cpu_cores", int(in.Flavor.CPU))
	a.Str("os", osName(int(in.OSType)))
	a.Str("image", in.Image.Name)
	a.Str("power_state", in.Status)
	private, public := in.ips()
	a.Str("private_ip", private)
	a.Str("public_ip", public)
	var subnetID string
	if len(in.NetworkInfo) > 0 {
		subnetID = in.NetworkInfo[0].SubnetID
		a.Str("subnet_id", subnetID)
	}
	if in.OnDemand != nil {
		if *in.OnDemand {
			a["charge_type"] = "postpaid"
		} else {
			a["charge_type"] = "prepaid"
		}
	}
	a.Time("created_at", in.CreatedTime, time.UTC, timeLayouts...)
	a.Time("expire_at", in.ExpiredTime, time.UTC, timeLayouts...)
	return &biz.Resource{
		ModelCode: cmdbcontract.ModelCloudHost, ExternalID: in.ID, Name: firstNonEmpty(in.DisplayName, in.Name, in.ID), Attrs: a,
		// 所在子网（关系 subnet_has_host）：同一个采集源也采集了子网时才会生效。
		Relations: boundTo(cmdbcontract.RelationSubnetHasHost, cmdbcontract.ModelCloudSubnet, subnetID),
	}
}

// ips 实例的内网与公网 IPv4：内网优先取主网卡上的，没有地址列表时退回网卡信息里的第一个。
func (in *instance) ips() (private, public string) {
	for _, group := range in.Addresses {
		for _, addr := range group.AddressList {
			ip := ipv4OrEmpty(addr.Addr)
			if ip == "" {
				continue
			}
			switch strings.ToLower(addr.Type) {
			case "fixed":
				if private == "" || bool(addr.IsMaster) {
					private = ip
				}
			case "floating":
				if public == "" {
					public = ip
				}
			}
		}
	}
	for i := 0; private == "" && i < len(in.NetworkInfo); i++ {
		private = ipv4OrEmpty(in.NetworkInfo[i].IPAddress)
	}
	return private, public
}

// osName 操作系统类型的编号 → 名称（官方文档的枚举）；不认识的不写。
func osName(osType int) string {
	switch osType {
	case 1:
		return "Linux"
	case 2:
		return "Windows"
	case 3:
		return "RedHat"
	case 4:
		return "Ubuntu"
	case 5:
		return "CentOS"
	case 6:
		return "Oracle Linux"
	default:
		return ""
	}
}

// 云数据库：关系数据库 MySQL 版 POST /RDS2/v1/open-api/instance/instance-list（只有 MySQL 引擎；资源池 ID
// 在 regionId 请求头里）。0 是有含义的取值的几个编号字段用指针，区分「没给」。
type dbInstance struct {
	ID        string `json:"outerProdInstId"`
	Name      string `json:"prodInstName"`
	Version   string `json:"newMysqlVersion"`
	DBVersion string `json:"dbMysqlVersion"`
	// BillType 计费模式：0 按月、1 按天、2 按年、3 按流量、4 按需。
	BillType *attrs.Int `json:"prodBillType"`
	// Type 实例类型：0 单机、1 一主一从、2 一主两从、4 只读实例。
	Type *attrs.Int `json:"prodType"`
	// RunningStatus 运行状态编号（见 dbRunStates）。
	RunningStatus *attrs.Int   `json:"prodRunningStatus"`
	VIP           string       `json:"vip"`
	WritePort     attrs.String `json:"writePort"`
	MachineSpec   string       `json:"machineSpec"`
	DiskSize      attrs.Int    `json:"diskSize"`
	DiskType      string       `json:"diskType"`
	VpcID         string       `json:"vpcId"`
	CreateTime    attrs.Int    `json:"createTime"`
	ExpireTime    attrs.Int    `json:"expireTime"`
}

var databaseListing = listing[dbInstance]{
	// 官方 Terraform provider 对这个接口按 statusCode 0 判成功，其它产品的约定是 800，两个都认。状态码严格解码，
	// 不是整数的（如 "FAILED"）不会被当成 0。
	api: api{
		product: rds, method: http.MethodPost, path: "/RDS2/v1/open-api/instance/instance-list",
		pageKey: "pageNow", regionHeader: true, success: []int{0, statusOK},
	},
	size:    100,
	listKey: "list", totalKey: "total", pagesKey: "pages",
	id: func(in *dbInstance) string { return in.ID },
	convert: func(in *dbInstance, region string) *biz.Resource {
		a := attrs.Map{"provider": cmdbcontract.ProviderCtyun, "instance_id": in.ID, "db_type": "mysql", "region": region}
		// 版本字段的长度上限是 32，超出的不是版本号，不写。
		if v := firstNonEmpty(in.Version, in.DBVersion); len(v) <= 32 {
			a.Str("engine_version", v)
		}
		if in.RunningStatus != nil {
			a.Str("run_state", dbRunState(int(*in.RunningStatus)))
		}
		if in.Type != nil {
			a.Str("arch_type", archType(int(*in.Type)))
		}
		a.Str("instance_type", in.MachineSpec)
		a.Int("storage_gb", int(in.DiskSize))
		a.Str("storage_type", in.DiskType)
		a.Str("endpoint", in.VIP)
		if p := attrs.Atoi(string(in.WritePort)); p <= 65535 {
			a.Int("port", p)
		}
		a.Str("vpc_id", in.VpcID)
		if in.BillType != nil {
			a.Str("charge_type", dbChargeType(int(*in.BillType)))
		}
		epochTime(a, "created_at", in.CreateTime)
		epochTime(a, "expire_at", in.ExpireTime)
		return &biz.Resource{
			ModelCode: cmdbcontract.ModelCloudDatabase, ExternalID: in.ID, Name: firstNonEmpty(in.Name, in.ID), Attrs: a,
			Relations: boundTo(cmdbcontract.RelationVPCHasDatabase, cmdbcontract.ModelCloudVPC, in.VpcID),
		}
	},
}

// archType 实例类型编号 → 模型的部署架构枚举；不认识的不写。
func archType(prodType int) string {
	switch prodType {
	case 0:
		return "standalone"
	case 1, 2:
		return "ha"
	case 4:
		return "readonly"
	default:
		return ""
	}
}

// dbChargeType 计费模式编号 → 模型枚举：按月、按年是包周期，按需是按量；按天、按流量对不上，不写。
func dbChargeType(billType int) string {
	switch billType {
	case 0, 2:
		return "prepaid"
	case 4:
		return "postpaid"
	default:
		return ""
	}
}

// dbRunStates 运行状态编号 → 官方文档里的说明。接口只给编号，直接写编号看不懂。
var dbRunStates = map[int]string{
	0: "正常", 1: "重启中", 2: "备份中", 3: "恢复中", 4: "修改参数中", 5: "应用参数组中", 6: "扩容预处理中",
	7: "扩容预处理完成", 8: "修改端口中", 9: "迁移中", 10: "重置密码中", 11: "修改数据复制方式中", 12: "缩容预处理中",
	13: "缩容预处理完成", 15: "内核小版本升级", 17: "迁移可用区中", 18: "修改备份配置中", 20: "停止中", 21: "已停止",
	22: "启动中", 26: "白名单配置中",
}

// dbRunState 运行状态编号 → 说明；文档里没有的编号原样写出。
func dbRunState(code int) string {
	if s, ok := dbRunStates[code]; ok {
		return s
	}
	return strconv.Itoa(code)
}

// 云硬盘：EBS GET /v4/ebs/list-ebs（每页上限 300；接口不返回付费方式）。
type disk struct {
	ID     string    `json:"diskID"`
	Name   string    `json:"diskName"`
	Size   attrs.Int `json:"diskSize"`
	Type   string    `json:"diskType"` // SATA / SAS / SSD / FAST-SSD / XSSD-*
	Status string    `json:"diskStatus"`
	// IsSystemVolume 只有系统盘才返回这个字段。
	IsSystemVolume attrs.Bool  `json:"isSystemVolume"`
	IsEncrypt      *attrs.Bool `json:"isEncrypt"`
	InstanceID     string      `json:"instanceID"`
	Attachments    []struct {
		InstanceID string `json:"instanceID"`
		Device     string `json:"device"`
	} `json:"attachments"`
	AzName          string    `json:"azName"`
	ProvisionedIOPS attrs.Int `json:"provisionedIops"`
	CreateTime      attrs.Int `json:"createTime"`
	ExpireTime      attrs.Int `json:"expireTime"`
}

var diskListing = listing[disk]{
	api:     api{product: ebs, method: http.MethodGet, path: "/v4/ebs/list-ebs", pageKey: "pageNo"},
	size:    100,
	listKey: "diskList", totalKey: "totalCount", pagesKey: "totalPage",
	id: func(in *disk) string { return in.ID },
	convert: func(in *disk, region string) *biz.Resource {
		a := attrs.Map{"provider": cmdbcontract.ProviderCtyun, "instance_id": in.ID, "region": region, "disk_type": "data"}
		if in.IsSystemVolume {
			a["disk_type"] = "system"
		}
		a.Str("zone", in.AzName)
		a.Str("category", in.Type)
		a.Int("size_gb", int(in.Size))
		a.Str("run_state", in.Status)
		attached, device := in.InstanceID, ""
		if len(in.Attachments) > 0 {
			attached, device = firstNonEmpty(attached, in.Attachments[0].InstanceID), in.Attachments[0].Device
		}
		a.Str("attached_instance_id", attached)
		a.Str("device", device)
		a.Int("iops", int(in.ProvisionedIOPS))
		if in.IsEncrypt != nil {
			a["encrypted"] = bool(*in.IsEncrypt)
		}
		epochTime(a, "created_at", in.CreateTime)
		epochTime(a, "expire_at", in.ExpireTime)
		return &biz.Resource{
			ModelCode: cmdbcontract.ModelCloudDisk, ExternalID: in.ID, Name: firstNonEmpty(in.Name, in.ID), Attrs: a,
			Relations: boundTo(cmdbcontract.RelationHostAttachesDisk, cmdbcontract.ModelCloudHost, attached),
		}
	},
}

// 专有网络：VPC GET /v4/vpc/new-list（接口不返回状态、创建时间与是否默认网络）。
type vpcItem struct {
	ID        string   `json:"vpcID"`
	Name      string   `json:"name"`
	CIDR      string   `json:"CIDR"`
	IPv6CIDRs []string `json:"ipv6CIDRS"`
}

var vpcListing = listing[vpcItem]{
	api:     api{product: vpc, method: http.MethodGet, path: "/v4/vpc/new-list", pageKey: "pageNo"},
	size:    vpcPageSize,
	listKey: "vpcs", totalKey: "totalCount", pagesKey: "totalPage",
	id: func(in *vpcItem) string { return in.ID },
	convert: func(in *vpcItem, region string) *biz.Resource {
		a := attrs.Map{"provider": cmdbcontract.ProviderCtyun, "instance_id": in.ID, "region": region}
		a.Str("cidr", in.CIDR)
		a.Str("ipv6_cidr", firstNonEmpty(in.IPv6CIDRs...))
		return &biz.Resource{ModelCode: cmdbcontract.ModelCloudVPC, ExternalID: in.ID, Name: firstNonEmpty(in.Name, in.ID), Attrs: a}
	},
}

// 子网：VPC GET /v4/vpc/new-list-subnet（接口不返回创建时间与是否默认子网）。
type subnet struct {
	ID           string     `json:"subnetID"`
	Name         string     `json:"name"`
	VpcID        string     `json:"vpcID"`
	Zones        []string   `json:"availabilityZones"`
	CIDR         string     `json:"CIDR"`
	IPv6CIDR     string     `json:"ipv6CIDR"`
	AvailableIPs *attrs.Int `json:"availableIPCount"`
}

var subnetListing = listing[subnet]{
	api:     api{product: vpc, method: http.MethodGet, path: "/v4/vpc/new-list-subnet", pageKey: "pageNo"},
	size:    vpcPageSize,
	listKey: "subnets", totalKey: "totalCount", pagesKey: "totalPage",
	id: func(in *subnet) string { return in.ID },
	convert: func(in *subnet, region string) *biz.Resource {
		a := attrs.Map{"provider": cmdbcontract.ProviderCtyun, "instance_id": in.ID, "region": region}
		// 可用区字段的长度上限是 64：跨多个可用区的子网拼起来放不下时只写第一个。
		if zones := strings.Join(in.Zones, ","); len(zones) <= 64 {
			a.Str("zone", zones)
		} else {
			a.Str("zone", in.Zones[0])
		}
		a.Str("vpc_id", in.VpcID)
		a.Str("cidr", in.CIDR)
		a.Str("ipv6_cidr", in.IPv6CIDR)
		// 可用 IP 数 0 有含义（子网用满了），给出了就写。
		if in.AvailableIPs != nil {
			a["available_ips"] = max(int(*in.AvailableIPs), 0)
		}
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

// 弹性公网 IP：VPC POST /v4/eip/new-list（接口不返回流量计费方式）。
type eipItem struct {
	ID        string    `json:"ID"`
	Name      string    `json:"name"`
	Address   string    `json:"eipAddress"`
	Status    string    `json:"status"`
	Bandwidth attrs.Int `json:"bandwidth"`
	LineType  string    `json:"lineType"`
	// AssociationType 绑定的实例类型：LOADBALANCER / INSTANCE / PORTFORWARDING / VIP / PHYSICALINSTANCE。
	AssociationType string `json:"associationType"`
	AssociationID   string `json:"associationID"`
	// BillingMethod 计费类型：periodic 包周期、on_demand 按需。
	BillingMethod string `json:"billingMethod"`
	CreatedAt     string `json:"createdAt"`
	ExpiredAt     string `json:"expiredAt"`
}

var eipListing = listing[eipItem]{
	api:     api{product: vpc, method: http.MethodPost, path: "/v4/eip/new-list", pageKey: "pageNo"},
	size:    vpcPageSize,
	listKey: "eips", totalKey: "totalCount", pagesKey: "totalPage",
	id: func(in *eipItem) string { return in.ID },
	convert: func(in *eipItem, region string) *biz.Resource {
		a := attrs.Map{"provider": cmdbcontract.ProviderCtyun, "instance_id": in.ID, "region": region}
		a.Str("ip_address", ipv4OrEmpty(in.Address))
		a.Int("bandwidth_mbps", int(in.Bandwidth))
		a.Str("isp", in.LineType)
		a.Str("bound_instance_type", in.AssociationType)
		a.Str("bound_instance_id", in.AssociationID)
		a.Str("run_state", in.Status)
		switch strings.ToLower(in.BillingMethod) {
		case "periodic":
			a["charge_type"] = "prepaid"
		case "on_demand":
			a["charge_type"] = "postpaid"
		}
		a.Time("created_at", in.CreatedAt, time.UTC, timeLayouts...)
		a.Time("expire_at", in.ExpiredAt, time.UTC, timeLayouts...)
		res := &biz.Resource{ModelCode: cmdbcontract.ModelCloudEIP, ExternalID: in.ID, Name: firstNonEmpty(in.Name, in.Address, in.ID), Attrs: a}
		if strings.EqualFold(in.AssociationType, "INSTANCE") {
			res.Relations = boundTo(cmdbcontract.RelationHostBindsEIP, cmdbcontract.ModelCloudHost, in.AssociationID)
		}
		return res
	},
}

// 安全组：VPC GET /v4/vpc/new-query-security-groups。列表里带着规则，只记条数。
type securityGroup struct {
	ID           string             `json:"id"`
	Name         string             `json:"securityGroupName"`
	VpcID        string             `json:"vpcID"`
	Rules        *[]json.RawMessage `json:"securityGroupRuleList"`
	CreationTime string             `json:"creationTime"`
}

var securityGroupListing = listing[securityGroup]{
	api:     api{product: vpc, method: http.MethodGet, path: "/v4/vpc/new-query-security-groups", pageKey: "pageNo"},
	size:    vpcPageSize,
	listKey: "securityGroups", totalKey: "totalCount", pagesKey: "totalPage",
	id: func(in *securityGroup) string { return in.ID },
	convert: func(in *securityGroup, region string) *biz.Resource {
		a := attrs.Map{"provider": cmdbcontract.ProviderCtyun, "instance_id": in.ID, "region": region}
		a.Str("vpc_id", in.VpcID)
		// 规则数 0 有含义，给出了规则列表就写；没给的不写。
		if in.Rules != nil {
			a["rule_count"] = len(*in.Rules)
		}
		a.Time("created_at", in.CreationTime, time.UTC, timeLayouts...)
		return &biz.Resource{ModelCode: cmdbcontract.ModelCloudSecurityGroup, ExternalID: in.ID, Name: firstNonEmpty(in.Name, in.ID), Attrs: a}
	},
}
