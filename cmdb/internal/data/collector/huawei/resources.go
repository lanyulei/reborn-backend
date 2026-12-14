package huawei

import (
	"context"
	"encoding/json"
	"net/url"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/lanyulei/reborn/backend/cmdb/internal/biz"
	"github.com/lanyulei/reborn/backend/cmdb/internal/data/collector/attrs"
	"github.com/lanyulei/reborn/backend/kit/cmdbcontract"
)

// listers 资源类型 → 拉取一个地域里这类资源并写入 sink 的函数（返回条数）。键集须与
// cmdbcontract.ProviderModels(huawei) 一致（TestListersCoverProviderModels 守着）。
var listers = map[string]func(ctx context.Context, s *session, region string, sink biz.Sink) (int, error){
	cmdbcontract.ModelCloudHost: func(ctx context.Context, s *session, region string, sink biz.Sink) (int, error) {
		l := hostListing
		// 同一个采集源也采集安全组时，云主机声明自己关联的安全组（关系 security_group_applies）。
		if slices.Contains(s.cfg.ResourceList(), cmdbcontract.ModelCloudSecurityGroup) {
			l.convert = func(in *server, region string) *biz.Resource {
				res := toHost(in, region)
				res.Relations = append(res.Relations, securityGroupRelations(in.SecurityGroups)...)
				return res
			}
		}
		return run(ctx, s, l, region, sink)
	},
	cmdbcontract.ModelCloudDatabase: func(ctx context.Context, s *session, region string, sink biz.Sink) (int, error) {
		return run(ctx, s, databaseListing, region, sink)
	},
	cmdbcontract.ModelCloudDisk: func(ctx context.Context, s *session, region string, sink biz.Sink) (int, error) {
		return run(ctx, s, diskListing, region, sink)
	},
	cmdbcontract.ModelCloudVPC: func(ctx context.Context, s *session, region string, sink biz.Sink) (int, error) {
		return run(ctx, s, vpcListing, region, sink)
	},
	cmdbcontract.ModelCloudSubnet: func(ctx context.Context, s *session, region string, sink biz.Sink) (int, error) {
		return run(ctx, s, subnetListing, region, sink)
	},
	cmdbcontract.ModelCloudEIP: func(ctx context.Context, s *session, region string, sink biz.Sink) (int, error) {
		return run(ctx, s, eipListing, region, sink)
	},
	cmdbcontract.ModelCloudSecurityGroup: func(ctx context.Context, s *session, region string, sink biz.Sink) (int, error) {
		return run(ctx, s, securityGroupListing, region, sink)
	},
}

// timeLayouts 华为云各接口的时间写法：都是 UTC 或自带偏移——ECS 带 Z，RDS 带 +0800 这样的偏移，
// VPC / EVS 不带时区（EVS 还带微秒，解析时小数秒自动接受）。
var timeLayouts = []string{time.RFC3339, "2006-01-02T15:04:05Z0700", "2006-01-02T15:04:05", "2006-01-02 15:04:05"}

// 各类资源的响应结构只声明用到的字段；数值与布尔一律宽松解码（attrs.Int / attrs.Bool / attrs.String）：
// 同一个字段有的接口给数字、有的给字符串，一个次要字段的类型出入不该让整次采集失败。
// 资源的 region 一律写配置里的地域：按地域的空集保护拿它做比较。

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if v != "" {
			return v
		}
	}
	return ""
}

// 云主机：ECS 查询云服务器详情列表。marker 是上一页最后一台的 ID，响应里的 count 是总数。
type server struct {
	ID       string `json:"id"`
	Name     string `json:"name"`
	Status   string `json:"status"`
	Created  string `json:"created"`
	Zone     string `json:"OS-EXT-AZ:availability_zone"`
	Hostname string `json:"OS-EXT-SRV-ATTR:hostname"`
	Flavor   struct {
		ID    string    `json:"id"`
		Vcpus attrs.Int `json:"vcpus"`
		RAM   attrs.Int `json:"ram"` // MB
	} `json:"flavor"`
	// Addresses 专有网络 ID → 该网络里的地址。
	Addresses map[string][]serverAddress `json:"addresses"`
	// Metadata 系统写入的元数据：image_name、os_type、vpc_id、charging_mode 等。
	Metadata       map[string]attrs.String `json:"metadata"`
	SecurityGroups []serverSecurityGroup   `json:"security_groups"`
}

type serverAddress struct {
	Version attrs.String `json:"version"` // 4 / 6
	Addr    string       `json:"addr"`
	Type    string       `json:"OS-EXT-IPS:type"` // fixed 私有地址 / floating 弹性公网 IP
	Primary attrs.Bool   `json:"primary"`
}

type serverSecurityGroup struct {
	ID string `json:"id"`
}

var hostListing = listing[server]{
	product: ecs, path: "/v1/%s/cloudservers/detail", paging: pageByMarkerTotal,
	query: url.Values{"enterprise_project_id": {allGrantedEPs}},
	items: func(raw []byte) (page[server], error) {
		var out struct {
			Count   *int      `json:"count"`
			Servers *[]server `json:"servers"`
		}
		if err := json.Unmarshal(raw, &out); err != nil {
			return page[server]{}, err
		}
		return newPage(out.Servers, out.Count, "", serverID), nil
	},
	id:      serverID,
	convert: toHost,
}

func toHost(in *server, region string) *biz.Resource {
	a := attrs.Map{"provider": cmdbcontract.ProviderHuawei, "instance_id": in.ID, "region": region}
	a.Str("zone", in.Zone)
	a.Str("hostname", in.Hostname)
	a.Str("instance_type", in.Flavor.ID)
	a.Int("cpu_cores", int(in.Flavor.Vcpus))
	a.Int("memory_gb", int(in.Flavor.RAM)/1024)
	a.Str("os", firstNonEmpty(string(in.Metadata["image_name"]), string(in.Metadata["os_type"])))
	a.Str("power_state", in.Status)
	a.Str("private_ip", serverIP(in.Addresses, "fixed"))
	a.Str("public_ip", serverIP(in.Addresses, "floating"))
	a.Str("vpc_id", string(in.Metadata["vpc_id"]))
	// charging_mode：0 按需、1 包年包月、2 竞价。
	switch in.Metadata["charging_mode"] {
	case "0":
		a["charge_type"] = "postpaid"
	case "1":
		a["charge_type"] = "prepaid"
	case "2":
		a["charge_type"] = "spot"
	}
	a.Time("created_at", in.Created, time.UTC, timeLayouts...)
	return &biz.Resource{ModelCode: cmdbcontract.ModelCloudHost, ExternalID: in.ID, Name: firstNonEmpty(in.Name, in.ID), Attrs: a}
}

// serverIP 云主机的一个 IPv4 地址：kind 是 fixed（私有）或 floating（弹性公网 IP）。主网卡上的优先；
// 有多个网络时按网络 ID 排序后取，保证每次采集给出同一个地址。
func serverIP(addresses map[string][]serverAddress, kind string) string {
	networks := make([]string, 0, len(addresses))
	for id := range addresses {
		networks = append(networks, id)
	}
	sort.Strings(networks)
	first := ""
	for _, id := range networks {
		for _, addr := range addresses[id] {
			if addr.Type != kind || addr.Version != "4" || addr.Addr == "" {
				continue
			}
			if addr.Primary {
				return addr.Addr
			}
			if first == "" {
				first = addr.Addr
			}
		}
	}
	return first
}

// 云数据库：RDS 查询数据库实例列表（MySQL / PostgreSQL / SQL Server / MariaDB 共用）。offset 是跳过的条数。
type dbInstance struct {
	ID     string `json:"id"`
	Name   string `json:"name"`
	Status string `json:"status"`
	// Type 实例类型：Single 单机 / Ha 主备 / Replica 只读。
	Type      string `json:"type"`
	Datastore struct {
		Type    string       `json:"type"`
		Version attrs.String `json:"version"`
	} `json:"datastore"`
	FlavorRef string    `json:"flavor_ref"`
	CPU       attrs.Int `json:"cpu"`
	MemGB     attrs.Int `json:"mem"`
	Volume    struct {
		Type string    `json:"type"`
		Size attrs.Int `json:"size"`
	} `json:"volume"`
	Port            attrs.Int `json:"port"`
	PrivateIPs      []string  `json:"private_ips"`
	PrivateDNSNames []string  `json:"private_dns_names"`
	PublicIPs       []string  `json:"public_ips"`
	PublicDNSNames  []string  `json:"public_dns_names"`
	Nodes           []struct {
		Role string `json:"role"` // master / slave / readreplica
		Zone string `json:"availability_zone"`
	} `json:"nodes"`
	BackupStrategy *struct {
		KeepDays attrs.Int `json:"keep_days"`
	} `json:"backup_strategy"`
	VpcID      string `json:"vpc_id"`
	SubnetID   string `json:"subnet_id"`
	ChargeInfo struct {
		ChargeMode string `json:"charge_mode"` // prePaid / postPaid
	} `json:"charge_info"`
	Created        string `json:"created"`
	ExpirationTime string `json:"expiration_time"`
}

var databaseListing = listing[dbInstance]{
	product: rds, path: "/v3/%s/instances", paging: pageByOffsetTotal,
	items: func(raw []byte) (page[dbInstance], error) {
		var out struct {
			Total     *int          `json:"total_count"`
			Instances *[]dbInstance `json:"instances"`
		}
		if err := json.Unmarshal(raw, &out); err != nil {
			return page[dbInstance]{}, err
		}
		return newPage(out.Instances, out.Total, "", dbInstanceID), nil
	},
	id: dbInstanceID,
	convert: func(in *dbInstance, region string) *biz.Resource {
		a := attrs.Map{"provider": cmdbcontract.ProviderHuawei, "instance_id": in.ID, "region": region, "db_type": dbType(in.Datastore.Type)}
		// 可用区取主节点的；没有标出主节点时取第一个节点的。
		zone := ""
		for _, n := range in.Nodes {
			if zone == "" || n.Role == "master" {
				zone = n.Zone
			}
			if n.Role == "master" {
				break
			}
		}
		a.Str("zone", zone)
		a.Str("engine_version", string(in.Datastore.Version))
		a.Str("run_state", in.Status)
		a.Str("arch_type", archType(in.Type))
		a.Str("instance_type", in.FlavorRef)
		a.Int("cpu_cores", int(in.CPU))
		a.Int("memory_gb", int(in.MemGB))
		a.Int("storage_gb", int(in.Volume.Size))
		a.Str("storage_type", in.Volume.Type)
		// 连接地址优先用域名（主备切换后不变），没有域名时用 IP。
		a.Str("endpoint", firstNonEmpty(firstNonEmpty(in.PrivateDNSNames...), firstNonEmpty(in.PrivateIPs...)))
		a.Str("public_endpoint", firstNonEmpty(firstNonEmpty(in.PublicDNSNames...), firstNonEmpty(in.PublicIPs...)))
		a.Int("port", int(in.Port))
		a.Str("vpc_id", in.VpcID)
		a.Str("subnet_id", in.SubnetID)
		// 保留天数 0 有含义（自动备份关闭），给出了就写。
		if in.BackupStrategy != nil {
			a["backup_retention_days"] = max(int(in.BackupStrategy.KeepDays), 0)
		}
		a.Str("charge_type", chargeType(in.ChargeInfo.ChargeMode))
		a.Time("created_at", in.Created, time.UTC, timeLayouts...)
		a.Time("expire_at", in.ExpirationTime, time.UTC, timeLayouts...)
		return &biz.Resource{
			ModelCode: cmdbcontract.ModelCloudDatabase, ExternalID: in.ID, Name: firstNonEmpty(in.Name, in.ID), Attrs: a,
			Relations: boundTo(cmdbcontract.RelationVPCHasDatabase, cmdbcontract.ModelCloudVPC, in.VpcID),
		}
	},
}

// dbType RDS 的引擎名（MySQL / PostgreSQL / SQLServer / MariaDB，不区分大小写）→ 模型的数据库类型枚举；不认识的归 other。
func dbType(engine string) string {
	switch e := strings.ToLower(engine); e {
	case "mysql", "postgresql", "sqlserver", "mariadb":
		return e
	default:
		return "other"
	}
}

// archType 实例类型 → 模型的部署架构枚举；判断不了的不写。
func archType(kind string) string {
	switch strings.ToLower(kind) {
	case "single":
		return "standalone"
	case "ha":
		return "ha"
	case "replica":
		return "readonly"
	default:
		return ""
	}
}

// chargeType 计费模式（prePaid / postPaid）→ 模型枚举；其余不写。
func chargeType(v string) string {
	switch strings.ToLower(v) {
	case "prepaid":
		return "prepaid"
	case "postpaid":
		return "postpaid"
	default:
		return ""
	}
}

// 云硬盘：EVS 查询所有云硬盘详情。marker 是上一页最后一块的 ID，响应里的 count 是总数。
type volume struct {
	ID          string       `json:"id"`
	Name        string       `json:"name"`
	Status      string       `json:"status"`
	Zone        string       `json:"availability_zone"`
	VolumeType  string       `json:"volume_type"`
	Size        attrs.Int    `json:"size"`
	Bootable    attrs.String `json:"bootable"` // "true" 启动盘（系统盘）/ "false"
	CreatedAt   string       `json:"created_at"`
	Attachments []struct {
		ServerID string `json:"server_id"`
		Device   string `json:"device"`
	} `json:"attachments"`
	// Metadata：__system__encrypted 为 1 表示加密；orderID 有值表示包年包月，否则按需。
	Metadata map[string]attrs.String `json:"metadata"`
	IOPS     *struct {
		Total attrs.Int `json:"total_val"`
	} `json:"iops"`
}

var diskListing = listing[volume]{
	product: evs, path: "/v2/%s/cloudvolumes/detail", paging: pageByMarkerTotal,
	query: url.Values{"enterprise_project_id": {allGrantedEPs}},
	items: func(raw []byte) (page[volume], error) {
		var out struct {
			Count   *int      `json:"count"`
			Volumes *[]volume `json:"volumes"`
		}
		if err := json.Unmarshal(raw, &out); err != nil {
			return page[volume]{}, err
		}
		return newPage(out.Volumes, out.Count, "", volumeID), nil
	},
	id: volumeID,
	convert: func(in *volume, region string) *biz.Resource {
		a := attrs.Map{
			"provider": cmdbcontract.ProviderHuawei, "instance_id": in.ID, "region": region,
			"encrypted": in.Metadata["__system__encrypted"] == "1",
		}
		a.Str("zone", in.Zone)
		switch strings.ToLower(string(in.Bootable)) {
		case "true":
			a["disk_type"] = "system"
		case "false":
			a["disk_type"] = "data"
		}
		a.Str("category", in.VolumeType)
		a.Int("size_gb", int(in.Size))
		a.Str("run_state", in.Status)
		// 共享盘可以挂到多台云主机，模型里只有一个位置：取第一条挂载。
		var attached string
		if len(in.Attachments) > 0 {
			attached = in.Attachments[0].ServerID
			a.Str("attached_instance_id", attached)
			a.Str("device", in.Attachments[0].Device)
		}
		if in.IOPS != nil {
			a.Int("iops", int(in.IOPS.Total))
		}
		if in.Metadata["orderID"] != "" {
			a["charge_type"] = "prepaid"
		} else {
			a["charge_type"] = "postpaid"
		}
		a.Time("created_at", in.CreatedAt, time.UTC, timeLayouts...)
		return &biz.Resource{
			ModelCode: cmdbcontract.ModelCloudDisk, ExternalID: in.ID, Name: firstNonEmpty(in.Name, in.ID), Attrs: a,
			Relations: boundTo(cmdbcontract.RelationHostAttachesDisk, cmdbcontract.ModelCloudHost, attached),
		}
	},
}

// 专有网络：VPC 查询 VPC 列表（华为云叫虚拟私有云）。接口不返回是否默认网络，不写 is_default。
type vpcItem struct {
	ID        string `json:"id"`
	Name      string `json:"name"`
	CIDR      string `json:"cidr"`
	Status    string `json:"status"`
	CreatedAt string `json:"created_at"`
}

var vpcListing = listing[vpcItem]{
	product: vpc, path: "/v1/%s/vpcs", paging: pageByMarker,
	query: url.Values{"enterprise_project_id": {allGrantedEPs}},
	items: func(raw []byte) (page[vpcItem], error) {
		var out struct {
			Vpcs *[]vpcItem `json:"vpcs"`
		}
		if err := json.Unmarshal(raw, &out); err != nil {
			return page[vpcItem]{}, err
		}
		return newPage(out.Vpcs, nil, "", vpcItemID), nil
	},
	id: vpcItemID,
	convert: func(in *vpcItem, region string) *biz.Resource {
		a := attrs.Map{"provider": cmdbcontract.ProviderHuawei, "instance_id": in.ID, "region": region}
		a.Str("cidr", in.CIDR)
		a.Str("run_state", in.Status)
		a.Time("created_at", in.CreatedAt, time.UTC, timeLayouts...)
		return &biz.Resource{ModelCode: cmdbcontract.ModelCloudVPC, ExternalID: in.ID, Name: firstNonEmpty(in.Name, in.ID), Attrs: a}
	},
}

// 子网：VPC 查询子网列表。接口不返回是否默认子网，不写 is_default。
type subnet struct {
	ID           string     `json:"id"`
	Name         string     `json:"name"`
	VpcID        string     `json:"vpc_id"`
	CIDR         string     `json:"cidr"`
	CIDRv6       string     `json:"cidr_v6"`
	Zone         string     `json:"availability_zone"`
	AvailableIPs *attrs.Int `json:"available_ip_address_count"`
	CreatedAt    string     `json:"created_at"`
}

var subnetListing = listing[subnet]{
	product: vpc, path: "/v1/%s/subnets", paging: pageByMarker,
	items: func(raw []byte) (page[subnet], error) {
		var out struct {
			Subnets *[]subnet `json:"subnets"`
		}
		if err := json.Unmarshal(raw, &out); err != nil {
			return page[subnet]{}, err
		}
		return newPage(out.Subnets, nil, "", subnetID), nil
	},
	id: subnetID,
	convert: func(in *subnet, region string) *biz.Resource {
		a := attrs.Map{"provider": cmdbcontract.ProviderHuawei, "instance_id": in.ID, "region": region}
		a.Str("zone", in.Zone)
		a.Str("vpc_id", in.VpcID)
		a.Str("cidr", in.CIDR)
		a.Str("ipv6_cidr", in.CIDRv6)
		// 可用 IP 数 0 有含义（地址用尽），给出了就写；没给的不写。
		if in.AvailableIPs != nil {
			a["available_ips"] = max(int(*in.AvailableIPs), 0)
		}
		a.Time("created_at", in.CreatedAt, time.UTC, timeLayouts...)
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
func securityGroupRelations(groups []serverSecurityGroup) []cmdbcontract.StagingRelation {
	out := make([]cmdbcontract.StagingRelation, 0, len(groups))
	for _, g := range groups {
		if g.ID != "" {
			out = append(out, cmdbcontract.StagingRelation{
				Type: cmdbcontract.RelationSecurityGroupApplies, Direction: cmdbcontract.DirectionIncoming,
				PeerModel: cmdbcontract.ModelCloudSecurityGroup, PeerExternalID: g.ID,
			})
		}
	}
	return out
}

// boundTo 当前资源作为 dst 端、对端作为 src 端的一条关系声明（弹性公网 IP → 云主机 host_binds_eip、云硬盘 → 云主机
// host_attaches_disk、云数据库 → 专有网络 vpc_has_database）。同一个采集源也采集了对端那类资源时才会生效，对端不存在的
// 声明在对账时自然落空。云主机 → 子网 subnet_has_host 这里没有：ECS 云服务器详情不给子网 ID。
func boundTo(relation, peerModel, peerID string) []cmdbcontract.StagingRelation {
	if peerID == "" {
		return nil
	}
	return []cmdbcontract.StagingRelation{{Type: relation, Direction: cmdbcontract.DirectionIncoming, PeerModel: peerModel, PeerExternalID: peerID}}
}

// 弹性公网 IP：EIP 全量查询弹性公网 IP 列表（v3；v2 的列表不给出绑定到的设备）。
type publicIP struct {
	ID       string `json:"id"`
	Alias    string `json:"alias"`
	Address  string `json:"public_ip_address"`
	Status   string `json:"status"`
	PoolName string `json:"publicip_pool_name"` // 线路类型，如 5_bgp / 5_sbgp
	// AssociateType 绑定的实例类型：PORT（网卡）/ NATGW / ELB / ELBV1 / VPN；AssociateID 是对应的实例 ID（PORT 时是端口 ID）。
	AssociateType string `json:"associate_instance_type"`
	AssociateID   string `json:"associate_instance_id"`
	// BillingInfo 订单信息：包年包月才有，按需为空。
	BillingInfo string `json:"billing_info"`
	CreatedAt   string `json:"created_at"`
	Vnic        *struct {
		// DeviceID 端口所属的设备：绑在云主机网卡上时是云主机 ID。
		DeviceID string `json:"device_id"`
	} `json:"vnic"`
	Bandwidth *struct {
		Size       attrs.Int `json:"size"`
		ChargeMode string    `json:"charge_mode"` // bandwidth / traffic / 95peak_plus
	} `json:"bandwidth"`
}

var eipListing = listing[publicIP]{
	product: vpc, path: "/v3/%s/eip/publicips", paging: pageByMarker,
	items: func(raw []byte) (page[publicIP], error) {
		// next_marker、条数是翻页的控制字段，严格解码：类型不对就报错。
		var out struct {
			Publicips *[]publicIP `json:"publicips"`
			Total     *int        `json:"total_count"`
			PageInfo  *struct {
				NextMarker   string `json:"next_marker"`
				CurrentCount *int   `json:"current_count"`
			} `json:"page_info"`
		}
		if err := json.Unmarshal(raw, &out); err != nil {
			return page[publicIP]{}, err
		}
		next := ""
		if out.PageInfo != nil {
			next = out.PageInfo.NextMarker
		}
		// 响应给了下一页的 marker 就用它；没给时用最后一条的 ID 再翻一页确认（空页才算结束）。
		pg := newPage(out.Publicips, out.Total, next, publicIPID)
		// 翻过最后一页时响应可能不带 publicips：page_info 还在、且没说这一页有条目，才算正常的空页。
		pg.envelope = out.PageInfo != nil && (out.PageInfo.CurrentCount == nil || *out.PageInfo.CurrentCount == 0)
		return pg, nil
	},
	id: publicIPID,
	convert: func(in *publicIP, region string) *biz.Resource {
		a := attrs.Map{"provider": cmdbcontract.ProviderHuawei, "instance_id": in.ID, "region": region}
		a.Str("ip_address", in.Address)
		if in.Bandwidth != nil {
			a.Int("bandwidth_mbps", int(in.Bandwidth.Size))
			switch in.Bandwidth.ChargeMode {
			case "bandwidth", "traffic":
				a["internet_charge_type"] = in.Bandwidth.ChargeMode
			case "":
			default:
				a["internet_charge_type"] = "other"
			}
		}
		a.Str("isp", in.PoolName)
		a.Str("bound_instance_type", in.AssociateType)
		a.Str("bound_instance_id", in.AssociateID)
		a.Str("run_state", in.Status)
		if in.BillingInfo != "" {
			a["charge_type"] = "prepaid"
		} else {
			a["charge_type"] = "postpaid"
		}
		a.Time("created_at", in.CreatedAt, time.UTC, timeLayouts...)
		res := &biz.Resource{ModelCode: cmdbcontract.ModelCloudEIP, ExternalID: in.ID, Name: firstNonEmpty(in.Alias, in.Address, in.ID), Attrs: a}
		// 绑在网卡上的才可能属于云主机：端口所属的设备 ID 就是云主机 ID。设备不是本采集源写入的云主机时
		// （别的产品的网卡），声明在对账时自然落空。
		if in.AssociateType == "PORT" && in.Vnic != nil {
			res.Relations = boundTo(cmdbcontract.RelationHostBindsEIP, cmdbcontract.ModelCloudHost, in.Vnic.DeviceID)
		}
		return res
	},
}

// 安全组：VPC 查询安全组列表（v1：响应里带规则，可以数出规则数；没有创建时间）。
type securityGroup struct {
	ID    string `json:"id"`
	Name  string `json:"name"`
	VpcID string `json:"vpc_id"`
	// Rules 只用来数条数。
	Rules *[]struct{} `json:"security_group_rules"`
}

var securityGroupListing = listing[securityGroup]{
	product: vpc, path: "/v1/%s/security-groups", paging: pageByMarker, size: securityGroupPageSize,
	query: url.Values{"enterprise_project_id": {allGrantedEPs}},
	items: func(raw []byte) (page[securityGroup], error) {
		var out struct {
			Groups *[]securityGroup `json:"security_groups"`
		}
		if err := json.Unmarshal(raw, &out); err != nil {
			return page[securityGroup]{}, err
		}
		return newPage(out.Groups, nil, "", securityGroupID), nil
	},
	id: securityGroupID,
	convert: func(in *securityGroup, region string) *biz.Resource {
		a := attrs.Map{"provider": cmdbcontract.ProviderHuawei, "instance_id": in.ID, "region": region}
		a.Str("vpc_id", in.VpcID)
		// 规则数 0 有含义，给出了就写；没给的不写。
		if in.Rules != nil {
			a["rule_count"] = len(*in.Rules)
		}
		return &biz.Resource{ModelCode: cmdbcontract.ModelCloudSecurityGroup, ExternalID: in.ID, Name: firstNonEmpty(in.Name, in.ID), Attrs: a}
	},
}

func serverID(v *server) string { return v.ID }

func dbInstanceID(v *dbInstance) string { return v.ID }

func volumeID(v *volume) string { return v.ID }

func vpcItemID(v *vpcItem) string { return v.ID }

func subnetID(v *subnet) string { return v.ID }

func publicIPID(v *publicIP) string { return v.ID }

func securityGroupID(v *securityGroup) string { return v.ID }
