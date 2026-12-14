package ecloud

import (
	"context"
	"encoding/json"
	"net/http"
	"net/netip"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/lanyulei/reborn/backend/cmdb/internal/biz"
	"github.com/lanyulei/reborn/backend/cmdb/internal/data/collector/attrs"
	"github.com/lanyulei/reborn/backend/kit/cmdbcontract"
)

// lister 拉取一个资源池里某类资源并写入 sink 的函数（返回条数）。
type lister func(ctx context.Context, c *Collector, cfg *cmdbcontract.CloudConfig, region, secret string, sink biz.Sink) (int, error)

// listers 资源类型 → lister。键集须与 cmdbcontract.ProviderModels(ecloud) 一致（TestListersCoverProviderModels 守着）。
var listers = map[string]lister{
	cmdbcontract.ModelCloudHost: func(ctx context.Context, c *Collector, cfg *cmdbcontract.CloudConfig, region, secret string, sink biz.Sink) (int, error) {
		l := hostListing
		// 同一个采集源也采集安全组时，云主机声明自己关联的安全组（关系 security_group_applies）。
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

// timeLayouts 移动云各接口的时间写法：文档示例都是不带时区的「yyyy-MM-dd HH:mm:ss」（北京时间）。
var timeLayouts = []string{"2006-01-02 15:04:05", time.RFC3339, "2006-01-02T15:04:05"}

// pageOf 大多数列表接口的 body：{"total": n, "content": [...]}。body 为 null / 缺失时列表与总数都算没给，
// 由 run 决定这能不能接受（只有第一页可以）。
func pageOf[T any](raw json.RawMessage) (pageData[T], error) {
	var out struct {
		Total   *strictInt `json:"total"`
		Content *[]T       `json:"content"`
	}
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &out); err != nil {
			return pageData[T]{}, err
		}
	}
	return newPage(out.Content, out.Total), nil
}

func newPage[T any](list *[]T, total *strictInt) pageData[T] {
	var p pageData[T]
	if list != nil {
		p.items, p.present = *list, true
	}
	if total != nil {
		n := int(*total)
		p.total = &n
	}
	return p
}

// pageQuery 生成分页查询参数：页码键固定是 page，每页条数的键各接口不同（size / pageSize，有的两个都认）。
func pageQuery(sizeKeys ...string) func(page, size int) map[string]string {
	return func(page, size int) map[string]string {
		q := map[string]string{"page": strconv.Itoa(page)}
		for _, k := range sizeKeys {
			q[k] = strconv.Itoa(size)
		}
		return q
	}
}

// ipOrEmpty 只留合法的 IP：模型里这些字段是 ip 类型，厂商给了别的写法时宁可不写。
func ipOrEmpty(s string) string {
	s = strings.TrimSpace(s)
	if _, err := netip.ParseAddr(s); err != nil {
		return ""
	}
	return s
}

// chargeType 付费方式（云主机 MONTH / YEAR / HOUR，云硬盘、云数据库是小写）→ 模型枚举；其余不写。
func chargeType(v string) string {
	switch strings.ToLower(v) {
	case "month", "year":
		return "prepaid"
	case "hour":
		return "postpaid"
	default:
		return ""
	}
}

// 以下各类资源的响应结构只声明用到的字段；数值与布尔一律宽松解码（attrs.Int / attrs.Bool）：
// 一个次要字段的类型出入不该让整次采集失败。

// 云主机：ECS「查询实例详情列表」（POST，分页参数在请求体里，每页上限 100）。
type instance struct {
	ID         string       `json:"instanceId"`
	Name       string       `json:"instanceName"`
	ZoneID     string       `json:"zoneId"`
	FlavorName string       `json:"flavorName"`
	VCPU       attrs.Int    `json:"vcpu"`
	MemoryMB   attrs.Int    `json:"vmemory"`
	ImageName  string       `json:"imageName"`
	Status     string       `json:"status"`
	ChargeMode string       `json:"chargeMode"` // MONTH / YEAR / HOUR，请求里带 chargeModeNeeded 才返回
	Created    string       `json:"createdTime"`
	Ports      []portDetail `json:"portDetail"` // 请求里带 withNetwork 才返回
}

type portDetail struct {
	PrivateIP        string    `json:"privateIp"`
	FipAddress       string    `json:"fipAddress"`
	FipBandwidth     attrs.Int `json:"fipBandwidthSize"` // Mbps
	VpcID            string    `json:"vpcId"`
	SecurityGroupIDs []string  `json:"securityGroupIds"`
	FixedIPs         []struct {
		SubnetID  string    `json:"subnetId"`
		IPVersion attrs.Int `json:"ipVersion"`
		PublicIP  string    `json:"publicIP"`
	} `json:"fixedIpDetailResps"`
}

// securityGroupIDs 实例各网卡上的安全组（去重，保持出现顺序）。
func (in *instance) securityGroupIDs() []string {
	var out []string
	for _, p := range in.Ports {
		for _, id := range p.SecurityGroupIDs {
			if id != "" && !slices.Contains(out, id) {
				out = append(out, id)
			}
		}
	}
	return out
}

const hostPath = "/api/openapi-instance/v4/list/describe-instances"

var hostListing = listing[instance]{
	method: http.MethodPost, path: hostPath, size: 100,
	body: func(page, size int) any {
		return map[string]any{"page": page, "pageSize": size, "withNetwork": true, "chargeModeNeeded": true}
	},
	items:   pageOf[instance],
	id:      func(in *instance) string { return in.ID },
	convert: toHost,
}

func toHost(in *instance, region string) *biz.Resource {
	a := attrs.Map{"provider": cmdbcontract.ProviderEcloud, "instance_id": in.ID, "region": region}
	a.Str("zone", in.ZoneID)
	a.Str("instance_type", in.FlavorName)
	a.Int("cpu_cores", int(in.VCPU))
	a.Int("memory_gb", int(in.MemoryMB)/1024)
	a.Str("os", in.ImageName)
	a.Str("power_state", in.Status)
	// 多网卡时各取第一个有值的：模型里这些都是单值字段。
	var privateIP, publicIP, vpcID, subnetID string
	bandwidth := 0
	for i := range in.Ports {
		p := &in.Ports[i]
		privateIP = firstNonEmpty(privateIP, ipOrEmpty(p.PrivateIP))
		vpcID = firstNonEmpty(vpcID, p.VpcID)
		if fip := ipOrEmpty(p.FipAddress); fip != "" && publicIP == "" {
			publicIP, bandwidth = fip, int(p.FipBandwidth)
		}
		for _, f := range p.FixedIPs {
			// 子网取 IPv4 的那个：双栈网卡的 IPv6 地址落在另一个子网 ID 上。
			if f.IPVersion != 6 {
				subnetID = firstNonEmpty(subnetID, f.SubnetID)
			}
		}
	}
	if publicIP == "" {
		for i := range in.Ports {
			for _, f := range in.Ports[i].FixedIPs {
				publicIP = firstNonEmpty(publicIP, ipOrEmpty(f.PublicIP))
			}
		}
	}
	a.Str("private_ip", privateIP)
	a.Str("public_ip", publicIP)
	a.Str("vpc_id", vpcID)
	a.Str("subnet_id", subnetID)
	a.Int("bandwidth_mbps", bandwidth)
	a.Str("charge_type", chargeType(in.ChargeMode))
	a.Time("created_at", in.Created, beijing, timeLayouts...)
	return &biz.Resource{
		ModelCode: cmdbcontract.ModelCloudHost, ExternalID: in.ID, Name: firstNonEmpty(in.Name, in.ID), Attrs: a,
		// 所在子网（关系 subnet_has_host）：同一个采集源也采集了子网时才会生效。
		Relations: boundTo(cmdbcontract.RelationSubnetHasHost, cmdbcontract.ModelCloudSubnet, subnetID),
	}
}

// 云数据库：云数据库 MySQL「实例列表展示 V2」（只有 MySQL 这一个产品；其它引擎是各自独立的产品与接口，未采集）。
type dbInstance struct {
	ID          string       `json:"id"`
	Name        string       `json:"name"`
	Engine      string       `json:"engine"`
	Version     attrs.String `json:"version"`
	Status      string       `json:"status"`
	Arch        string       `json:"arch"`            // ms 主备 / single 单机 / mgr 三节点
	UseType     string       `json:"resourceUseType"` // share / owner / base / serverless
	MeasureType string       `json:"measureType"`     // year / month / hour / serverless
	Spec        string       `json:"instanceSpec"`
	VolumeSize  attrs.String `json:"volumeSize"` // 如 "20GB"
	StorageType string       `json:"storageType"`
	AZ          string       `json:"az"`
	VIP         string       `json:"vip"`
	Network     struct {
		IPv4 string    `json:"ipv4"`
		Port attrs.Int `json:"port"`
	} `json:"networkInfo"`
	CreatedAt string `json:"createdAt"`
	EndTime   string `json:"endTime"` // 没有到期时间时是 "--"
}

const databasePath = "/api/openapi-mysql/v2/instances"

var databaseListing = listing[dbInstance]{
	method: http.MethodGet, path: databasePath, size: pageSize,
	query: pageQuery("pageSize"),
	items: func(raw json.RawMessage) (pageData[dbInstance], error) {
		var out struct {
			Items *[]dbInstance `json:"items"`
			Meta  struct {
				Total *strictInt `json:"total"`
			} `json:"meta"`
		}
		if len(raw) > 0 {
			if err := json.Unmarshal(raw, &out); err != nil {
				return pageData[dbInstance]{}, err
			}
		}
		return newPage(out.Items, out.Meta.Total), nil
	},
	id: func(in *dbInstance) string { return in.ID },
	convert: func(in *dbInstance, region string) *biz.Resource {
		a := attrs.Map{"provider": cmdbcontract.ProviderEcloud, "instance_id": in.ID, "region": region, "db_type": dbType(in.Engine)}
		a.Str("zone", in.AZ)
		a.Str("engine_version", string(in.Version))
		a.Str("run_state", in.Status)
		a.Str("arch_type", archType(in.Arch, in.UseType))
		// 规格是一段说明文字（如「独享型 1C|2GB，本地SSD盘」）；超出字段长度的不写，免得整条被拒。
		if utf8.RuneCountInString(in.Spec) <= 64 {
			a.Str("instance_type", in.Spec)
		}
		a.Int("storage_gb", gigabytes(string(in.VolumeSize)))
		a.Str("storage_type", in.StorageType)
		a.Str("endpoint", firstNonEmpty(in.Network.IPv4, in.VIP))
		if p := int(in.Network.Port); p >= 1 && p <= 65535 {
			a["port"] = p
		}
		a.Str("charge_type", chargeType(in.MeasureType))
		a.Time("created_at", in.CreatedAt, beijing, timeLayouts...)
		a.Time("expire_at", in.EndTime, beijing, timeLayouts...)
		return &biz.Resource{ModelCode: cmdbcontract.ModelCloudDatabase, ExternalID: in.ID, Name: firstNonEmpty(in.Name, in.ID), Attrs: a}
	},
}

// dbType 引擎名 → 模型的数据库类型枚举；不认识的归 other。
func dbType(engine string) string {
	switch e := strings.ToLower(engine); e {
	case "mysql", "postgresql", "sqlserver", "mariadb":
		return e
	default:
		return "other"
	}
}

// archType 架构与资源类型 → 模型的部署架构枚举；判断不了的不写。
func archType(arch, useType string) string {
	switch strings.ToLower(arch) {
	case "single":
		return "standalone"
	case "ms":
		return "ha"
	case "mgr":
		return "cluster"
	}
	if strings.EqualFold(useType, "serverless") {
		return "serverless"
	}
	return ""
}

// gigabytes 「20GB」这样的容量 → GB 数；别的单位或写法得 0（不写）。
func gigabytes(v string) int {
	v = strings.ToUpper(strings.TrimSpace(v))
	if n, ok := strings.CutSuffix(v, "GB"); ok {
		return attrs.Atoi(n)
	}
	if n, ok := strings.CutSuffix(v, "G"); ok {
		return attrs.Atoi(n)
	}
	return 0
}

// 云硬盘：EBS「硬盘列表带挂载主机信息」（每页条数缺省是 1，必须显式给）。
type disk struct {
	ID      string     `json:"id"`
	Name    string     `json:"name"`
	Type    string     `json:"type"` // 产品类型：capebs / ssdebs / ssd / essdl1 …
	Size    attrs.Int  `json:"size"` // GB
	Status  string     `json:"status"`
	IOPS    attrs.Int  `json:"provisionedIops"`
	Period  string     `json:"periodType"` // hour / month / year / unknown
	Deleted attrs.Bool `json:"isDelete"`
	Created string     `json:"createdTime"`
	Servers []struct {
		ServerID string `json:"serverId"`
	} `json:"attachSevers"` // 接口字段名如此（少一个 r）
}

const diskPath = "/api/ebs/acl/v3/volume/volume/list/with/server"

var diskListing = listing[disk]{
	method: http.MethodGet, path: diskPath, size: pageSize,
	query: pageQuery("size"),
	items: pageOf[disk],
	id:    func(in *disk) string { return in.ID },
	convert: func(in *disk, region string) *biz.Resource {
		if in.Deleted {
			return nil
		}
		a := attrs.Map{"provider": cmdbcontract.ProviderEcloud, "instance_id": in.ID, "region": region}
		// 响应里的 region 是「底层可用区」，文档没说它就是可用区编码，不拿它当 zone。
		a.Str("category", in.Type)
		a.Int("size_gb", int(in.Size))
		a.Str("run_state", in.Status)
		// 共享盘可以挂多台，模型里只有一个字段：取第一台。
		var attached string
		for _, s := range in.Servers {
			if s.ServerID != "" {
				attached = s.ServerID
				a["attached_instance_id"] = attached
				break
			}
		}
		a.Int("iops", int(in.IOPS))
		a.Str("charge_type", chargeType(in.Period))
		a.Time("created_at", in.Created, beijing, timeLayouts...)
		return &biz.Resource{
			ModelCode: cmdbcontract.ModelCloudDisk, ExternalID: in.ID, Name: firstNonEmpty(in.Name, in.ID), Attrs: a,
			Relations: boundTo(cmdbcontract.RelationHostAttachesDisk, cmdbcontract.ModelCloudHost, attached),
		}
	},
}

// 专有网络：VPC「分页查询 VPC 列表」（VPC 本身没有网段，网段在子网上）。
type vpcItem struct {
	ID      string     `json:"id"`
	Name    string     `json:"name"`
	Status  string     `json:"ecStatus"`
	Deleted attrs.Bool `json:"deleted"`
	Created string     `json:"createdTime"`
}

const vpcPath = "/api/openapi-vpc/customer/v3/vpc"

var vpcListing = listing[vpcItem]{
	method: http.MethodGet, path: vpcPath, size: pageSize,
	// 这个接口的每页条数有 size 与 pageSize 两个参数，都给同一个值。
	query: pageQuery("size", "pageSize"),
	items: pageOf[vpcItem],
	id:    func(in *vpcItem) string { return in.ID },
	convert: func(in *vpcItem, region string) *biz.Resource {
		if in.Deleted {
			return nil
		}
		a := attrs.Map{"provider": cmdbcontract.ProviderEcloud, "instance_id": in.ID, "region": region}
		a.Str("run_state", in.Status)
		a.Time("created_at", in.Created, beijing, timeLayouts...)
		return &biz.Resource{ModelCode: cmdbcontract.ModelCloudVPC, ExternalID: in.ID, Name: firstNonEmpty(in.Name, in.ID), Attrs: a}
	},
}

// 子网：VPC「分页查询子网列表」（IPv4、IPv6 子网各是一条）。
type subnet struct {
	ID        string     `json:"id"`
	Name      string     `json:"name"`
	VpcID     string     `json:"vpcId"`
	CIDR      string     `json:"cidr"`
	IPVersion attrs.Int  `json:"ipVersion"`
	Zone      string     `json:"region"` // 接口里叫 region，文档注明是可用区编码（帮助中心「可用区域」那张表）
	Deleted   attrs.Bool `json:"deleted"`
	Created   string     `json:"createdTime"`
}

const subnetPath = "/api/openapi-vpc/customer/v3/subnet"

var subnetListing = listing[subnet]{
	method: http.MethodGet, path: subnetPath, size: pageSize,
	query: pageQuery("size", "pageSize"),
	items: pageOf[subnet],
	id:    func(in *subnet) string { return in.ID },
	convert: func(in *subnet, region string) *biz.Resource {
		if in.Deleted {
			return nil
		}
		a := attrs.Map{"provider": cmdbcontract.ProviderEcloud, "instance_id": in.ID, "region": region}
		a.Str("zone", in.Zone)
		a.Str("vpc_id", in.VpcID)
		if in.IPVersion == 6 {
			a.Str("ipv6_cidr", in.CIDR)
		} else {
			a.Str("cidr", in.CIDR)
		}
		a.Time("created_at", in.Created, beijing, timeLayouts...)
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
// host_attaches_disk、云主机 → 子网 subnet_has_host）。同一个采集源也采集了对端那类资源时才会生效，对端不存在的声明在
// 对账时自然落空。云数据库 → 专有网络 vpc_has_database 这里没有：「实例列表展示 V2」不给专有网络 ID。
func boundTo(relation, peerModel, peerID string) []cmdbcontract.StagingRelation {
	if peerID == "" {
		return nil
	}
	return []cmdbcontract.StagingRelation{{Type: relation, Direction: cmdbcontract.DirectionIncoming, PeerModel: peerModel, PeerExternalID: peerID}}
}

// 弹性公网 IP：EIP「查询公网 IP 列表（含带宽信息）」。
type eipAddress struct {
	ID            string    `json:"id"`
	IP            string    `json:"name"`        // 接口里 name 是 IP 地址
	Description   string    `json:"description"` // 实例名称
	IPType        string    `json:"ipType"`      // MOBILE 单线 / MULTI_LINE 多线 / EnjoyBandwidth 优享
	ChargeMode    string    `json:"chargeModeEnum"`
	Status        string    `json:"status"` // BINDING / UNBOUND / FROZEN / OCCUPY
	BandwidthMbps attrs.Int `json:"bandwidthMbSize"`
	BandwidthKbps attrs.Int `json:"bandwidthSize"`
	BindType      string    `json:"bindType"` // vm / ironic / elb / snat …
	ResourceID    string    `json:"resourceId"`
	Created       string    `json:"createdTime"`
}

const eipPath = "/api/openapi-eip/acl/v3/floatingip/listWithBw"

// eipBoundHost 绑定资源类型里表示云主机的那个值。
const eipBoundHost = "vm"

var eipListing = listing[eipAddress]{
	method: http.MethodGet, path: eipPath, size: pageSize,
	query: pageQuery("size"),
	items: pageOf[eipAddress],
	id:    func(in *eipAddress) string { return in.ID },
	convert: func(in *eipAddress, region string) *biz.Resource {
		a := attrs.Map{"provider": cmdbcontract.ProviderEcloud, "instance_id": in.ID, "region": region}
		ip := ipOrEmpty(in.IP)
		a.Str("ip_address", ip)
		a.Int("bandwidth_mbps", max(int(in.BandwidthMbps), int(in.BandwidthKbps)/1024))
		a.Str("isp", in.IPType)
		switch strings.ToLower(in.ChargeMode) {
		case "bandwidthcharge":
			a["internet_charge_type"] = "bandwidth"
		case "trafficcharge":
			a["internet_charge_type"] = "traffic"
		}
		a.Str("bound_instance_type", in.BindType)
		a.Str("bound_instance_id", in.ResourceID)
		a.Str("run_state", in.Status)
		a.Time("created_at", in.Created, beijing, timeLayouts...)
		res := &biz.Resource{ModelCode: cmdbcontract.ModelCloudEIP, ExternalID: in.ID, Name: firstNonEmpty(in.Description, ip, in.ID), Attrs: a}
		if in.BindType == eipBoundHost {
			res.Relations = boundTo(cmdbcontract.RelationHostBindsEIP, cmdbcontract.ModelCloudHost, in.ResourceID)
		}
		return res
	},
}

// 安全组：VPC「查询安全组列表」（只有概要；规则要另查，未采集。移动云的安全组不属于某个 VPC）。
type securityGroup struct {
	ID      string `json:"id"`
	Name    string `json:"name"`
	Created string `json:"createdTime"`
}

const securityGroupPath = "/api/openapi-vpc/customer/v3/SecurityGroup"

var securityGroupListing = listing[securityGroup]{
	method: http.MethodGet, path: securityGroupPath, size: pageSize,
	query: pageQuery("pageSize"),
	items: pageOf[securityGroup],
	id:    func(in *securityGroup) string { return in.ID },
	convert: func(in *securityGroup, region string) *biz.Resource {
		a := attrs.Map{"provider": cmdbcontract.ProviderEcloud, "instance_id": in.ID, "region": region}
		a.Time("created_at", in.Created, beijing, timeLayouts...)
		return &biz.Resource{ModelCode: cmdbcontract.ModelCloudSecurityGroup, ExternalID: in.ID, Name: firstNonEmpty(in.Name, in.ID), Attrs: a}
	},
}
