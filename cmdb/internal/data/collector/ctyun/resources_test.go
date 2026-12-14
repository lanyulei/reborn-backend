package ctyun

import (
	"encoding/json"
	"fmt"
	"net/http"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/lanyulei/reborn/backend/cmdb/internal/biz"
	"github.com/lanyulei/reborn/backend/kit/cmdbcontract"
)

// 每个提供方能采集的资源类型都得有对应的拉取函数（少了的类型配置能选、采集时报不支持）。
func TestListersCoverProviderModels(t *testing.T) {
	t.Parallel()
	models := cmdbcontract.ProviderModels(cmdbcontract.ProviderCtyun)
	if len(listers) != len(models) {
		t.Fatalf("listers = %d, provider models = %v", len(listers), models)
	}
	for _, m := range models {
		if listers[m] == nil {
			t.Errorf("no lister for %s", m)
		}
	}
}

type wantResource struct {
	name  string
	attrs map[string]any
}

func byID(items []*biz.Resource) map[string]*biz.Resource {
	out := map[string]*biz.Resource{}
	for _, r := range items {
		out[r.ModelCode+"/"+r.ExternalID] = r
	}
	return out
}

// checkResources 逐条比对名称与属性（属性先过一遍 JSON，数值统一成 float64）：多一个键、少一个键都算错。
func checkResources(t *testing.T, got map[string]*biz.Resource, want map[string]wantResource) {
	t.Helper()
	if len(got) != len(want) {
		t.Errorf("resources = %d, want %d", len(got), len(want))
	}
	for key, w := range want {
		r := got[key]
		if r == nil {
			t.Errorf("%s: missing", key)
			continue
		}
		raw, _ := json.Marshal(r.Attrs)
		var a map[string]any
		_ = json.Unmarshal(raw, &a)
		if r.Name != w.name || !reflect.DeepEqual(a, w.attrs) {
			t.Errorf("%s: name = %q, attrs = %v\nwant name = %q, attrs = %v", key, r.Name, a, w.name, w.attrs)
		}
	}
}

func relations(r *biz.Resource) []string {
	out := make([]string, 0, len(r.Relations))
	for _, rel := range r.Relations {
		out = append(out, rel.Type+"|"+rel.Direction+"|"+rel.PeerModel+"|"+rel.PeerExternalID)
	}
	return out
}

// 没配 resources：只采云主机。
func TestDiscover_DefaultCollectsHostsOnly(t *testing.T) {
	t.Parallel()
	f := &fakeCloud{respond: pages(map[string][]string{
		"/v4/ecs/describe-instances": {`{"currentCount":1,"totalCount":1,"totalPage":1,"results":[{"instanceID":"i-1","displayName":"web"}]}`},
	})}
	sink, err := discover(t, f, `{"regions":["pool1"]}`)
	if err != nil {
		t.Fatalf("Discover() error = %v", err)
	}
	if !slices.Equal(f.calls, []string{"/v4/ecs/describe-instances|pool1|1|50"}) {
		t.Fatalf("calls = %v", f.calls)
	}
	checkResources(t, byID(sink.items), map[string]wantResource{
		"cloud_host/i-1": {"web", map[string]any{"provider": "ctyun", "instance_id": "i-1", "region": "pool1"}},
	})
}

// 七类资源：按配置顺序逐类拉取，映射到各自的类型；属性按模型字段归一，厂商没给的不写。字段名取自官方 SDK 的响应结构。
func TestDiscover_AllResources(t *testing.T) {
	t.Parallel()
	f := &fakeCloud{respond: pages(map[string][]string{
		"/v4/ecs/describe-instances": {`{"currentCount":2,"totalCount":2,"totalPage":1,"results":[
			{"projectID":"0","azName":"cn-huadong1-jsnj1A-public-ctcloud","azDisplayName":"可用区1","attachedVolume":["d-1"],
			 "addresses":[{"vpcName":"vpc-prod","addressList":[
			   {"addr":"192.168.0.9","version":4,"type":"fixed","isMaster":false,"macAddress":"fa:16:3e:00:00:02"},
			   {"addr":"192.168.0.8","version":4,"type":"fixed","isMaster":true,"macAddress":"fa:16:3e:00:00:01"},
			   {"addr":"fe80::1","version":6,"type":"fixed","isMaster":true},
			   {"addr":"203.0.113.7","version":4,"type":"floating","isMaster":true}]}],
			 "instanceID":"73f321ea-62ff-11ec-a8bc-005056898fe0","displayName":"web-显示名","instanceName":"ecs-web","osType":5,"instanceStatus":"running",
			 "expiredTime":"2027-01-01T00:00:00Z","createdTime":"2026-01-01T08:00:00+08:00",
			 "secGroupList":[{"securityGroupID":"sg-tolywxbe1f","securityGroupName":"default"},{"securityGroupID":"sg-2"}],
			 "image":{"imageID":"img-1","imageName":"CentOS 7.6 64位"},
			 "flavor":{"flavorID":"f-1","flavorName":"s7.large.2","flavorCPU":2,"flavorRAM":4,"gpuCount":0},
			 "onDemand":false,"networkInfo":[{"subnetID":"subnet-aaa","ipAddress":"192.168.0.8"}]},
			{"azName":"default","instanceID":"i-od","displayName":"","instanceName":"ecs-od","osType":"2","instanceStatus":"stopped","expiredTime":"",
			 "createdTime":"2026-02-03 04:05:06","addresses":null,"secGroupList":null,"image":null,
			 "flavor":{"flavorName":"c7.xlarge.4","flavorCPU":"4","flavorRAM":16},"onDemand":true,
			 "networkInfo":[{"subnetID":"subnet-bbb","ipAddress":"10.0.0.5"}]}]}`},
		"/RDS2/v1/open-api/instance/instance-list": {`{"pageNum":1,"pageSize":100,"size":3,"total":3,"pages":1,"hasNextPage":false,"list":[
			{"prodInstName":"orders","outerProdInstId":"a1b2c3d4e5f6","prodBillType":0,"prodType":1,"prodRunningStatus":0,"prodOrderStatus":0,"alive":0,
			 "vip":"192.168.0.20","vip6":"","writePort":"3306","readPort":"3307","createTime":1717574263000,"expireTime":1749110263000,
			 "machineSpec":"2C4G","prodDbEngine":"MySQL","diskSize":100,"newMysqlVersion":"8.0.24","dbMysqlVersion":"8.0","diskType":"SSD",
			 "netName":"vpc-prod","subnet":"subnet-prod","vpcId":"vpc-prod-id","securityGroup":"default","prodInstId":77,"readNode":[]},
			{"prodInstName":"","outerProdInstId":"ro-1","prodBillType":4,"prodType":4,"prodRunningStatus":21,"vip":"","writePort":"","createTime":1717574263,
			 "expireTime":0,"machineSpec":"","diskSize":0,"newMysqlVersion":"","dbMysqlVersion":"5.7","diskType":""},
			{"prodInstName":"odd","outerProdInstId":"odd-1","prodBillType":1,"prodType":9,"prodRunningStatus":99,"writePort":"70000"}]}`},
		"/v4/ebs/list-ebs": {`{"diskTotal":3,"currentCount":3,"totalCount":3,"totalPage":1,"diskList":[
			{"diskName":"data-1","diskID":"d-1","diskSize":200,"diskType":"SSD","diskMode":"VBD","diskStatus":"attached","createTime":1717574263000,
			 "updateTime":1717574263000,"expireTime":0,"isPackaged":false,"instanceName":"ecs-web","instanceID":"73f321ea-62ff-11ec-a8bc-005056898fe0",
			 "instanceStatus":"running","multiAttach":false,"attachments":[{"instanceID":"73f321ea-62ff-11ec-a8bc-005056898fe0","attachmentID":"at-1","device":"/dev/vdb"}],
			 "projectID":"0","isEncrypt":true,"kmsUUID":"k-1","regionID":"other-pool","azName":"az1","diskFreeze":false,"provisionedIops":0},
			{"diskName":"","diskID":"d-sys","diskSize":"40","diskType":"SATA","diskStatus":"attached","createTime":1717574263000,"expireTime":1749110263000,
			 "isSystemVolume":true,"attachments":[{"instanceID":"i-od","device":"/dev/vda"}],"isEncrypt":false},
			{"diskName":"x","diskID":"d-x","diskSize":500,"diskType":"XSSD-1","diskStatus":"unattached","provisionedIops":8000}]}`},
		"/v4/vpc/new-list": {`{"totalCount":2,"currentCount":2,"totalPage":1,"vpcs":[
			{"vpcID":"vpc-prod-id","name":"vpc-prod","description":"","CIDR":"192.168.0.0/16","ipv6Enabled":true,"enableIpv6":true,
			 "ipv6CIDRS":["240e:978:497:8f00::/56"],"subnetIDs":["subnet-aaa"],"natGatewayIDs":[],"secondaryCIDRS":[],"projectID":"0"},
			{"vpcID":"vpc-2","name":"","CIDR":"10.0.0.0/8","ipv6CIDRS":null}]}`},
		"/v4/vpc/new-list-subnet": {`{"totalCount":2,"currentCount":2,"totalPage":1,"subnets":[
			{"subnetID":"subnet-aaa","name":"subnet-prod","description":"","vpcID":"vpc-prod-id","availabilityZones":["az1","az2"],"routeTableID":"rtb-1",
			 "CIDR":"192.168.0.0/24","gatewayIP":"192.168.0.1","availableIPCount":250,"ipv6Enabled":1,"enableIpv6":true,"ipv6CIDR":"240e:978:497:8f00::/64","type":0},
			{"subnetID":"subnet-full","name":"","vpcID":"","availabilityZones":[],"CIDR":"192.168.1.0/28","availableIPCount":0,"ipv6CIDR":""}]}`},
		"/v4/eip/new-list": {`{"totalCount":3,"currentCount":3,"totalPage":1,"eips":[
			{"ID":"eip-1","name":"web-eip","description":"","eipAddress":"203.0.113.7","associationID":"73f321ea-62ff-11ec-a8bc-005056898fe0",
			 "associationType":"INSTANCE","privateIpAddress":"192.168.0.8","bandwidth":5,"bandwidthID":"","bandwidthType":"standalone","status":"ACTIVE",
			 "tags":"","lineType":"163","projectID":"0","portID":"port-1","isPackaged":false,"billingMethod":"periodic",
			 "createdAt":"2026-01-01T00:00:00Z","updatedAt":"2026-01-02T00:00:00Z","expiredAt":"2027-01-01T00:00:00Z"},
			{"ID":"eip-2","name":"","eipAddress":"203.0.113.8","associationID":"lb-1","associationType":"LOADBALANCER","bandwidth":"10","status":"ACTIVE",
			 "billingMethod":"on_demand","createdAt":"2026-01-01 08:00:00","expiredAt":""},
			{"ID":"eip-3","eipAddress":"","associationID":"","associationType":"","bandwidth":0,"status":"DOWN","billingMethod":"","createdAt":"not a time"}]}`},
		"/v4/vpc/new-query-security-groups": {`{"totalCount":3,"currentCount":3,"totalPage":1,"securityGroups":[
			{"securityGroupName":"default","projectID":"0","id":"sg-tolywxbe1f","vmNum":1,"origin":"default","vpcName":"vpc-prod","vpcID":"vpc-prod-id",
			 "creationTime":"2026-01-01T00:00:00Z","description":"","securityGroupRuleList":[
			   {"direction":"egress","priority":100,"ethertype":"IPv4","protocol":"ANY","range":"any","destCidrIp":"0.0.0.0/0","id":"r-1","action":"accept"},
			   {"direction":"ingress","priority":1,"ethertype":"IPv4","protocol":"TCP","range":"22","destCidrIp":"0.0.0.0/0","id":"r-2","action":"accept"}]},
			{"securityGroupName":"","id":"sg-2","vpcID":"","creationTime":"","securityGroupRuleList":[]},
			{"securityGroupName":"norules","id":"sg-3","vpcID":"vpc-2"}]}`},
	})}
	sink, err := discover(t, f, `{"regions":["pool1"],"resources":["cloud_host","cloud_database","cloud_disk","cloud_vpc","cloud_subnet","cloud_eip","cloud_security_group"]}`)
	if err != nil {
		t.Fatalf("Discover() error = %v", err)
	}
	wantCalls := []string{
		"/v4/ecs/describe-instances|pool1|1|50", "/RDS2/v1/open-api/instance/instance-list|pool1|1|100", "/v4/ebs/list-ebs|pool1|1|100",
		"/v4/vpc/new-list|pool1|1|50", "/v4/vpc/new-list-subnet|pool1|1|50", "/v4/eip/new-list|pool1|1|50",
		"/v4/vpc/new-query-security-groups|pool1|1|50",
	}
	if !slices.Equal(f.calls, wantCalls) {
		t.Fatalf("calls = %v", f.calls)
	}
	// 单地域不报空范围（由执行器按类型的空集保护覆盖）。
	if len(sink.empty) != 0 {
		t.Fatalf("empty scopes = %v", sink.empty)
	}
	got := byID(sink.items)
	if len(sink.items) != 18 {
		t.Fatalf("resources = %d, want 18", len(sink.items))
	}
	const hostID = "73f321ea-62ff-11ec-a8bc-005056898fe0"
	checkResources(t, got, map[string]wantResource{
		// 规格里的内存不采集（这个接口的单位官方没有写明）。内网 IP 取主网卡上的 IPv4；带时区的时间换算成 UTC；包周期是 prepaid。
		"cloud_host/" + hostID: {"web-显示名", map[string]any{
			"provider": "ctyun", "instance_id": hostID, "region": "pool1", "zone": "cn-huadong1-jsnj1A-public-ctcloud", "instance_type": "s7.large.2",
			"cpu_cores": 2.0, "os": "CentOS", "image": "CentOS 7.6 64位", "power_state": "running", "private_ip": "192.168.0.8",
			"public_ip": "203.0.113.7", "subnet_id": "subnet-aaa", "charge_type": "prepaid", "created_at": "2026-01-01T00:00:00Z",
			"expire_at": "2027-01-01T00:00:00Z",
		}},
		// 没有地址列表时内网 IP 退回网卡信息；数值给成字符串也接受；不带时区的时间按 UTC；按量付费没有到期时间。
		"cloud_host/i-od": {"ecs-od", map[string]any{
			"provider": "ctyun", "instance_id": "i-od", "region": "pool1", "zone": "default", "instance_type": "c7.xlarge.4", "cpu_cores": 4.0,
			"os": "Windows", "power_state": "stopped", "private_ip": "10.0.0.5", "subnet_id": "subnet-bbb", "charge_type": "postpaid",
			"created_at": "2026-02-03T04:05:06Z",
		}},
		// 毫秒时间戳；状态编号换成文档里的说明；一主一从是 ha、按月计费是 prepaid。
		"cloud_database/a1b2c3d4e5f6": {"orders", map[string]any{
			"provider": "ctyun", "instance_id": "a1b2c3d4e5f6", "db_type": "mysql", "region": "pool1", "engine_version": "8.0.24", "run_state": "正常",
			"arch_type": "ha", "instance_type": "2C4G", "storage_gb": 100.0, "storage_type": "SSD", "endpoint": "192.168.0.20", "port": 3306.0,
			"vpc_id": "vpc-prod-id", "charge_type": "prepaid", "created_at": "2024-06-05T07:57:43Z", "expire_at": "2025-06-05T07:57:43Z",
		}},
		// 秒级时间戳也认；到期时间 0 是没有；只读实例、按需计费。
		"cloud_database/ro-1": {"ro-1", map[string]any{
			"provider": "ctyun", "instance_id": "ro-1", "db_type": "mysql", "region": "pool1", "engine_version": "5.7", "run_state": "已停止",
			"arch_type": "readonly", "charge_type": "postpaid", "created_at": "2024-06-05T07:57:43Z",
		}},
		// 文档里没有的编号：状态原样写出，架构、付费方式不写；端口超出范围不写。
		"cloud_database/odd-1": {"odd", map[string]any{
			"provider": "ctyun", "instance_id": "odd-1", "db_type": "mysql", "region": "pool1", "run_state": "99",
		}},
		// 地域写配置里的资源池 ID，不用响应里的；没带 isSystemVolume 的是数据盘。
		"cloud_disk/d-1": {"data-1", map[string]any{
			"provider": "ctyun", "instance_id": "d-1", "region": "pool1", "zone": "az1", "disk_type": "data", "category": "SSD", "size_gb": 200.0,
			"run_state": "attached", "attached_instance_id": hostID, "device": "/dev/vdb", "encrypted": true, "created_at": "2024-06-05T07:57:43Z",
		}},
		"cloud_disk/d-sys": {"d-sys", map[string]any{
			"provider": "ctyun", "instance_id": "d-sys", "region": "pool1", "disk_type": "system", "category": "SATA", "size_gb": 40.0,
			"run_state": "attached", "attached_instance_id": "i-od", "device": "/dev/vda", "encrypted": false, "created_at": "2024-06-05T07:57:43Z",
			"expire_at": "2025-06-05T07:57:43Z",
		}},
		// 没给 isEncrypt 的不写（不把「没给」当成未加密）。
		"cloud_disk/d-x": {"x", map[string]any{
			"provider": "ctyun", "instance_id": "d-x", "region": "pool1", "disk_type": "data", "category": "XSSD-1", "size_gb": 500.0,
			"run_state": "unattached", "iops": 8000.0,
		}},
		"cloud_vpc/vpc-prod-id": {"vpc-prod", map[string]any{
			"provider": "ctyun", "instance_id": "vpc-prod-id", "region": "pool1", "cidr": "192.168.0.0/16", "ipv6_cidr": "240e:978:497:8f00::/56",
		}},
		"cloud_vpc/vpc-2": {"vpc-2", map[string]any{"provider": "ctyun", "instance_id": "vpc-2", "region": "pool1", "cidr": "10.0.0.0/8"}},
		"cloud_subnet/subnet-aaa": {"subnet-prod", map[string]any{
			"provider": "ctyun", "instance_id": "subnet-aaa", "region": "pool1", "zone": "az1,az2", "vpc_id": "vpc-prod-id", "cidr": "192.168.0.0/24",
			"ipv6_cidr": "240e:978:497:8f00::/64", "available_ips": 250.0,
		}},
		// 可用 IP 数 0 有含义，给出了就写。
		"cloud_subnet/subnet-full": {"subnet-full", map[string]any{
			"provider": "ctyun", "instance_id": "subnet-full", "region": "pool1", "cidr": "192.168.1.0/28", "available_ips": 0.0,
		}},
		"cloud_eip/eip-1": {"web-eip", map[string]any{
			"provider": "ctyun", "instance_id": "eip-1", "region": "pool1", "ip_address": "203.0.113.7", "bandwidth_mbps": 5.0, "isp": "163",
			"bound_instance_type": "INSTANCE", "bound_instance_id": hostID, "run_state": "ACTIVE", "charge_type": "prepaid",
			"created_at": "2026-01-01T00:00:00Z", "expire_at": "2027-01-01T00:00:00Z",
		}},
		"cloud_eip/eip-2": {"203.0.113.8", map[string]any{
			"provider": "ctyun", "instance_id": "eip-2", "region": "pool1", "ip_address": "203.0.113.8", "bandwidth_mbps": 10.0,
			"bound_instance_type": "LOADBALANCER", "bound_instance_id": "lb-1", "run_state": "ACTIVE", "charge_type": "postpaid",
			"created_at": "2026-01-01T08:00:00Z",
		}},
		// 解析不了的时间不写。
		"cloud_eip/eip-3": {"eip-3", map[string]any{"provider": "ctyun", "instance_id": "eip-3", "region": "pool1", "run_state": "DOWN"}},
		"cloud_security_group/sg-tolywxbe1f": {"default", map[string]any{
			"provider": "ctyun", "instance_id": "sg-tolywxbe1f", "region": "pool1", "vpc_id": "vpc-prod-id", "rule_count": 2.0,
			"created_at": "2026-01-01T00:00:00Z",
		}},
		// 规则数 0 有含义，给出了规则列表就写；没给列表的不写。
		"cloud_security_group/sg-2": {"sg-2", map[string]any{"provider": "ctyun", "instance_id": "sg-2", "region": "pool1", "rule_count": 0.0}},
		"cloud_security_group/sg-3": {"norules", map[string]any{"provider": "ctyun", "instance_id": "sg-3", "region": "pool1", "vpc_id": "vpc-2"}},
	})

	// 关系：子网 → 所属专有网络；绑定到云主机的弹性公网 IP → 云主机；云主机 → 所在子网，再接关联的安全组（本采集源也采集了安全组）；
	// 云硬盘 → 挂载的云主机；云数据库 → 所属专有网络。没有对端标识的不声明。
	for key, want := range map[string][]string{
		"cloud_subnet/subnet-aaa":  {"vpc_has_subnet|incoming|cloud_vpc|vpc-prod-id"},
		"cloud_subnet/subnet-full": {},
		"cloud_eip/eip-1":          {"host_binds_eip|incoming|cloud_host|" + hostID},
		"cloud_eip/eip-2":          {},
		"cloud_eip/eip-3":          {},
		"cloud_host/" + hostID: {
			"subnet_has_host|incoming|cloud_subnet|subnet-aaa",
			"security_group_applies|incoming|cloud_security_group|sg-tolywxbe1f", "security_group_applies|incoming|cloud_security_group|sg-2",
		},
		"cloud_host/i-od":                    {"subnet_has_host|incoming|cloud_subnet|subnet-bbb"},
		"cloud_disk/d-1":                     {"host_attaches_disk|incoming|cloud_host|" + hostID},
		"cloud_disk/d-sys":                   {"host_attaches_disk|incoming|cloud_host|i-od"},
		"cloud_disk/d-x":                     {},
		"cloud_vpc/vpc-prod-id":              {},
		"cloud_security_group/sg-tolywxbe1f": {},
		"cloud_database/a1b2c3d4e5f6":        {"vpc_has_database|incoming|cloud_vpc|vpc-prod-id"},
		"cloud_database/ro-1":                {},
	} {
		if r := got[key]; r == nil || !slices.Equal(relations(r), want) {
			t.Errorf("%s relations = %v, want %v", key, relations(r), want)
		}
	}
}

// 没选安全组的采集源，云主机不声明安全组关系（对端不是本采集源写入的资源）。
func TestDiscover_HostsDeclareSecurityGroupsOnlyWhenCollected(t *testing.T) {
	t.Parallel()
	page := `{"totalCount":1,"results":[{"instanceID":"i-1","secGroupList":[{"securityGroupID":"sg-1"},{"securityGroupID":""}]}]}`
	for resources, want := range map[string][]string{
		`["cloud_host"]`:                        {},
		`["cloud_host","cloud_vpc"]`:            {},
		`["cloud_security_group","cloud_host"]`: {"security_group_applies|incoming|cloud_security_group|sg-1"},
	} {
		f := &fakeCloud{respond: pages(map[string][]string{"/v4/ecs/describe-instances": {page}})}
		sink, err := discover(t, f, `{"regions":["pool1"],"resources":`+resources+`}`)
		if err != nil {
			t.Fatalf("Discover() error = %v", err)
		}
		host := byID(sink.items)["cloud_host/i-1"]
		if host == nil || !slices.Equal(relations(host), want) {
			t.Errorf("resources %s: relations = %v, want %v", resources, relations(host), want)
		}
	}
}

// 多个资源池：按配置顺序逐个资源池、逐类资源拉取，每条资源带上配置里的资源池 ID；某类资源一条都没采到的资源池报给 sink。
func TestDiscover_MultiRegion(t *testing.T) {
	t.Parallel()
	const poolB, poolC = "200000001852", "cn-xinan1"
	f := &fakeCloud{respond: pages(map[string][]string{
		"/v4/ecs/describe-instances|" + testPool: {`{"totalCount":2,"results":[{"instanceID":"i-a1"},{"instanceID":"i-a2"}]}`},
		"/v4/ecs/describe-instances|" + poolC:    {`{"totalCount":1,"results":[{"instanceID":"i-c1"}]}`},
		"/v4/vpc/new-list|" + poolB:              {`{"totalCount":1,"vpcs":[{"vpcID":"vpc-b1"}]}`},
	})}
	sink, err := discover(t, f, fmt.Sprintf(`{"regions":[%q,%q,%q],"resources":["cloud_host","cloud_vpc"]}`, testPool, poolB, poolC))
	if err != nil {
		t.Fatalf("Discover() error = %v", err)
	}
	wantCalls := []string{
		"/v4/ecs/describe-instances|" + testPool + "|1|50", "/v4/vpc/new-list|" + testPool + "|1|50",
		"/v4/ecs/describe-instances|" + poolB + "|1|50", "/v4/vpc/new-list|" + poolB + "|1|50",
		"/v4/ecs/describe-instances|" + poolC + "|1|50", "/v4/vpc/new-list|" + poolC + "|1|50",
	}
	if !slices.Equal(f.calls, wantCalls) {
		t.Fatalf("calls = %v", f.calls)
	}
	got := map[string]any{}
	for _, r := range sink.items {
		got[r.ExternalID] = r.Attrs["region"]
	}
	want := map[string]any{"i-a1": testPool, "i-a2": testPool, "vpc-b1": poolB, "i-c1": poolC}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("resources = %v", got)
	}
	wantEmpty := []string{"cloud_vpc:region=" + testPool, "cloud_host:region=" + poolB, "cloud_vpc:region=" + poolC}
	if !slices.Equal(sink.empty, wantEmpty) {
		t.Fatalf("empty scopes = %v", sink.empty)
	}
}

// 只有一个资源池时一条都没采到也不报空范围：由执行器「整次为空不做消失判定」覆盖。
func TestDiscover_SingleRegionDoesNotReportEmptyScope(t *testing.T) {
	t.Parallel()
	f := &fakeCloud{respond: pages(nil)}
	sink, err := discover(t, f, `{"regions":["pool1"],"resources":["cloud_host","cloud_database","cloud_disk","cloud_vpc","cloud_subnet","cloud_eip","cloud_security_group"]}`)
	if err != nil {
		t.Fatalf("Discover() error = %v", err)
	}
	if len(sink.items) != 0 || len(sink.empty) != 0 || len(f.calls) != 7 {
		t.Fatalf("items = %d, empty scopes = %v, calls = %v", len(sink.items), sink.empty, f.calls)
	}
}

// 任何一个资源池的任何一类资源失败整次即失败，错误里带资源池与资源类型；失败后不再拉后面的，也不报空范围。
func TestDiscover_ResourceFailureFailsTheRun(t *testing.T) {
	t.Parallel()
	inner := pages(map[string][]string{"/v4/ecs/describe-instances": {`{"totalCount":1,"results":[{"instanceID":"i-1"}]}`}})
	f := &fakeCloud{respond: func(path, region string, page int) (int, string) {
		if path == "/RDS2/v1/open-api/instance/instance-list" && region == "pool2" {
			return http.StatusOK, `{"statusCode":900,"error":"RDS.Auth.Denied","message":"no permission"}`
		}
		return inner(path, region, page)
	}}
	sink, err := discover(t, f, `{"regions":["pool1","pool2","pool3"],"resources":["cloud_host","cloud_database","cloud_vpc"]}`)
	if err == nil || err.Error() != "region pool2: cloud_database: ctyun: RDS.Auth.Denied (no permission) statusCode 900" {
		t.Fatalf("Discover() error = %v", err)
	}
	wantCalls := []string{
		"/v4/ecs/describe-instances|pool1|1|50", "/RDS2/v1/open-api/instance/instance-list|pool1|1|100", "/v4/vpc/new-list|pool1|1|50",
		"/v4/ecs/describe-instances|pool2|1|50", "/RDS2/v1/open-api/instance/instance-list|pool2|1|100",
	}
	if !slices.Equal(f.calls, wantCalls) {
		t.Fatalf("calls = %v", f.calls)
	}
	// 失败之前已经报过的空范围留着无妨（整次失败不进入对账）；失败的那一类不报。
	if slices.ContainsFunc(sink.empty, func(s string) bool { return strings.Contains(s, "pool2") }) {
		t.Fatalf("empty scopes = %v", sink.empty)
	}
}

// 云数据库的接口成功时 statusCode 是 0（官方 Terraform provider 按它判断），800 也认；其它接口只认 800。
func TestDiscover_DatabaseSuccessCodes(t *testing.T) {
	t.Parallel()
	for _, code := range []string{"0", "800", `"0"`} {
		f := &fakeCloud{respond: func(string, string, int) (int, string) {
			return http.StatusOK, `{"statusCode":` + code + `,"message":"SUCCESS","returnObj":{"total":1,"list":[{"outerProdInstId":"db-1"}]}}`
		}}
		sink, err := discover(t, f, `{"regions":["pool1"],"resources":["cloud_database"]}`)
		if err != nil || len(sink.items) != 1 {
			t.Errorf("statusCode %s: Discover() error = %v, items = %d", code, err, len(sink.items))
		}
	}
	f := &fakeCloud{respond: func(string, string, int) (int, string) {
		return http.StatusOK, `{"statusCode":200,"message":"SUCCESS","returnObj":{"total":0,"list":[]}}`
	}}
	if _, err := discover(t, f, `{"regions":["pool1"],"resources":["cloud_database"]}`); err == nil || !strings.HasSuffix(err.Error(), "ctyun: SUCCESS statusCode 200") {
		t.Errorf("statusCode 200: Discover() error = %v", err)
	}
}

// 翻页：按总数翻到取完为止；页码从 1 起，每页条数随请求带上。
func TestDiscover_Paging(t *testing.T) {
	t.Parallel()
	f := &fakeCloud{respond: pages(map[string][]string{
		"/v4/vpc/new-list": {
			`{"totalCount":5,"vpcs":[{"vpcID":"v1"},{"vpcID":"v2"}]}`,
			`{"totalCount":5,"vpcs":[{"vpcID":"v3"},{"vpcID":"v4"}]}`,
			`{"totalCount":5,"vpcs":[{"vpcID":"v5"}]}`,
			`{"totalCount":5,"vpcs":[{"vpcID":"never"}]}`,
		},
		// POST 的接口页码在请求体里。
		"/v4/eip/new-list": {`{"totalCount":2,"eips":[{"ID":"e1"}]}`, `{"totalCount":2,"eips":[{"ID":"e2"}]}`},
		// 云数据库的页码参数是 pageNow，总数字段是 total。
		"/RDS2/v1/open-api/instance/instance-list": {`{"total":2,"list":[{"outerProdInstId":"db1"}]}`, `{"total":2,"list":[{"outerProdInstId":"db2"}]}`},
	})}
	sink, err := discover(t, f, `{"regions":["pool1"],"resources":["cloud_vpc","cloud_eip","cloud_database"]}`)
	if err != nil {
		t.Fatalf("Discover() error = %v", err)
	}
	wantCalls := []string{
		"/v4/vpc/new-list|pool1|1|50", "/v4/vpc/new-list|pool1|2|50", "/v4/vpc/new-list|pool1|3|50",
		"/v4/eip/new-list|pool1|1|50", "/v4/eip/new-list|pool1|2|50",
		"/RDS2/v1/open-api/instance/instance-list|pool1|1|100", "/RDS2/v1/open-api/instance/instance-list|pool1|2|100",
	}
	if !slices.Equal(f.calls, wantCalls) {
		t.Fatalf("calls = %v", f.calls)
	}
	ids := make([]string, 0, len(sink.items))
	for _, r := range sink.items {
		ids = append(ids, r.ExternalID)
	}
	if !slices.Equal(ids, []string{"v1", "v2", "v3", "v4", "v5", "e1", "e2", "db1", "db2"}) {
		t.Fatalf("ids = %v", ids)
	}
}

// 列表可能不完整的状态一律报错（返回 nil 等于宣布「这是完整的列表」，没列出来的会被判消失），已经写入的不算数。
func TestDiscover_IncompleteListingFails(t *testing.T) {
	t.Parallel()
	full := func(prefix string, total int) string {
		items := make([]string, 0, vpcPageSize)
		for i := 0; i < vpcPageSize; i++ {
			items = append(items, fmt.Sprintf(`{"vpcID":"%s-%d"}`, prefix, i))
		}
		return fmt.Sprintf(`{"totalCount":%d,"vpcs":[%s]}`, total, strings.Join(items, ","))
	}
	const path = "/v4/vpc/new-list"
	for name, tc := range map[string]struct {
		pages []string
		calls int
		want  string
	}{
		// 审查复现的两种：总数 120，第 2 页没有条目数组 / 是空数组。
		"missing list on page 2":  {[]string{full("a", 120), `{"totalCount":120}`}, 2, "listing incomplete: no vpcs in page 2 (got 50 of 120)"},
		"null list on page 2":     {[]string{full("a", 120), `{"totalCount":120,"vpcs":null}`}, 2, "listing incomplete: no vpcs in page 2 (got 50 of 120)"},
		"empty page before total": {[]string{full("a", 120), `{"totalCount":120,"vpcs":[]}`}, 2, "listing incomplete: empty page 2 (got 50 of 120)"},
		"no returnObj on page 2":  {[]string{full("a", 120), `null`}, 2, "listing incomplete: no vpcs in page 2 (got 50 of 120)"},
		"missing total on page 2": {[]string{full("a", 120), `{"vpcs":[{"vpcID":"b-1"}]}`}, 2, "listing incomplete: no totalCount in page 2 (got 50 of 120)"},
		// 服务端无视页码，反复给第 1 页：不能凭「拿到的条数 ≥ 总数」算取完。
		"repeated page": {[]string{full("a", 120), full("a", 120), full("a", 120)}, 2, "listing incomplete: page 2 repeated (got 50 of 120)"},
		// 总数没到就来了空页。
		"short of total": {[]string{full("a", 120), full("b", 120), `{"totalCount":120,"vpcs":[]}`}, 3, "listing incomplete: empty page 3 (got 100 of 120)"},
		// 翻页途中总数变了（有增删，后面的页会错位）：哪怕条数对得上也不算取完。
		"total changed":         {[]string{full("a", 51), `{"totalCount":50,"vpcs":[{"vpcID":"b-1"}]}`}, 2, "listing incomplete: total changed 51 -> 50 (got 50 of 51)"},
		"total changed on tail": {[]string{full("a", 50), `{"totalCount":49,"vpcs":[]}`}, 2, "listing incomplete: total changed 50 -> 49 (got 50 of 50)"},
		"negative total":        {[]string{full("a", -5)}, 1, "decode"},
		"bad totalPage":         {[]string{`{"totalCount":1,"totalPage":"x","vpcs":[{"vpcID":"a"}]}`}, 1, "decode"},
	} {
		f := &fakeCloud{respond: pages(map[string][]string{path: tc.pages})}
		_, err := discover(t, f, `{"regions":["pool1","pool2"],"resources":["cloud_vpc"]}`)
		want := "region pool1: cloud_vpc: ctyun: " + path + ": " + tc.want
		if tc.want == "decode" {
			want = "region pool1: cloud_vpc: ctyun: decode " + path + " response: "
		}
		if err == nil || !strings.HasPrefix(err.Error(), want) || (tc.want != "decode" && err.Error() != want) || len(f.calls) != tc.calls {
			t.Errorf("%s: Discover() error = %v, calls = %d", name, err, len(f.calls))
		}
	}
}

// 翻页途中列表有增删，同一条出现在相邻两页：不算错，但不重复写入，取完与否按不同的标识数判断。
func TestDiscover_PagingCountsDistinctItems(t *testing.T) {
	t.Parallel()
	f := &fakeCloud{respond: pages(map[string][]string{"/v4/vpc/new-list": {
		`{"totalCount":4,"vpcs":[{"vpcID":"v1"},{"vpcID":"v2"}]}`,
		`{"totalCount":4,"vpcs":[{"vpcID":"v2"},{"vpcID":"v3"}]}`,
		`{"totalCount":4,"vpcs":[{"vpcID":"v4"}]}`,
		`{"totalCount":4,"vpcs":[{"vpcID":"never"}]}`,
	}})}
	sink, err := discover(t, f, `{"regions":["pool1"],"resources":["cloud_vpc"]}`)
	if err != nil || len(f.calls) != 3 {
		t.Fatalf("Discover() error = %v, calls = %v", err, f.calls)
	}
	ids := make([]string, 0, len(sink.items))
	for _, r := range sink.items {
		ids = append(ids, r.ExternalID)
	}
	if !slices.Equal(ids, []string{"v1", "v2", "v3", "v4"}) {
		t.Fatalf("ids = %v", ids)
	}
}

// 总数与页里的条数自相矛盾时不能凭它结束（审查复现：120 个专有网络，满的第一页却说总数是 0 / "0" / 50）：
// 一直翻到空页为止。总数其实是「本页条数」的写法也走这条路。
func TestDiscover_ContradictedTotalPagesToTheEnd(t *testing.T) {
	t.Parallel()
	page := func(prefix string, n int, total string) string {
		items := make([]string, 0, n)
		for i := 0; i < n; i++ {
			items = append(items, fmt.Sprintf(`{"vpcID":"%s-%d"}`, prefix, i))
		}
		return fmt.Sprintf(`{"totalCount":%s,"vpcs":[%s]}`, total, strings.Join(items, ","))
	}
	for name, totals := range map[string][3]string{
		"zero":     {"0", "0", "0"},
		"text":     {`"0"`, `"0"`, `"0"`},
		"per page": {"50", "50", "20"},
	} {
		f := &fakeCloud{respond: pages(map[string][]string{"/v4/vpc/new-list": {
			page("a", 50, totals[0]), page("b", 50, totals[1]), page("c", 20, totals[2]),
		}})}
		sink, err := discover(t, f, `{"regions":["pool1"],"resources":["cloud_vpc"]}`)
		if err != nil || len(sink.items) != 120 || len(f.calls) != 4 {
			t.Errorf("%s: Discover() error = %v, items = %d, calls = %d", name, err, len(sink.items), len(f.calls))
		}
	}
}

// 满页且总数刚好取到：有总页数就凭它确认是最后一页；没有就再取一页，是空页才算完。
func TestDiscover_FullLastPage(t *testing.T) {
	t.Parallel()
	full := func(extra string) string {
		items := make([]string, 0, vpcPageSize)
		for i := 0; i < vpcPageSize; i++ {
			items = append(items, fmt.Sprintf(`{"vpcID":"v-%d"}`, i))
		}
		return `{"totalCount":50,` + extra + `"vpcs":[` + strings.Join(items, ",") + `]}`
	}
	for name, tc := range map[string]struct {
		pages []string
		calls int
	}{
		"totalPage reached":  {[]string{full(`"totalPage":1,`)}, 1},
		"probe, empty page":  {[]string{full(""), `{"totalCount":50,"vpcs":[]}`}, 2},
		"totalPage says two": {[]string{full(`"totalPage":"2",`), `{"totalCount":50,"totalPage":2,"vpcs":[]}`}, 2},
	} {
		f := &fakeCloud{respond: pages(map[string][]string{"/v4/vpc/new-list": tc.pages})}
		sink, err := discover(t, f, `{"regions":["pool1"],"resources":["cloud_vpc"]}`)
		if err != nil || len(sink.items) != 50 || len(f.calls) != tc.calls {
			t.Errorf("%s: Discover() error = %v, items = %d, calls = %d", name, err, len(sink.items), len(f.calls))
		}
	}
	// 探到的那一页还有新条目：总数不可信了，接着翻到空页。
	f := &fakeCloud{respond: pages(map[string][]string{"/v4/vpc/new-list": {full(""), `{"totalCount":50,"vpcs":[{"vpcID":"extra"}]}`}})}
	sink, err := discover(t, f, `{"regions":["pool1"],"resources":["cloud_vpc"]}`)
	if err != nil || len(sink.items) != 51 || len(f.calls) != 3 {
		t.Errorf("probe finds more: Discover() error = %v, items = %d, calls = %d", err, len(sink.items), len(f.calls))
	}
}

// 总数给成数字字符串也认；服务端每页给的比请求的少（页上限更小）不会让翻页提前结束。
func TestDiscover_PagingServerSideCap(t *testing.T) {
	t.Parallel()
	f := &fakeCloud{respond: pages(map[string][]string{"/v4/ebs/list-ebs": {
		`{"totalCount":"3","diskList":[{"diskID":"d1"}]}`, `{"totalCount":"3","diskList":[{"diskID":"d2"}]}`, `{"totalCount":"3","diskList":[{"diskID":"d3"}]}`,
	}})}
	sink, err := discover(t, f, `{"regions":["pool1"],"resources":["cloud_disk"]}`)
	if err != nil || len(sink.items) != 3 || len(f.calls) != 3 {
		t.Fatalf("Discover() error = %v, items = %d, calls = %v", err, len(sink.items), f.calls)
	}
}

// 编号与枚举的换算：不认识的不写（空串）。
func TestValueMappings(t *testing.T) {
	t.Parallel()
	for in, want := range map[int]string{1: "Linux", 2: "Windows", 3: "RedHat", 4: "Ubuntu", 5: "CentOS", 6: "Oracle Linux", 0: "", 7: ""} {
		if got := osName(in); got != want {
			t.Errorf("osName(%d) = %q, want %q", in, got, want)
		}
	}
	for in, want := range map[int]string{0: "standalone", 1: "ha", 2: "ha", 4: "readonly", 3: "", -1: ""} {
		if got := archType(in); got != want {
			t.Errorf("archType(%d) = %q, want %q", in, got, want)
		}
	}
	for in, want := range map[int]string{0: "prepaid", 2: "prepaid", 4: "postpaid", 1: "", 3: "", 5: ""} {
		if got := dbChargeType(in); got != want {
			t.Errorf("dbChargeType(%d) = %q, want %q", in, got, want)
		}
	}
	for in, want := range map[string]string{"10.0.0.1": "10.0.0.1", "": "", "null": "", "fe80::1": "", "1.2.3": ""} {
		if got := ipv4OrEmpty(in); got != want {
			t.Errorf("ipv4OrEmpty(%q) = %q, want %q", in, got, want)
		}
	}
	// 状态说明都放得进模型字段（上限 32 字符）。
	for code, s := range dbRunStates {
		if len([]rune(s)) > 32 || s == "" {
			t.Errorf("dbRunStates[%d] = %q", code, s)
		}
	}
}
