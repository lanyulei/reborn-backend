package ecloud

import (
	"context"
	"encoding/json"
	"net/http"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/lanyulei/reborn/backend/cmdb/internal/biz"
	"github.com/lanyulei/reborn/backend/kit/cmdbcontract"
	"github.com/lanyulei/reborn/backend/kit/netguard"
)

const pool = "CIDC-RP-25"

// discover 用 fixtures（路径 → 响应体）跑一次采集，返回写入的资源。
func discover(t *testing.T, fixtures map[string]string, resources ...string) []*biz.Resource {
	t.Helper()
	srv := gateway(t, func(c call) (int, string) {
		body, ok := fixtures[c.path]
		if !ok {
			t.Errorf("unexpected path %s", c.path)
			return http.StatusNotFound, `{}`
		}
		if c.pool != pool {
			t.Errorf("Pool-Id = %s", c.pool)
		}
		return http.StatusOK, body
	})
	sink := &memSink{}
	c := New(2*time.Second, netguard.Policy{})
	if err := c.Discover(context.Background(), source(srv.URL, []string{pool}, resources...), testSecret, sink); err != nil {
		t.Fatalf("Discover() error = %v", err)
	}
	return sink.items
}

func assertResource(t *testing.T, got *biz.Resource, model, id, name string, attrs map[string]any, relations []cmdbcontract.StagingRelation) {
	t.Helper()
	if got.ModelCode != model || got.ExternalID != id || got.Name != name {
		t.Errorf("resource = %s / %s / %s, want %s / %s / %s", got.ModelCode, got.ExternalID, got.Name, model, id, name)
	}
	if !reflect.DeepEqual(map[string]any(toPlain(got.Attrs)), attrs) {
		g, _ := json.Marshal(got.Attrs)
		w, _ := json.Marshal(attrs)
		t.Errorf("%s attrs =\n%s\nwant\n%s", id, g, w)
	}
	if !reflect.DeepEqual(got.Relations, relations) {
		t.Errorf("%s relations = %+v, want %+v", id, got.Relations, relations)
	}
}

func toPlain(m map[string]any) map[string]any {
	out := make(map[string]any, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

// 响应取自帮助中心「查询实例详情列表」的返回示例（补上 chargeMode 与一个绑了公网 IP 的网卡）。
const hostFixture = `{"requestId":"8743a8c3","state":"OK","body":{"total":2,"content":[
 {"zoneId":"cn-jiangsu-1","bootVolumeType":"highPerformance","createdTime":"2026-08-13 16:53:17","description":"",
  "status":"active","instanceId":"623f9990-fca2-4816-a5b3-a7dc111cf158","imageName":"BC-Linux 21.10 U4 64位",
  "imageOsType":"linux","keyName":null,"maxPorts":null,"instanceName":"API-fciMonthUpdate","chargeMode":"MONTH",
  "portDetail":[
   {"privateIp":"192.168.1.129","fipAddress":null,"fipV6Address":null,"fipBandwidthSize":null,"portId":"0aedbebe",
    "fixedIpDetailResps":[
     {"ipAddress":"2444:8c20:1001:122c:3fa3:821f:b272:4a6f","ipVersion":6,"publicIP":null,"subnetId":"c01fa3e9-v6"},
     {"ipAddress":"192.168.1.129","ipVersion":4,"publicIP":null,"subnetId":"4aff321b-v4"}],
    "vpcId":"6f388d62c0224aafb6d81413f16cf6c4","securityGroupIds":["sg-a","sg-b"]},
   {"privateIp":"192.168.2.7","fipAddress":"36.1.2.3","fipBandwidthSize":5,"portId":"p2",
    "fixedIpDetailResps":[{"ipAddress":"192.168.2.7","ipVersion":4,"publicIP":"36.1.2.3","subnetId":"other"}],
    "vpcId":"other-vpc","securityGroupIds":["sg-b","sg-c",""]}],
  "productType":"NORMAL","serverType":"VM","flavorName":"c5.large.2","vcpu":2,"vdisk":40,"vmemory":4096},
 {"instanceId":"i-bare","instanceName":"","status":"stopped","vcpu":"4","vmemory":"512","chargeMode":"HOUR",
  "createdTime":"","portDetail":null}]}}`

func hostAttrs() map[string]any {
	return map[string]any{
		"provider": "ecloud", "instance_id": "623f9990-fca2-4816-a5b3-a7dc111cf158", "region": pool, "zone": "cn-jiangsu-1",
		"instance_type": "c5.large.2", "cpu_cores": 2, "memory_gb": 4, "os": "BC-Linux 21.10 U4 64位", "power_state": "active",
		"private_ip": "192.168.1.129", "public_ip": "36.1.2.3", "vpc_id": "6f388d62c0224aafb6d81413f16cf6c4",
		"subnet_id": "4aff321b-v4", "bandwidth_mbps": 5, "charge_type": "prepaid", "created_at": "2026-08-13T08:53:17Z",
	}
}

// hostSubnetRelation 示例里第一台云主机所在的子网（IPv4 的那个子网 ID）。
var hostSubnetRelation = cmdbcontract.StagingRelation{
	Type: cmdbcontract.RelationSubnetHasHost, Direction: cmdbcontract.DirectionIncoming,
	PeerModel: cmdbcontract.ModelCloudSubnet, PeerExternalID: "4aff321b-v4",
}

// 云主机：声明所在子网；没选安全组的采集源不声明安全组关系；空值、不足 1 GB 的内存不写；没有网卡的不声明关系。
func TestHostMapping(t *testing.T) {
	t.Parallel()
	items := discover(t, map[string]string{hostPath: hostFixture})
	if len(items) != 2 {
		t.Fatalf("items = %d", len(items))
	}
	assertResource(t, items[0], cmdbcontract.ModelCloudHost, "623f9990-fca2-4816-a5b3-a7dc111cf158", "API-fciMonthUpdate", hostAttrs(),
		[]cmdbcontract.StagingRelation{hostSubnetRelation})
	assertResource(t, items[1], cmdbcontract.ModelCloudHost, "i-bare", "i-bare", map[string]any{
		"provider": "ecloud", "instance_id": "i-bare", "region": pool, "cpu_cores": 4, "power_state": "stopped", "charge_type": "postpaid",
	}, nil)
}

// 同时采集安全组时，云主机在子网之后声明各网卡上的安全组（去重）。
func TestHostSecurityGroupRelations(t *testing.T) {
	t.Parallel()
	items := discover(t, map[string]string{hostPath: hostFixture, securityGroupPath: okPage(0)},
		cmdbcontract.ModelCloudHost, cmdbcontract.ModelCloudSecurityGroup)
	if len(items) != 2 {
		t.Fatalf("items = %d", len(items))
	}
	rel := func(id string) cmdbcontract.StagingRelation {
		return cmdbcontract.StagingRelation{
			Type: cmdbcontract.RelationSecurityGroupApplies, Direction: cmdbcontract.DirectionIncoming,
			PeerModel: cmdbcontract.ModelCloudSecurityGroup, PeerExternalID: id,
		}
	}
	assertResource(t, items[0], cmdbcontract.ModelCloudHost, "623f9990-fca2-4816-a5b3-a7dc111cf158", "API-fciMonthUpdate",
		hostAttrs(), []cmdbcontract.StagingRelation{hostSubnetRelation, rel("sg-a"), rel("sg-b"), rel("sg-c")})
	if len(items[1].Relations) != 0 {
		t.Fatalf("host without ports must not declare relations: %+v", items[1].Relations)
	}
}

// 云数据库：响应取自帮助中心「实例列表展示 V2」的返回示例；分页信息在 body.meta 里，参数是 page / pageSize。
func TestDatabaseMapping(t *testing.T) {
	t.Parallel()
	srvBody := `{"state":"OK","body":{"items":[
	 {"id":"277a42db484f417f95eb484e50xxxx","name":"instancename","appName":"ad8d48d0d88-09de3","engine":"MySQL",
	  "version":"8.0.35","status":"Creating","arch":"ms","resourceUseType":"share","measureType":"year",
	  "createdAt":"2025-07-01 10:19:25","endTime":"2026-07-01 10:21:16","az":"az02","vip":"2.2.105.8",
	  "instanceSpec":"独享型 1C|2GB，本地SSD盘","volumeSize":"20GB","storageType":"local",
	  "networkInfo":{"ipv4":"127.0.0.1","ipv6":"fe80::444f:5ff:feab:4f12","port":"8080"}},
	 {"id":"db-2","name":"","engine":"","version":5.7,"status":"Running","arch":"mgr","measureType":"hour","endTime":"--",
	  "vip":"10.0.0.9","volumeSize":"1TB","instanceSpec":"` + strings.Repeat("长", 65) + `","networkInfo":{"port":"0"}},
	 {"id":"db-3","name":"sl","engine":"mysql","arch":"","resourceUseType":"serverless","measureType":"serverless","networkInfo":null}
	],"meta":{"page":1,"pageSize":50,"total":3}},"requestId":"e7169101"}`
	items := discover(t, map[string]string{databasePath: srvBody}, cmdbcontract.ModelCloudDatabase)
	if len(items) != 3 {
		t.Fatalf("items = %d", len(items))
	}
	assertResource(t, items[0], cmdbcontract.ModelCloudDatabase, "277a42db484f417f95eb484e50xxxx", "instancename", map[string]any{
		"provider": "ecloud", "instance_id": "277a42db484f417f95eb484e50xxxx", "region": pool, "zone": "az02", "db_type": "mysql",
		"engine_version": "8.0.35", "run_state": "Creating", "arch_type": "ha", "instance_type": "独享型 1C|2GB，本地SSD盘",
		"storage_gb": 20, "storage_type": "local", "endpoint": "127.0.0.1", "port": 8080, "charge_type": "prepaid",
		"created_at": "2025-07-01T02:19:25Z", "expire_at": "2026-07-01T02:21:16Z",
	}, nil)
	assertResource(t, items[1], cmdbcontract.ModelCloudDatabase, "db-2", "db-2", map[string]any{
		"provider": "ecloud", "instance_id": "db-2", "region": pool, "db_type": "other", "engine_version": "5.7",
		"run_state": "Running", "arch_type": "cluster", "endpoint": "10.0.0.9", "charge_type": "postpaid",
	}, nil)
	assertResource(t, items[2], cmdbcontract.ModelCloudDatabase, "db-3", "sl", map[string]any{
		"provider": "ecloud", "instance_id": "db-3", "region": pool, "db_type": "mysql", "arch_type": "serverless",
	}, nil)
}

func TestDatabasePagingParams(t *testing.T) {
	t.Parallel()
	var queries []string
	srv := gateway(t, func(c call) (int, string) {
		queries = append(queries, c.query["page"]+"/"+c.query["pageSize"])
		if c.query["page"] == "1" {
			return http.StatusOK, `{"state":"OK","body":{"items":[{"id":"a"}],"meta":{"total":2}}}`
		}
		return http.StatusOK, `{"state":"OK","body":{"items":[{"id":"b"}],"meta":{"total":2}}}`
	})
	sink := &memSink{}
	c := New(2*time.Second, netguard.Policy{})
	if err := c.Discover(context.Background(), source(srv.URL, []string{pool}, cmdbcontract.ModelCloudDatabase), testSecret, sink); err != nil {
		t.Fatalf("Discover() error = %v", err)
	}
	if !slices.Equal(queries, []string{"1/50", "2/50"}) || len(sink.items) != 2 {
		t.Fatalf("queries = %v, items = %d", queries, len(sink.items))
	}
}

// 云硬盘：字段名取自帮助中心「硬盘列表带挂载主机信息」；已删除的不采集；每页条数用 size 显式给（缺省是 1）；
// 挂载了云主机的声明 host_attaches_disk（取第一台）。
func TestDiskMapping(t *testing.T) {
	t.Parallel()
	var query map[string]string
	srv := gateway(t, func(c call) (int, string) {
		query = c.query
		return http.StatusOK, `{"body":{"content":[
		 {"attachSevers":[{"serverId":""},{"serverId":"i-1","serverName":"web"},{"serverId":"i-2"}],"createdTime":"2025-03-04 05:06:07",
		  "encryption":true,"id":"vol-1","isDelete":false,"isShare":true,"name":"data-1","periodType":"month","provisionedIops":3000,
		  "region":"N0512-JS-SZFH01","size":100,"status":"in-use","type":"ssdebs"},
		 {"id":"vol-2","name":"","size":"40","status":"available","type":"capebs","periodType":"unknown","attachSevers":null},
		 {"id":"vol-gone","isDelete":true,"size":10}
		],"total":3},"errorCode":null,"errorMessage":null,"requestId":"r","state":"OK"}`
	})
	sink := &memSink{}
	c := New(2*time.Second, netguard.Policy{})
	if err := c.Discover(context.Background(), source(srv.URL, []string{pool}, cmdbcontract.ModelCloudDisk), testSecret, sink); err != nil {
		t.Fatalf("Discover() error = %v", err)
	}
	if query["page"] != "1" || query["size"] != "50" {
		t.Fatalf("query = %v", query)
	}
	if len(sink.items) != 2 {
		t.Fatalf("items = %d", len(sink.items))
	}
	assertResource(t, sink.items[0], cmdbcontract.ModelCloudDisk, "vol-1", "data-1", map[string]any{
		"provider": "ecloud", "instance_id": "vol-1", "region": pool, "category": "ssdebs", "size_gb": 100,
		"run_state": "in-use", "attached_instance_id": "i-1", "iops": 3000, "charge_type": "prepaid",
		"created_at": "2025-03-03T21:06:07Z",
	}, []cmdbcontract.StagingRelation{{
		Type: cmdbcontract.RelationHostAttachesDisk, Direction: cmdbcontract.DirectionIncoming,
		PeerModel: cmdbcontract.ModelCloudHost, PeerExternalID: "i-1",
	}})
	assertResource(t, sink.items[1], cmdbcontract.ModelCloudDisk, "vol-2", "vol-2", map[string]any{
		"provider": "ecloud", "instance_id": "vol-2", "region": pool, "category": "capebs", "size_gb": 40, "run_state": "available",
	}, nil)
}

// 专有网络与子网：响应取自帮助中心「分页查询 VPC 列表」「分页查询子网列表」的返回示例；子网声明所属的专有网络。
func TestVPCAndSubnetMapping(t *testing.T) {
	t.Parallel()
	items := discover(t, map[string]string{
		vpcPath: `{"requestId":"reqId-4023","state":"OK","body":{"total":2,"content":[
		 {"id":"ab2415275bd741ccabb04574ecdaf3ed","name":"test01","instanceName":"虚拟私有云test1","description":"",
		  "createdTime":"2021-06-06 20:45:11","deleted":false,"routerId":"dec45420","scale":"high","ecStatus":"ACTIVE",
		  "adminStateUp":true,"region":"N029-SX-XAXX01","edge":false,"vaz":null},
		 {"id":"vpc-deleted","name":"old","deleted":true}],"empty":false}}`,
		subnetPath: `{"requestId":"reqId-53b4","state":"OK","body":{"total":3,"content":[
		 {"id":"331a7193-10b9-429e-b6d3-fd8fa36235d3","name":"Subnet_ul9j","networkId":"610baa29","cidr":"192.168.55.0/24",
		  "ipVersion":4,"gatewayIp":"192.168.55.1","createdTime":"2024-06-13 18:08:46","deleted":false,"region":"S022-TJ-THXQ01",
		  "networkType":"VM","tags":[],"vpcId":"ab2415275bd741ccabb04574ecdaf3ed"},
		 {"id":"sub-v6","name":"","cidr":"2444:8c20:1001:122c::/64","ipVersion":6,"deleted":false,"region":null,"vpcId":""},
		 {"id":"sub-deleted","deleted":true}],"empty":false}}`,
	}, cmdbcontract.ModelCloudVPC, cmdbcontract.ModelCloudSubnet)
	if len(items) != 3 {
		t.Fatalf("items = %d", len(items))
	}
	assertResource(t, items[0], cmdbcontract.ModelCloudVPC, "ab2415275bd741ccabb04574ecdaf3ed", "test01", map[string]any{
		"provider": "ecloud", "instance_id": "ab2415275bd741ccabb04574ecdaf3ed", "region": pool, "run_state": "ACTIVE",
		"created_at": "2021-06-06T12:45:11Z",
	}, nil)
	assertResource(t, items[1], cmdbcontract.ModelCloudSubnet, "331a7193-10b9-429e-b6d3-fd8fa36235d3", "Subnet_ul9j", map[string]any{
		"provider": "ecloud", "instance_id": "331a7193-10b9-429e-b6d3-fd8fa36235d3", "region": pool, "zone": "S022-TJ-THXQ01",
		"vpc_id": "ab2415275bd741ccabb04574ecdaf3ed", "cidr": "192.168.55.0/24", "created_at": "2024-06-13T10:08:46Z",
	}, []cmdbcontract.StagingRelation{{
		Type: cmdbcontract.RelationVPCHasSubnet, Direction: cmdbcontract.DirectionIncoming,
		PeerModel: cmdbcontract.ModelCloudVPC, PeerExternalID: "ab2415275bd741ccabb04574ecdaf3ed",
	}})
	assertResource(t, items[2], cmdbcontract.ModelCloudSubnet, "sub-v6", "sub-v6", map[string]any{
		"provider": "ecloud", "instance_id": "sub-v6", "region": pool, "ipv6_cidr": "2444:8c20:1001:122c::/64",
	}, nil)
}

// 弹性公网 IP：响应取自帮助中心「查询公网 IP 列表（含带宽信息）」的返回示例；绑在云主机上的声明 host_binds_eip。
func TestEIPMapping(t *testing.T) {
	t.Parallel()
	var query map[string]string
	srv := gateway(t, func(c call) (int, string) {
		query = c.query
		return http.StatusOK, `{"requestId":"reqId-dff5","state":"OK","body":{"total":3,"content":[
		 {"id":"08bdb057-730b-4e49-ab3d-0cb636419714","name":"10.253.130.248","ipv6":null,"ipType":"MOBILE",
		  "chargeModeEnum":"bandwidthCharge","createdTime":"2024-11-22 11:25:56","status":"BINDING","bandwidthSize":5120,
		  "bandwidthType":"shared","region":"N001-JS-WXCS01","bindType":"vm","resourceId":"20368c7c-a84e-46a2-a406-2d45bf317f29",
		  "resourceName":null,"frozen":false,"bound":true,"description":"","bandwidthMbSize":5,"vaz":null},
		 {"id":"eip-lb","name":"36.9.9.9","description":"入口","ipType":"MULTI_LINE","chargeModeEnum":"trafficCharge",
		  "status":"BINDING","bandwidthSize":"2048","bandwidthMbSize":null,"bindType":"elb","resourceId":"lb-1"},
		 {"id":"eip-free","name":"not-an-ip","status":"UNBOUND","bindType":null,"resourceId":null,"chargeModeEnum":"other"}
		],"empty":false}}`
	})
	sink := &memSink{}
	c := New(2*time.Second, netguard.Policy{})
	if err := c.Discover(context.Background(), source(srv.URL, []string{pool}, cmdbcontract.ModelCloudEIP), testSecret, sink); err != nil {
		t.Fatalf("Discover() error = %v", err)
	}
	if query["page"] != "1" || query["size"] != "50" {
		t.Fatalf("query = %v", query)
	}
	if len(sink.items) != 3 {
		t.Fatalf("items = %d", len(sink.items))
	}
	assertResource(t, sink.items[0], cmdbcontract.ModelCloudEIP, "08bdb057-730b-4e49-ab3d-0cb636419714", "10.253.130.248", map[string]any{
		"provider": "ecloud", "instance_id": "08bdb057-730b-4e49-ab3d-0cb636419714", "region": pool, "ip_address": "10.253.130.248",
		"bandwidth_mbps": 5, "isp": "MOBILE", "internet_charge_type": "bandwidth", "bound_instance_type": "vm",
		"bound_instance_id": "20368c7c-a84e-46a2-a406-2d45bf317f29", "run_state": "BINDING", "created_at": "2024-11-22T03:25:56Z",
	}, []cmdbcontract.StagingRelation{{
		Type: cmdbcontract.RelationHostBindsEIP, Direction: cmdbcontract.DirectionIncoming,
		PeerModel: cmdbcontract.ModelCloudHost, PeerExternalID: "20368c7c-a84e-46a2-a406-2d45bf317f29",
	}})
	assertResource(t, sink.items[1], cmdbcontract.ModelCloudEIP, "eip-lb", "入口", map[string]any{
		"provider": "ecloud", "instance_id": "eip-lb", "region": pool, "ip_address": "36.9.9.9", "bandwidth_mbps": 2, "isp": "MULTI_LINE",
		"internet_charge_type": "traffic", "bound_instance_type": "elb", "bound_instance_id": "lb-1", "run_state": "BINDING",
	}, nil)
	assertResource(t, sink.items[2], cmdbcontract.ModelCloudEIP, "eip-free", "eip-free", map[string]any{
		"provider": "ecloud", "instance_id": "eip-free", "region": pool, "run_state": "UNBOUND",
	}, nil)
}

// 安全组：响应取自帮助中心「查询安全组列表」的返回示例；分页参数是 page / pageSize。
func TestSecurityGroupMapping(t *testing.T) {
	t.Parallel()
	var query map[string]string
	srv := gateway(t, func(c call) (int, string) {
		query = c.query
		return http.StatusOK, `{"requestId":"reqId-2de7","state":"OK","body":{"total":2,"content":[
		 {"id":"788e61a3-1a96-4f9d-a740-d0a54e04ef22","name":"default","createdTime":"2023-06-21 17:03:11",
		  "description":"Default security group","type":"VM","defaulted":true,"stateful":true,"region":null,"countEcs":1},
		 {"id":"sg-2","name":"","createdTime":null}],"empty":false}}`
	})
	sink := &memSink{}
	c := New(2*time.Second, netguard.Policy{})
	if err := c.Discover(context.Background(), source(srv.URL, []string{pool}, cmdbcontract.ModelCloudSecurityGroup), testSecret, sink); err != nil {
		t.Fatalf("Discover() error = %v", err)
	}
	if query["page"] != "1" || query["pageSize"] != "50" {
		t.Fatalf("query = %v", query)
	}
	if len(sink.items) != 2 {
		t.Fatalf("items = %d", len(sink.items))
	}
	assertResource(t, sink.items[0], cmdbcontract.ModelCloudSecurityGroup, "788e61a3-1a96-4f9d-a740-d0a54e04ef22", "default", map[string]any{
		"provider": "ecloud", "instance_id": "788e61a3-1a96-4f9d-a740-d0a54e04ef22", "region": pool, "created_at": "2023-06-21T09:03:11Z",
	}, nil)
	assertResource(t, sink.items[1], cmdbcontract.ModelCloudSecurityGroup, "sg-2", "sg-2", map[string]any{
		"provider": "ecloud", "instance_id": "sg-2", "region": pool,
	}, nil)
}

// 成功但 body 为 null（没有数据）按空列表处理。
func TestNullBodyIsEmpty(t *testing.T) {
	t.Parallel()
	items := discover(t, map[string]string{
		hostPath: `{"state":"OK","body":null}`, databasePath: `{"state":"OK"}`,
	}, cmdbcontract.ModelCloudHost, cmdbcontract.ModelCloudDatabase)
	if len(items) != 0 {
		t.Fatalf("items = %d", len(items))
	}
}

func TestHelpers(t *testing.T) {
	t.Parallel()
	for in, want := range map[string]string{"MONTH": "prepaid", "year": "prepaid", "Hour": "postpaid", "serverless": "", "unknown": "", "": ""} {
		if got := chargeType(in); got != want {
			t.Errorf("chargeType(%q) = %q, want %q", in, got, want)
		}
	}
	for in, want := range map[string]int{"20GB": 20, " 100 gb ": 100, "50G": 50, "1TB": 0, "": 0, "GB": 0} {
		if got := gigabytes(in); got != want {
			t.Errorf("gigabytes(%q) = %d, want %d", in, got, want)
		}
	}
	for in, want := range map[string]string{"10.0.0.1": "10.0.0.1", " 2444::1 ": "2444::1", "10.0.0.1/24": "", "": "", "n/a": ""} {
		if got := ipOrEmpty(in); got != want {
			t.Errorf("ipOrEmpty(%q) = %q, want %q", in, got, want)
		}
	}
	if archType("single", "") != "standalone" || archType("MS", "serverless") != "ha" || archType("proxy", "share") != "" {
		t.Error("archType mapping")
	}
	if dbType("PostgreSQL") != "postgresql" || dbType("tidb") != "other" {
		t.Error("dbType mapping")
	}
}
