package huawei

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/lanyulei/reborn/backend/cmdb/internal/biz"
	"github.com/lanyulei/reborn/backend/cmdb/internal/data/collector/attrs"
	"github.com/lanyulei/reborn/backend/kit/cmdbcontract"
	"github.com/lanyulei/reborn/backend/kit/netguard"
)

// 能采集的类型与契约里声明的一致：契约里多一个，配置校验会放行、采集时才报不支持。
func TestListersCoverProviderModels(t *testing.T) {
	t.Parallel()
	models := cmdbcontract.ProviderModels(cmdbcontract.ProviderHuawei)
	if len(listers) != len(models) {
		t.Fatalf("listers = %d, provider models = %v", len(listers), models)
	}
	for _, m := range models {
		if listers[m] == nil {
			t.Errorf("no lister for %s", m)
		}
	}
}

// scopeSink 记下资源与采集器报告的空范围（biz.ScopeSink）。
type scopeSink struct {
	memSink
	empty []string
}

func (s *scopeSink) EmptyScope(model, attr, value string) {
	s.empty = append(s.empty, model+":"+attr+"="+value)
}

// 各列表接口（版本 + 项目 ID 之后的路径）的空页。
var emptyPages = map[string]string{
	"v1/cloudservers/detail": `{"count":0,"servers":[]}`,
	"v3/instances":           `{"instances":[],"total_count":0}`,
	"v2/cloudvolumes/detail": `{"count":0,"volumes":[]}`,
	"v1/vpcs":                `{"vpcs":[]}`,
	"v1/subnets":             `{"subnets":[]}`,
	"v3/eip/publicips":       `{"publicips":[],"page_info":{"current_count":0}}`,
	"v1/security-groups":     `{"security_groups":[]}`,
}

// enterpriseScoped 各列表接口应带的 enterprise_project_id（不该带的为空）。
var enterpriseScoped = map[string]string{
	"v1/cloudservers/detail": "all_granted_eps", "v2/cloudvolumes/detail": "all_granted_eps",
	"v1/vpcs": "all_granted_eps", "v1/security-groups": "all_granted_eps",
}

// apiServer 模拟 IAM 的项目查询与各产品的列表接口：校验签名、路径里的项目 ID（地域 r 的项目是 p-r）与
// X-Project-Id 头，按到达顺序返回 pages[接口|地域] 的各页（没有登记或翻完了返回空页）；fail 是「接口|地域」，
// 命中返回 403；noProject 里的地域查不到项目。calls 记下每次请求（接口|地域|分页参数|limit）。
type apiServer struct {
	secret    string
	prefix    string
	pages     map[string][]string
	fail      string
	noProject string
	calls     []string
	served    map[string]int
}

func (a *apiServer) start(t *testing.T) *httptest.Server {
	t.Helper()
	a.served = map[string]int{}
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !verify(r, "ak", a.secret) {
			http.Error(w, `{"error_code":"APIG.0301","error_msg":"verify aksk signature fail"}`, http.StatusUnauthorized)
			return
		}
		path, ok := strings.CutPrefix(r.URL.Path, a.prefix)
		if !ok {
			http.NotFound(w, r)
			return
		}
		q := r.URL.Query()
		if path == "/v3/projects" {
			region := q.Get("name")
			a.calls = append(a.calls, "projects|"+region+"||")
			if r.Header.Get("X-Project-Id") != "" || len(q) != 1 {
				http.Error(w, `{"error_code":"TEST.0001","error_msg":"unexpected project lookup"}`, http.StatusBadRequest)
				return
			}
			if region == a.noProject {
				_, _ = w.Write([]byte(`{"links":{},"projects":[]}`))
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"projects": []map[string]any{{"id": "p-" + region, "name": region, "enabled": true}}})
			return
		}
		// /<版本>/<项目 ID>/<接口>
		parts := strings.SplitN(strings.TrimPrefix(path, "/"), "/", 3)
		if len(parts) != 3 || emptyPages[parts[0]+"/"+parts[2]] == "" {
			http.NotFound(w, r)
			return
		}
		api, project := parts[0]+"/"+parts[2], parts[1]
		if r.Header.Get("X-Project-Id") != project || !strings.Contains(r.Header.Get("Authorization"), "SignedHeaders=x-project-id;x-sdk-date,") {
			http.Error(w, `{"error_code":"TEST.0002","error_msg":"project header missing or unsigned"}`, http.StatusBadRequest)
			return
		}
		key := api + "|" + strings.TrimPrefix(project, "p-")
		paging := ""
		for _, name := range []string{"offset", "marker"} {
			if q.Has(name) {
				paging = name + "=" + q.Get(name)
			}
		}
		a.calls = append(a.calls, key+"|"+paging+"|"+q.Get("limit"))
		// 企业项目过滤：SDK 说明了 all_granted_eps 的接口必须带，其余接口不能带。
		if q.Get("enterprise_project_id") != enterpriseScoped[api] {
			http.Error(w, `{"error_code":"TEST.0003","error_msg":"unexpected enterprise_project_id"}`, http.StatusBadRequest)
			return
		}
		if key == a.fail {
			http.Error(w, `{"error_code":"APIG.1005","error_msg":"You do not have permission"}`, http.StatusForbidden)
			return
		}
		n := a.served[key]
		a.served[key]++
		if pages := a.pages[key]; n < len(pages) {
			_, _ = w.Write([]byte(pages[n]))
			return
		}
		_, _ = w.Write([]byte(emptyPages[api]))
	}))
}

func discover(t *testing.T, a *apiServer, config string) (*scopeSink, error) {
	t.Helper()
	srv := a.start(t)
	defer srv.Close()
	c := New(2*time.Second, netguard.Policy{})
	sink := &scopeSink{}
	src := &biz.Source{Provider: cmdbcontract.ProviderHuawei, Config: []byte(fmt.Sprintf(config, srv.URL+a.prefix))}
	return sink, c.Discover(context.Background(), src, a.secret, sink)
}

func byID(items []*biz.Resource) map[string]*biz.Resource {
	out := map[string]*biz.Resource{}
	for _, r := range items {
		out[r.ModelCode+"/"+r.ExternalID] = r
	}
	return out
}

// attrsJSON 属性按落库时的样子（JSON）比较，不受 Go 侧数值类型影响。
func attrsJSON(t *testing.T, r *biz.Resource) map[string]any {
	t.Helper()
	raw, err := json.Marshal(r.Attrs)
	if err != nil {
		t.Fatal(err)
	}
	var out map[string]any
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatal(err)
	}
	return out
}

type wantResource struct {
	name  string
	attrs map[string]any
}

func checkResources(t *testing.T, got map[string]*biz.Resource, want map[string]wantResource) {
	t.Helper()
	if len(got) != len(want) {
		t.Errorf("resources = %d, want %d", len(got), len(want))
	}
	for id, w := range want {
		r := got[id]
		if r == nil {
			t.Errorf("%s: not discovered", id)
			continue
		}
		if r.Name != w.name {
			t.Errorf("%s: name = %q, want %q", id, r.Name, w.name)
		}
		if a := attrsJSON(t, r); !reflect.DeepEqual(a, w.attrs) {
			t.Errorf("%s: attrs = %v\nwant %v", id, a, w.attrs)
		}
	}
}

// 没有配置资源类型的采集源只调云主机接口（外加一次项目查询）：不多拉、不多要权限。
func TestDiscover_DefaultCollectsHostsOnly(t *testing.T) {
	t.Parallel()
	a := &apiServer{secret: "sk", pages: map[string][]string{
		"v1/cloudservers/detail|cn-north-4": {`{"count":1,"servers":[{"id":"s-1"}]}`},
	}}
	sink, err := discover(t, a, `{"regions":["cn-north-4"],"access_key_id":"ak","endpoint":%q}`)
	if err != nil {
		t.Fatalf("Discover() error = %v", err)
	}
	if !slices.Equal(a.calls, []string{"projects|cn-north-4||", "v1/cloudservers/detail|cn-north-4||100", "v1/cloudservers/detail|cn-north-4|marker=s-1|100"}) {
		t.Fatalf("calls = %v", a.calls)
	}
	if len(sink.items) != 1 || sink.items[0].ModelCode != cmdbcontract.ModelCloudHost || len(sink.items[0].Relations) != 0 {
		t.Fatalf("items = %+v", sink.items)
	}
}

// 云主机、云数据库、云硬盘：属性按模型字段归一，厂商没给的不写；项目 ID 每个地域只查一次。
func TestDiscover_ComputeResources(t *testing.T) {
	t.Parallel()
	a := &apiServer{secret: "sk", pages: map[string][]string{
		"v1/cloudservers/detail|cn-north-4": {`{"count":2,"servers":[
			{"id":"s-1","name":"web-1","status":"ACTIVE","created":"2024-02-03T04:05:06Z","OS-EXT-AZ:availability_zone":"cn-north-4a",
			 "OS-EXT-SRV-ATTR:hostname":"web-1-host","flavor":{"id":"s6.large.2","name":"s6.large.2","disk":"0","vcpus":"2","ram":"4096"},
			 "addresses":{"vpc-b":[{"version":"4","addr":"10.9.9.9","OS-EXT-IPS:type":"fixed","primary":false}],
			   "vpc-a":[{"version":"6","addr":"2001:db8::1","OS-EXT-IPS:type":"fixed","primary":true},
			            {"version":"4","addr":"192.168.0.20","OS-EXT-IPS:type":"fixed","primary":false},
			            {"version":"4","addr":"192.168.0.10","OS-EXT-IPS:type":"fixed","primary":true},
			            {"version":"4","addr":"121.0.0.1","OS-EXT-IPS:type":"floating"}]},
			 "metadata":{"image_name":"CentOS 7.9 64bit","os_type":"Linux","vpc_id":"vpc-a","charging_mode":"1"},
			 "security_groups":[{"id":"sg-1","name":"default"}]},
			{"id":"s-2","name":"","flavor":null,"addresses":{},"metadata":{"os_type":"Windows","charging_mode":"0"}}]}`},
		"v3/instances|cn-north-4": {`{"total_count":3,"instances":[
			{"id":"db-1","name":"orders","status":"ACTIVE","type":"Ha","datastore":{"type":"MySQL","version":"8.0","complete_version":"8.0.28"},
			 "flavor_ref":"rds.mysql.n1.large.2.ha","cpu":"2","mem":"4","volume":{"type":"CLOUDSSD","size":100},"port":3306,
			 "private_ips":["192.168.0.30"],"private_dns_names":["db-1.internal.cn-north-4.mysql.rds.myhuaweicloud.com"],"public_ips":["121.0.0.9"],
			 "nodes":[{"id":"n2","role":"slave","availability_zone":"cn-north-4b"},{"id":"n1","role":"master","availability_zone":"cn-north-4a"}],
			 "backup_strategy":{"start_time":"19:00-20:00","keep_days":7},"vpc_id":"vpc-a","subnet_id":"subnet-1","region":"cn-north-4",
			 "charge_info":{"charge_mode":"prePaid"},"created":"2024-02-03T12:05:06+0800","expiration_time":"2025-02-03T12:05:06+0800"},
			{"id":"db-2","name":"ro","status":"BUILD","type":"Replica","datastore":{"type":"PostgreSQL","version":14},
			 "volume":{"type":"ULTRAHIGH","size":"40"},"port":"5432","private_ips":["192.168.0.31"],"public_ips":[],
			 "nodes":[{"role":"readreplica","availability_zone":"cn-north-4c"}],"backup_strategy":{"keep_days":0},
			 "charge_info":{"charge_mode":"postPaid"},"created":"","region":"somewhere-else"},
			{"id":"db-3","type":"Enterprise","datastore":{"type":"GaussDB"},"backup_strategy":null}]}`},
		"v2/cloudvolumes/detail|cn-north-4": {`{"count":3,"volumes":[
			{"id":"vol-1","name":"web-1-sys","status":"in-use","availability_zone":"cn-north-4a","volume_type":"GPSSD","size":40,"bootable":"true",
			 "created_at":"2024-02-03T04:05:06.123456","attachments":[{"server_id":"s-1","device":"/dev/vda"},{"server_id":"s-9","device":"/dev/vdb"}],
			 "metadata":{"__system__encrypted":"1","__system__cmkid":"k","orderID":"CS1"},"iops":{"total_val":3000}},
			{"id":"vol-2","name":"","status":"available","volume_type":"SAS","size":"100","bootable":"false","attachments":[],"metadata":{"__system__encrypted":"0"}},
			{"id":"vol-3","metadata":null,"iops":null}]}`},
	}}
	sink, err := discover(t, a, `{"regions":["cn-north-4"],"resources":["cloud_host","cloud_database","cloud_disk"],"access_key_id":"ak","endpoint":%q}`)
	if err != nil {
		t.Fatalf("Discover() error = %v", err)
	}
	wantCalls := []string{
		"projects|cn-north-4||", "v1/cloudservers/detail|cn-north-4||100", "v1/cloudservers/detail|cn-north-4|marker=s-2|100",
		"v3/instances|cn-north-4||100", "v2/cloudvolumes/detail|cn-north-4||100", "v2/cloudvolumes/detail|cn-north-4|marker=vol-3|100",
	}
	if !slices.Equal(a.calls, wantCalls) {
		t.Fatalf("calls = %v", a.calls)
	}
	checkResources(t, byID(sink.items), map[string]wantResource{
		// 私有地址取主网卡上的 IPv4；内存 MB → GB。
		"cloud_host/s-1": {"web-1", map[string]any{
			"provider": "huawei", "instance_id": "s-1", "region": "cn-north-4", "zone": "cn-north-4a", "hostname": "web-1-host",
			"instance_type": "s6.large.2", "cpu_cores": 2.0, "memory_gb": 4.0, "os": "CentOS 7.9 64bit", "power_state": "ACTIVE",
			"private_ip": "192.168.0.10", "public_ip": "121.0.0.1", "vpc_id": "vpc-a", "charge_type": "prepaid", "created_at": "2024-02-03T04:05:06Z",
		}},
		"cloud_host/s-2": {"s-2", map[string]any{"provider": "huawei", "instance_id": "s-2", "region": "cn-north-4", "os": "Windows", "charge_type": "postpaid"}},
		// 可用区取主节点的；带偏移的时间归一成 UTC；连接地址优先域名。
		"cloud_database/db-1": {"orders", map[string]any{
			"provider": "huawei", "instance_id": "db-1", "region": "cn-north-4", "zone": "cn-north-4a", "db_type": "mysql", "engine_version": "8.0",
			"run_state": "ACTIVE", "arch_type": "ha", "instance_type": "rds.mysql.n1.large.2.ha", "cpu_cores": 2.0, "memory_gb": 4.0,
			"storage_gb": 100.0, "storage_type": "CLOUDSSD", "endpoint": "db-1.internal.cn-north-4.mysql.rds.myhuaweicloud.com", "public_endpoint": "121.0.0.9",
			"port": 3306.0, "vpc_id": "vpc-a", "subnet_id": "subnet-1", "backup_retention_days": 7.0, "charge_type": "prepaid",
			"created_at": "2024-02-03T04:05:06Z", "expire_at": "2025-02-03T04:05:06Z",
		}},
		// region 一律是配置里的地域，不取响应里的。
		"cloud_database/db-2": {"ro", map[string]any{
			"provider": "huawei", "instance_id": "db-2", "region": "cn-north-4", "zone": "cn-north-4c", "db_type": "postgresql", "engine_version": "14",
			"run_state": "BUILD", "arch_type": "readonly", "storage_gb": 40.0, "storage_type": "ULTRAHIGH", "endpoint": "192.168.0.31", "port": 5432.0,
			"backup_retention_days": 0.0, "charge_type": "postpaid",
		}},
		"cloud_database/db-3": {"db-3", map[string]any{"provider": "huawei", "instance_id": "db-3", "region": "cn-north-4", "db_type": "other"}},
		"cloud_disk/vol-1": {"web-1-sys", map[string]any{
			"provider": "huawei", "instance_id": "vol-1", "region": "cn-north-4", "zone": "cn-north-4a", "disk_type": "system", "category": "GPSSD",
			"size_gb": 40.0, "run_state": "in-use", "attached_instance_id": "s-1", "device": "/dev/vda", "iops": 3000.0, "encrypted": true,
			"charge_type": "prepaid", "created_at": "2024-02-03T04:05:06Z",
		}},
		"cloud_disk/vol-2": {"vol-2", map[string]any{
			"provider": "huawei", "instance_id": "vol-2", "region": "cn-north-4", "disk_type": "data", "category": "SAS", "size_gb": 100.0,
			"run_state": "available", "encrypted": false, "charge_type": "postpaid",
		}},
		"cloud_disk/vol-3": {"vol-3", map[string]any{"provider": "huawei", "instance_id": "vol-3", "region": "cn-north-4", "encrypted": false, "charge_type": "postpaid"}},
	})
	// 云硬盘声明挂载的云主机（取第一条挂载）；云数据库声明所属的专有网络；云服务器详情不给子网 ID，云主机不声明子网。
	in := cmdbcontract.DirectionIncoming
	got := byID(sink.items)
	for id, want := range map[string][]cmdbcontract.StagingRelation{
		"cloud_host/s-1":      nil,
		"cloud_database/db-1": {{Type: "vpc_has_database", Direction: in, PeerModel: "cloud_vpc", PeerExternalID: "vpc-a"}},
		"cloud_database/db-2": nil,
		"cloud_disk/vol-1":    {{Type: "host_attaches_disk", Direction: in, PeerModel: "cloud_host", PeerExternalID: "s-1"}},
		"cloud_disk/vol-2":    nil,
	} {
		if rel := got[id].Relations; !reflect.DeepEqual(rel, want) {
			t.Errorf("%s: relations = %+v, want %+v", id, rel, want)
		}
	}
}

// 专有网络、子网、弹性公网 IP、安全组；子网声明所属的专有网络，选了安全组时云主机声明自己关联的安全组，
// 弹性公网 IP 声明绑定到的云主机（绑在别的资源上的不声明关系）。
func TestDiscover_NetworkResources(t *testing.T) {
	t.Parallel()
	a := &apiServer{secret: "sk", pages: map[string][]string{
		"v1/cloudservers/detail|cn-north-4": {`{"count":1,"servers":[{"id":"s-1","security_groups":[{"id":"sg-1","name":"web"},{"id":"sg-2"},{"id":""}]}]}`},
		"v1/vpcs|cn-north-4": {`{"vpcs":[
			{"id":"vpc-a","name":"prod","cidr":"192.168.0.0/16","status":"OK","description":"","routes":[],"created_at":"2024-02-03T04:05:06","tenant_id":"p-cn-north-4"},
			{"id":"vpc-b","name":"","cidr":"","status":"CREATING"}]}`},
		"v1/subnets|cn-north-4": {`{"subnets":[
			{"id":"net-1","name":"app","cidr":"192.168.1.0/24","cidr_v6":"2001:db8:a583::/64","availability_zone":"cn-north-4a","vpc_id":"vpc-a",
			 "status":"ACTIVE","neutron_subnet_id":"sub-1","available_ip_address_count":0,"created_at":"2024-02-03T04:05:06"},
			{"id":"net-2","vpc_id":""}]}`},
		"v3/eip/publicips|cn-north-4": {`{"request_id":"r","total_count":4,"page_info":{"previous_marker":"eip-1","current_count":4},"publicips":[
			{"id":"eip-1","alias":"web","public_ip_address":"121.0.0.1","status":"ACTIVE","publicip_pool_name":"5_bgp","type":"EIP","ip_version":4,
			 "associate_instance_type":"PORT","associate_instance_id":"port-1","billing_info":"","created_at":"2024-02-03T04:05:06Z",
			 "vnic":{"private_ip_address":"192.168.0.10","device_id":"s-1","device_owner":"compute:cn-north-4a","vpc_id":"vpc-a","port_id":"port-1"},
			 "bandwidth":{"id":"bw-1","size":5,"share_type":"PER","charge_mode":"bandwidth","name":"bw"}},
			{"id":"eip-2","public_ip_address":"121.0.0.2","status":"ELB","publicip_pool_name":"5_sbgp","associate_instance_type":"ELB","associate_instance_id":"lb-2",
			 "billing_info":"CS2:xxx","vnic":{"device_id":"lb-2"},"bandwidth":{"size":"200","charge_mode":"traffic"}},
			{"id":"eip-3","public_ip_address":"121.0.0.3","status":"DOWN","associate_instance_type":null,"associate_instance_id":null,"vnic":null,
			 "bandwidth":{"size":10,"charge_mode":"95peak_plus"}},
			{"id":"eip-4","associate_instance_type":"PORT","associate_instance_id":"port-4","vnic":{"device_id":""},"bandwidth":null}]}`},
		"v1/security-groups|cn-north-4": {`{"security_groups":[
			{"id":"sg-1","name":"web","description":"","vpc_id":"vpc-a","security_group_rules":[{"id":"r1","direction":"ingress"},{"id":"r2","direction":"egress"}]},
			{"id":"sg-2","name":"empty","security_group_rules":[]},
			{"id":"sg-3"}]}`},
	}}
	sink, err := discover(t, a, `{"regions":["cn-north-4"],"resources":["cloud_host","cloud_vpc","cloud_subnet","cloud_eip","cloud_security_group"],"access_key_id":"ak","endpoint":%q}`)
	if err != nil {
		t.Fatalf("Discover() error = %v", err)
	}
	// 按 marker 分页的接口翻到空页才结束：每个接口多一次带 marker 的请求。
	wantCalls := []string{
		"projects|cn-north-4||", "v1/cloudservers/detail|cn-north-4||100", "v1/cloudservers/detail|cn-north-4|marker=s-1|100",
		"v1/vpcs|cn-north-4||100", "v1/vpcs|cn-north-4|marker=vpc-b|100",
		"v1/subnets|cn-north-4||100", "v1/subnets|cn-north-4|marker=net-2|100",
		"v3/eip/publicips|cn-north-4||100", "v3/eip/publicips|cn-north-4|marker=eip-4|100",
		"v1/security-groups|cn-north-4||20", "v1/security-groups|cn-north-4|marker=sg-3|20",
	}
	if !slices.Equal(a.calls, wantCalls) {
		t.Fatalf("calls = %v", a.calls)
	}
	got := byID(sink.items)
	checkResources(t, got, map[string]wantResource{
		"cloud_host/s-1": {"s-1", map[string]any{"provider": "huawei", "instance_id": "s-1", "region": "cn-north-4"}},
		"cloud_vpc/vpc-a": {"prod", map[string]any{
			"provider": "huawei", "instance_id": "vpc-a", "region": "cn-north-4", "cidr": "192.168.0.0/16", "run_state": "OK", "created_at": "2024-02-03T04:05:06Z",
		}},
		"cloud_vpc/vpc-b": {"vpc-b", map[string]any{"provider": "huawei", "instance_id": "vpc-b", "region": "cn-north-4", "run_state": "CREATING"}},
		// 可用 IP 数 0 有含义，给出了就写；没给的不写。
		"cloud_subnet/net-1": {"app", map[string]any{
			"provider": "huawei", "instance_id": "net-1", "region": "cn-north-4", "zone": "cn-north-4a", "vpc_id": "vpc-a", "cidr": "192.168.1.0/24",
			"ipv6_cidr": "2001:db8:a583::/64", "available_ips": 0.0, "created_at": "2024-02-03T04:05:06Z",
		}},
		"cloud_subnet/net-2": {"net-2", map[string]any{"provider": "huawei", "instance_id": "net-2", "region": "cn-north-4"}},
		"cloud_eip/eip-1": {"web", map[string]any{
			"provider": "huawei", "instance_id": "eip-1", "region": "cn-north-4", "ip_address": "121.0.0.1", "bandwidth_mbps": 5.0, "isp": "5_bgp",
			"internet_charge_type": "bandwidth", "bound_instance_type": "PORT", "bound_instance_id": "port-1", "run_state": "ACTIVE",
			"charge_type": "postpaid", "created_at": "2024-02-03T04:05:06Z",
		}},
		"cloud_eip/eip-2": {"121.0.0.2", map[string]any{
			"provider": "huawei", "instance_id": "eip-2", "region": "cn-north-4", "ip_address": "121.0.0.2", "bandwidth_mbps": 200.0, "isp": "5_sbgp",
			"internet_charge_type": "traffic", "bound_instance_type": "ELB", "bound_instance_id": "lb-2", "run_state": "ELB", "charge_type": "prepaid",
		}},
		// 枚举里没有的计费方式归 other。
		"cloud_eip/eip-3": {"121.0.0.3", map[string]any{
			"provider": "huawei", "instance_id": "eip-3", "region": "cn-north-4", "ip_address": "121.0.0.3", "bandwidth_mbps": 10.0,
			"internet_charge_type": "other", "run_state": "DOWN", "charge_type": "postpaid",
		}},
		"cloud_eip/eip-4": {"eip-4", map[string]any{
			"provider": "huawei", "instance_id": "eip-4", "region": "cn-north-4", "bound_instance_type": "PORT", "bound_instance_id": "port-4", "charge_type": "postpaid",
		}},
		"cloud_security_group/sg-1": {"web", map[string]any{"provider": "huawei", "instance_id": "sg-1", "region": "cn-north-4", "vpc_id": "vpc-a", "rule_count": 2.0}},
		// 规则数 0 有含义，给出了就写；没给的不写。
		"cloud_security_group/sg-2": {"empty", map[string]any{"provider": "huawei", "instance_id": "sg-2", "region": "cn-north-4", "rule_count": 0.0}},
		"cloud_security_group/sg-3": {"sg-3", map[string]any{"provider": "huawei", "instance_id": "sg-3", "region": "cn-north-4"}},
	})
	in := cmdbcontract.DirectionIncoming
	for id, want := range map[string][]cmdbcontract.StagingRelation{
		"cloud_host/s-1": {
			{Type: "security_group_applies", Direction: in, PeerModel: "cloud_security_group", PeerExternalID: "sg-1"},
			{Type: "security_group_applies", Direction: in, PeerModel: "cloud_security_group", PeerExternalID: "sg-2"},
		},
		"cloud_subnet/net-1": {{Type: "vpc_has_subnet", Direction: in, PeerModel: "cloud_vpc", PeerExternalID: "vpc-a"}},
		"cloud_subnet/net-2": nil,
		"cloud_eip/eip-1":    {{Type: "host_binds_eip", Direction: in, PeerModel: "cloud_host", PeerExternalID: "s-1"}},
		"cloud_eip/eip-2":    nil,
		"cloud_eip/eip-3":    nil,
		"cloud_eip/eip-4":    nil,
		"cloud_vpc/vpc-a":    nil,
	} {
		if got[id] == nil {
			t.Errorf("%s: not discovered", id)
			continue
		}
		if rel := got[id].Relations; !reflect.DeepEqual(rel, want) {
			t.Errorf("%s: relations = %+v, want %+v", id, rel, want)
		}
	}
}

// 没有选安全组的采集源：云主机不声明安全组关系。
func TestDiscover_HostsDeclareSecurityGroupsOnlyWhenCollected(t *testing.T) {
	t.Parallel()
	a := &apiServer{secret: "sk", pages: map[string][]string{
		"v1/cloudservers/detail|cn-north-4": {`{"count":1,"servers":[{"id":"s-1","security_groups":[{"id":"sg-1"}]}]}`},
	}}
	sink, err := discover(t, a, `{"regions":["cn-north-4"],"resources":["cloud_host","cloud_eip"],"access_key_id":"ak","endpoint":%q}`)
	if err != nil {
		t.Fatalf("Discover() error = %v", err)
	}
	if len(sink.items) != 1 || len(sink.items[0].Relations) != 0 {
		t.Fatalf("items = %+v", sink.items[0])
	}
}

// 各种分页方式都翻到头：marker + 总数（ECS / EVS）、偏移量 + 总数（RDS）、只有 marker（VPC / EIP）。
func TestDiscover_Paging(t *testing.T) {
	t.Parallel()
	a := &apiServer{secret: "sk", pages: map[string][]string{
		"v1/cloudservers/detail|cn-north-4": {
			`{"count":3,"servers":[{"id":"s-1"},{"id":"s-2"}]}`,
			`{"count":3,"servers":[{"id":"s-3"}]}`,
		},
		// 翻页途中列表移位，同一条出现两次：不重复写、不重复计数。
		"v2/cloudvolumes/detail|cn-north-4": {
			`{"count":3,"volumes":[{"id":"vol-1"},{"id":"vol-2"}]}`,
			`{"count":3,"volumes":[{"id":"vol-2"},{"id":"vol-3"}]}`,
		},
		"v3/instances|cn-north-4": {
			`{"total_count":2,"instances":[{"id":"db-1"}]}`,
			`{"total_count":2,"instances":[{"id":"db-2"}]}`,
		},
		"v1/vpcs|cn-north-4": {
			`{"vpcs":[{"id":"vpc-1"},{"id":"vpc-2"}]}`,
			`{"vpcs":[{"id":"vpc-3"}]}`,
		},
		// 响应给了下一页的 marker 就用它；没给时用最后一条的 ID。
		"v3/eip/publicips|cn-north-4": {
			`{"publicips":[{"id":"eip-1"},{"id":"eip-2"}],"page_info":{"next_marker":"m-2","current_count":2}}`,
			`{"publicips":[{"id":"eip-3"}],"page_info":{"current_count":1}}`,
		},
	}}
	sink, err := discover(t, a, `{"regions":["cn-north-4"],"resources":["cloud_host","cloud_disk","cloud_database","cloud_vpc","cloud_eip"],"access_key_id":"ak","endpoint":%q}`)
	if err != nil {
		t.Fatalf("Discover() error = %v", err)
	}
	wantCalls := []string{
		"projects|cn-north-4||",
		"v1/cloudservers/detail|cn-north-4||100", "v1/cloudservers/detail|cn-north-4|marker=s-2|100", "v1/cloudservers/detail|cn-north-4|marker=s-3|100",
		"v2/cloudvolumes/detail|cn-north-4||100", "v2/cloudvolumes/detail|cn-north-4|marker=vol-2|100", "v2/cloudvolumes/detail|cn-north-4|marker=vol-3|100",
		"v3/instances|cn-north-4||100", "v3/instances|cn-north-4|offset=1|100",
		"v1/vpcs|cn-north-4||100", "v1/vpcs|cn-north-4|marker=vpc-2|100", "v1/vpcs|cn-north-4|marker=vpc-3|100",
		"v3/eip/publicips|cn-north-4||100", "v3/eip/publicips|cn-north-4|marker=m-2|100", "v3/eip/publicips|cn-north-4|marker=eip-3|100",
	}
	if !slices.Equal(a.calls, wantCalls) {
		t.Fatalf("calls = %v", a.calls)
	}
	ids := make([]string, 0, len(sink.items))
	for _, r := range sink.items {
		ids = append(ids, r.ExternalID)
	}
	want := []string{"s-1", "s-2", "s-3", "vol-1", "vol-2", "vol-3", "db-1", "db-2", "vpc-1", "vpc-2", "vpc-3", "eip-1", "eip-2", "eip-3"}
	if !slices.Equal(ids, want) {
		t.Fatalf("resources = %v", ids)
	}
}

// 列表可能不完整的各种状态都必须报错（带范围），不能当成「取完了」：没列出的资源会被判消失。
func TestDiscover_IncompleteListingFails(t *testing.T) {
	t.Parallel()
	vpcs := `{"vpcs":[{"id":"vpc-1"},{"id":"vpc-2"}]}`
	for name, tc := range map[string]struct {
		model, key string
		pages      []string
		want       string
		puts       int
	}{
		// 服务端无视 marker、反复返回同一页。
		"marker page repeated": {"cloud_vpc", "v1/vpcs", []string{vpcs, vpcs, vpcs}, "page repeated: no new item after 2", 2},
		// 每页都有新条目，但 marker 在兜圈子。
		"marker cycle": {"cloud_eip", "v3/eip/publicips", []string{
			`{"publicips":[{"id":"e-1"}],"page_info":{"next_marker":"m"}}`, `{"publicips":[{"id":"e-2"}],"page_info":{"next_marker":"m"}}`,
		}, "paging marker repeats after 2 items", 2},
		"empty page with next marker": {"cloud_eip", "v3/eip/publicips", []string{
			`{"publicips":[{"id":"e-1"}]}`, `{"publicips":[],"page_info":{"next_marker":"m"}}`,
		}, "empty page but the server gave a next marker", 1},
		"empty first page with next marker": {"cloud_eip", "v3/eip/publicips", []string{
			`{"page_info":{"next_marker":"m"}}`,
		}, "response has no list after 0 items", 0},
		"list key missing on a later page": {"cloud_vpc", "v1/vpcs", []string{vpcs, `{}`}, "response has no list after 2 items", 2},
		"list key null on a later page":    {"cloud_vpc", "v1/vpcs", []string{vpcs, `{"vpcs":null}`}, "response has no list after 2 items", 2},
		"item without id":                  {"cloud_vpc", "v1/vpcs", []string{`{"vpcs":[{"id":"vpc-1"},{"name":"x"}]}`}, "an item has no id", 1},
		"total missing":                    {"cloud_host", "v1/cloudservers/detail", []string{`{"servers":[{"id":"s-1"}]}`}, "response has no total", 0},
		"total null":                       {"cloud_disk", "v2/cloudvolumes/detail", []string{`{"count":null,"volumes":[{"id":"v-1"}]}`}, "response has no total", 0},
		"total negative":                   {"cloud_database", "v3/instances", []string{`{"total_count":-1,"instances":[{"id":"db-1"}]}`}, "negative total -1", 0},
		// 总数、marker 是翻页的控制字段：类型不对就报错，不宽松解码。
		"total not a number":       {"cloud_host", "v1/cloudservers/detail", []string{`{"count":"many","servers":[{"id":"s-1"}]}`}, "huawei: decode ", 0},
		"total a numeric string":   {"cloud_host", "v1/cloudservers/detail", []string{`{"count":"1","servers":[{"id":"s-1"}]}`}, "huawei: decode ", 0},
		"next marker not a string": {"cloud_eip", "v3/eip/publicips", []string{`{"publicips":[{"id":"e-1"}],"page_info":{"next_marker":7}}`}, "huawei: decode ", 0},
		"list not an array":        {"cloud_vpc", "v1/vpcs", []string{`{"vpcs":{}}`}, "huawei: decode ", 0},
		// 总数没取够就来了空页 / 没有列表的页。
		"empty page before the total": {"cloud_host", "v1/cloudservers/detail", []string{
			`{"count":3,"servers":[{"id":"s-1"},{"id":"s-2"}]}`, `{"count":3,"servers":[]}`,
		}, "got 2 of 3", 2},
		"empty first page with a total":     {"cloud_database", "v3/instances", []string{`{"total_count":4,"instances":[]}`}, "got 0 of 4", 0},
		"no list on first page but a total": {"cloud_disk", "v2/cloudvolumes/detail", []string{`{"count":2}`}, "response has no list after 0 items", 0},
		"no list before the total": {"cloud_database", "v3/instances", []string{
			`{"total_count":2,"instances":[{"id":"db-1"}]}`, `{"total_count":2}`,
		}, "response has no list after 1 items", 1},
		// 偏移量翻页途中总数变了（有资源被删，后面的页移位）：即使条数对得上新的总数也报错。
		"offset total shrinks": {"cloud_database", "v3/instances", []string{
			`{"total_count":3,"instances":[{"id":"db-1"},{"id":"db-2"}]}`, `{"total_count":2,"instances":[{"id":"db-3"}]}`,
		}, "total changed 3 -> 2", 2},
		"offset total grows": {"cloud_database", "v3/instances", []string{
			`{"total_count":2,"instances":[{"id":"db-1"}]}`, `{"total_count":3,"instances":[{"id":"db-2"}]}`,
		}, "total changed 2 -> 3", 1},
		// 一页的条数比总数还多：总数不可信，不凭它结束；翻下去遇到重复页照样报错。
		"offset total below page size": {"cloud_database", "v3/instances", []string{
			`{"total_count":1,"instances":[{"id":"db-1"},{"id":"db-2"}]}`, `{"total_count":1,"instances":[{"id":"db-1"},{"id":"db-2"}]}`,
		}, "page repeated: no new item after 2", 2},
		// marker + 总数：翻到空页时取到的比第一页报的总数少。
		"marker listing ends short of the first total": {"cloud_disk", "v2/cloudvolumes/detail", []string{
			`{"count":3,"volumes":[{"id":"v-1"},{"id":"v-2"}]}`, `{"count":2,"volumes":[]}`,
		}, "got 2 of 3", 2},
		// 弹性公网 IP：后面的页既没有列表也没有 page_info，或 page_info 说还有，都不算结束。
		"eip later page without list or page_info": {"cloud_eip", "v3/eip/publicips", []string{
			`{"publicips":[{"id":"e-1"}],"page_info":{"current_count":1}}`, `{"request_id":"r"}`,
		}, "response has no list after 1 items", 1},
		"eip later page without list but a next marker": {"cloud_eip", "v3/eip/publicips", []string{
			`{"publicips":[{"id":"e-1"}],"page_info":{"current_count":1}}`, `{"page_info":{"next_marker":"m"}}`,
		}, "response has no list after 1 items", 1},
		"eip later page without list but a current count": {"cloud_eip", "v3/eip/publicips", []string{
			`{"publicips":[{"id":"e-1"}],"page_info":{"current_count":1}}`, `{"page_info":{"current_count":2}}`,
		}, "response has no list after 1 items", 1},
		"eip later page without list but a larger total": {"cloud_eip", "v3/eip/publicips", []string{
			`{"publicips":[{"id":"e-1"}],"page_info":{"current_count":1}}`, `{"total_count":5,"page_info":{"current_count":0}}`,
		}, "response has no list after 1 items", 1},
		"eip current count not a number": {"cloud_eip", "v3/eip/publicips", []string{`{"publicips":[{"id":"e-1"}],"page_info":{"current_count":"x"}}`}, "huawei: decode ", 0},
		// 偏移量翻页：服务端无视 offset 反复返回第一页——条数凑够了总数，不重复的只有一页。
		"offset page repeated": {"cloud_database", "v3/instances", []string{
			`{"total_count":3,"instances":[{"id":"db-1"},{"id":"db-2"}]}`, `{"total_count":3,"instances":[{"id":"db-1"},{"id":"db-2"}]}`,
		}, "page repeated: no new item after 2", 2},
	} {
		a := &apiServer{secret: "sk", pages: map[string][]string{tc.key + "|cn-north-4": tc.pages}}
		sink, err := discover(t, a, `{"regions":["cn-north-4"],"resources":["`+tc.model+`"],"access_key_id":"ak","endpoint":%q}`)
		if err == nil || !strings.HasPrefix(err.Error(), "region cn-north-4: "+tc.model+": huawei: ") || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: Discover() error = %v, want %q", name, err, tc.want)
		}
		if len(sink.items) != tc.puts {
			t.Errorf("%s: puts = %d, want %d", name, len(sink.items), tc.puts)
		}
	}
}

// 空的第一页，没有任何「还有更多」的信号：不论厂商怎么表达（空数组、没有列表键、null、没有总数），都是
// 「这里没有」，不报错——否则一个本来就没有这类资源的地域会让采集一直失败。
func TestDiscover_EmptyFirstPageIsZeroItems(t *testing.T) {
	t.Parallel()
	for model, key := range map[string]string{
		"cloud_host": "v1/cloudservers/detail", "cloud_database": "v3/instances", "cloud_disk": "v2/cloudvolumes/detail",
		"cloud_vpc": "v1/vpcs", "cloud_eip": "v3/eip/publicips",
	} {
		list := strings.TrimSuffix(key[strings.LastIndex(key, "/")+1:], "detail")
		for _, body := range []string{`{}`, `{"` + list + `":null}`, `{"count":0,"total_count":0}`, `{"count":null,"total_count":null,"page_info":{}}`, emptyPages[key]} {
			a := &apiServer{secret: "sk", pages: map[string][]string{key + "|cn-north-4": {body}}}
			sink, err := discover(t, a, `{"regions":["cn-north-4","cn-south-1"],"resources":["`+model+`"],"access_key_id":"ak","endpoint":%q}`)
			if err != nil || len(sink.items) != 0 {
				t.Errorf("%s %s: error = %v, items = %d", model, body, err, len(sink.items))
			}
			// 只调了一页；空地域照常报给执行器做空集保护。
			if len(a.calls) != 4 || !slices.Equal(sink.empty, []string{model + ":region=cn-north-4", model + ":region=cn-south-1"}) {
				t.Errorf("%s %s: calls = %v, empty scopes = %v", model, body, a.calls, sink.empty)
			}
		}
	}
}

// 总数与页内条数自相矛盾（count 为 0 却给了条目）、或总数其实是「剩余」时：按 marker 翻页的不凭总数结束，
// 翻到空页为止，一条不漏。
func TestDiscover_MarkerListingsEndOnlyOnEmptyPage(t *testing.T) {
	t.Parallel()
	a := &apiServer{secret: "sk", pages: map[string][]string{
		"v1/cloudservers/detail|cn-north-4": {
			`{"count":0,"servers":[{"id":"s-1"},{"id":"s-2"}]}`,
			`{"count":0,"servers":[{"id":"s-3"}]}`,
		},
		"v2/cloudvolumes/detail|cn-north-4": {
			`{"count":1,"volumes":[{"id":"v-1"},{"id":"v-2"}]}`,
			`{"count":1,"volumes":[{"id":"v-3"}]}`,
			`{"count":1}`,
		},
	}}
	sink, err := discover(t, a, `{"regions":["cn-north-4"],"resources":["cloud_host","cloud_disk"],"access_key_id":"ak","endpoint":%q}`)
	if err != nil || len(sink.items) != 6 {
		t.Fatalf("Discover() error = %v, items = %d", err, len(sink.items))
	}
	want := []string{
		"projects|cn-north-4||",
		"v1/cloudservers/detail|cn-north-4||100", "v1/cloudservers/detail|cn-north-4|marker=s-2|100", "v1/cloudservers/detail|cn-north-4|marker=s-3|100",
		"v2/cloudvolumes/detail|cn-north-4||100", "v2/cloudvolumes/detail|cn-north-4|marker=v-2|100", "v2/cloudvolumes/detail|cn-north-4|marker=v-3|100",
	}
	if !slices.Equal(a.calls, want) {
		t.Fatalf("calls = %v", a.calls)
	}
}

// 弹性公网 IP 翻过最后一页：响应不带 publicips，但 page_info 还在且没说还有——算正常结束。
func TestDiscover_EIPEndsOnPageInfoWithoutList(t *testing.T) {
	t.Parallel()
	for _, last := range []string{`{"page_info":{}}`, `{"request_id":"r","publicips":null,"total_count":2,"page_info":{"previous_marker":"e-2","current_count":0}}`, `{"publicips":[],"page_info":{"current_count":0}}`} {
		a := &apiServer{secret: "sk", pages: map[string][]string{"v3/eip/publicips|cn-north-4": {
			`{"total_count":2,"publicips":[{"id":"e-1"},{"id":"e-2"}],"page_info":{"current_count":2}}`, last,
		}}}
		sink, err := discover(t, a, `{"regions":["cn-north-4"],"resources":["cloud_eip"],"access_key_id":"ak","endpoint":%q}`)
		if err != nil || len(sink.items) != 2 || len(a.calls) != 3 {
			t.Errorf("%s: error = %v, items = %d, calls = %v", last, err, len(sink.items), a.calls)
		}
	}
}

// 响应不是合法 JSON：报解码错误（带范围），不当成空。
func TestDiscover_BadResponse(t *testing.T) {
	t.Parallel()
	a := &apiServer{secret: "sk", pages: map[string][]string{"v1/cloudservers/detail|cn-north-4": {`<html>`}}}
	_, err := discover(t, a, `{"regions":["cn-north-4"],"access_key_id":"ak","endpoint":%q}`)
	if err == nil || !strings.HasPrefix(err.Error(), "region cn-north-4: cloud_host: huawei: decode ") {
		t.Fatalf("Discover() error = %v", err)
	}
}

// endpoint 自带路径前缀（经代理接入）：所有请求（含项目查询）都发到它下面，签名按实际路径算。
func TestDiscover_EndpointWithPathPrefix(t *testing.T) {
	t.Parallel()
	a := &apiServer{secret: "sk", prefix: "/hw/proxy", pages: map[string][]string{
		"v1/cloudservers/detail|cn-south-1": {`{"count":1,"servers":[{"id":"s-1"}]}`},
		"v3/instances|cn-south-1":           {`{"total_count":1,"instances":[{"id":"db-1"}]}`},
	}}
	sink, err := discover(t, a, `{"regions":["cn-south-1"],"resources":["cloud_host","cloud_database"],"access_key_id":"ak","endpoint":%q}`)
	if err != nil {
		t.Fatalf("Discover() error = %v", err)
	}
	if len(sink.items) != 2 || len(a.calls) != 4 {
		t.Fatalf("items = %d, calls = %v", len(sink.items), a.calls)
	}
}

func TestEnumMappings(t *testing.T) {
	t.Parallel()
	for in, want := range map[string]string{"MySQL": "mysql", "PostgreSQL": "postgresql", "SQLServer": "sqlserver", "MariaDB": "mariadb", "GaussDB": "other", "": "other"} {
		if got := dbType(in); got != want {
			t.Errorf("dbType(%q) = %q, want %q", in, got, want)
		}
	}
	for in, want := range map[string]string{"Single": "standalone", "Ha": "ha", "Replica": "readonly", "Enterprise": "", "": ""} {
		if got := archType(in); got != want {
			t.Errorf("archType(%q) = %q, want %q", in, got, want)
		}
	}
	for in, want := range map[string]string{"prePaid": "prepaid", "postPaid": "postpaid", "other": "", "": ""} {
		if got := chargeType(in); got != want {
			t.Errorf("chargeType(%q) = %q, want %q", in, got, want)
		}
	}
	// 竞价实例。
	if got := toHost(&server{ID: "s", Metadata: map[string]attrs.String{"charging_mode": "2"}}, "r").Attrs["charge_type"]; got != "spot" {
		t.Errorf("charging_mode 2 = %v, want spot", got)
	}
	// 没有主网卡标记时取排序后第一个网络的第一个地址。
	addrs := map[string][]serverAddress{
		"vpc-b": {{Version: "4", Addr: "10.0.0.2", Type: "fixed"}},
		"vpc-a": {{Version: "4", Addr: "10.0.0.1", Type: "fixed"}, {Version: "4", Addr: "10.0.0.3", Type: "fixed"}},
	}
	if got := serverIP(addrs, "fixed"); got != "10.0.0.1" {
		t.Errorf("serverIP = %q", got)
	}
	if got := serverIP(addrs, "floating"); got != "" {
		t.Errorf("serverIP(floating) = %q", got)
	}
}
