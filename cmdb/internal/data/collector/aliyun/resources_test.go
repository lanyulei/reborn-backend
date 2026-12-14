package aliyun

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
	"github.com/lanyulei/reborn/backend/kit/cmdbcontract"
	"github.com/lanyulei/reborn/backend/kit/netguard"
)

// 能采集的类型与契约里声明的一致：契约里多一个，配置校验会放行、采集时才报不支持。
func TestListersCoverProviderModels(t *testing.T) {
	t.Parallel()
	models := cmdbcontract.ProviderModels(cmdbcontract.ProviderAliyun)
	if len(listers) != len(models) {
		t.Fatalf("listers = %d, provider models = %v", len(listers), models)
	}
	for _, m := range models {
		if listers[m] == nil {
			t.Errorf("no lister for %s", m)
		}
	}
}

// apiServer 模拟各产品的列表接口：按 Action 分发、校验签名与 API 版本，返回 pages[Action|RegionId] 的各页
// （没有登记的组合返回空列表）；fail 是「Action|RegionId」，命中返回 403。calls 记下每次请求。
type apiServer struct {
	secret string
	pages  map[string][]string
	fail   string
	calls  []string
}

var actionVersions = map[string]string{
	"DescribeInstances": "2014-05-26", "DescribeDisks": "2014-05-26", "DescribeDBInstances": "2014-08-15",
	"DescribeVpcs": "2016-04-28", "DescribeVSwitches": "2016-04-28",
	"DescribeEipAddresses": "2016-04-28", "DescribeSecurityGroups": "2014-05-26",
}

var emptyPages = map[string]string{
	"DescribeInstances":      `{"TotalCount":0,"Instances":{"Instance":[]}}`,
	"DescribeDisks":          `{"TotalCount":0,"Disks":{"Disk":[]}}`,
	"DescribeDBInstances":    `{"TotalRecordCount":0,"Items":{"DBInstance":[]}}`,
	"DescribeVpcs":           `{"TotalCount":0,"Vpcs":{"Vpc":[]}}`,
	"DescribeVSwitches":      `{"TotalCount":0,"VSwitches":{"VSwitch":[]}}`,
	"DescribeEipAddresses":   `{"TotalCount":0,"EipAddresses":{"EipAddress":[]}}`,
	"DescribeSecurityGroups": `{"TotalCount":0,"SecurityGroups":{"SecurityGroup":[]}}`,
}

func (a *apiServer) start(t *testing.T) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		params := map[string]string{}
		for k := range r.URL.Query() {
			params[k] = r.URL.Query().Get(k)
		}
		action := params["Action"]
		if Sign(http.MethodGet, params, a.secret) != params["Signature"] || actionVersions[action] != params["Version"] {
			http.Error(w, `{"Code":"SignatureDoesNotMatch","Message":"bad signature or version"}`, http.StatusBadRequest)
			return
		}
		key := action + "|" + params["RegionId"]
		a.calls = append(a.calls, key+"|"+params["PageNumber"]+"|"+params["PageSize"])
		if key == a.fail {
			http.Error(w, `{"Code":"Forbidden.RAM","Message":"not authorized"}`, http.StatusForbidden)
			return
		}
		var page int
		_, _ = fmt.Sscanf(params["PageNumber"], "%d", &page)
		if pages := a.pages[key]; page >= 1 && page <= len(pages) {
			_, _ = w.Write([]byte(pages[page-1]))
			return
		}
		_, _ = w.Write([]byte(emptyPages[action]))
	}))
}

func discover(t *testing.T, a *apiServer, config string) (*scopeSink, error) {
	t.Helper()
	srv := a.start(t)
	defer srv.Close()
	c := New(2*time.Second, netguard.Policy{})
	sink := &scopeSink{}
	src := &biz.Source{Provider: cmdbcontract.ProviderAliyun, Config: []byte(fmt.Sprintf(config, srv.URL))}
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

// 没有配置资源类型的采集源（存量）只调云主机接口：不因为采集器支持了更多类型就多拉、多要权限。
func TestDiscover_DefaultCollectsHostsOnly(t *testing.T) {
	t.Parallel()
	a := &apiServer{secret: "sk", pages: map[string][]string{
		"DescribeInstances|cn-hangzhou": {`{"TotalCount":1,"Instances":{"Instance":[{"InstanceId":"i-1"}]}}`},
	}}
	sink, err := discover(t, a, `{"region_id":"cn-hangzhou","access_key_id":"ak","endpoint":%q}`)
	if err != nil {
		t.Fatalf("Discover() error = %v", err)
	}
	if !slices.Equal(a.calls, []string{"DescribeInstances|cn-hangzhou|1|100"}) {
		t.Fatalf("calls = %v", a.calls)
	}
	if len(sink.items) != 1 || sink.items[0].ModelCode != cmdbcontract.ModelCloudHost {
		t.Fatalf("items = %+v", sink.items)
	}
}

// 多类资源：每个地域按配置顺序逐类拉取，各自映射到自己的类型；属性按模型字段归一，厂商没给的不写。
func TestDiscover_MultipleResources(t *testing.T) {
	t.Parallel()
	a := &apiServer{secret: "sk", pages: map[string][]string{
		"DescribeInstances|cn-hangzhou": {`{"TotalCount":1,"Instances":{"Instance":[{"InstanceId":"i-1","InstanceName":"web","VpcAttributes":{"VSwitchId":"vsw-1"}}]}}`},
		"DescribeDBInstances|cn-hangzhou": {
			`{"TotalRecordCount":2,"Items":{"DBInstance":[{"DBInstanceId":"rm-1","DBInstanceDescription":"orders","Engine":"MySQL","EngineVersion":"8.0",
			  "DBInstanceStatus":"Running","DBInstanceType":"Primary","Category":"HighAvailability","DBInstanceClass":"mysql.n2.medium.2c","DBInstanceCPU":"2",
			  "DBInstanceMemory":4096,"DBInstanceStorageType":"cloud_essd","ConnectionString":"rm-1.mysql.rds.aliyuncs.com","RegionId":"cn-hangzhou",
			  "ZoneId":"cn-hangzhou-h","VpcId":"vpc-1","VSwitchId":"vsw-1","PayType":"Prepaid","CreateTime":"2024-01-02T03:04:05Z","ExpireTime":"2025-01-02T16:00:00Z"}]}}`,
			`{"TotalRecordCount":2,"Items":{"DBInstance":[{"DBInstanceId":"pgm-2","Engine":"PostgreSQL","EngineVersion":15.0,"DBInstanceType":"Readonly",
			  "Category":"Basic","PayType":"Postpaid","CreateTime":"2024-02-03T04:05:06Z","ExpireTime":""}]}}`,
		},
		"DescribeDisks|cn-hangzhou": {`{"TotalCount":"1","Disks":{"Disk":[{"DiskId":"d-1","DiskName":"data","Type":"data","Category":"cloud_essd","Size":"200",
			"Status":"In_use","InstanceId":"i-1","Device":"/dev/xvdb","IOPS":11800,"Encrypted":"true","DeleteWithInstance":false,"DiskChargeType":"PostPaid",
			"RegionId":"cn-hangzhou","ZoneId":"cn-hangzhou-h","CreationTime":"2024-03-04T05:06:07Z","ExpiredTime":"2999-09-08T16:00Z"}]}}`},
		"DescribeVpcs|cn-hangzhou": {`{"TotalCount":1,"Vpcs":{"Vpc":[{"VpcId":"vpc-1","VpcName":"prod","CidrBlock":"10.0.0.0/8","Ipv6CidrBlock":"",
			"IsDefault":true,"Status":"Available","RegionId":"cn-hangzhou","CreationTime":"2023-01-01T00:00:00Z"}]}}`},
		"DescribeVSwitches|cn-hangzhou": {`{"TotalCount":1,"VSwitches":{"VSwitch":[{"VSwitchId":"vsw-1","VSwitchName":"app","VpcId":"vpc-1",
			"CidrBlock":"10.1.0.0/16","ZoneId":"cn-hangzhou-h","AvailableIpAddressCount":65000,"IsDefault":false,"CreationTime":"2023-01-02T00:00:00Z"}]}}`},
	}}
	sink, err := discover(t, a, `{"region_id":"cn-hangzhou","resources":["cloud_host","cloud_database","cloud_disk","cloud_vpc","cloud_subnet"],"access_key_id":"ak","endpoint":%q}`)
	if err != nil {
		t.Fatalf("Discover() error = %v", err)
	}
	wantCalls := []string{
		"DescribeInstances|cn-hangzhou|1|100", "DescribeDBInstances|cn-hangzhou|1|100", "DescribeDBInstances|cn-hangzhou|2|100",
		"DescribeDisks|cn-hangzhou|1|100", "DescribeVpcs|cn-hangzhou|1|50", "DescribeVSwitches|cn-hangzhou|1|50",
	}
	if !slices.Equal(a.calls, wantCalls) {
		t.Fatalf("calls = %v", a.calls)
	}
	got := byID(sink.items)
	if len(got) != 6 {
		t.Fatalf("resources = %d, want 6", len(got))
	}
	// 单地域不报空范围（由执行器按类型的空集保护覆盖）。
	if len(sink.empty) != 0 {
		t.Fatalf("empty scopes = %v", sink.empty)
	}
	for id, want := range map[string]struct {
		name  string
		attrs map[string]any
	}{
		"cloud_database/rm-1": {"orders", map[string]any{
			"provider": "aliyun", "instance_id": "rm-1", "db_type": "mysql", "region": "cn-hangzhou", "zone": "cn-hangzhou-h", "engine_version": "8.0",
			"run_state": "Running", "arch_type": "ha", "instance_type": "mysql.n2.medium.2c", "cpu_cores": 2.0, "memory_gb": 4.0, "storage_type": "cloud_essd",
			"endpoint": "rm-1.mysql.rds.aliyuncs.com", "vpc_id": "vpc-1", "subnet_id": "vsw-1", "charge_type": "prepaid",
			"created_at": "2024-01-02T03:04:05Z", "expire_at": "2025-01-02T16:00:00Z",
		}},
		// 厂商没给的属性不写（不覆盖人工补的值）；版本号给成数字也接受。
		"cloud_database/pgm-2": {"pgm-2", map[string]any{
			"provider": "aliyun", "instance_id": "pgm-2", "db_type": "postgresql", "region": "cn-hangzhou", "engine_version": "15.0",
			"arch_type": "readonly", "charge_type": "postpaid", "created_at": "2024-02-03T04:05:06Z",
		}},
		// 数值 / 布尔给成字符串也接受；不带秒的时间归一成 RFC3339。
		"cloud_disk/d-1": {"data", map[string]any{
			"provider": "aliyun", "instance_id": "d-1", "region": "cn-hangzhou", "zone": "cn-hangzhou-h", "disk_type": "data", "category": "cloud_essd",
			"size_gb": 200.0, "run_state": "In_use", "attached_instance_id": "i-1", "device": "/dev/xvdb", "iops": 11800.0, "encrypted": true,
			"delete_with_instance": false, "charge_type": "postpaid", "created_at": "2024-03-04T05:06:07Z", "expire_at": "2999-09-08T16:00:00Z",
		}},
		"cloud_vpc/vpc-1": {"prod", map[string]any{
			"provider": "aliyun", "instance_id": "vpc-1", "region": "cn-hangzhou", "cidr": "10.0.0.0/8", "is_default": true, "run_state": "Available",
			"created_at": "2023-01-01T00:00:00Z",
		}},
		"cloud_subnet/vsw-1": {"app", map[string]any{
			"provider": "aliyun", "instance_id": "vsw-1", "region": "cn-hangzhou", "zone": "cn-hangzhou-h", "vpc_id": "vpc-1", "cidr": "10.1.0.0/16",
			"available_ips": 65000.0, "is_default": false, "created_at": "2023-01-02T00:00:00Z",
		}},
	} {
		r := got[id]
		if r == nil {
			t.Errorf("%s: not discovered", id)
			continue
		}
		if r.Name != want.name {
			t.Errorf("%s: name = %q, want %q", id, r.Name, want.name)
		}
		if a := attrsJSON(t, r); !reflect.DeepEqual(a, want.attrs) {
			t.Errorf("%s: attrs = %v\nwant %v", id, a, want.attrs)
		}
	}
	// 子网声明所属的专有网络。
	in := cmdbcontract.DirectionIncoming
	for id, want := range map[string][]cmdbcontract.StagingRelation{
		"cloud_subnet/vsw-1":   {{Type: "vpc_has_subnet", Direction: in, PeerModel: "cloud_vpc", PeerExternalID: "vpc-1"}},
		"cloud_host/i-1":       {{Type: "subnet_has_host", Direction: in, PeerModel: "cloud_subnet", PeerExternalID: "vsw-1"}},
		"cloud_disk/d-1":       {{Type: "host_attaches_disk", Direction: in, PeerModel: "cloud_host", PeerExternalID: "i-1"}},
		"cloud_database/rm-1":  {{Type: "vpc_has_database", Direction: in, PeerModel: "cloud_vpc", PeerExternalID: "vpc-1"}},
		"cloud_database/pgm-2": nil,
	} {
		if rel := got[id].Relations; !reflect.DeepEqual(rel, want) {
			t.Errorf("%s: relations = %+v, want %+v", id, rel, want)
		}
	}
}

// 多地域 × 多类资源：空范围按「类型 + 地域」报告——某个地域有云主机、没有云数据库，只报云数据库。
func TestDiscover_EmptyScopePerResource(t *testing.T) {
	t.Parallel()
	a := &apiServer{secret: "sk", pages: map[string][]string{
		"DescribeInstances|cn-hangzhou":   {`{"TotalCount":1,"Instances":{"Instance":[{"InstanceId":"i-h"}]}}`},
		"DescribeDBInstances|cn-hangzhou": {`{"TotalRecordCount":1,"Items":{"DBInstance":[{"DBInstanceId":"rm-h","Engine":"MySQL"}]}}`},
		"DescribeInstances|cn-beijing":    {`{"TotalCount":1,"Instances":{"Instance":[{"InstanceId":"i-b"}]}}`},
	}}
	sink, err := discover(t, a, `{"regions":["cn-hangzhou","cn-beijing"],"resources":["cloud_host","cloud_database"],"access_key_id":"ak","endpoint":%q}`)
	if err != nil {
		t.Fatalf("Discover() error = %v", err)
	}
	wantCalls := []string{
		"DescribeInstances|cn-hangzhou|1|100", "DescribeDBInstances|cn-hangzhou|1|100",
		"DescribeInstances|cn-beijing|1|100", "DescribeDBInstances|cn-beijing|1|100",
	}
	if !slices.Equal(a.calls, wantCalls) {
		t.Fatalf("calls = %v", a.calls)
	}
	if !slices.Equal(sink.empty, []string{"cloud_database:region=cn-beijing"}) {
		t.Fatalf("empty scopes = %v", sink.empty)
	}
	if len(sink.items) != 3 {
		t.Fatalf("items = %d, want 3", len(sink.items))
	}
}

// 任何一类资源失败整次即失败，错误里带地域与类型：缺某个产品的只读权限时能直接看出是哪一类。
func TestDiscover_ResourceFailureFailsTheRun(t *testing.T) {
	t.Parallel()
	a := &apiServer{secret: "sk", fail: "DescribeDBInstances|cn-beijing", pages: map[string][]string{
		"DescribeInstances|cn-hangzhou": {`{"TotalCount":1,"Instances":{"Instance":[{"InstanceId":"i-h"}]}}`},
	}}
	sink, err := discover(t, a, `{"regions":["cn-hangzhou","cn-beijing"],"resources":["cloud_host","cloud_database","cloud_disk"],"access_key_id":"ak","endpoint":%q}`)
	if err == nil || !strings.Contains(err.Error(), "region cn-beijing: cloud_database: aliyun: Forbidden.RAM") {
		t.Fatalf("Discover() error = %v", err)
	}
	// 失败后不再继续拉，也不为失败的那一类报空范围。
	if last := a.calls[len(a.calls)-1]; !strings.HasPrefix(last, "DescribeDBInstances|cn-beijing") {
		t.Fatalf("calls = %v", a.calls)
	}
	for _, e := range sink.empty {
		if strings.Contains(e, "cn-beijing") && strings.HasPrefix(e, "cloud_database") {
			t.Fatalf("empty scopes = %v", sink.empty)
		}
	}
	// 单地域 + 选了类型：错误带类型、不带地域。
	b := &apiServer{secret: "sk", fail: "DescribeDisks|cn-hangzhou"}
	if _, err := discover(t, b, `{"region_id":"cn-hangzhou","resources":["cloud_disk"],"access_key_id":"ak","endpoint":%q}`); err == nil ||
		!strings.HasPrefix(err.Error(), "cloud_disk: aliyun: Forbidden.RAM") {
		t.Fatalf("Discover() error = %v", err)
	}
}

// 响应不是预期的结构（条目字段成了对象等）时如实报错，不当成空列表。
func TestDiscover_MalformedListFails(t *testing.T) {
	t.Parallel()
	a := &apiServer{secret: "sk", pages: map[string][]string{"DescribeVpcs|cn-hangzhou": {`{"TotalCount":1,"Vpcs":{"Vpc":"oops"}}`}}}
	if _, err := discover(t, a, `{"region_id":"cn-hangzhou","resources":["cloud_vpc"],"access_key_id":"ak","endpoint":%q}`); err == nil ||
		!strings.Contains(err.Error(), "decode DescribeVpcs response") {
		t.Fatalf("Discover() error = %v", err)
	}
}

func TestEnumMappings(t *testing.T) {
	t.Parallel()
	for in, want := range map[string]string{"MySQL": "mysql", "PostgreSQL": "postgresql", "SQLServer": "sqlserver", "MariaDB": "mariadb", "PPAS": "other", "": "other"} {
		if got := dbType(in); got != want {
			t.Errorf("dbType(%q) = %q, want %q", in, got, want)
		}
	}
	for _, tc := range []struct{ role, category, want string }{
		{"Primary", "Basic", "standalone"},
		{"Primary", "HighAvailability", "ha"},
		{"Primary", "AlwaysOn", "ha"},
		{"Primary", "Finance", "ha"},
		{"Primary", "cluster", "cluster"},
		{"Primary", "serverless_basic", "serverless"},
		{"Readonly", "HighAvailability", "readonly"},
		{"Primary", "", ""},
	} {
		if got := archType(tc.role, tc.category); got != tc.want {
			t.Errorf("archType(%q, %q) = %q, want %q", tc.role, tc.category, got, tc.want)
		}
	}
	for in, want := range map[string]string{"Prepaid": "prepaid", "PrePaid": "prepaid", "Postpaid": "postpaid", "PostPaid": "postpaid", "Serverless": "", "": ""} {
		if got := chargeType(in); got != want {
			t.Errorf("chargeType(%q) = %q, want %q", in, got, want)
		}
	}
}

// 弹性公网 IP、安全组；选了安全组时云主机声明自己关联的安全组，弹性公网 IP 声明绑定到的云主机（绑在别的资源上的不声明关系）。
func TestDiscover_NetworkResources(t *testing.T) {
	t.Parallel()
	a := &apiServer{secret: "sk", pages: map[string][]string{
		"DescribeInstances|cn-hangzhou": {`{"TotalCount":1,"Instances":{"Instance":[{"InstanceId":"i-1","SecurityGroupIds":{"SecurityGroupId":["sg-1","sg-2"]}}]}}`},
		"DescribeEipAddresses|cn-hangzhou": {`{"TotalCount":3,"EipAddresses":{"EipAddress":[
			{"AllocationId":"eip-1","Name":"web","IpAddress":"47.0.0.2","Status":"InUse","Bandwidth":"5","ISP":"BGP","InternetChargeType":"PayByBandwidth",
			 "ChargeType":"PostPaid","InstanceType":"EcsInstance","InstanceId":"i-1","RegionId":"cn-hangzhou","AllocationTime":"2024-02-03T04:05:06Z","ExpiredTime":""},
			{"AllocationId":"eip-2","IpAddress":"47.0.0.3","Status":"InUse","Bandwidth":"200","InternetChargeType":"PayByTraffic","ChargeType":"PrePaid",
			 "InstanceType":"SlbInstance","InstanceId":"lb-2","ExpiredTime":"2025-02-03T16:00Z"},
			{"AllocationId":"eip-3","IpAddress":"47.0.0.4","Status":"Available","InstanceType":"","InstanceId":""}]}}`},
		"DescribeSecurityGroups|cn-hangzhou": {`{"TotalCount":2,"SecurityGroups":{"SecurityGroup":[
			{"SecurityGroupId":"sg-1","SecurityGroupName":"web","VpcId":"vpc-1","RuleCount":0,"CreationTime":"2023-01-01T00:00:00Z"},
			{"SecurityGroupId":"sg-2","VpcId":"vpc-1"}]}}`},
	}}
	sink, err := discover(t, a, `{"region_id":"cn-hangzhou","resources":["cloud_host","cloud_eip","cloud_security_group"],"access_key_id":"ak","endpoint":%q}`)
	if err != nil {
		t.Fatalf("Discover() error = %v", err)
	}
	wantCalls := []string{
		"DescribeInstances|cn-hangzhou|1|100", "DescribeEipAddresses|cn-hangzhou|1|50",
		"DescribeSecurityGroups|cn-hangzhou|1|50",
	}
	if !slices.Equal(a.calls, wantCalls) {
		t.Fatalf("calls = %v", a.calls)
	}
	got := byID(sink.items)
	if len(got) != 6 {
		t.Fatalf("resources = %d, want 6", len(got))
	}
	for id, want := range map[string]struct {
		name  string
		attrs map[string]any
	}{
		"cloud_eip/eip-1": {"web", map[string]any{
			"provider": "aliyun", "instance_id": "eip-1", "region": "cn-hangzhou", "ip_address": "47.0.0.2", "bandwidth_mbps": 5.0, "isp": "BGP",
			"internet_charge_type": "bandwidth", "bound_instance_type": "EcsInstance", "bound_instance_id": "i-1", "run_state": "InUse",
			"charge_type": "postpaid", "created_at": "2024-02-03T04:05:06Z",
		}},
		"cloud_eip/eip-2": {"47.0.0.3", map[string]any{
			"provider": "aliyun", "instance_id": "eip-2", "region": "cn-hangzhou", "ip_address": "47.0.0.3", "bandwidth_mbps": 200.0,
			"internet_charge_type": "traffic", "bound_instance_type": "SlbInstance", "bound_instance_id": "lb-2", "run_state": "InUse",
			"charge_type": "prepaid", "expire_at": "2025-02-03T16:00:00Z",
		}},
		// 规则数 0 有含义，给出了就写；没给的不写。
		"cloud_security_group/sg-1": {"web", map[string]any{
			"provider": "aliyun", "instance_id": "sg-1", "region": "cn-hangzhou", "vpc_id": "vpc-1", "rule_count": 0.0, "created_at": "2023-01-01T00:00:00Z",
		}},
		"cloud_security_group/sg-2": {"sg-2", map[string]any{"provider": "aliyun", "instance_id": "sg-2", "region": "cn-hangzhou", "vpc_id": "vpc-1"}},
	} {
		r := got[id]
		if r == nil {
			t.Errorf("%s: not discovered", id)
			continue
		}
		if r.Name != want.name {
			t.Errorf("%s: name = %q, want %q", id, r.Name, want.name)
		}
		if a := attrsJSON(t, r); !reflect.DeepEqual(a, want.attrs) {
			t.Errorf("%s: attrs = %v\nwant %v", id, a, want.attrs)
		}
	}
	in := cmdbcontract.DirectionIncoming
	for id, want := range map[string][]cmdbcontract.StagingRelation{
		"cloud_host/i-1": {
			{Type: "security_group_applies", Direction: in, PeerModel: "cloud_security_group", PeerExternalID: "sg-1"},
			{Type: "security_group_applies", Direction: in, PeerModel: "cloud_security_group", PeerExternalID: "sg-2"},
		},
		"cloud_eip/eip-1": {{Type: "host_binds_eip", Direction: in, PeerModel: "cloud_host", PeerExternalID: "i-1"}},
		"cloud_eip/eip-2": nil,
		"cloud_eip/eip-3": nil,
	} {
		if rel := got[id].Relations; !reflect.DeepEqual(rel, want) {
			t.Errorf("%s: relations = %+v, want %+v", id, rel, want)
		}
	}
}

// 没有选安全组的采集源：云主机不声明安全组关系（输出与以前一样）。
func TestDiscover_HostsDeclareSecurityGroupsOnlyWhenCollected(t *testing.T) {
	t.Parallel()
	a := &apiServer{secret: "sk", pages: map[string][]string{
		"DescribeInstances|cn-hangzhou": {`{"TotalCount":1,"Instances":{"Instance":[{"InstanceId":"i-1","SecurityGroupIds":{"SecurityGroupId":["sg-1"]}}]}}`},
	}}
	sink, err := discover(t, a, `{"region_id":"cn-hangzhou","resources":["cloud_host","cloud_eip"],"access_key_id":"ak","endpoint":%q}`)
	if err != nil {
		t.Fatalf("Discover() error = %v", err)
	}
	if len(sink.items) != 1 || len(sink.items[0].Relations) != 0 {
		t.Fatalf("items = %+v", sink.items[0])
	}
}
