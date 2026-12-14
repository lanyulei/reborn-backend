package tencent

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/lanyulei/reborn/backend/cmdb/internal/biz"
	"github.com/lanyulei/reborn/backend/kit/cmdbcontract"
	"github.com/lanyulei/reborn/backend/kit/netguard"
)

// 能采集的类型与契约里声明的一致。
func TestListersCoverProviderModels(t *testing.T) {
	t.Parallel()
	models := cmdbcontract.ProviderModels(cmdbcontract.ProviderTencent)
	if len(listers) != len(models) {
		t.Fatalf("listers = %d, provider models = %v", len(listers), models)
	}
	for _, m := range models {
		if listers[m] == nil {
			t.Errorf("no lister for %s", m)
		}
	}
}

// 各接口所属的产品（签名里的服务名）、API 版本与空响应。
var actions = map[string]struct{ service, version, empty string }{
	"DescribeInstances":      {"cvm", "2017-03-12", `{"Response":{"TotalCount":0,"InstanceSet":[]}}`},
	"DescribeDBInstances":    {"cdb", "2017-03-20", `{"Response":{"TotalCount":0,"Items":[]}}`},
	"DescribeDisks":          {"cbs", "2017-03-12", `{"Response":{"TotalCount":0,"DiskSet":[]}}`},
	"DescribeVpcs":           {"vpc", "2017-03-12", `{"Response":{"TotalCount":0,"VpcSet":[]}}`},
	"DescribeSubnets":        {"vpc", "2017-03-12", `{"Response":{"TotalCount":0,"SubnetSet":[]}}`},
	"DescribeAddresses":      {"vpc", "2017-03-12", `{"Response":{"TotalCount":0,"AddressSet":[]}}`},
	"DescribeSecurityGroups": {"vpc", "2017-03-12", `{"Response":{"TotalCount":0,"SecurityGroupSet":[]}}`},
}

// apiServer 模拟各产品的列表接口：按 X-TC-Action 分发，校验该产品的签名与 API 版本，返回
// pages[Action|地域] 的各页（没有登记的返回空列表）；fail 是「Action|地域」，命中返回鉴权错误。calls 记下每次请求。
type apiServer struct {
	secret string
	pages  map[string][]string
	fail   string
	calls  []string
}

func (a *apiServer) start(t *testing.T) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		action := r.Header.Get("X-TC-Action")
		api, ok := actions[action]
		ts, _ := strconv.ParseInt(r.Header.Get("X-TC-Timestamp"), 10, 64)
		if !ok || r.Header.Get("X-TC-Version") != api.version ||
			r.Header.Get("Authorization") != Sign("sid", a.secret, api.service, action, r.Host, body, time.Unix(ts, 0)) {
			_, _ = w.Write([]byte(`{"Response":{"Error":{"Code":"AuthFailure.SignatureFailure","Message":"bad signature or version"}}}`))
			return
		}
		key := action + "|" + r.Header.Get("X-TC-Region")
		a.calls = append(a.calls, key+"|"+string(body))
		if key == a.fail {
			_, _ = w.Write([]byte(`{"Response":{"Error":{"Code":"UnauthorizedOperation","Message":"not authorized"}}}`))
			return
		}
		// 分页参数整数或字符串都认（VPC 的接口是字符串）。
		var req struct{ Offset, Limit any }
		_ = json.Unmarshal(body, &req)
		offset, _ := strconv.Atoi(fmt.Sprint(req.Offset))
		if pages := a.pages[key]; offset%100 == 0 && offset/100 < len(pages) {
			_, _ = w.Write([]byte(pages[offset/100]))
			return
		}
		_, _ = w.Write([]byte(api.empty))
	}))
}

func discover(t *testing.T, a *apiServer, config string) (*scopeSink, error) {
	t.Helper()
	srv := a.start(t)
	defer srv.Close()
	c := New(2*time.Second, netguard.Policy{})
	sink := &scopeSink{}
	src := &biz.Source{Provider: cmdbcontract.ProviderTencent, Config: []byte(fmt.Sprintf(config, srv.URL))}
	return sink, c.Discover(context.Background(), src, a.secret, sink)
}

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

// 没有配置资源类型的采集源（存量）只调云主机接口，请求体与以前一致。
func TestDiscover_DefaultCollectsHostsOnly(t *testing.T) {
	t.Parallel()
	a := &apiServer{secret: "sk", pages: map[string][]string{
		"DescribeInstances|ap-guangzhou": {`{"Response":{"TotalCount":1,"InstanceSet":[{"InstanceId":"ins-1"}]}}`},
	}}
	sink, err := discover(t, a, `{"region":"ap-guangzhou","secret_id":"sid","endpoint":%q}`)
	if err != nil {
		t.Fatalf("Discover() error = %v", err)
	}
	if !slices.Equal(a.calls, []string{`DescribeInstances|ap-guangzhou|{"Limit":100,"Offset":0}`}) {
		t.Fatalf("calls = %v", a.calls)
	}
	if len(sink.items) != 1 || sink.items[0].ModelCode != cmdbcontract.ModelCloudHost {
		t.Fatalf("items = %+v", sink.items)
	}
}

// 多类资源：按配置顺序逐类拉取，各自用自己产品的签名、版本与分页写法，映射到自己的类型。
func TestDiscover_MultipleResources(t *testing.T) {
	t.Parallel()
	a := &apiServer{secret: "sk", pages: map[string][]string{
		"DescribeInstances|ap-guangzhou": {`{"Response":{"TotalCount":1,"InstanceSet":[{"InstanceId":"ins-1","InstanceName":"web","VirtualPrivateCloud":{"SubnetId":"subnet-1"}}]}}`},
		"DescribeDBInstances|ap-guangzhou": {
			`{"Response":{"TotalCount":2,"Items":[{"InstanceId":"cdb-1","InstanceName":"orders","Status":1,"EngineVersion":"8.0","InstanceType":1,
			  "DeviceType":"UNIVERSAL","Cpu":2,"Memory":4000,"Volume":200,"DiskType":"CLOUD_SSD","Vip":"10.0.0.8","Vport":3306,"WanStatus":1,
			  "WanDomain":"gz-cdb-1.sql.tencentcdb.com","Zone":"ap-guangzhou-3","UniqVpcId":"vpc-1","UniqSubnetId":"subnet-1","PayType":0,
			  "CreateTime":"2024-01-02 11:04:05","DeadlineTime":"2025-01-02 00:00:00"}]}}`,
			`{"Response":{"TotalCount":2,"Items":[{"InstanceId":"cdb-2","Status":0,"InstanceType":3,"DeviceType":"BASIC_V2","Memory":1000,
			  "WanStatus":0,"WanDomain":"unused.example","PayType":1,"CreateTime":"2024-02-03 12:05:06","DeadlineTime":"0000-00-00 00:00:00"}]}}`,
		},
		"DescribeDisks|ap-guangzhou": {`{"Response":{"TotalCount":1,"DiskSet":[{"DiskId":"disk-1","DiskName":"data","DiskUsage":"DATA_DISK",
			"DiskType":"CLOUD_SSD","DiskSize":200,"DiskState":"ATTACHED","InstanceId":"ins-1","Encrypt":true,"DeleteWithInstance":false,
			"DiskChargeType":"POSTPAID_BY_HOUR","CreateTime":"2024-03-04 13:06:07","DeadlineTime":null,"Placement":{"Zone":"ap-guangzhou-3"}}]}}`},
		"DescribeVpcs|ap-guangzhou": {`{"Response":{"TotalCount":1,"VpcSet":[{"VpcId":"vpc-1","VpcName":"prod","CidrBlock":"10.0.0.0/8",
			"IsDefault":false,"CreatedTime":"2023-01-01 08:00:00"}]}}`},
		"DescribeSubnets|ap-guangzhou": {`{"Response":{"TotalCount":1,"SubnetSet":[{"SubnetId":"subnet-1","SubnetName":"app","VpcId":"vpc-1",
			"CidrBlock":"10.1.0.0/16","Zone":"ap-guangzhou-3","AvailableIpAddressCount":65000,"IsDefault":true,"CreatedTime":"2023-01-02 08:00:00"}]}}`},
	}}
	sink, err := discover(t, a, `{"region":"ap-guangzhou","resources":["cloud_host","cloud_database","cloud_disk","cloud_vpc","cloud_subnet"],"secret_id":"sid","endpoint":%q}`)
	if err != nil {
		t.Fatalf("Discover() error = %v", err)
	}
	wantCalls := []string{
		`DescribeInstances|ap-guangzhou|{"Limit":100,"Offset":0}`,
		`DescribeDBInstances|ap-guangzhou|{"Limit":100,"Offset":0}`, `DescribeDBInstances|ap-guangzhou|{"Limit":100,"Offset":100}`,
		`DescribeDisks|ap-guangzhou|{"Limit":100,"Offset":0}`,
		`DescribeVpcs|ap-guangzhou|{"Limit":"100","Offset":"0"}`, `DescribeSubnets|ap-guangzhou|{"Limit":"100","Offset":"0"}`,
	}
	if !slices.Equal(a.calls, wantCalls) {
		t.Fatalf("calls = %v", a.calls)
	}
	got := map[string]*biz.Resource{}
	for _, r := range sink.items {
		got[r.ModelCode+"/"+r.ExternalID] = r
	}
	if len(got) != 6 || len(sink.empty) != 0 {
		t.Fatalf("resources = %d, empty scopes = %v", len(got), sink.empty)
	}
	for id, want := range map[string]struct {
		name  string
		attrs map[string]any
	}{
		// 不带时区的时间按北京时间换算成 UTC。
		"cloud_database/cdb-1": {"orders", map[string]any{
			"provider": "tencent", "instance_id": "cdb-1", "region": "ap-guangzhou", "db_type": "mysql", "zone": "ap-guangzhou-3", "engine_version": "8.0",
			"run_state": "running", "arch_type": "ha", "instance_type": "UNIVERSAL", "cpu_cores": 2.0, "memory_gb": 4.0, "storage_gb": 200.0,
			"storage_type": "CLOUD_SSD", "endpoint": "10.0.0.8", "port": 3306.0, "public_endpoint": "gz-cdb-1.sql.tencentcdb.com", "vpc_id": "vpc-1",
			"subnet_id": "subnet-1", "charge_type": "prepaid", "created_at": "2024-01-02T03:04:05Z", "expire_at": "2025-01-01T16:00:00Z",
		}},
		// 状态 0、付费方式 1 都有含义；没开外网不写外网地址；零值到期时间不写。
		"cloud_database/cdb-2": {"cdb-2", map[string]any{
			"provider": "tencent", "instance_id": "cdb-2", "region": "ap-guangzhou", "db_type": "mysql", "run_state": "creating", "arch_type": "readonly",
			"instance_type": "BASIC_V2", "memory_gb": 1.0, "charge_type": "postpaid", "created_at": "2024-02-03T04:05:06Z",
		}},
		"cloud_disk/disk-1": {"data", map[string]any{
			"provider": "tencent", "instance_id": "disk-1", "region": "ap-guangzhou", "zone": "ap-guangzhou-3", "disk_type": "data", "category": "CLOUD_SSD",
			"size_gb": 200.0, "run_state": "ATTACHED", "attached_instance_id": "ins-1", "encrypted": true, "delete_with_instance": false,
			"charge_type": "postpaid", "created_at": "2024-03-04T05:06:07Z",
		}},
		"cloud_vpc/vpc-1": {"prod", map[string]any{
			"provider": "tencent", "instance_id": "vpc-1", "region": "ap-guangzhou", "cidr": "10.0.0.0/8", "is_default": false, "created_at": "2023-01-01T00:00:00Z",
		}},
		"cloud_subnet/subnet-1": {"app", map[string]any{
			"provider": "tencent", "instance_id": "subnet-1", "region": "ap-guangzhou", "zone": "ap-guangzhou-3", "vpc_id": "vpc-1", "cidr": "10.1.0.0/16",
			"available_ips": 65000.0, "is_default": true, "created_at": "2023-01-02T00:00:00Z",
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
	// 子网声明所属的专有网络；云主机声明所在子网；云硬盘声明挂载的云主机；云数据库声明所属的专有网络。
	in := cmdbcontract.DirectionIncoming
	for id, want := range map[string][]cmdbcontract.StagingRelation{
		"cloud_subnet/subnet-1": {{Type: "vpc_has_subnet", Direction: in, PeerModel: "cloud_vpc", PeerExternalID: "vpc-1"}},
		"cloud_host/ins-1":      {{Type: "subnet_has_host", Direction: in, PeerModel: "cloud_subnet", PeerExternalID: "subnet-1"}},
		"cloud_disk/disk-1":     {{Type: "host_attaches_disk", Direction: in, PeerModel: "cloud_host", PeerExternalID: "ins-1"}},
		"cloud_database/cdb-1":  {{Type: "vpc_has_database", Direction: in, PeerModel: "cloud_vpc", PeerExternalID: "vpc-1"}},
		"cloud_database/cdb-2":  nil,
	} {
		if rel := got[id].Relations; !reflect.DeepEqual(rel, want) {
			t.Errorf("%s: relations = %+v, want %+v", id, rel, want)
		}
	}
}

// 多地域 × 多类资源：空范围按「类型 + 地域」报告；任何一类失败整次即失败，错误里带地域与类型。
func TestDiscover_EmptyScopeAndFailurePerResource(t *testing.T) {
	t.Parallel()
	pages := map[string][]string{
		"DescribeInstances|ap-guangzhou": {`{"Response":{"TotalCount":1,"InstanceSet":[{"InstanceId":"ins-g"}]}}`},
		"DescribeDisks|ap-guangzhou":     {`{"Response":{"TotalCount":1,"DiskSet":[{"DiskId":"disk-g"}]}}`},
		"DescribeInstances|ap-beijing":   {`{"Response":{"TotalCount":1,"InstanceSet":[{"InstanceId":"ins-b"}]}}`},
	}
	const config = `{"regions":["ap-guangzhou","ap-beijing"],"resources":["cloud_host","cloud_disk"],"secret_id":"sid","endpoint":%q}`
	a := &apiServer{secret: "sk", pages: pages}
	sink, err := discover(t, a, config)
	if err != nil {
		t.Fatalf("Discover() error = %v", err)
	}
	if !slices.Equal(sink.empty, []string{"cloud_disk:region=ap-beijing"}) || len(sink.items) != 3 {
		t.Fatalf("empty scopes = %v, items = %d", sink.empty, len(sink.items))
	}
	b := &apiServer{secret: "sk", pages: pages, fail: "DescribeDisks|ap-beijing"}
	if _, err := discover(t, b, config); err == nil || !strings.Contains(err.Error(), "region ap-beijing: cloud_disk: tencent: UnauthorizedOperation") {
		t.Fatalf("Discover() error = %v", err)
	}
}

func TestEndpointFor(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		endpoint string
		product  product
		want     string
	}{
		{"", cvm, "https://cvm.tencentcloudapi.com"},
		{"", cdb, "https://cdb.tencentcloudapi.com"},
		{"", cbs, "https://cbs.tencentcloudapi.com"},
		{"", vpc, "https://vpc.tencentcloudapi.com"},
		{"https://proxy.internal.example", cdb, "https://proxy.internal.example"},
	} {
		if got := endpointFor(&cmdbcontract.TencentConfig{Endpoint: tc.endpoint}, tc.product); got != tc.want {
			t.Errorf("endpointFor(%q, %s) = %s, want %s", tc.endpoint, tc.product.service, got, tc.want)
		}
	}
}

func TestEnumMappings(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		role       int
		deviceType string
		want       string
	}{
		{1, "UNIVERSAL", "ha"},
		{1, "EXCLUSIVE", "ha"},
		{1, "BASIC", "standalone"},
		{1, "BASIC_V2", "standalone"},
		{1, "CLOUD_NATIVE_CLUSTER", "cluster"},
		{1, "CLOUD_NATIVE_CLUSTER_EXCLUSIVE", "cluster"},
		{3, "UNIVERSAL", "readonly"},
		{2, "", ""},
	} {
		if got := archType(tc.role, tc.deviceType); got != tc.want {
			t.Errorf("archType(%d, %q) = %q, want %q", tc.role, tc.deviceType, got, tc.want)
		}
	}
	for code, want := range map[int]string{0: "creating", 1: "running", 4: "isolating", 5: "isolated", 9: "9"} {
		if got := dbState(code); got != want {
			t.Errorf("dbState(%d) = %q, want %q", code, got, want)
		}
	}
}

// 弹性公网 IP、安全组；选了安全组时云主机声明自己关联的安全组，弹性公网 IP 声明绑定到的云主机。
func TestDiscover_NetworkResources(t *testing.T) {
	t.Parallel()
	a := &apiServer{secret: "sk", pages: map[string][]string{
		"DescribeInstances|ap-guangzhou": {`{"Response":{"TotalCount":1,"InstanceSet":[{"InstanceId":"ins-1","SecurityGroupIds":["sg-1"]}]}}`},
		"DescribeAddresses|ap-guangzhou": {`{"Response":{"TotalCount":2,"AddressSet":[
			{"AddressId":"eip-1","AddressName":"web","AddressIp":"119.0.0.2","AddressStatus":"BIND","Bandwidth":5,"InternetServiceProvider":"BGP",
			 "InternetChargeType":"BANDWIDTH_POSTPAID_BY_HOUR","InstanceType":"CVM","InstanceId":"ins-1","CreatedTime":"2024-02-03T04:05:06Z","DeadlineDate":null},
			{"AddressId":"eip-2","AddressIp":"119.0.0.3","AddressStatus":"BIND","InternetChargeType":"BANDWIDTH_PACKAGE","InstanceType":"NAT","InstanceId":"nat-1"}]}}`},
		"DescribeSecurityGroups|ap-guangzhou": {`{"Response":{"TotalCount":1,"SecurityGroupSet":[
			{"SecurityGroupId":"sg-1","SecurityGroupName":"web","CreatedTime":"2023-01-01 08:00:00"}]}}`},
	}}
	sink, err := discover(t, a, `{"region":"ap-guangzhou","resources":["cloud_host","cloud_eip","cloud_security_group"],"secret_id":"sid","endpoint":%q}`)
	if err != nil {
		t.Fatalf("Discover() error = %v", err)
	}
	wantCalls := []string{
		`DescribeInstances|ap-guangzhou|{"Limit":100,"Offset":0}`, `DescribeAddresses|ap-guangzhou|{"Limit":100,"Offset":0}`, `DescribeSecurityGroups|ap-guangzhou|{"Limit":"100","Offset":"0"}`,
	}
	if !slices.Equal(a.calls, wantCalls) {
		t.Fatalf("calls = %v", a.calls)
	}
	got := map[string]*biz.Resource{}
	for _, r := range sink.items {
		got[r.ModelCode+"/"+r.ExternalID] = r
	}
	if len(got) != 4 {
		t.Fatalf("resources = %d, want 4", len(got))
	}
	for id, want := range map[string]struct {
		name  string
		attrs map[string]any
	}{
		"cloud_eip/eip-1": {"web", map[string]any{
			"provider": "tencent", "instance_id": "eip-1", "region": "ap-guangzhou", "ip_address": "119.0.0.2", "bandwidth_mbps": 5.0, "isp": "BGP",
			"internet_charge_type": "bandwidth", "bound_instance_type": "CVM", "bound_instance_id": "ins-1", "run_state": "BIND", "charge_type": "postpaid",
			"created_at": "2024-02-03T04:05:06Z",
		}},
		"cloud_eip/eip-2": {"119.0.0.3", map[string]any{
			"provider": "tencent", "instance_id": "eip-2", "region": "ap-guangzhou", "ip_address": "119.0.0.3", "internet_charge_type": "other",
			"bound_instance_type": "NAT", "bound_instance_id": "nat-1", "run_state": "BIND",
		}},
		"cloud_security_group/sg-1": {"web", map[string]any{
			"provider": "tencent", "instance_id": "sg-1", "region": "ap-guangzhou", "created_at": "2023-01-01T00:00:00Z",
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
	in := cmdbcontract.DirectionIncoming
	for id, want := range map[string][]cmdbcontract.StagingRelation{
		"cloud_host/ins-1": {{Type: "security_group_applies", Direction: in, PeerModel: "cloud_security_group", PeerExternalID: "sg-1"}},
		"cloud_eip/eip-1":  {{Type: "host_binds_eip", Direction: in, PeerModel: "cloud_host", PeerExternalID: "ins-1"}},
		"cloud_eip/eip-2":  nil, // 绑定的不是云主机
	} {
		if rel := got[id].Relations; !reflect.DeepEqual(rel, want) {
			t.Errorf("%s: relations = %+v, want %+v", id, rel, want)
		}
	}
}
