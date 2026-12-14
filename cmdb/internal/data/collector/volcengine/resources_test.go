package volcengine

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
	models := cmdbcontract.ProviderModels(cmdbcontract.ProviderVolcengine)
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

// apiShape 一个动作应有的请求形态：签名里的服务名、API 版本、请求方法、翻页方式。
type apiShape struct {
	service, version, method string
	paging                   paging
}

var apiShapes = map[string]apiShape{
	"DescribeInstances":      {"ecs", "2020-04-01", http.MethodGet, byToken},
	"DescribeVolumes":        {"storage_ebs", "2020-04-01", http.MethodGet, byPage},
	"DescribeDBInstances":    {"rds_mysql", "2022-01-01", http.MethodPost, byPage},
	"DescribeVpcs":           {"vpc", "2020-04-01", http.MethodGet, byToken},
	"DescribeSubnets":        {"vpc", "2020-04-01", http.MethodGet, byToken},
	"DescribeEipAddresses":   {"vpc", "2020-04-01", http.MethodGet, byToken},
	"DescribeSecurityGroups": {"vpc", "2020-04-01", http.MethodGet, byToken},
}

// emptyResults 各动作「一条都没有」的结果：列表键在、是空数组；按页码翻页的带上总数 0。
var emptyResults = map[string]string{
	"DescribeInstances":      `{"Instances":[],"NextToken":""}`,
	"DescribeVolumes":        `{"TotalCount":0,"Volumes":[]}`,
	"DescribeDBInstances":    `{"Total":0,"Instances":[]}`,
	"DescribeVpcs":           `{"Vpcs":[],"NextToken":""}`,
	"DescribeSubnets":        `{"Subnets":[],"NextToken":""}`,
	"DescribeEipAddresses":   `{"EipAddresses":[],"NextToken":""}`,
	"DescribeSecurityGroups": `{"SecurityGroups":[],"NextToken":""}`,
}

// apiServer 模拟各产品的列表接口：按 Action 分发，校验签名、服务名、API 版本、请求方法与翻页参数，返回
// pages[Action|地域] 的各页 Result（没有登记的组合返回空结果）。续页凭证翻页的接口，第 n 页（从 0 起）的
// 凭证是 "p<n>"，由夹具自己在上一页里给出；fail 是「Action|地域」，命中返回 403。calls 记下每次请求。
type apiServer struct {
	secret string
	pages  map[string][]string
	fail   string
	calls  []string
}

func (a *apiServer) start(t *testing.T) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		region, service, body, ok := verifySignature(r, "ak", a.secret)
		q := r.URL.Query()
		action := q.Get("Action")
		shape, known := apiShapes[action]
		if !ok || !known || r.URL.Path != "/" || service != shape.service || q.Get("Version") != shape.version || r.Method != shape.method {
			writeError(w, http.StatusBadRequest, "SignatureDoesNotMatch", "bad signature, service, version or method")
			return
		}
		// 翻页参数：GET 在查询串，POST 在 JSON 请求体（且须声明 JSON 类型）。
		params := map[string]string{}
		if r.Method == http.MethodPost {
			var in map[string]json.Number
			if !strings.HasPrefix(r.Header.Get("Content-Type"), "application/json") || json.Unmarshal(body, &in) != nil || len(q) != 2 {
				writeError(w, http.StatusBadRequest, "InvalidParameter", "POST needs a JSON body and only Action / Version in the query")
				return
			}
			for k, v := range in {
				params[k] = v.String()
			}
		} else {
			for k := range q {
				params[k] = q.Get(k)
			}
		}
		key := action + "|" + region
		index := -1
		if shape.paging == byToken {
			a.calls = append(a.calls, key+"|token="+params["NextToken"]+",max="+params["MaxResults"])
			if params["NextToken"] == "" {
				index = 0
			} else {
				_, _ = fmt.Sscanf(params["NextToken"], "p%d", &index)
			}
		} else {
			a.calls = append(a.calls, key+"|page="+params["PageNumber"]+",size="+params["PageSize"])
			_, _ = fmt.Sscanf(params["PageNumber"], "%d", &index)
			index--
		}
		if key == a.fail {
			writeError(w, http.StatusForbidden, "AccessDenied", "User is not authorized")
			return
		}
		if pages := a.pages[key]; index >= 0 && index < len(pages) {
			writeResult(w, pages[index])
			return
		}
		writeResult(w, emptyResults[action])
	}))
}

func discover(t *testing.T, a *apiServer, config string) (*scopeSink, error) {
	t.Helper()
	srv := a.start(t)
	defer srv.Close()
	c := New(2*time.Second, netguard.Policy{})
	sink := &scopeSink{}
	return sink, c.Discover(context.Background(), newSource(config, srv.URL), a.secret, sink)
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

// 没有配置资源类型的采集源只调云主机接口：不因为采集器支持了更多类型就多拉、多要权限。
func TestDiscover_DefaultCollectsHostsOnly(t *testing.T) {
	t.Parallel()
	a := &apiServer{secret: "sk", pages: map[string][]string{
		"DescribeInstances|cn-beijing": {`{"Instances":[{"InstanceId":"i-1"}],"NextToken":""}`},
	}}
	sink, err := discover(t, a, `{"regions":["cn-beijing"],"access_key_id":"ak","endpoint":%q}`)
	if err != nil {
		t.Fatalf("Discover() error = %v", err)
	}
	if !slices.Equal(a.calls, []string{"DescribeInstances|cn-beijing|token=,max=100"}) {
		t.Fatalf("calls = %v", a.calls)
	}
	if len(sink.items) != 1 || sink.items[0].ModelCode != cmdbcontract.ModelCloudHost {
		t.Fatalf("items = %+v", sink.items)
	}
}

const allResources = `"resources":["cloud_host","cloud_database","cloud_disk","cloud_vpc","cloud_subnet","cloud_eip","cloud_security_group"]`

// 多类资源：按配置顺序逐类拉取，各自映射到自己的类型；属性按模型字段归一，厂商没给的不写。配置了 endpoint 时
// 所有产品（ecs / storage_ebs / rds_mysql / vpc）的请求都发到它。夹具取自各接口官方文档的返回示例。
func TestDiscover_MultipleResources(t *testing.T) {
	t.Parallel()
	a := &apiServer{secret: "sk", pages: map[string][]string{
		"DescribeInstances|cn-beijing": {`{"Instances":[{
			"InstanceId":"i-1","InstanceName":"web-1","ZoneId":"cn-beijing-a","InstanceTypeId":"ecs.g2i.xlarge",
			"Cpus":4,"MemorySize":16384,"OsName":"CentOS 7.6 64位","OsType":"Linux","Status":"RUNNING",
			"CreatedAt":"2025-02-19T14:43:45+08:00","InstanceChargeType":"PostPaid","VpcId":"vpc-1",
			"NetworkInterfaces":[
				{"Type":"secondary","PrimaryIpAddress":"172.16.0.9","SubnetId":"subnet-9","SecurityGroupIds":["sg-2","sg-1"]},
				{"Type":"primary","PrimaryIpAddress":"172.16.0.5","SubnetId":"subnet-1","SecurityGroupIds":["sg-1"]}],
			"EipAddress":{"AllocationId":"eip-1","IpAddress":"101.126.0.1"}}],"NextToken":""}`},
		"DescribeDBInstances|cn-beijing": {`{"Total":2,"Instances":[{
			"AddressObject":[
				{"DNSVisibility":false,"Domain":"mysql-1-public.rds.volces.com","EipId":"eip-9","IPAddress":"180.0.0.1","NetworkType":"Public","SubnetId":"subnet-1"},
				{"DNSVisibility":false,"Domain":"mysql-1.rds.ivolces.com","EipId":"","IPAddress":"192.168.0.3","NetworkType":"Private","Port":"3306","SubnetId":"subnet-1"}],
			"ChargeDetail":{"AutoRenew":false,"ChargeEndTime":"","ChargeStartTime":"2023-01-10T11:13:34.000Z","ChargeStatus":"Normal","ChargeType":"PostPaid","OverdueTime":""},
			"CreateTime":"2023-01-10T11:13:30.000Z","CurrentKernelVersion":"MySQL 5.7.32_20241015","DBEngineVersion":"MySQL_5_7",
			"InstanceId":"mysql-1","InstanceName":"测试实例 1","InstanceStatus":"Running","InstanceType":"DoubleNode",
			"NodeNumber":3,"NodeSpec":"rds.mysql.1c2g","ProjectName":"","RegionId":"cn-beijing","StorageSpace":20,"StorageType":"LocalSSD",
			"SubnetId":"subnet-1","TimeZone":"UTC +08:00","VpcId":"vpc-1","ZoneId":"cn-beijing-c","ZoneIds":["cn-beijing-a","cn-beijing-c"]},{
			"InstanceId":"mysql-2","DBEngineVersion":"MySQL 8.4","InstanceType":"SingleNode",
			"AddressObject":[{"IPAddress":"192.168.0.4","NetworkType":"Private","Port":3306}],
			"ChargeDetail":{"ChargeType":"PrePaid","ChargeEndTime":"2025-08-22T15:59:59.000Z"}}]}`},
		"DescribeVolumes|cn-beijing": {`{"TotalCount":1,"PageNumber":1,"PageSize":100,"Volumes":[{
			"VolumeName":"datavolume","VolumeType":"ESSD_PL0","Description":"aaaa","InstanceId":"i-1","Status":"attached","Kind":"data",
			"VolumeId":"vol-1","Size":"1024","BillingType":2,"OverdueTime":"2200-01-01 00:00:00","ProjectName":"default",
			"CreatedAt":"2025-11-03T14:50:48+08:00","UpdatedAt":"2025-11-05T14:50:48+08:00","DeleteWithInstance":true,"PayType":"Post",
			"ExpiredTime":"","ZoneId":"cn-beijing-a","BaselinePerformance":{"IOPS":2040,"Throughput":105},
			"TotalPerformance":{"IOPS":34160,"Throughput":232}}]}`},
		"DescribeVpcs|cn-beijing": {`{"NextToken":"","TotalCount":1,"Vpcs":[{
			"VpcId":"vpc-1","Status":"Available","VpcName":"vpc1","AccountId":"21000","CidrBlock":"10.0.0.0/8","IsDefault":true,
			"UpdateTime":"2019-04-25T01:37:38+08:00","ProjectName":"default","CreationTime":"2018-04-18T15:02:37+08:00",
			"Ipv6CidrBlock":"2408:4000:0:a600::/56","NetworkAclNum":"5"}]}`},
		"DescribeSubnets|cn-beijing": {`{"NextToken":"","Subnets":[{
			"VpcId":"vpc-1","Status":"Available","ZoneId":"cn-beijing-a","SubnetId":"subnet-1","AccountId":"21000","CidrBlock":"10.0.1.0/24",
			"IsDefault":false,"SubnetName":"subnet-a","CreationTime":"2018-01-18T12:43:57+08:00","Ipv6CidrBlock":"2408:4000:0:a600::/64",
			"TotalIpv4Count":253,"AvailableIpAddressCount":0}]}`},
		"DescribeEipAddresses|cn-beijing": {`{"NextToken":"","EipAddresses":[{
			"ISP":"BGP","Name":"eip-01","Status":"Attached","Bandwidth":5,"EipAddress":"101.126.0.1","InstanceId":"i-1","BillingType":2,
			"ExpiredTime":"","ProjectName":"default","AllocationId":"eip-1","InstanceType":"EcsInstance",
			"AllocationTime":"2021-07-15T21:46:15+08:00","BusinessStatus":"Normal"}]}`},
		"DescribeSecurityGroups|cn-beijing": {`{"NextToken":"","SecurityGroups":[{
			"AccountId":"21000","VpcId":"vpc-1","SecurityGroupName":"Default","Description":"default","SecurityGroupId":"sg-1",
			"Status":"Available","Type":"normal","ServiceManaged":false,"CreationTime":"2021-07-23T16:15:45+08:00"}]}`},
	}}
	sink, err := discover(t, a, `{"regions":["cn-beijing"],`+allResources+`,"access_key_id":"ak","endpoint":%q}`)
	if err != nil {
		t.Fatalf("Discover() error = %v", err)
	}
	if !slices.Equal(a.calls, []string{
		"DescribeInstances|cn-beijing|token=,max=100", "DescribeDBInstances|cn-beijing|page=1,size=100",
		"DescribeVolumes|cn-beijing|page=1,size=100", "DescribeVpcs|cn-beijing|token=,max=100",
		"DescribeSubnets|cn-beijing|token=,max=100", "DescribeEipAddresses|cn-beijing|token=,max=100",
		"DescribeSecurityGroups|cn-beijing|token=,max=100",
	}) {
		t.Fatalf("calls = %v", a.calls)
	}
	got := byID(sink.items)
	want := map[string]struct {
		name  string
		attrs map[string]any
	}{
		"cloud_host/i-1": {"web-1", map[string]any{
			"provider": "volcengine", "instance_id": "i-1", "region": "cn-beijing", "zone": "cn-beijing-a",
			"instance_type": "ecs.g2i.xlarge", "cpu_cores": 4.0, "memory_gb": 16.0, "os": "CentOS 7.6 64位",
			"power_state": "RUNNING", "private_ip": "172.16.0.5", "public_ip": "101.126.0.1",
			"vpc_id": "vpc-1", "subnet_id": "subnet-1", "charge_type": "postpaid", "created_at": "2025-02-19T06:43:45Z",
		}},
		"cloud_database/mysql-1": {"测试实例 1", map[string]any{
			"provider": "volcengine", "instance_id": "mysql-1", "region": "cn-beijing", "zone": "cn-beijing-c",
			"db_type": "mysql", "engine_version": "5.7", "run_state": "Running", "arch_type": "ha",
			"instance_type": "rds.mysql.1c2g", "storage_gb": 20.0, "storage_type": "LocalSSD",
			"endpoint": "mysql-1.rds.ivolces.com", "port": 3306.0, "public_endpoint": "mysql-1-public.rds.volces.com",
			"vpc_id": "vpc-1", "subnet_id": "subnet-1", "charge_type": "postpaid", "created_at": "2023-01-10T11:13:30Z",
		}},
		"cloud_database/mysql-2": {"mysql-2", map[string]any{
			"provider": "volcengine", "instance_id": "mysql-2", "region": "cn-beijing", "db_type": "mysql",
			"engine_version": "8.4", "arch_type": "standalone", "endpoint": "192.168.0.4", "port": 3306.0,
			"charge_type": "prepaid", "expire_at": "2025-08-22T15:59:59Z",
		}},
		"cloud_disk/vol-1": {"datavolume", map[string]any{
			"provider": "volcengine", "instance_id": "vol-1", "region": "cn-beijing", "zone": "cn-beijing-a",
			"disk_type": "data", "category": "ESSD_PL0", "size_gb": 1024.0, "run_state": "attached",
			"attached_instance_id": "i-1", "iops": 34160.0, "delete_with_instance": true, "charge_type": "postpaid",
			"created_at": "2025-11-03T06:50:48Z",
		}},
		"cloud_vpc/vpc-1": {"vpc1", map[string]any{
			"provider": "volcengine", "instance_id": "vpc-1", "region": "cn-beijing", "cidr": "10.0.0.0/8",
			"ipv6_cidr": "2408:4000:0:a600::/56", "is_default": true, "run_state": "Available", "created_at": "2018-04-18T07:02:37Z",
		}},
		"cloud_subnet/subnet-1": {"subnet-a", map[string]any{
			"provider": "volcengine", "instance_id": "subnet-1", "region": "cn-beijing", "zone": "cn-beijing-a",
			"vpc_id": "vpc-1", "cidr": "10.0.1.0/24", "ipv6_cidr": "2408:4000:0:a600::/64", "available_ips": 0.0,
			"is_default": false, "created_at": "2018-01-18T04:43:57Z",
		}},
		"cloud_eip/eip-1": {"eip-01", map[string]any{
			"provider": "volcengine", "instance_id": "eip-1", "region": "cn-beijing", "ip_address": "101.126.0.1",
			"bandwidth_mbps": 5.0, "isp": "BGP", "internet_charge_type": "bandwidth", "charge_type": "postpaid",
			"bound_instance_type": "EcsInstance", "bound_instance_id": "i-1", "run_state": "Attached",
			"created_at": "2021-07-15T13:46:15Z",
		}},
		"cloud_security_group/sg-1": {"Default", map[string]any{
			"provider": "volcengine", "instance_id": "sg-1", "region": "cn-beijing", "vpc_id": "vpc-1",
			"created_at": "2021-07-23T08:15:45Z",
		}},
	}
	if len(got) != len(want) {
		t.Fatalf("resources = %d, want %d", len(got), len(want))
	}
	for key, w := range want {
		r := got[key]
		if r == nil {
			t.Errorf("missing %s", key)
			continue
		}
		if r.Name != w.name {
			t.Errorf("%s name = %q, want %q", key, r.Name, w.name)
		}
		if a := attrsJSON(t, r); !reflect.DeepEqual(a, w.attrs) {
			t.Errorf("%s attrs =\n  %v\nwant\n  %v", key, a, w.attrs)
		}
	}
	// 云主机声明所在子网（主网卡的），再接各网卡上的安全组（去重，保持出现顺序）；云硬盘声明挂载的云主机；
	// 云数据库声明所属的专有网络。没有对端标识的不声明。
	in := cmdbcontract.DirectionIncoming
	for key, wantRel := range map[string][]cmdbcontract.StagingRelation{
		"cloud_host/i-1": {
			{Type: "subnet_has_host", Direction: in, PeerModel: "cloud_subnet", PeerExternalID: "subnet-1"},
			{Type: "security_group_applies", Direction: in, PeerModel: "cloud_security_group", PeerExternalID: "sg-2"},
			{Type: "security_group_applies", Direction: in, PeerModel: "cloud_security_group", PeerExternalID: "sg-1"},
		},
		"cloud_disk/vol-1":       {{Type: "host_attaches_disk", Direction: in, PeerModel: "cloud_host", PeerExternalID: "i-1"}},
		"cloud_database/mysql-1": {{Type: "vpc_has_database", Direction: in, PeerModel: "cloud_vpc", PeerExternalID: "vpc-1"}},
		"cloud_database/mysql-2": nil,
	} {
		if rel := got[key].Relations; !reflect.DeepEqual(rel, wantRel) {
			t.Errorf("%s relations = %+v, want %+v", key, rel, wantRel)
		}
	}
}

// 关系：子网 → 所属专有网络；绑在云主机上的弹性公网 IP → 云主机；云主机 → 各网卡上的安全组（去重）。
// 方向都是 incoming：声明方是关系的目标端。
func TestDiscover_Relations(t *testing.T) {
	t.Parallel()
	pages := map[string][]string{
		"DescribeInstances|cn-beijing": {`{"Instances":[{"InstanceId":"i-1","NetworkInterfaces":[
			{"Type":"primary","SecurityGroupIds":["sg-1","sg-2"]},{"Type":"secondary","SecurityGroupIds":["sg-2",""]}]}]}`},
		"DescribeSubnets|cn-beijing": {`{"Subnets":[{"SubnetId":"subnet-1","VpcId":"vpc-1"},{"SubnetId":"subnet-2"}]}`},
		"DescribeEipAddresses|cn-beijing": {`{"EipAddresses":[
			{"AllocationId":"eip-1","InstanceType":"EcsInstance","InstanceId":"i-1"},
			{"AllocationId":"eip-2","InstanceType":"ClbInstance","InstanceId":"clb-1"},
			{"AllocationId":"eip-3","EipAddress":"1.2.3.4"}]}`},
	}
	sink, err := discover(t, &apiServer{secret: "sk", pages: pages},
		`{"regions":["cn-beijing"],"resources":["cloud_host","cloud_subnet","cloud_eip","cloud_security_group"],"access_key_id":"ak","endpoint":%q}`)
	if err != nil {
		t.Fatalf("Discover() error = %v", err)
	}
	rel := func(typ, peerModel, peerID string) cmdbcontract.StagingRelation {
		return cmdbcontract.StagingRelation{Type: typ, Direction: cmdbcontract.DirectionIncoming, PeerModel: peerModel, PeerExternalID: peerID}
	}
	got := byID(sink.items)
	for key, want := range map[string][]cmdbcontract.StagingRelation{
		"cloud_host/i-1": {
			rel(cmdbcontract.RelationSecurityGroupApplies, cmdbcontract.ModelCloudSecurityGroup, "sg-1"),
			rel(cmdbcontract.RelationSecurityGroupApplies, cmdbcontract.ModelCloudSecurityGroup, "sg-2"),
		},
		"cloud_subnet/subnet-1": {rel(cmdbcontract.RelationVPCHasSubnet, cmdbcontract.ModelCloudVPC, "vpc-1")},
		"cloud_subnet/subnet-2": nil,
		"cloud_eip/eip-1":       {rel(cmdbcontract.RelationHostBindsEIP, cmdbcontract.ModelCloudHost, "i-1")},
		"cloud_eip/eip-2":       nil,
		"cloud_eip/eip-3":       nil,
	} {
		r := got[key]
		if r == nil {
			t.Errorf("missing %s", key)
			continue
		}
		if len(r.Relations) != len(want) || (len(want) > 0 && !reflect.DeepEqual(r.Relations, want)) {
			t.Errorf("%s relations = %+v, want %+v", key, r.Relations, want)
		}
	}
	if got["cloud_eip/eip-3"].Name != "1.2.3.4" {
		t.Errorf("unnamed eip name = %q, want its address", got["cloud_eip/eip-3"].Name)
	}

	// 没有选安全组的采集源，云主机不声明安全组关系。
	sink, err = discover(t, &apiServer{secret: "sk", pages: pages}, `{"regions":["cn-beijing"],"access_key_id":"ak","endpoint":%q}`)
	if err != nil {
		t.Fatalf("Discover() error = %v", err)
	}
	if len(sink.items) != 1 || len(sink.items[0].Relations) != 0 {
		t.Fatalf("host relations without security groups selected = %+v", sink.items[0].Relations)
	}
}

// 翻页：续页凭证的接口一直翻到凭证为空；页码的接口（GET 的云硬盘、POST 的云数据库）翻到累计条数达到总数。
func TestDiscover_Paging(t *testing.T) {
	t.Parallel()
	a := &apiServer{secret: "sk", pages: map[string][]string{
		"DescribeVpcs|cn-beijing": {
			`{"Vpcs":[{"VpcId":"vpc-1"},{"VpcId":"vpc-2"}],"NextToken":"p1"}`,
			`{"Vpcs":[{"VpcId":"vpc-3"}],"NextToken":"p2"}`,
			`{"Vpcs":[{"VpcId":"vpc-4"}],"NextToken":""}`,
		},
		"DescribeVolumes|cn-beijing": {
			`{"TotalCount":3,"Volumes":[{"VolumeId":"vol-1"},{"VolumeId":"vol-2"}]}`,
			`{"TotalCount":3,"Volumes":[{"VolumeId":"vol-3"}]}`,
		},
		// 不满一页但总数还没到：继续翻，到总数为止。
		"DescribeDBInstances|cn-beijing": {`{"Total":2,"Instances":[{"InstanceId":"mysql-1"}]}`, `{"Total":2,"Instances":[{"InstanceId":"mysql-2"}]}`},
	}}
	sink, err := discover(t, a, `{"regions":["cn-beijing"],"resources":["cloud_vpc","cloud_disk","cloud_database"],"access_key_id":"ak","endpoint":%q}`)
	if err != nil {
		t.Fatalf("Discover() error = %v", err)
	}
	if !slices.Equal(a.calls, []string{
		"DescribeVpcs|cn-beijing|token=,max=100", "DescribeVpcs|cn-beijing|token=p1,max=100", "DescribeVpcs|cn-beijing|token=p2,max=100",
		"DescribeVolumes|cn-beijing|page=1,size=100", "DescribeVolumes|cn-beijing|page=2,size=100",
		"DescribeDBInstances|cn-beijing|page=1,size=100", "DescribeDBInstances|cn-beijing|page=2,size=100",
	}) {
		t.Fatalf("calls = %v", a.calls)
	}
	var ids []string
	for _, r := range sink.items {
		ids = append(ids, r.ExternalID)
	}
	if !slices.Equal(ids, []string{"vpc-1", "vpc-2", "vpc-3", "vpc-4", "vol-1", "vol-2", "vol-3", "mysql-1", "mysql-2"}) {
		t.Fatalf("resources = %v", ids)
	}
}

// 可能没拉全的状态一律是失败：Discover 返回 nil 即「这就是全部」，没列出来的资源会被判消失。
func TestDiscover_IncompleteListingFails(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		resource, key string
		pages         []string
		want          string
		wantCalls     int
	}{
		"missing list key on a later page": {
			"cloud_vpc", "DescribeVpcs", []string{`{"Vpcs":[{"VpcId":"vpc-1"}],"NextToken":"p1"}`, `{}`}, "response has no item list", 2,
		},
		"missing total":                          {"cloud_disk", "DescribeVolumes", []string{`{"Volumes":[{"VolumeId":"vol-1"}]}`}, "response has no total", 1},
		"total of the wrong type":                {"cloud_database", "DescribeDBInstances", []string{`{"Total":"1","Instances":[]}`}, "decode DescribeDBInstances response", 1},
		"missing list key with a non-zero total": {"cloud_disk", "DescribeVolumes", []string{`{"TotalCount":2}`}, "response has no item list", 1},
		"missing list key with a next token":     {"cloud_vpc", "DescribeVpcs", []string{`{"NextToken":"p1"}`}, "response has no item list", 1},
		"null result on a later page": {
			"cloud_vpc", "DescribeVpcs", []string{`{"Vpcs":[{"VpcId":"vpc-1"}],"NextToken":"p1"}`, `null`}, "response has no item list", 2,
		},
		"missing total on a later page": {
			"cloud_disk", "DescribeVolumes",
			[]string{`{"TotalCount":2,"Volumes":[{"VolumeId":"vol-1"}]}`, `{"Volumes":[{"VolumeId":"vol-2"}]}`},
			"response has no total", 2,
		},
		// 服务端不理会页码、每次都给第一页：累计条数会超过总数，但不同的 ID 只有 2 个。
		"page repeated": {
			"cloud_database", "DescribeDBInstances", []string{
				`{"Total":5,"Instances":[{"InstanceId":"mysql-1"},{"InstanceId":"mysql-2"}]}`,
				`{"Total":5,"Instances":[{"InstanceId":"mysql-1"},{"InstanceId":"mysql-2"}]}`,
				`{"Total":5,"Instances":[{"InstanceId":"mysql-1"},{"InstanceId":"mysql-2"}]}`,
			}, "page repeated, got 2 of 5", 2,
		},
		"empty page before the total": {
			"cloud_database", "DescribeDBInstances",
			[]string{`{"Total":5,"Instances":[{"InstanceId":"mysql-1"}]}`, `{"Total":5,"Instances":[]}`},
			"listing incomplete: got 1 of 5", 2,
		},
		"empty first page with a total": {"cloud_disk", "DescribeVolumes", []string{`{"TotalCount":3,"Volumes":[]}`}, "listing incomplete: got 0 of 3", 1},
		"empty page with a next token": {
			"cloud_subnet", "DescribeSubnets",
			[]string{`{"Subnets":[{"SubnetId":"s-1"}],"NextToken":"p1"}`, `{"Subnets":[],"NextToken":"p2"}`},
			"empty page with a next token", 2,
		},
		"token cycle": {
			"cloud_eip", "DescribeEipAddresses", []string{
				`{"EipAddresses":[{"AllocationId":"eip-1"}],"NextToken":"p1"}`,
				`{"EipAddresses":[{"AllocationId":"eip-2"}],"NextToken":"p2"}`,
				`{"EipAddresses":[{"AllocationId":"eip-3"}],"NextToken":"p1"}`,
			}, "next token repeated", 3,
		},
		"next token of the wrong type": {
			"cloud_security_group", "DescribeSecurityGroups",
			[]string{`{"SecurityGroups":[{"SecurityGroupId":"sg-1"}],"NextToken":7}`},
			"decode DescribeSecurityGroups response", 1,
		},
	} {
		a := &apiServer{secret: "sk", pages: map[string][]string{tc.key + "|cn-beijing": tc.pages}}
		_, err := discover(t, a, `{"regions":["cn-beijing"],"resources":["`+tc.resource+`"],"access_key_id":"ak","endpoint":%q}`)
		if err == nil || !strings.Contains(err.Error(), tc.want) || !strings.HasPrefix(err.Error(), "region cn-beijing: "+tc.resource+": volcengine: ") {
			t.Errorf("%s: Discover() error = %v, want %q", name, err, tc.want)
		}
		if len(a.calls) != tc.wantCalls {
			t.Errorf("%s: calls = %v, want %d", name, a.calls, tc.wantCalls)
		}
	}
}

// 第一页为空且没有「还有」的信号：不管是空数组、缺键、null 还是整个 Result 没有，都按零条接受（多地域时报空范围），
// 不让没有这类资源的地域每次都失败。
func TestDiscover_EmptyFirstPageShapes(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct{ resource, key, page string }{
		"empty object (token)":  {"cloud_host", "DescribeInstances", `{}`},
		"null list (token)":     {"cloud_vpc", "DescribeVpcs", `{"Vpcs":null,"NextToken":""}`},
		"null result (token)":   {"cloud_subnet", "DescribeSubnets", `null`},
		"empty array (token)":   {"cloud_eip", "DescribeEipAddresses", `{"EipAddresses":[]}`},
		"zero total, no list":   {"cloud_disk", "DescribeVolumes", `{"TotalCount":0}`},
		"empty list, no total":  {"cloud_disk", "DescribeVolumes", `{"Volumes":[]}`},
		"null total, empty":     {"cloud_database", "DescribeDBInstances", `{"Total":null,"Instances":[]}`},
		"null result (page)":    {"cloud_database", "DescribeDBInstances", `null`},
		"empty object (page)":   {"cloud_database", "DescribeDBInstances", `{}`},
		"security groups empty": {"cloud_security_group", "DescribeSecurityGroups", `{"SecurityGroups":null}`},
	} {
		a := &apiServer{secret: "sk", pages: map[string][]string{tc.key + "|cn-beijing": {tc.page}}}
		sink, err := discover(t, a, `{"regions":["cn-beijing","cn-shanghai"],"resources":["`+tc.resource+`"],"access_key_id":"ak","endpoint":%q}`)
		if err != nil || len(sink.items) != 0 {
			t.Errorf("%s: Discover() error = %v, items = %d", name, err, len(sink.items))
		}
		if !slices.Equal(sink.empty, []string{tc.resource + ":region=cn-beijing", tc.resource + ":region=cn-shanghai"}) || len(a.calls) != 2 {
			t.Errorf("%s: empty scopes = %v, calls = %v", name, sink.empty, a.calls)
		}
	}
}

// 按页码翻页时列表中途有变动，同一条在相邻两页各出现一次：不算错，但只写一次、只计一次，按不同 ID 的个数对总数。
func TestDiscover_PageOverlapCountsDistinct(t *testing.T) {
	t.Parallel()
	a := &apiServer{secret: "sk", pages: map[string][]string{"DescribeVolumes|cn-beijing": {
		`{"TotalCount":3,"Volumes":[{"VolumeId":"vol-1"},{"VolumeId":"vol-2"}]}`,
		`{"TotalCount":3,"Volumes":[{"VolumeId":"vol-2"}]}`,
	}}}
	_, err := discover(t, a, `{"regions":["cn-beijing"],"resources":["cloud_disk"],"access_key_id":"ak","endpoint":%q}`)
	if err == nil || !strings.Contains(err.Error(), "page repeated, got 2 of 3") {
		t.Fatalf("Discover() error = %v", err)
	}
	a = &apiServer{secret: "sk", pages: map[string][]string{"DescribeVolumes|cn-beijing": {
		`{"TotalCount":3,"Volumes":[{"VolumeId":"vol-1"},{"VolumeId":"vol-2"}]}`,
		`{"TotalCount":3,"Volumes":[{"VolumeId":"vol-2"},{"VolumeId":"vol-3"}]}`,
	}}}
	sink, err := discover(t, a, `{"regions":["cn-beijing"],"resources":["cloud_disk"],"access_key_id":"ak","endpoint":%q}`)
	if err != nil {
		t.Fatalf("Discover() error = %v", err)
	}
	var got []string
	for _, r := range sink.items {
		got = append(got, r.ExternalID)
	}
	if !slices.Equal(got, []string{"vol-1", "vol-2", "vol-3"}) || len(a.calls) != 2 {
		t.Fatalf("resources = %v, calls = %v", got, a.calls)
	}
}

// 云主机的付费方式与到期时间：抢占式看 SpotStrategy；到期时间只有包年包月的有，解析不了的不写。
func TestDiscover_HostChargeAndTimes(t *testing.T) {
	t.Parallel()
	a := &apiServer{secret: "sk", pages: map[string][]string{"DescribeInstances|cn-beijing": {`{"Instances":[
		{"InstanceId":"i-pre","InstanceChargeType":"PrePaid","SpotStrategy":"NoSpot","ExpiredAt":"2200-01-01T00:00:00+08:00","CreatedAt":"2021-06-28T18:29:38+08:00"},
		{"InstanceId":"i-spot","InstanceChargeType":"PostPaid","SpotStrategy":"SpotAsPriceGo","CreatedAt":"2021-06-28 18:29:38"},
		{"InstanceId":"i-limit","InstanceChargeType":"PostPaid","SpotStrategy":"SpotWithPriceLimit"},
		{"InstanceId":"i-odd","InstanceChargeType":"Free","NetworkInterfaces":[{"PrimaryIpAddress":"10.0.0.1","SubnetId":"subnet-a"},{"PrimaryIpAddress":"10.0.0.2","SubnetId":"subnet-b"}]}
	],"NextToken":""}`}}}
	sink, err := discover(t, a, `{"regions":["cn-beijing"],"access_key_id":"ak","endpoint":%q}`)
	if err != nil {
		t.Fatalf("Discover() error = %v", err)
	}
	base := func(id string, extra map[string]any) map[string]any {
		out := map[string]any{"provider": "volcengine", "instance_id": id, "region": "cn-beijing"}
		for k, v := range extra {
			out[k] = v
		}
		return out
	}
	got := byID(sink.items)
	for key, want := range map[string]map[string]any{
		"cloud_host/i-pre":   base("i-pre", map[string]any{"charge_type": "prepaid", "created_at": "2021-06-28T10:29:38Z", "expire_at": "2199-12-31T16:00:00Z"}),
		"cloud_host/i-spot":  base("i-spot", map[string]any{"charge_type": "spot"}),
		"cloud_host/i-limit": base("i-limit", map[string]any{"charge_type": "spot"}),
		"cloud_host/i-odd":   base("i-odd", map[string]any{"private_ip": "10.0.0.1", "subnet_id": "subnet-a"}),
	} {
		if r := got[key]; r == nil {
			t.Errorf("missing %s", key)
		} else if a := attrsJSON(t, r); !reflect.DeepEqual(a, want) {
			t.Errorf("%s attrs =\n  %v\nwant\n  %v", key, a, want)
		}
	}
}

// 总数只在自洽时才拿来判断结束；续页凭证的接口报了总数时只用来核对。
func TestDiscover_TotalCrossChecks(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		resource, key string
		pages         []string
		wantErr       string
		wantIDs       []string
		wantCalls     int
	}{
		// 翻页途中删了一条：后面的页错位，条数恰好等于新的总数也不能算拉全。
		"total changed between pages": {
			"cloud_disk", "DescribeVolumes", []string{
				`{"TotalCount":3,"Volumes":[{"VolumeId":"vol-1"}]}`, `{"TotalCount":2,"Volumes":[{"VolumeId":"vol-3"}]}`,
			}, "listing incomplete: total changed 3 -> 2", nil, 2,
		},
		"total grew between pages": {
			"cloud_database", "DescribeDBInstances", []string{
				`{"Total":2,"Instances":[{"InstanceId":"mysql-1"}]}`, `{"Total":3,"Instances":[{"InstanceId":"mysql-2"}]}`,
			}, "listing incomplete: total changed 2 -> 3", nil, 2,
		},
		// 一页的条数比总数还多：总数不可信，翻到空页为止。
		"page larger than the total": {
			"cloud_disk", "DescribeVolumes", []string{
				`{"TotalCount":1,"Volumes":[{"VolumeId":"vol-1"},{"VolumeId":"vol-2"}]}`,
				`{"TotalCount":1,"Volumes":[{"VolumeId":"vol-3"}]}`,
				`{"TotalCount":1,"Volumes":[]}`,
			}, "", []string{"vol-1", "vol-2", "vol-3"}, 3,
		},
		"untrusted total and a repeated page": {
			"cloud_disk", "DescribeVolumes", []string{
				`{"TotalCount":1,"Volumes":[{"VolumeId":"vol-1"},{"VolumeId":"vol-2"}]}`,
				`{"TotalCount":1,"Volumes":[{"VolumeId":"vol-1"},{"VolumeId":"vol-2"}]}`,
			}, "page repeated", nil, 2,
		},
		// 服务端按旧的页码方式只给了第一页（凭证为空），总数说还有：不能当成拉全了。
		"token listing short of its total": {
			"cloud_vpc", "DescribeVpcs",
			[]string{`{"TotalCount":45,"PageNumber":1,"PageSize":20,"Vpcs":[{"VpcId":"vpc-1"},{"VpcId":"vpc-2"}],"NextToken":""}`},
			"listing incomplete: got 2 of 45", nil, 1,
		},
		"host listing short of its total": {
			"cloud_host", "DescribeInstances", []string{`{"TotalCount":3,"Instances":[{"InstanceId":"i-1"}]}`}, "listing incomplete: got 1 of 3", nil, 1,
		},
		"token listing with an empty list and a total": {
			"cloud_eip", "DescribeEipAddresses", []string{`{"TotalCount":2,"EipAddresses":[]}`}, "listing incomplete: got 0 of 2", nil, 1,
		},
		"token listing total of the wrong type": {
			"cloud_subnet", "DescribeSubnets", []string{`{"TotalCount":"x","Subnets":[{"SubnetId":"s-1"}]}`}, "decode DescribeSubnets response", nil, 1,
		},
		// 总数达到了也不提前结束：续页凭证还在就继续翻；核对用的是第一次报的总数。
		"token listing ends on the token, not the total": {
			"cloud_security_group", "DescribeSecurityGroups", []string{
				`{"TotalCount":1,"SecurityGroups":[{"SecurityGroupId":"sg-1"}],"NextToken":"p1"}`,
				`{"TotalCount":0,"SecurityGroups":[{"SecurityGroupId":"sg-2"},{"SecurityGroupId":"sg-1"}],"NextToken":""}`,
			}, "", []string{"sg-1", "sg-2"}, 2,
		},
		"token listing reaching its total": {
			"cloud_vpc", "DescribeVpcs", []string{
				`{"TotalCount":2,"Vpcs":[{"VpcId":"vpc-1"}],"NextToken":"p1"}`, `{"TotalCount":2,"Vpcs":[{"VpcId":"vpc-2"}]}`,
			}, "", []string{"vpc-1", "vpc-2"}, 2,
		},
	} {
		a := &apiServer{secret: "sk", pages: map[string][]string{tc.key + "|cn-beijing": tc.pages}}
		sink, err := discover(t, a, `{"regions":["cn-beijing"],"resources":["`+tc.resource+`"],"access_key_id":"ak","endpoint":%q}`)
		if tc.wantErr != "" {
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Errorf("%s: Discover() error = %v, want %q", name, err, tc.wantErr)
			}
		} else {
			var ids []string
			for _, r := range sink.items {
				ids = append(ids, r.ExternalID)
			}
			if err != nil || !slices.Equal(ids, tc.wantIDs) {
				t.Errorf("%s: Discover() error = %v, resources = %v", name, err, ids)
			}
		}
		if len(a.calls) != tc.wantCalls {
			t.Errorf("%s: calls = %v, want %d", name, a.calls, tc.wantCalls)
		}
	}
}

// 失败的错误里带地域与资源类型；失败后不再拉后面的类型。
func TestDiscover_ErrorNamesRegionAndModel(t *testing.T) {
	t.Parallel()
	a := &apiServer{secret: "sk", fail: "DescribeSubnets|cn-shanghai"}
	_, err := discover(t, a, `{"regions":["cn-shanghai"],"resources":["cloud_vpc","cloud_subnet","cloud_eip"],"access_key_id":"ak","endpoint":%q}`)
	if err == nil || !strings.HasPrefix(err.Error(), "region cn-shanghai: cloud_subnet: volcengine: AccessDenied") {
		t.Fatalf("Discover() error = %v", err)
	}
	if !slices.Equal(a.calls, []string{"DescribeVpcs|cn-shanghai|token=,max=100", "DescribeSubnets|cn-shanghai|token=,max=100"}) {
		t.Fatalf("calls = %v", a.calls)
	}
}

// 厂商没给、或取值套不进模型枚举的属性一律不写：只剩厂商、实例 ID、地域（云数据库多一个固定的类型）。
// 数值写成字符串、布尔写成字符串也能解析。
func TestDiscover_SparseAndLooseValues(t *testing.T) {
	t.Parallel()
	a := &apiServer{secret: "sk", pages: map[string][]string{
		"DescribeInstances|cn-beijing": {`{"Instances":[{"InstanceId":"i-1","Cpus":"8","MemorySize":"512",
			"NetworkInterfaces":[{"Type":"secondary","PrimaryIpAddress":"10.0.0.9"}],"EipAddress":null}]}`},
		"DescribeDBInstances|cn-beijing": {`{"Total":1,"Instances":[{"InstanceId":"mysql-1","DBEngineVersion":"MySQL","InstanceType":"Sharding",
			"StorageSpace":0,"AddressObject":[{"NetworkType":"Inner","Domain":"x"},{"NetworkType":"Private","Port":"3306"}],
			"ChargeDetail":{"ChargeType":"Free","ChargeEndTime":"0000-00-00T00:00:00Z"},"CreateTime":"not a time"}]}`},
		"DescribeVolumes|cn-beijing": {`{"TotalCount":1,"Volumes":[{"VolumeId":"vol-1","Kind":"shared","Size":"","PayType":"","DeleteWithInstance":"false",
			"ExpiredTime":"2021-05-07 23:59:59"}]}`},
		"DescribeVpcs|cn-beijing":           {`{"Vpcs":[{"VpcId":"vpc-1"}]}`},
		"DescribeSubnets|cn-beijing":        {`{"Subnets":[{"SubnetId":"subnet-1","AvailableIpAddressCount":"12","IsDefault":"true"}]}`},
		"DescribeEipAddresses|cn-beijing":   {`{"EipAddresses":[{"AllocationId":"eip-1","BillingType":1},{"AllocationId":"eip-2","BillingType":"3"},{"AllocationId":"eip-3","BillingType":9}]}`},
		"DescribeSecurityGroups|cn-beijing": {`{"SecurityGroups":[{"SecurityGroupId":"sg-1"}]}`},
	}}
	sink, err := discover(t, a, `{"regions":["cn-beijing"],`+allResources+`,"access_key_id":"ak","endpoint":%q}`)
	if err != nil {
		t.Fatalf("Discover() error = %v", err)
	}
	base := func(id string, extra map[string]any) map[string]any {
		out := map[string]any{"provider": "volcengine", "instance_id": id, "region": "cn-beijing"}
		for k, v := range extra {
			out[k] = v
		}
		return out
	}
	got := byID(sink.items)
	for key, want := range map[string]map[string]any{
		// 内存不足 1 GiB 取整后是 0，不写；没有主网卡时取第一个有地址的网卡。
		"cloud_host/i-1":            base("i-1", map[string]any{"cpu_cores": 8.0, "private_ip": "10.0.0.9"}),
		"cloud_database/mysql-1":    base("mysql-1", map[string]any{"db_type": "mysql", "engine_version": "MySQL"}),
		"cloud_disk/vol-1":          base("vol-1", map[string]any{"delete_with_instance": false}),
		"cloud_vpc/vpc-1":           base("vpc-1", nil),
		"cloud_subnet/subnet-1":     base("subnet-1", map[string]any{"available_ips": 12.0, "is_default": true}),
		"cloud_eip/eip-1":           base("eip-1", map[string]any{"charge_type": "prepaid"}),
		"cloud_eip/eip-2":           base("eip-2", map[string]any{"charge_type": "postpaid", "internet_charge_type": "traffic"}),
		"cloud_eip/eip-3":           base("eip-3", nil),
		"cloud_security_group/sg-1": base("sg-1", nil),
	} {
		r := got[key]
		if r == nil {
			t.Errorf("missing %s", key)
			continue
		}
		if a := attrsJSON(t, r); !reflect.DeepEqual(a, want) {
			t.Errorf("%s attrs =\n  %v\nwant\n  %v", key, a, want)
		}
		if id := key[strings.IndexByte(key, '/')+1:]; r.Name != id {
			t.Errorf("%s name = %q, want the id", key, r.Name)
		}
	}
}

// 取值归一：兼容版本 → 版本号；实例形态 → 部署架构；付费方式大小写不敏感。
func TestValueMappings(t *testing.T) {
	t.Parallel()
	for in, want := range map[string]string{"MySQL_5_7": "5.7", "MySQL_8_0": "8.0", "MySQL 8.4": "8.4", "MySQL": "MySQL", "8.0": "8.0", "": ""} {
		if got := engineVersion(in); got != want {
			t.Errorf("engineVersion(%q) = %q, want %q", in, got, want)
		}
	}
	for in, want := range map[string]string{"SingleNode": "standalone", "DoubleNode": "ha", "MultiNode": "cluster", "Other": "", "": ""} {
		if got := archType(in); got != want {
			t.Errorf("archType(%q) = %q, want %q", in, got, want)
		}
	}
	for in, want := range map[string]string{"PrePaid": "prepaid", "PostPaid": "postpaid", "Pre": "prepaid", "Post": "postpaid", "Spot": "", "": ""} {
		if got := chargeType(in); got != want {
			t.Errorf("chargeType(%q) = %q, want %q", in, got, want)
		}
	}
}
