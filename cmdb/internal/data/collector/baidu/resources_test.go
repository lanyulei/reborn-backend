package baidu

import (
	"context"
	"encoding/json"
	"errors"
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
	models := cmdbcontract.ProviderModels(cmdbcontract.ProviderBaidu)
	if len(listers) != len(models) {
		t.Fatalf("listers = %d, provider models = %v", len(listers), models)
	}
	for _, m := range models {
		if listers[m] == nil {
			t.Errorf("no lister for %s", m)
		}
	}
}

// fakeCloud 模拟各产品的列表接口：校验方法、签名、查询串，按「主机名 + 路径」（或只按路径）返回 pages 里的各页
// （没有登记的返回空列表）；第 N 页用 marker=pN 取（第 1 页不带 marker）。fail 是「主机名 + 路径」，命中返回 403。
// calls 记下每次请求（主机名 + 路径|marker|maxKeys）。
//
// 它既是 http.Handler（起成 httptest 服务当自定义 endpoint 用），也是 http.RoundTripper（顶替采集器的传输层，
// 不出网地检验缺省接入地址：百度智能云的地域只体现在主机名里）。
type fakeCloud struct {
	secret string
	// prefix 自定义 endpoint 自带的路径前缀。
	prefix string
	pages  map[string][]string
	fail   string
	calls  []string
}

var emptyPages = map[string]string{
	"/v2/instance":      `{"marker":"","isTruncated":false,"maxKeys":1000,"instances":[]}`,
	"/v1/instance":      `{"marker":"-1","isTruncated":false,"maxKeys":1000,"instances":[]}`,
	"/v2/volume":        `{"marker":"","maxKeys":1000,"truncated":false,"volumes":[]}`,
	"/v1/vpc":           `{"isTruncated":false,"maxKeys":1000,"vpcs":[]}`,
	"/v1/subnet":        `{"isTruncated":false,"maxKeys":1000,"subnets":[]}`,
	"/v1/eip":           `{"isTruncated":false,"nextMarker":null,"maxKeys":1000,"eipList":[]}`,
	"/v2/securityGroup": `{"nextMarker":"","marker":"","maxKeys":1000,"securityGroups":[],"isTruncated":false}`,
}

func (f *fakeCloud) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	host := r.Host
	if host == "" {
		host = r.URL.Host
	}
	query := map[string]string{}
	for k := range r.URL.Query() {
		query[k] = r.URL.Query().Get(k)
	}
	date, auth := r.Header.Get("x-bce-date"), r.Header.Get("Authorization")
	ts, err := time.Parse(timeFormat, date)
	parts := strings.Split(auth, "/")
	// 服务端的验签：用收到的方法、完整路径、查询串、Host 与 x-bce-date 头重算一遍。
	if err != nil || r.Method != http.MethodGet || len(parts) != 6 || parts[3] != "1800" || parts[4] != "host;x-bce-date" ||
		r.URL.RawQuery != CanonicalQuery(query) ||
		auth != Sign(parts[1], f.secret, r.Method, r.URL.Path, query, map[string]string{"host": host, "x-bce-date": date}, ts) {
		http.Error(w, `{"requestId":"r","code":"SignatureDoesNotMatch","message":"bad signature"}`, http.StatusBadRequest)
		return
	}
	path := strings.TrimPrefix(r.URL.Path, f.prefix)
	key := host + path
	f.calls = append(f.calls, key+"|"+query["marker"]+"|"+query["maxKeys"])
	if key == f.fail {
		http.Error(w, `{"requestId":"r","code":"AccessDenied","message":"Access denied."}`, http.StatusForbidden)
		return
	}
	pages, ok := f.pages[key]
	if !ok {
		pages = f.pages[path]
	}
	page := 1
	if m := query["marker"]; m != "" {
		page = 0
		_, _ = fmt.Sscanf(m, "p%d", &page)
	}
	if page >= 1 && page <= len(pages) {
		_, _ = w.Write([]byte(pages[page-1]))
		return
	}
	_, _ = w.Write([]byte(emptyPages[path]))
}

// RoundTrip implements http.RoundTripper：缺省接入地址必须是 https。
func (f *fakeCloud) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.URL.Scheme != "https" {
		return nil, errors.New("default endpoint must be https: " + req.URL.String())
	}
	rec := httptest.NewRecorder()
	f.ServeHTTP(rec, req)
	return rec.Result(), nil
}

// discover 用缺省接入地址（不配置 endpoint）跑一次采集，请求由 f 就地应答。
func discover(t *testing.T, f *fakeCloud, config string) (*scopeSink, error) {
	t.Helper()
	c := New(2*time.Second, netguard.Policy{})
	c.client.Transport = f
	sink := &scopeSink{}
	src := &biz.Source{Provider: cmdbcontract.ProviderBaidu, Config: []byte(config)}
	return sink, c.Discover(context.Background(), src, f.secret, sink)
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

// 没有配置资源类型的采集源只调云主机接口：不因为采集器支持了更多类型就多拉、多要权限。
func TestDiscover_DefaultCollectsHostsOnly(t *testing.T) {
	t.Parallel()
	f := &fakeCloud{secret: "sk", pages: map[string][]string{
		"bcc.bj.baidubce.com/v2/instance": {`{"isTruncated":false,"instances":[{"id":"i-1"}]}`},
	}}
	sink, err := discover(t, f, `{"regions":["bj"],"access_key_id":"ak"}`)
	if err != nil {
		t.Fatalf("Discover() error = %v", err)
	}
	if !slices.Equal(f.calls, []string{"bcc.bj.baidubce.com/v2/instance||100"}) {
		t.Fatalf("calls = %v", f.calls)
	}
	if len(sink.items) != 1 || sink.items[0].ModelCode != cmdbcontract.ModelCloudHost {
		t.Fatalf("items = %+v", sink.items)
	}
	// 厂商只给了 ID：名称退回 ID，没给的属性不写。
	want := map[string]any{"provider": "baidu", "instance_id": "i-1", "region": "bj"}
	if a := attrsJSON(t, sink.items[0]); !reflect.DeepEqual(a, want) || sink.items[0].Name != "i-1" {
		t.Fatalf("attrs = %v, name = %s", a, sink.items[0].Name)
	}
}

// 多类资源：按配置顺序逐类拉取，各自发到自己产品的地址、映射到自己的类型；属性按模型字段归一，厂商没给的不写。
// 响应取自官方文档的示例（没有值的字段是 null、空串或字符串 "null"）。
func TestDiscover_MultipleResources(t *testing.T) {
	t.Parallel()
	f := &fakeCloud{secret: "sk", pages: map[string][]string{
		"bcc.bj.baidubce.com/v2/instance": {`{"marker":"","isTruncated":false,"maxKeys":1000,"instances":[
			{"id":"i-zadG8d4l","name":"web","hostname":"web","instanceType":"N6","spec":"bcc.g5.c1m4","status":"Running","paymentTiming":"Prepaid",
			 "createTime":"2022-10-11T06:11:42Z","expireTime":"2023-01-11T06:11:42Z","internalIp":"192.168.48.3","publicIp":"","cpuCount":1,
			 "memoryCapacityInGB":4,"subnetId":"sbn-2escuever5fi","vpcId":"vpc-vv3xw6d9970b","zoneName":"cn-bj-a","osName":"CentOS","osVersion":"7.9",
			 "nicInfo":{"ips":[{"privateIp":"192.168.48.3","eip":"null"}],"securityGroups":["g-4NxWoxeq"]}},
			{"id":"i-spot","name":"","instanceType":"N5","spec":"","status":"Stopped","paymentTiming":"bidding","createTime":"2022-10-12T06:11:42Z",
			 "expireTime":null,"internalIp":"192.168.48.4","publicIp":"180.76.0.9","cpuCount":"2","memoryCapacityInGB":8,"zoneName":"cn-bj-b","publicIpNote":"null"}]}`},
		"rds.bj.baidubce.com/v1/instance": {
			`{"marker":"-1","isTruncated":true,"nextMarker":"p2","maxKeys":1000,"instances":[
			{"instanceId":"rds-4xSw4VMK","instanceName":"orders","engine":"MySQL","engineVersion":"5.7","instanceStatus":"Available","instanceType":"Master",
			 "category":"Standard","cpuCount":2,"memoryCapacity":4.0,"volumeCapacity":50,"diskIoType":"cloud_enha","zoneNames":["cn-bj-a","cn-bj-d"],
			 "vpcId":"vpc-IyrqYIQ7","paymentTiming":"Prepaid","instanceCreateTime":"2023-06-07T03:56:04Z","instanceExpireTime":"2024-06-07T03:56:04Z",
			 "endpoint":{"address":"mysql56.rdsmxxx.rds.bj.baidubce.com","port":3306,"vnetIp":"10.0.0.5","inetIp":""},"subnetId":{"zoneA":"x"}},
			{"instanceId":"rdsproxy-1","instanceName":"orders-proxy","engine":"MySQL","instanceType":"RdsProxy","instanceStatus":"Available"}]}`,
			`{"marker":"p2","isTruncated":false,"maxKeys":1000,"instances":[
			{"instanceId":"rds-ro","instanceName":"","engine":"PostgreSQL","engineVersion":11,"instanceStatus":"Available","instanceType":"ReadReplica",
			 "category":null,"cpuCount":1,"memoryCapacity":0.5,"volumeCapacity":0,"diskIoType":null,"zoneNames":["cn-bj-a"],"vpcId":null,
			 "paymentTiming":"postpay","instanceCreateTime":"2023-06-08T03:56:04Z","instanceExpireTime":null,"endpoint":{}}]}`,
		},
		"bcc.bj.baidubce.com/v2/volume": {`{"nextMarker":"","marker":"","maxKeys":1000,"truncated":false,"volumes":[
			{"id":"v-8CM91d5U","createTime":"2015-06-25T12:48:29Z","expireTime":null,"name":"data","diskSizeInGB":20,"status":"InUse","type":"Cds",
			 "storageType":"hp1","desc":"","paymentTiming":"Postpaid","isSystemVolume":false,"encrypted":true,"zoneName":"cn-bj-a",
			 "attachments":[{"volumeId":"v-8CM91d5U","instanceId":"i-zadG8d4l","device":"/dev/vdb","serial":"062b3f5d"}]},
			{"id":"v-sys","name":"","diskSizeInGB":"40","status":"InUse","type":"System","storageType":"enhanced_ssd_pl1","paymentTiming":"Prepaid",
			 "createTime":"2015-06-25T12:48:29Z","expireTime":"2016-06-25T12:48:29Z","attachments":[]},
			{"id":"v-tmp","type":"Ephemeral","diskSizeInGB":100,"status":"Available","encrypted":false}]}`},
		"bcc.bj.baidubce.com/v1/vpc": {`{"marker":"vpc-IyWRtII7","maxKeys":1000,"isTruncated":false,"vpcs":[
			{"vpcId":"vpc-IyWRtII7","name":"prod","isDefault":true,"cidr":"192.168.0.0/16","description":"default","ipv6Cidr":"2400:da00:e003:4c00::/56",
			 "createdTime":"2020-11-19T12:46:01Z","tags":[{"tagKey":"k","tagValue":"v"}]},
			{"vpcId":"vpc-2","name":"","cidr":"10.0.0.0/8","ipv6Cidr":""}]}`},
		"bcc.bj.baidubce.com/v1/subnet": {`{"marker":"sbn-IyWRnII7","maxKeys":1000,"isTruncated":false,"subnets":[
			{"name":"系统预定义子网","subnetId":"sbn-IyWRnII7","zoneName":"cn-bj-a","cidr":"192.168.0.0/20","ipv6Cidr":"","vpcId":"vpc-IyWRtII7",
			 "subnetType":"BCC","description":"","availableIp":246,"availableUnreservedIp":246,"createdTime":"2020-11-19T12:46:01Z"},
			{"subnetId":"sbn-full","zoneName":"cn-bj-b","cidr":"192.168.16.0/28","vpcId":"","availableIp":0}]}`},
	}}
	sink, err := discover(t, f, `{"regions":["bj"],"resources":["cloud_host","cloud_database","cloud_disk","cloud_vpc","cloud_subnet"],"access_key_id":"ak"}`)
	if err != nil {
		t.Fatalf("Discover() error = %v", err)
	}
	wantCalls := []string{
		"bcc.bj.baidubce.com/v2/instance||100", "rds.bj.baidubce.com/v1/instance||100", "rds.bj.baidubce.com/v1/instance|p2|100",
		"bcc.bj.baidubce.com/v2/volume||100", "bcc.bj.baidubce.com/v1/vpc||100", "bcc.bj.baidubce.com/v1/subnet||100",
	}
	if !slices.Equal(f.calls, wantCalls) {
		t.Fatalf("calls = %v", f.calls)
	}
	got := byID(sink.items)
	// 代理实例不采集：2 云主机 + 2 云数据库 + 3 云硬盘 + 2 专有网络 + 2 子网。
	if len(got) != 11 || len(sink.items) != 11 {
		t.Fatalf("resources = %d, want 11", len(sink.items))
	}
	// 单地域不报空范围（由执行器按类型的空集保护覆盖）。
	if len(sink.empty) != 0 {
		t.Fatalf("empty scopes = %v", sink.empty)
	}
	checkResources(t, got, map[string]wantResource{
		// 没有公网 IP（空串）不写。
		"cloud_host/i-zadG8d4l": {"web", map[string]any{
			"provider": "baidu", "instance_id": "i-zadG8d4l", "region": "bj", "zone": "cn-bj-a", "instance_type": "bcc.g5.c1m4", "cpu_cores": 1.0,
			"memory_gb": 4.0, "os": "CentOS 7.9", "power_state": "Running", "private_ip": "192.168.48.3", "vpc_id": "vpc-vv3xw6d9970b",
			"subnet_id": "sbn-2escuever5fi", "charge_type": "prepaid", "created_at": "2022-10-11T06:11:42Z", "expire_at": "2023-01-11T06:11:42Z",
		}},
		// 没有规格时退回规格族；数值给成字符串也接受；竞价实例是 spot。
		"cloud_host/i-spot": {"i-spot", map[string]any{
			"provider": "baidu", "instance_id": "i-spot", "region": "bj", "zone": "cn-bj-b", "instance_type": "N5", "cpu_cores": 2.0, "memory_gb": 8.0,
			"power_state": "Stopped", "private_ip": "192.168.48.4", "public_ip": "180.76.0.9", "charge_type": "spot", "created_at": "2022-10-12T06:11:42Z",
		}},
		"cloud_database/rds-4xSw4VMK": {"orders", map[string]any{
			"provider": "baidu", "instance_id": "rds-4xSw4VMK", "db_type": "mysql", "region": "bj", "zone": "cn-bj-a,cn-bj-d", "engine_version": "5.7",
			"run_state": "Available", "arch_type": "ha", "cpu_cores": 2.0, "memory_gb": 4.0, "storage_gb": 50.0, "storage_type": "cloud_enha",
			"endpoint": "mysql56.rdsmxxx.rds.bj.baidubce.com", "port": 3306.0, "vpc_id": "vpc-IyrqYIQ7", "charge_type": "prepaid",
			"created_at": "2023-06-07T03:56:04Z", "expire_at": "2024-06-07T03:56:04Z",
		}},
		// null 与不足 1 GB 的内存不写；版本号给成数字也接受；系列没给时只读实例仍判得出架构。
		"cloud_database/rds-ro": {"rds-ro", map[string]any{
			"provider": "baidu", "instance_id": "rds-ro", "db_type": "postgresql", "region": "bj", "zone": "cn-bj-a", "engine_version": "11",
			"run_state": "Available", "arch_type": "readonly", "cpu_cores": 1.0, "charge_type": "postpaid", "created_at": "2023-06-08T03:56:04Z",
		}},
		"cloud_disk/v-8CM91d5U": {"data", map[string]any{
			"provider": "baidu", "instance_id": "v-8CM91d5U", "region": "bj", "zone": "cn-bj-a", "disk_type": "data", "category": "hp1", "size_gb": 20.0,
			"run_state": "InUse", "attached_instance_id": "i-zadG8d4l", "device": "/dev/vdb", "encrypted": true, "charge_type": "postpaid",
			"created_at": "2015-06-25T12:48:29Z",
		}},
		// 没给 encrypted 的不写（不把「没给」当成未加密）。
		"cloud_disk/v-sys": {"v-sys", map[string]any{
			"provider": "baidu", "instance_id": "v-sys", "region": "bj", "disk_type": "system", "category": "enhanced_ssd_pl1", "size_gb": 40.0,
			"run_state": "InUse", "charge_type": "prepaid", "created_at": "2015-06-25T12:48:29Z", "expire_at": "2016-06-25T12:48:29Z",
		}},
		// 弹性临时盘既不是系统盘也不是数据云盘，用途不写。
		"cloud_disk/v-tmp": {"v-tmp", map[string]any{
			"provider": "baidu", "instance_id": "v-tmp", "region": "bj", "size_gb": 100.0, "run_state": "Available", "encrypted": false,
		}},
		"cloud_vpc/vpc-IyWRtII7": {"prod", map[string]any{
			"provider": "baidu", "instance_id": "vpc-IyWRtII7", "region": "bj", "cidr": "192.168.0.0/16", "ipv6_cidr": "2400:da00:e003:4c00::/56",
			"is_default": true, "created_at": "2020-11-19T12:46:01Z",
		}},
		"cloud_vpc/vpc-2": {"vpc-2", map[string]any{"provider": "baidu", "instance_id": "vpc-2", "region": "bj", "cidr": "10.0.0.0/8"}},
		"cloud_subnet/sbn-IyWRnII7": {"系统预定义子网", map[string]any{
			"provider": "baidu", "instance_id": "sbn-IyWRnII7", "region": "bj", "zone": "cn-bj-a", "vpc_id": "vpc-IyWRtII7", "cidr": "192.168.0.0/20",
			"available_ips": 246.0, "created_at": "2020-11-19T12:46:01Z",
		}},
		// 可用 IP 数 0 有含义，给出了就写。
		"cloud_subnet/sbn-full": {"sbn-full", map[string]any{
			"provider": "baidu", "instance_id": "sbn-full", "region": "bj", "zone": "cn-bj-b", "cidr": "192.168.16.0/28", "available_ips": 0.0,
		}},
	})
	// 子网声明所属的专有网络；云主机声明所在子网（没选安全组，不声明安全组关系）；云硬盘声明挂载的云主机；
	// 云数据库声明所属的专有网络。没有对端标识的不声明。
	in := cmdbcontract.DirectionIncoming
	for id, want := range map[string][]cmdbcontract.StagingRelation{
		"cloud_subnet/sbn-IyWRnII7":   {{Type: "vpc_has_subnet", Direction: in, PeerModel: "cloud_vpc", PeerExternalID: "vpc-IyWRtII7"}},
		"cloud_subnet/sbn-full":       nil,
		"cloud_host/i-zadG8d4l":       {{Type: "subnet_has_host", Direction: in, PeerModel: "cloud_subnet", PeerExternalID: "sbn-2escuever5fi"}},
		"cloud_host/i-spot":           nil,
		"cloud_disk/v-8CM91d5U":       {{Type: "host_attaches_disk", Direction: in, PeerModel: "cloud_host", PeerExternalID: "i-zadG8d4l"}},
		"cloud_disk/v-sys":            nil,
		"cloud_database/rds-4xSw4VMK": {{Type: "vpc_has_database", Direction: in, PeerModel: "cloud_vpc", PeerExternalID: "vpc-IyrqYIQ7"}},
		"cloud_database/rds-ro":       nil,
	} {
		if rel := got[id].Relations; !reflect.DeepEqual(rel, want) {
			t.Errorf("%s: relations = %+v, want %+v", id, rel, want)
		}
	}
}

// 弹性公网 IP、安全组；选了安全组时云主机声明自己关联的安全组，弹性公网 IP 声明绑定到的云主机（绑在别的资源上的不声明关系）。
func TestDiscover_NetworkResources(t *testing.T) {
	t.Parallel()
	f := &fakeCloud{secret: "sk", pages: map[string][]string{
		"bcc.gz.baidubce.com/v2/instance": {`{"isTruncated":false,"instances":[{"id":"i-IyWRtII7","nicInfo":{"securityGroups":["g-4NxWoxeq","","g-2"]}}]}`},
		"eip.gz.baidubce.com/v1/eip": {`{"eipList":[
			{"name":"eip-xrllt5M-1","eip":"180.181.3.133","eipId":"ip-11111111","status":"binded","instanceType":"BCC","instanceId":"i-IyWRtII7",
			 "shareGroupId":"eg-0c31c93a","eipInstanceType":"shared","bandwidthInMbps":5,"paymentTiming":"Prepaid","billingMethod":null,
			 "createTime":"2016-03-08T08:13:09Z","expireTime":"2016-04-08T08:13:09Z","region":"bj","routeType":"BGP","deleteProtect":true},
			{"name":"","eip":"180.181.3.134","eipId":"ip-22222222","status":"binded","instanceType":"BLB","instanceId":"lb-KjdgweC4","shareGroupId":null,
			 "bandwidthInMbps":"1","paymentTiming":"Postpaid","billingMethod":"ByTraffic","createTime":"2016-03-08T08:13:09Z","expireTime":null,"routeType":"BGP"},
			{"eip":"180.181.3.135","eipId":"","status":"available","instanceType":null,"instanceId":null,"bandwidthInMbps":150,"paymentTiming":"Postpaid",
			 "billingMethod":"ByBandwidth"}],
			"marker":"ip-11111111","isTruncated":false,"nextMarker":null,"maxKeys":1000}`},
		"bcc.gz.baidubce.com/v2/securityGroup": {`{"nextMarker":"","marker":"","maxKeys":1000,"isTruncated":false,"securityGroups":[
			{"desc":"","id":"g-4NxWoxeq","name":"common2","vpcId":"vpc-9xuevtmc6u","createdTime":"2019-09-24T08:25:59Z","sgVersion":0,
			 "rules":[{"direction":"egress","ethertype":"IPv4","portRange":"1-65535","protocol":"all","securityGroupRuleId":"r-1"},
			          {"direction":"ingress","ethertype":"IPv4","portRange":"22","protocol":"tcp","securityGroupRuleId":"r-2"}]},
			{"id":"g-2","vpcId":"vpc-9xuevtmc6u","rules":[]},
			{"id":"g-3","name":"bare"}]}`},
	}}
	sink, err := discover(t, f, `{"regions":["gz"],"resources":["cloud_host","cloud_eip","cloud_security_group"],"access_key_id":"ak"}`)
	if err != nil {
		t.Fatalf("Discover() error = %v", err)
	}
	wantCalls := []string{"bcc.gz.baidubce.com/v2/instance||100", "eip.gz.baidubce.com/v1/eip||100", "bcc.gz.baidubce.com/v2/securityGroup||100"}
	if !slices.Equal(f.calls, wantCalls) {
		t.Fatalf("calls = %v", f.calls)
	}
	got := byID(sink.items)
	if len(got) != 7 {
		t.Fatalf("resources = %d, want 7", len(got))
	}
	checkResources(t, got, map[string]wantResource{
		// 地域写配置里的那个（响应里的 region 不用）；预付费的没有流量计费方式。
		"cloud_eip/ip-11111111": {"eip-xrllt5M-1", map[string]any{
			"provider": "baidu", "instance_id": "ip-11111111", "region": "gz", "ip_address": "180.181.3.133", "bandwidth_mbps": 5.0, "isp": "BGP",
			"bound_instance_type": "BCC", "bound_instance_id": "i-IyWRtII7", "run_state": "binded", "charge_type": "prepaid",
			"created_at": "2016-03-08T08:13:09Z", "expire_at": "2016-04-08T08:13:09Z",
		}},
		"cloud_eip/ip-22222222": {"180.181.3.134", map[string]any{
			"provider": "baidu", "instance_id": "ip-22222222", "region": "gz", "ip_address": "180.181.3.134", "bandwidth_mbps": 1.0, "isp": "BGP",
			"internet_charge_type": "traffic", "bound_instance_type": "BLB", "bound_instance_id": "lb-KjdgweC4", "run_state": "binded",
			"charge_type": "postpaid", "created_at": "2016-03-08T08:13:09Z",
		}},
		// 没给短 ID 时用地址作标识。
		"cloud_eip/180.181.3.135": {"180.181.3.135", map[string]any{
			"provider": "baidu", "instance_id": "180.181.3.135", "region": "gz", "ip_address": "180.181.3.135", "bandwidth_mbps": 150.0,
			"internet_charge_type": "bandwidth", "run_state": "available", "charge_type": "postpaid",
		}},
		"cloud_security_group/g-4NxWoxeq": {"common2", map[string]any{
			"provider": "baidu", "instance_id": "g-4NxWoxeq", "region": "gz", "vpc_id": "vpc-9xuevtmc6u", "rule_count": 2.0, "created_at": "2019-09-24T08:25:59Z",
		}},
		// 规则数 0 有含义，给出了就写；没给的不写。
		"cloud_security_group/g-2": {"g-2", map[string]any{"provider": "baidu", "instance_id": "g-2", "region": "gz", "vpc_id": "vpc-9xuevtmc6u", "rule_count": 0.0}},
		"cloud_security_group/g-3": {"bare", map[string]any{"provider": "baidu", "instance_id": "g-3", "region": "gz"}},
	})
	in := cmdbcontract.DirectionIncoming
	for id, want := range map[string][]cmdbcontract.StagingRelation{
		"cloud_host/i-IyWRtII7": {
			{Type: "security_group_applies", Direction: in, PeerModel: "cloud_security_group", PeerExternalID: "g-4NxWoxeq"},
			{Type: "security_group_applies", Direction: in, PeerModel: "cloud_security_group", PeerExternalID: "g-2"},
		},
		"cloud_eip/ip-11111111":   {{Type: "host_binds_eip", Direction: in, PeerModel: "cloud_host", PeerExternalID: "i-IyWRtII7"}},
		"cloud_eip/ip-22222222":   nil,
		"cloud_eip/180.181.3.135": nil,
	} {
		if rel := got[id].Relations; !reflect.DeepEqual(rel, want) {
			t.Errorf("%s: relations = %+v, want %+v", id, rel, want)
		}
	}
}

// 没有选安全组的采集源：云主机不声明安全组关系。
func TestDiscover_HostsDeclareSecurityGroupsOnlyWhenCollected(t *testing.T) {
	t.Parallel()
	f := &fakeCloud{secret: "sk", pages: map[string][]string{
		"/v2/instance": {`{"isTruncated":false,"instances":[{"id":"i-1","nicInfo":{"securityGroups":["g-1"]}}]}`},
	}}
	sink, err := discover(t, f, `{"regions":["bj"],"resources":["cloud_host","cloud_eip"],"access_key_id":"ak"}`)
	if err != nil {
		t.Fatalf("Discover() error = %v", err)
	}
	if len(sink.items) != 1 || len(sink.items[0].Relations) != 0 {
		t.Fatalf("items = %+v", sink.items[0])
	}
}

// 多地域 × 多类资源：按配置顺序逐个地域、逐类拉取，各地域发到各自的地址，每条资源带上配置的地域；
// 空范围按「类型 + 地域」报告——某个地域有云主机、没有云数据库，只报云数据库。
func TestDiscover_MultiRegion(t *testing.T) {
	t.Parallel()
	f := &fakeCloud{secret: "sk", pages: map[string][]string{
		"bcc.bj.baidubce.com/v2/instance": {`{"isTruncated":false,"instances":[{"id":"i-b1"},{"id":"i-b2"}]}`},
		"rds.bj.baidubce.com/v1/instance": {`{"isTruncated":false,"instances":[{"instanceId":"rds-b","engine":"MySQL"}]}`},
		"bcc.su.baidubce.com/v2/instance": {`{"isTruncated":false,"instances":[{"id":"i-s1"}]}`},
		// 只有代理实例的地域等于没有云数据库。
		"rds.su.baidubce.com/v1/instance": {`{"isTruncated":false,"instances":[{"instanceId":"proxy-s","instanceType":"RdsProxy"}]}`},
	}}
	sink, err := discover(t, f, `{"regions":["bj","gz","su"],"resources":["cloud_host","cloud_database"],"access_key_id":"ak"}`)
	if err != nil {
		t.Fatalf("Discover() error = %v", err)
	}
	wantCalls := []string{
		"bcc.bj.baidubce.com/v2/instance||100", "rds.bj.baidubce.com/v1/instance||100",
		"bcc.gz.baidubce.com/v2/instance||100", "rds.gz.baidubce.com/v1/instance||100",
		"bcc.su.baidubce.com/v2/instance||100", "rds.su.baidubce.com/v1/instance||100",
	}
	if !slices.Equal(f.calls, wantCalls) {
		t.Fatalf("calls = %v", f.calls)
	}
	got := map[string]any{}
	for _, r := range sink.items {
		got[r.ExternalID] = r.Attrs["region"]
	}
	want := map[string]any{"i-b1": "bj", "i-b2": "bj", "rds-b": "bj", "i-s1": "su"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("resources = %v", got)
	}
	if !slices.Equal(sink.empty, []string{"cloud_host:region=gz", "cloud_database:region=gz", "cloud_database:region=su"}) {
		t.Fatalf("empty scopes = %v", sink.empty)
	}
}

// 只有一个地域时一条都没采到也不报空范围：由执行器「整次为空不做消失判定」覆盖。
func TestDiscover_SingleRegionDoesNotReportEmptyScope(t *testing.T) {
	t.Parallel()
	f := &fakeCloud{secret: "sk"}
	sink, err := discover(t, f, `{"regions":["bj"],"resources":["cloud_host","cloud_disk"],"access_key_id":"ak"}`)
	if err != nil {
		t.Fatalf("Discover() error = %v", err)
	}
	if len(sink.items) != 0 || len(sink.empty) != 0 {
		t.Fatalf("items = %d, empty scopes = %v", len(sink.items), sink.empty)
	}
}

// 任何一类资源失败整次即失败，错误里总是带地域与类型：缺某个产品的只读权限时能直接看出是哪一类。
func TestDiscover_ResourceFailureFailsTheRun(t *testing.T) {
	t.Parallel()
	f := &fakeCloud{secret: "sk", fail: "rds.gz.baidubce.com/v1/instance", pages: map[string][]string{
		"bcc.bj.baidubce.com/v2/instance": {`{"isTruncated":false,"instances":[{"id":"i-b"}]}`},
	}}
	sink, err := discover(t, f, `{"regions":["bj","gz","su"],"resources":["cloud_host","cloud_database","cloud_disk"],"access_key_id":"ak"}`)
	if err == nil || err.Error() != "region gz: cloud_database: baidu: AccessDenied (Access denied.) status 403" {
		t.Fatalf("Discover() error = %v", err)
	}
	// 失败后不再继续拉（4xx 也不重试），也不为失败的那一类报空范围。
	wantCalls := []string{
		"bcc.bj.baidubce.com/v2/instance||100", "rds.bj.baidubce.com/v1/instance||100", "bcc.bj.baidubce.com/v2/volume||100",
		"bcc.gz.baidubce.com/v2/instance||100", "rds.gz.baidubce.com/v1/instance||100",
	}
	if !slices.Equal(f.calls, wantCalls) {
		t.Fatalf("calls = %v", f.calls)
	}
	if !slices.Equal(sink.empty, []string{"cloud_database:region=bj", "cloud_disk:region=bj", "cloud_host:region=gz"}) {
		t.Fatalf("empty scopes = %v", sink.empty)
	}
	// 只有一个地域、没配资源类型：错误同样带地域与类型。
	g := &fakeCloud{secret: "sk", fail: "bcc.bj.baidubce.com/v2/instance"}
	if _, err := discover(t, g, `{"regions":["bj"],"access_key_id":"ak"}`); err == nil ||
		!strings.HasPrefix(err.Error(), "region bj: cloud_host: baidu: AccessDenied") {
		t.Fatalf("Discover() error = %v", err)
	}
}

// 响应不是预期的结构（条目字段成了字符串、不是 JSON）时如实报错，不当成空列表。
func TestDiscover_MalformedListFails(t *testing.T) {
	t.Parallel()
	for _, body := range []string{`{"isTruncated":false,"vpcs":"oops"}`, `<html>ok</html>`} {
		f := &fakeCloud{secret: "sk", pages: map[string][]string{"/v1/vpc": {body}}}
		if _, err := discover(t, f, `{"regions":["bj"],"resources":["cloud_vpc"],"access_key_id":"ak"}`); err == nil ||
			!strings.HasPrefix(err.Error(), "region bj: cloud_vpc: baidu: decode /v1/vpc response") {
			t.Fatalf("Discover() error = %v", err)
		}
	}
}

// 翻页：跟着 nextMarker 走到服务端明确说没有后续为止。「是否还有后续」认 isTruncated 与 truncated 两个名字
// （云硬盘接口的文档示例用后者）；明确没有后续时带着 nextMarker 也不再翻；空页但 marker 在前进的继续翻。
func TestDiscover_Paging(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name      string
		pages     []string
		wantCalls []string
		wantIDs   []string
	}{
		{
			"follows nextMarker across pages, either flag name",
			[]string{
				`{"marker":"","nextMarker":"p2","maxKeys":1000,"truncated":true,"volumes":[{"id":"v-1"},{"id":"v-2"}]}`,
				`{"marker":"p2","nextMarker":"p3","maxKeys":1000,"isTruncated":true,"volumes":[{"id":"v-3"}]}`,
				`{"marker":"p3","maxKeys":1000,"isTruncated":false,"volumes":[{"id":"v-4"}]}`,
			},
			[]string{"|100", "p2|100", "p3|100"},
			[]string{"v-1", "v-2", "v-3", "v-4"},
		},
		{
			"not truncated wins over a stray nextMarker",
			[]string{`{"nextMarker":"p2","isTruncated":false,"volumes":[{"id":"v-1"}]}`, `{"isTruncated":false,"volumes":[{"id":"v-2"}]}`},
			[]string{"|100"},
			[]string{"v-1"},
		},
		{
			"an empty page that is still truncated keeps going",
			[]string{
				`{"nextMarker":"p2","isTruncated":true,"volumes":[{"id":"v-1"}]}`,
				`{"nextMarker":"p3","isTruncated":true,"volumes":[]}`,
				`{"nextMarker":null,"truncated":false,"volumes":[{"id":"v-3"}]}`,
			},
			[]string{"|100", "p2|100", "p3|100"},
			[]string{"v-1", "v-3"},
		},
		{
			"no flag: nextMarker present means more, absent means the last page",
			[]string{`{"nextMarker":"p2","volumes":[{"id":"v-1"}]}`, `{"nextMarker":"p3","volumes":[{"id":"v-2"}]}`, `{"marker":"p3","volumes":[{"id":"v-3"}]}`},
			[]string{"|100", "p2|100", "p3|100"},
			[]string{"v-1", "v-2", "v-3"},
		},
		{
			"no flag, empty nextMarker: last page",
			[]string{`{"nextMarker":"","volumes":[{"id":"v-1"}]}`},
			[]string{"|100"},
			[]string{"v-1"},
		},
		{
			"both flags present: either one being true means more",
			[]string{`{"nextMarker":"p2","isTruncated":false,"truncated":true,"volumes":[{"id":"v-1"}]}`, `{"isTruncated":false,"truncated":false,"volumes":[{"id":"v-2"}]}`},
			[]string{"|100", "p2|100"},
			[]string{"v-1", "v-2"},
		},
	} {
		f := &fakeCloud{secret: "sk", pages: map[string][]string{"/v2/volume": tc.pages}}
		sink, err := discover(t, f, `{"regions":["bj"],"resources":["cloud_disk"],"access_key_id":"ak"}`)
		if err != nil {
			t.Fatalf("%s: Discover() error = %v", tc.name, err)
		}
		var calls, ids []string
		for _, c := range f.calls {
			calls = append(calls, strings.TrimPrefix(c, "bcc.bj.baidubce.com/v2/volume|"))
		}
		for _, r := range sink.items {
			ids = append(ids, r.ExternalID)
		}
		if !slices.Equal(calls, tc.wantCalls) || !slices.Equal(ids, tc.wantIDs) {
			t.Errorf("%s: calls = %v, ids = %v", tc.name, calls, ids)
		}
	}
}

// 拿不准列表是否完整的响应一律报错，不当成「拉完了」：采集成功等于「这就是全部」，没列出来的会被判消失。
func TestDiscover_IncompleteListingFails(t *testing.T) {
	t.Parallel()
	const first = `{"nextMarker":"p2","isTruncated":true,"volumes":[{"id":"v-1"}]}`
	for _, tc := range []struct {
		name      string
		pages     []string
		wantErr   string
		wantCalls int
	}{
		{"truncated without nextMarker", []string{`{"isTruncated":true,"volumes":[{"id":"v-1"}]}`}, "truncated without nextMarker after 1 items", 1},
		{"truncated with an empty nextMarker", []string{`{"isTruncated":true,"nextMarker":"","volumes":[{"id":"v-1"}]}`}, "truncated without nextMarker", 1},
		{"truncated with a null nextMarker (doc flag name)", []string{`{"truncated":true,"nextMarker":null,"volumes":[{"id":"v-1"}]}`}, "truncated without nextMarker", 1},
		{"empty page, truncated, no marker", []string{first, `{"isTruncated":true,"volumes":[]}`}, "truncated without nextMarker after 1 items", 2},
		{"marker does not advance", []string{first, `{"nextMarker":"p2","isTruncated":true,"volumes":[{"id":"v-2"}]}`}, `nextMarker "p2" repeats after 2 items`, 2},
		{
			"marker cycle",
			[]string{first, `{"nextMarker":"p3","isTruncated":true,"volumes":[{"id":"v-2"}]}`, `{"nextMarker":"p2","isTruncated":true,"volumes":[{"id":"v-3"}]}`},
			`nextMarker "p2" repeats after 3 items`, 3,
		},
		{"no flag, marker does not advance", []string{first, `{"nextMarker":"p2","volumes":[{"id":"v-2"}]}`}, `nextMarker "p2" repeats after 2 items`, 2},
		{"first page without the list key but still truncated", []string{`{"isTruncated":true,"nextMarker":"p2"}`}, `response has no "volumes"`, 1},
		{"first page without the list key but with a nextMarker", []string{`{"nextMarker":"p2"}`}, `response has no "volumes"`, 1},
		{"first page is an error body", []string{`{"code":"AccessDenied","message":"no"}`}, "error body with status 200: AccessDenied (no)", 1},
		{"empty object on a later page", []string{first, `{}`}, `response has no "volumes"`, 2},
		{"list key is null on a later page", []string{first, `{"isTruncated":false,"volumes":null}`}, `response has no "volumes"`, 2},
		{"error body with status 200 on a later page", []string{first, `{"requestId":"r","code":"ServiceInternalError","message":"oops"}`}, "error body with status 200: ServiceInternalError (oops)", 2},
		{"flag of the wrong type", []string{`{"isTruncated":"false","volumes":[{"id":"v-1"}]}`}, "decode /v2/volume response", 1},
		{"marker of the wrong type", []string{`{"isTruncated":true,"nextMarker":2,"volumes":[{"id":"v-1"}]}`}, "decode /v2/volume response", 1},
	} {
		f := &fakeCloud{secret: "sk", pages: map[string][]string{"/v2/volume": tc.pages}}
		_, err := discover(t, f, `{"regions":["bj"],"resources":["cloud_disk"],"access_key_id":"ak"}`)
		if err == nil || !strings.HasPrefix(err.Error(), "region bj: cloud_disk: baidu: ") || !strings.Contains(err.Error(), tc.wantErr) {
			t.Errorf("%s: Discover() error = %v, want %q", tc.name, err, tc.wantErr)
		}
		if len(f.calls) != tc.wantCalls {
			t.Errorf("%s: calls = %v, want %d", tc.name, f.calls, tc.wantCalls)
		}
	}
}

// 第一页可以是任何形状的「没有」：空数组、列表键不存在或为 null、空对象、没有分页标记——只要没有错误码、
// 没有「还有后续」的信号，就当作这个地域没有这类资源（并照常报空范围），每一类资源都如此。
func TestDiscover_EmptyFirstPageIsAccepted(t *testing.T) {
	t.Parallel()
	paths := []string{"/v2/instance", "/v1/instance", "/v2/volume", "/v1/vpc", "/v1/subnet", "/v1/eip", "/v2/securityGroup"}
	keys := map[string]string{
		"/v2/instance": "instances", "/v1/instance": "instances", "/v2/volume": "volumes", "/v1/vpc": "vpcs",
		"/v1/subnet": "subnets", "/v1/eip": "eipList", "/v2/securityGroup": "securityGroups",
	}
	for _, shape := range []string{`{}`, `{"isTruncated":false}`, `{"%s":null}`, `{"%s":[]}`, `{"marker":"","nextMarker":null,"maxKeys":1000,"%s":null,"truncated":false}`} {
		pages := map[string][]string{}
		for _, p := range paths {
			body := shape
			if strings.Contains(shape, "%s") {
				body = fmt.Sprintf(shape, keys[p])
			}
			pages["bcc.gz.baidubce.com"+p], pages["eip.gz.baidubce.com"+p], pages["rds.gz.baidubce.com"+p] = []string{body}, []string{body}, []string{body}
		}
		pages["bcc.bj.baidubce.com/v2/instance"] = []string{`{"isTruncated":false,"instances":[{"id":"i-1"}]}`}
		f := &fakeCloud{secret: "sk", pages: pages}
		sink, err := discover(t, f, `{"regions":["bj","gz"],"resources":["cloud_host","cloud_database","cloud_disk","cloud_vpc","cloud_subnet","cloud_eip","cloud_security_group"],"access_key_id":"ak"}`)
		if err != nil {
			t.Errorf("%s: Discover() error = %v", shape, err)
			continue
		}
		// 每类每个地域只请求一次；gz 的七类全部报空范围，bj 除云主机外的六类也报。
		if len(f.calls) != 14 || len(sink.items) != 1 || len(sink.empty) != 13 {
			t.Errorf("%s: calls = %d, items = %d, empty scopes = %v", shape, len(f.calls), len(sink.items), sink.empty)
		}
	}
}

func TestEnumMappings(t *testing.T) {
	t.Parallel()
	for in, want := range map[string]string{"MySQL": "mysql", "PostgreSQL": "postgresql", "SQLServer": "sqlserver", "Oracle": "other", "": "other"} {
		if got := dbType(in); got != want {
			t.Errorf("dbType(%q) = %q, want %q", in, got, want)
		}
	}
	for _, tc := range []struct{ instanceType, category, want string }{
		{"Master", "Basic", "standalone"},
		{"Master", "Singleton", "standalone"},
		{"Master", "Standard", "ha"},
		{"ReadReplica", "Standard", "readonly"},
		{"ReadReplica", "", "readonly"},
		{"Master", "", ""},
		{"financial", "", ""},
	} {
		if got := archType(tc.instanceType, tc.category); got != tc.want {
			t.Errorf("archType(%q, %q) = %q, want %q", tc.instanceType, tc.category, got, tc.want)
		}
	}
	for in, want := range map[string]string{
		"Prepaid": "prepaid", "prepay": "prepaid", "Postpaid": "postpaid", "postpay": "postpaid", "Spotpaid": "spot", "bidding": "spot", "": "", "free": "",
	} {
		if got := chargeType(in); got != want {
			t.Errorf("chargeType(%q) = %q, want %q", in, got, want)
		}
	}
	for in, want := range map[string]string{"10.0.0.1": "10.0.0.1", "240c:4082::12a": "240c:4082::12a", "": "", "null": "", "10.0.0": ""} {
		if got := ipOrEmpty(in); got != want {
			t.Errorf("ipOrEmpty(%q) = %q, want %q", in, got, want)
		}
	}
}
