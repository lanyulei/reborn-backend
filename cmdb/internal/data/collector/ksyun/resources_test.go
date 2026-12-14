package ksyun

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/lanyulei/reborn/backend/cmdb/internal/biz"
	"github.com/lanyulei/reborn/backend/kit/cmdbcontract"
	"github.com/lanyulei/reborn/backend/kit/netguard"
	"github.com/lanyulei/reborn/backend/kit/sigv4"
)

// 能采集的类型与契约里声明的一致：契约里多一个，配置校验会放行、采集时才报不支持。
func TestListersCoverProviderModels(t *testing.T) {
	t.Parallel()
	models := cmdbcontract.ProviderModels(cmdbcontract.ProviderKsyun)
	if len(listers) != len(models) {
		t.Fatalf("listers = %d, provider models = %v", len(listers), models)
	}
	for _, m := range models {
		if listers[m] == nil {
			t.Errorf("no lister for %s", m)
		}
	}
}

// fakeCloud 模拟金山云各产品的列表接口：校验方法、请求头、签名（地域与服务名取自凭证范围）、API 版本与参数，
// 按「地域/服务名/动作」（或只按动作）返回 pages 里的各页（没有登记的返回空列表）。偏移量翻页的接口第 N 页用
// Marker=(N-1)×每页条数 取，令牌翻页的接口第 N 页用 NextToken=pN 取（第 1 页不带）。fail 是「地域/服务名/动作」，
// 命中返回 403。calls 记下每次请求（地域/服务名/动作|翻页参数|每页条数），hosts 记下请求发往的主机名。
//
// 它既是 http.Handler（起成 httptest 服务当自定义 endpoint 用），也是 http.RoundTripper（顶替采集器的传输层，
// 不出网地检验缺省接入地址）。
type fakeCloud struct {
	secret string
	// prefix 自定义 endpoint 自带的路径前缀。
	prefix string
	pages  map[string][]string
	fail   string
	// projects 项目列表接口（IAM GetAccountAllProjectList）的响应；空则只有默认项目。failProjects 让它返回 403。
	projects     string
	failProjects bool
	// ignoreMarker 模拟翻页参数不起作用的服务端：不管 Marker 是多少都返回第 1 页。
	ignoreMarker bool
	// probes 动作 → 每页条数是探测值（5）时的响应；没登记的动作收到探测请求按参数不合法拒绝。
	probes map[string]string
	// rejectMarker 偏移量对不上任何一页的起点时返回 400 MarkerInvalidParameterValue（而不是空页）。
	rejectMarker bool
	calls        []string
	hosts        []string
	// iamCalls 项目列表接口的调用（签名里的地域@主机名），不记进 calls。
	iamCalls []string
}

const defaultProjects = `{"RequestId":"r","ListProjectResult":{"ProjectList":[{"ProjectId":0,"AccountId":"2000155392","ProjectName":"默认项目","Status":1}]}}`

var (
	authPattern = regexp.MustCompile(`^AWS4-HMAC-SHA256 Credential=([^/]+)/(\d{8})/([^/]+)/([^/]+)/aws4_request, SignedHeaders=host;x-amz-date, Signature=[0-9a-f]{64}$`)

	apiVersions = map[string]string{"iam": "2015-11-01", "kec": "2016-03-04", "ebs": "2016-03-04", "vpc": "2016-03-04", "eip": "2016-03-04", "krds": "2016-07-01"}

	// actionServices 每个动作属于哪个服务、每页条数的参数名、是不是令牌翻页。
	actionServices = map[string]struct {
		service, sizeParam string
		byToken            bool
	}{
		"DescribeInstances":      {"kec", "MaxResults", false},
		"DescribeDBInstances":    {"krds", "MaxRecords", false},
		"DescribeVolumes":        {"ebs", "MaxResults", false},
		"DescribeVpcs":           {"vpc", "MaxResults", true},
		"DescribeSubnets":        {"vpc", "MaxResults", true},
		"DescribeAddresses":      {"eip", "MaxResults", true},
		"DescribeSecurityGroups": {"vpc", "MaxResults", true},
	}

	// emptyPages 各接口没有数据时的响应（云硬盘没有数据时不返回 Volumes）。
	emptyPages = map[string]string{
		"DescribeInstances":      `{"Marker":0,"InstanceCount":0,"RequestId":"r","InstancesSet":[]}`,
		"DescribeDBInstances":    `{"Data":{"Instances":[],"TotalCount":0,"MaxRecords":100,"Marker":0},"RequestId":"r"}`,
		"DescribeVolumes":        `{"RequestId":"r"}`,
		"DescribeVpcs":           `{"RequestId":"r","VpcSet":[]}`,
		"DescribeSubnets":        `{"RequestId":"r","SubnetSet":[]}`,
		"DescribeAddresses":      `{"RequestId":"r","AddressesSet":[]}`,
		"DescribeSecurityGroups": `{"RequestId":"r","SecurityGroupSet":[]}`,
	}
)

func fakeError(w http.ResponseWriter, status int, code, message string) {
	http.Error(w, fmt.Sprintf(`{"RequestId":"r","Error":{"Type":"Sender","Code":%q,"Message":%q}}`, code, message), status)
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
	date, auth := r.Header.Get("X-Amz-Date"), r.Header.Get("Authorization")
	ts, err := time.Parse(sigv4.DateFormat, date)
	m := authPattern.FindStringSubmatch(auth)
	// 服务端的验签：用收到的方法、完整路径、查询串、Host 与 X-Amz-Date 头，按凭证范围里的地域与服务名重算一遍。
	if err != nil || m == nil || m[2] != date[:8] || r.Method != http.MethodGet || r.URL.Path != f.prefix+"/" ||
		r.URL.RawQuery != CanonicalQuery(query) ||
		auth != Sign(r.Method, r.URL.EscapedPath(), r.URL.RawQuery, map[string]string{"host": host, "x-amz-date": date}, ts, m[3], m[4], m[1], f.secret) {
		fakeError(w, http.StatusForbidden, "SignatureDoesNotMatch", "The request signature we calculated does not match the signature you provided.")
		return
	}
	region, service, action := m[3], m[4], query["Action"]
	if action == "GetAccountAllProjectList" {
		f.serveProjects(w, r, host, region, service, query)
		return
	}
	api, known := actionServices[action]
	switch {
	case !known || api.service != service || query["Version"] != apiVersions[service]:
		fakeError(w, http.StatusBadRequest, "InvalidActionOrVesion", "The action or version is not valid for this web service")
		return
	case strings.HasSuffix(host, ".api.ksyun.com") && host != service+".api.ksyun.com":
		fakeError(w, http.StatusForbidden, "SignatureDoesNotMatch", "Credential should be scoped to correct service: "+service)
		return
	case r.Header.Get("Accept") != "application/json":
		// 不带这个头真实的服务返回 XML，采集器解不了。
		w.Header().Set("Content-Type", "application/xml")
		_, _ = w.Write([]byte(`<` + action + `Response/>`))
		return
	}
	// 只认约定的参数：多带一个不认识的就拒绝（比如把地域当参数传）。
	paging := ""
	var projectIDs []string
	for k, v := range query {
		switch {
		case k == "Action", k == "Version", k == api.sizeParam:
		case k == "Marker" && !api.byToken, k == "NextToken" && api.byToken:
			paging = k + "=" + v
		case strings.HasPrefix(k, "ProjectId.") && (service == "kec" || service == "eip") && v != "0":
			// 只有云主机、弹性公网 IP 的接口认 ProjectId.N；默认项目（0）不能作为过滤条件。
			projectIDs = append(projectIDs, v)
		default:
			fakeError(w, http.StatusBadRequest, "InvalidQueryParameter", "The query parameter "+k+" is malformed or does not adhere to KSC standards.")
			return
		}
	}
	size, _ := strconv.Atoi(query[api.sizeParam])
	probe, isProbe := f.probes[action]
	if size == probeSize && isProbe {
		f.calls = append(f.calls, region+"/"+service+"/"+action+"|"+paging+"|"+api.sizeParam+"="+query[api.sizeParam])
		f.hosts = append(f.hosts, host)
		_, _ = w.Write([]byte(probe))
		return
	}
	if size < 10 || size > 100 || (!api.byToken && query["Marker"] == "") {
		fakeError(w, http.StatusBadRequest, "InvalidParameterValue", "An invalid or out-of-range value was supplied for the input parameter.")
		return
	}
	key := region + "/" + service + "/" + action
	if len(projectIDs) > 0 {
		if len(projectIDs) > 100 {
			fakeError(w, http.StatusBadRequest, "InvalidParameterValue", "too many ProjectId")
			return
		}
		// 带项目过滤的查询另算一组数据：键后面跟 #p=<排好序的项目 ID>。
		slices.Sort(projectIDs)
		key += "#p=" + strings.Join(projectIDs, ",")
		action += "#p=" + strings.Join(projectIDs, ",")
	}
	f.calls = append(f.calls, key+"|"+paging+"|"+api.sizeParam+"="+query[api.sizeParam])
	f.hosts = append(f.hosts, host)
	if key == f.fail {
		fakeError(w, http.StatusForbidden, "InvalidAuthenticationCode", "Request was rejected because of lack of policy.")
		return
	}
	pages, ok := f.pages[key]
	if !ok {
		pages = f.pages[action]
	}
	page := 1
	if api.byToken {
		if tok := query["NextToken"]; tok != "" {
			page = 0
			_, _ = fmt.Sscanf(tok, "p%d", &page)
		}
	} else {
		// 偏移量：第 N 页从前 N-1 页的条数之和开始；对不上任何一页的起点就是越界（空）。
		offset, _ := strconv.Atoi(query["Marker"])
		page = 0
		start := 0
		for i, body := range pages {
			if start == offset {
				page = i + 1
				break
			}
			start += pageLen(body)
		}
		if f.ignoreMarker {
			page = 1
		}
	}
	if page >= 1 && page <= len(pages) {
		_, _ = w.Write([]byte(pages[page-1]))
		return
	}
	if f.rejectMarker && !api.byToken {
		fakeError(w, http.StatusBadRequest, "MarkerInvalidParameterValue", `An invalid or out-of-range value was supplied for the "Marker" parameter.`)
		return
	}
	_, _ = w.Write([]byte(emptyPages[query["Action"]]))
}

// pageLen 一页响应里的条目数（偏移量翻页的三个接口）。
func pageLen(body string) int {
	var out struct {
		A    []json.RawMessage `json:"InstancesSet"`
		B    []json.RawMessage `json:"Volumes"`
		Data struct {
			C []json.RawMessage `json:"Instances"`
		} `json:"Data"`
	}
	_ = json.Unmarshal([]byte(body), &out)
	return len(out.A) + len(out.B) + len(out.Data.C)
}

// serveProjects 项目列表接口：服务名 iam、版本 2015-11-01，不带别的参数。
func (f *fakeCloud) serveProjects(w http.ResponseWriter, r *http.Request, host, region, service string, query map[string]string) {
	switch {
	case service != "iam" || query["Version"] != apiVersions["iam"] || len(query) != 2:
		fakeError(w, http.StatusBadRequest, "InvalidActionOrVesion", "The action or version is not valid for this web service")
	case strings.HasSuffix(host, ".api.ksyun.com") && host != "iam.api.ksyun.com":
		fakeError(w, http.StatusForbidden, "SignatureDoesNotMatch", "Credential should be scoped to correct service: iam")
	case r.Header.Get("Accept") != "application/json":
		_, _ = w.Write([]byte(`<GetAccountAllProjectListResponse/>`))
	case f.failProjects:
		f.iamCalls = append(f.iamCalls, region+"@"+host)
		fakeError(w, http.StatusForbidden, "InvalidAuthenticationCode", "lack of policy to [iam:GetAccountAllProjectList]")
	default:
		f.iamCalls = append(f.iamCalls, region+"@"+host)
		body := f.projects
		if body == "" {
			body = defaultProjects
		}
		_, _ = w.Write([]byte(body))
	}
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
	src := &biz.Source{Provider: cmdbcontract.ProviderKsyun, Config: []byte(config)}
	return sink, c.Discover(context.Background(), src, f.secret, sink)
}

// objects 生成 n 个只有 ID 的条目（{"<field>":"<prefix>-<序号>"}，序号从 from 起），用来拼满页。
func objects(field, prefix string, from, n int) string {
	items := make([]string, 0, n)
	for i := from; i < from+n; i++ {
		items = append(items, fmt.Sprintf(`{%q:"%s-%d"}`, field, prefix, i))
	}
	return "[" + strings.Join(items, ",") + "]"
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
		"cn-beijing-6/kec/DescribeInstances": {`{"Marker":0,"InstanceCount":1,"InstancesSet":[{"InstanceId":"i-1"}]}`},
	}}
	sink, err := discover(t, f, `{"regions":["cn-beijing-6"],"access_key_id":"ak"}`)
	if err != nil {
		t.Fatalf("Discover() error = %v", err)
	}
	if !slices.Equal(f.calls, []string{"cn-beijing-6/kec/DescribeInstances|Marker=0|MaxResults=100"}) || !slices.Equal(f.hosts, []string{"kec.api.ksyun.com"}) {
		t.Fatalf("calls = %v, hosts = %v", f.calls, f.hosts)
	}
	if len(sink.items) != 1 || sink.items[0].ModelCode != cmdbcontract.ModelCloudHost {
		t.Fatalf("items = %+v", sink.items)
	}
	// 厂商只给了 ID：名称退回 ID，没给的属性不写。
	want := map[string]any{"provider": "ksyun", "instance_id": "i-1", "region": "cn-beijing-6"}
	if a := attrsJSON(t, sink.items[0]); !reflect.DeepEqual(a, want) || sink.items[0].Name != "i-1" {
		t.Fatalf("attrs = %v, name = %s", a, sink.items[0].Name)
	}
}

// 多类资源：按配置顺序逐类拉取，各自发到自己产品的地址、映射到自己的类型；属性按模型字段归一，厂商没给的不写。
// 每类的第一条取自官方文档的响应示例（专有网络、子网、安全组的文档示例是 XML，这里按官方 SDK 的 JSON 字段名改写）。
func TestDiscover_MultipleResources(t *testing.T) {
	t.Parallel()
	f := &fakeCloud{secret: "sk", pages: map[string][]string{
		"DescribeInstances": {`{"Marker":0,"InstanceCount":2,"RequestId":"e1119043-7495-4bf2-986f-00ef00929002","InstancesSet":[
			{"InstanceId":"be606849-bc74-49e4-9461-ad086c068","ProjectId":"0","ShutdownNoCharge":true,"InstanceName":"test","InstanceType":"N3.1A",
			 "InstanceConfigure":{"VCPU":1,"GPU":0,"MemoryGb":1,"DataDiskGb":0,"RootDiskGb":50,"DataDiskType":"SSD","VGPU":"","Spec":""},
			 "ImageId":"IMG-1798ff15-ddf4-4576-977e-f26630dc86","SubnetId":"c3a6af8c-b6c2-493c-847d-edc568d2a6","PrivateIpAddress":"10.0.0.241",
			 "InstanceState":{"Name":"active","OnMigrate":false,"TimeStamp":"1695714801034"},
			 "NetworkInterfaceSet":[{"NetworkInterfaceId":"5922bd73-847f-4cb4-b692-9fcb4b6fb0","NetworkInterfaceType":"primary",
			   "VpcId":"4d345c95-f299-452c-88f7-b8a700cef5","SubnetId":"c3a6af8c-b6c2-493c-847ddc53068d2a6","MacAddress":"fa:16:3e:6c:10:ec",
			   "PrivateIpAddress":"10.0.0.241","GroupSet":[{"GroupId":"3979e763-a2a1-4b52-b6c0-bc543c33b2"}],
			   "SecurityGroupSet":[{"SecurityGroupId":"3979e763-a2a1-4b52-b6c0-bbc3c393b2"}],"NetworkInterfaceName":"Ksc_NetworkInterface"}],
			 "CreationDate":"2023-09-21T14:43:18Z","AvailabilityZone":"cn-qingyangtest-1a","AvailabilityZoneName":"可用区A","ProductType":151,
			 "ChargeType":"HourlyInstantSettlement","SystemDisk":{"DiskType":"SSD3.0","DiskSize":50},"HostName":"vm10-0-0-241",
			 "DataDisks":[{"DiskId":"e823d193-3a67-4c00-87ca-21c26ea61c","DiskType":"EHDD","DiskSize":6}],"Platform":"windows-server_2016_datacenter_64_en"},
			{"InstanceId":"i-eip","InstanceName":"","InstanceType":"S6.4B","InstanceConfigure":{"VCPU":"4","MemoryGb":8.0},"PrivateIpAddress":"",
			 "InstanceState":{"Name":"stopped"},"NetworkInterfaceSet":[
			   {"NetworkInterfaceType":"extension","VpcId":"vpc-x","SubnetId":"subnet-x","PrivateIpAddress":"10.0.1.9","PublicIp":"120.92.3.4"},
			   {"NetworkInterfaceType":"primary","VpcId":"vpc-1","SubnetId":"subnet-1","PrivateIpAddress":"10.0.0.8","PublicIp":""}],
			 "CreationDate":"2016-03-14T15:19:24+0800","AvailabilityZone":"cn-beijing-6a","ChargeType":"Monthly"}]}`},
		"DescribeDBInstances": {`{"Data":{"Instances":[
			{"DBInstanceClass":{"Id":"RDSOpenAPI_43e19b9291d6b519","Vcpus":1,"Disk":5,"Ram":1},"DBInstanceIdentifier":"c76d46ee-fe4e-42e2-be70-2ddd3123eac5",
			 "DBSource":{"DBInstanceName":"Deleted"},"DBInstanceName":"testrr","DBInstanceStatus":"ACTIVE","DBInstanceType":"RR",
			 "GroupId":"0b5aa180-e884-4fd6-8bed-04b4abb09f59","Vip":"10.0.0.191","Port":3306,"Engine":"mysql","EngineVersion":"5.7",
			 "InstanceCreateTime":"2021-07-28T17:29:32+0800","MasterUserName":"admin","VpcId":"3c12ccdf-9b8f-4d9b-8aa6-a523897e97a1",
			 "SubnetId":"293c16a5-c757-405c-a693-3b2a3adead50","PubliclyAccessible":true,"ReadReplicaDBInstanceIdentifiers":[],"BillType":"DAY",
			 "OrderType":"REGULAR","MultiAvailabilityZone":false,"AvailabilityZone":"cn-shanghai-3c","ProjectId":0,"ProjectName":"默认项目",
			 "Region":"cn-shanghai-3","BillTypeId":5,"Tags":[]},
			{"DBInstanceClass":{"Id":"x","Vcpus":"4","Disk":100,"Ram":8,"Mem":8,"Iops":8000,"MaxConn":4000},"DBInstanceIdentifier":"db-ha","DBInstanceName":"",
			 "DBInstanceStatus":"ACTIVE","DBInstanceType":"HRDS","Vip":"10.0.0.7","Port":"3307","Engine":"percona","EngineVersion":8.0,
			 "InstanceCreateTime":"2021-07-21T20:31:13+0800","ServiceEndTime":"2022-07-21T23:59:59+0800","BillType":"YEAR_MONTH",
			 "MasterAvailabilityZone":"cn-beijing-6a","SlaveAvailabilityZone":"cn-beijing-6b","AvailabilityZone":"cn-beijing-6x"}],
			"TotalCount":2,"MaxRecords":100,"Marker":0},"RequestId":"r"}`},
		"DescribeVolumes": {`{"RequestId":"ea82d72e-0169-4970-8beb-92d3a10964d7","Volumes":[
			{"VolumeId":"162460f4-176a-4729-9b6e-750e3fee13b2","VolumeName":"ebs1_system_disk","VolumeDesc":"","Size":20,"VolumeStatus":"in-use",
			 "VolumeType":"SSD3.0","VolumeCategory":"system","InstanceId":"1e00e3ca-52e3-46d2-891d-e07088cfa2ea","AvailabilityZone":"cn-beijing-6a",
			 "ChargeType":"Monthly","InstanceTradeType":1,"CreateTime":"2021-07-21 10:28:02",
			 "Attachment":[{"InstanceId":"1e00e3ca-52e3-46d2-891d-e07088cfa2ea","MountPoint":"/dev/vda","DeleteWithInstance":true}],
			 "ProjectId":0,"ExpireTime":"2021-08-21 23:59:59"},
			{"VolumeId":"vol-data","VolumeName":"","Size":"50.000000","VolumeStatus":"available","VolumeType":"ESSD_PL1","VolumeCategory":"data",
			 "InstanceId":"","ChargeType":"Daily","CreateTime":"2021-07-22 00:00:00","Attachment":[],"ExpireTime":"","Encrypted":false,"KmsKeyId":""},
			{"VolumeId":"vol-attached","Size":10,"VolumeCategory":"local","Encrypted":"true",
			 "Attachment":[{"InstanceId":"i-9","MountPoint":"/dev/vdc","DeleteWithInstance":false}]}]}`},
		"DescribeVpcs": {`{"RequestId":"b8657e35-0bfa-46f7-9387-f26a2a4e74ac","VpcSet":[
			{"CidrBlock":"10.0.0.0/16","CreateTime":"2016-05-05 11:44:13","IsDefault":false,"VpcName":"ksc_vpc","VpcId":"0ce9fb28-a56e-457c-a811-5e72e1c29a5e"},
			{"VpcId":"vpc-2","VpcName":"","CidrBlock":"172.16.0.0/12","IsDefault":true,"ProvidedIpv6CidrBlock":true,
			 "Ipv6CidrBlockAssociationSet":[{"Ipv6CidrBlock":"2401:1234:5600::/56"}]}]}`},
		"DescribeSubnets": {`{"RequestId":"190b69a7-2ca4-4a1d-a59c-e7e36e658c9c","SubnetSet":[
			{"CreateTime":"2018-08-08 14:35:37","SubnetId":"0cef1464-ade4-492b-bac5-8c2cc560a46c","VpcId":"e4190f8f-f732-4a42-8e4c-433410ec61dc",
			 "SubnetName":"fsh_container_subnet_A","SubnetType":"Normal","CidrBlock":"10.0.0.0/24","DhcpIpFrom":"10.0.0.2","DhcpIpTo":"10.0.0.253",
			 "Dns1":"198.18.254.30","Dns2":"198.18.254.31","GatewayIp":"10.0.0.1","NatId":"a422b8b2-ed28-4924-b21d-5716b33b0c2f",
			 "AvailabilityZoneName":"cn-beijing-6a","AvailableIpNumber":"240","ProvidedIpv6CidrBlock":false},
			{"SubnetId":"subnet-full","SubnetType":"Reserve","CidrBlock":"10.0.9.0/28","VpcId":"","AvailableIpNumber":0,
			 "Ipv6CidrBlockAssociationSet":[{"Ipv6CidrBlock":"2401:1234:5600:1::/64"}]}]}`},
		"DescribeAddresses": {`{"RequestId":"e561ad44-247b-4ed7-9bdf-8eee59f7dbfd","AddressesSet":[
			{"PrivateIpAddress":"10.0.0.8","LineId":"e561ad44-247b-4ed7-9bdf-8eee59f7dbfd","NetworkInterfaceType":"primary","PublicIp":"120.92.3.4",
			 "InstanceId":"i-eip","IpVersion":"ipv4","CreateTime":"2016-05-05 18:27:36","IpState":"start","AllocationId":"c2969824-96df-4b9c-a961-da962cdcafb1",
			 "Mode":"normal","ProjectId":"0","NetworkInterfaceId":"c4587029-f8f8-4eab-8b2c-9aa7e1e14ddb","BandWidth":5,"HostType":"primary",
			 "State":"associate","ChargeType":"Peak","TagSet":[{}],"InstanceType":"Ipfwd"},
			{"AllocationId":"eip-slb","PublicIp":"120.92.3.5","BandWidth":"10","State":"associate","InstanceType":"Slb","InstanceId":"slb-1",
			 "ChargeType":"TrafficMonthly","CreateTime":"2016-05-06 13:41:58"},
			{"AllocationId":"eip-free","PublicIp":"120.92.3.6","BandWidth":1,"State":"disassociate","ChargeType":"Monthly",
			 "CreateTime":"2016-04-15 18:18:14","ServiceEndTime":"2017-04-15 23:59:59"}]}`},
		"DescribeSecurityGroups": {`{"RequestId":"84d2a8f6-19ca-4ba2-a34c-46933219478d","SecurityGroupSet":[
			{"CreateTime":"2016-04-28 10:32:18","VpcId":"4e8d1f11-264a-468b-ae37-09b465477415","SecurityGroupName":"test_name",
			 "SecurityGroupId":"9fa539c7-2e58-47f1-a8d3-d3eaaf843774","SecurityGroupType":"default","SecurityGroupEntrySet":[
			   {"CidrBlock":"20.20.20.0/26","Direction":"in","Protocol":"ip","SecurityGroupEntryId":"4b85948b-73cf-4019-bfae-d06f85c1fe9e"},
			   {"CidrBlock":"0.0.0.0/0","Direction":"out","Protocol":"ip","SecurityGroupEntryId":"688bc79a-708e-4bbb-9503-4135e70015c7"},
			   {"CidrBlock":"0.0.0.0/0","Direction":"in","PortRangeTo":22,"PortRangeFrom":22,"Protocol":"tcp","SecurityGroupEntryId":"ce1e65cb-0888-4856-83e0-0c8025285a53"}]},
			{"SecurityGroupId":"sg-empty","SecurityGroupName":"","VpcId":"vpc-2","SecurityGroupEntrySet":[]},
			{"SecurityGroupId":"sg-norules","SecurityGroupName":"bare"}]}`},
	}}
	sink, err := discover(t, f, `{"regions":["cn-beijing-6"],"resources":["cloud_host","cloud_database","cloud_disk","cloud_vpc","cloud_subnet","cloud_eip","cloud_security_group"],"access_key_id":"ak"}`)
	if err != nil {
		t.Fatalf("Discover() error = %v", err)
	}
	wantCalls := []string{
		"cn-beijing-6/kec/DescribeInstances|Marker=0|MaxResults=100", "cn-beijing-6/krds/DescribeDBInstances|Marker=0|MaxRecords=100",
		// 云硬盘的接口不返回总数，翻到空页才算完。
		"cn-beijing-6/ebs/DescribeVolumes|Marker=0|MaxResults=100", "cn-beijing-6/ebs/DescribeVolumes|Marker=3|MaxResults=100",
		"cn-beijing-6/vpc/DescribeVpcs||MaxResults=100",
		"cn-beijing-6/vpc/DescribeSubnets||MaxResults=100", "cn-beijing-6/eip/DescribeAddresses||MaxResults=100",
		"cn-beijing-6/vpc/DescribeSecurityGroups||MaxResults=100",
	}
	wantHosts := []string{
		"kec.api.ksyun.com", "krds.api.ksyun.com", "ebs.api.ksyun.com", "ebs.api.ksyun.com", "vpc.api.ksyun.com", "vpc.api.ksyun.com",
		"eip.api.ksyun.com", "vpc.api.ksyun.com",
	}
	if !slices.Equal(f.calls, wantCalls) || !slices.Equal(f.hosts, wantHosts) {
		t.Fatalf("calls = %v\nhosts = %v", f.calls, f.hosts)
	}
	if len(sink.items) != 17 {
		t.Fatalf("items = %d, want 17", len(sink.items))
	}
	const region = "cn-beijing-6"
	checkResources(t, byID(sink.items), map[string]wantResource{
		"cloud_host/be606849-bc74-49e4-9461-ad086c068": {"test", map[string]any{
			"provider": "ksyun", "instance_id": "be606849-bc74-49e4-9461-ad086c068", "region": region, "zone": "cn-qingyangtest-1a",
			"instance_type": "N3.1A", "cpu_cores": 1.0, "memory_gb": 1.0, "os": "windows-server_2016_datacenter_64_en", "power_state": "active",
			"private_ip": "10.0.0.241", "vpc_id": "4d345c95-f299-452c-88f7-b8a700cef5", "subnet_id": "c3a6af8c-b6c2-493c-847d-edc568d2a6",
			"charge_type": "postpaid", "created_at": "2023-09-21T14:43:18Z",
		}},
		// 没有名称退回 ID；数值给成字符串 / 小数照样认；内网 IP、专有网络、子网取主网卡的，公网 IP 在哪块网卡上都算；
		// 带时区的时间换算成 UTC。
		"cloud_host/i-eip": {"i-eip", map[string]any{
			"provider": "ksyun", "instance_id": "i-eip", "region": region, "zone": "cn-beijing-6a", "instance_type": "S6.4B",
			"cpu_cores": 4.0, "memory_gb": 8.0, "power_state": "stopped", "private_ip": "10.0.0.8", "public_ip": "120.92.3.4",
			"vpc_id": "vpc-1", "subnet_id": "subnet-1", "charge_type": "prepaid", "created_at": "2016-03-14T07:19:24Z",
		}},
		// 地域写配置的那个（响应里的 Region 不用）；只读实例。
		"cloud_database/c76d46ee-fe4e-42e2-be70-2ddd3123eac5": {"testrr", map[string]any{
			"provider": "ksyun", "instance_id": "c76d46ee-fe4e-42e2-be70-2ddd3123eac5", "region": region, "zone": "cn-shanghai-3c",
			"db_type": "mysql", "engine_version": "5.7", "run_state": "ACTIVE", "arch_type": "readonly", "cpu_cores": 1.0, "memory_gb": 1.0,
			"storage_gb": 5.0, "endpoint": "10.0.0.191", "port": 3306.0, "vpc_id": "3c12ccdf-9b8f-4d9b-8aa6-a523897e97a1",
			"subnet_id": "293c16a5-c757-405c-a693-3b2a3adead50", "charge_type": "postpaid", "created_at": "2021-07-28T09:29:32Z",
		}},
		"cloud_database/db-ha": {"db-ha", map[string]any{
			"provider": "ksyun", "instance_id": "db-ha", "region": region, "zone": "cn-beijing-6a", "db_type": "other", "engine_version": "8.0",
			"run_state": "ACTIVE", "arch_type": "ha", "cpu_cores": 4.0, "memory_gb": 8.0, "storage_gb": 100.0, "max_connections": 4000.0,
			"iops": 8000.0, "endpoint": "10.0.0.7", "port": 3307.0, "charge_type": "prepaid", "created_at": "2021-07-21T12:31:13Z",
			"expire_at": "2022-07-21T15:59:59Z",
		}},
		// 不带时区的时间按北京时间换算；文档示例里没有 Encrypted，不写。
		"cloud_disk/162460f4-176a-4729-9b6e-750e3fee13b2": {"ebs1_system_disk", map[string]any{
			"provider": "ksyun", "instance_id": "162460f4-176a-4729-9b6e-750e3fee13b2", "region": region, "zone": "cn-beijing-6a",
			"disk_type": "system", "category": "SSD3.0", "size_gb": 20.0, "run_state": "in-use",
			"attached_instance_id": "1e00e3ca-52e3-46d2-891d-e07088cfa2ea", "device": "/dev/vda", "delete_with_instance": true,
			"charge_type": "prepaid", "created_at": "2021-07-21T02:28:02Z", "expire_at": "2021-08-21T15:59:59Z",
		}},
		"cloud_disk/vol-data": {"vol-data", map[string]any{
			"provider": "ksyun", "instance_id": "vol-data", "region": region, "disk_type": "data", "category": "ESSD_PL1", "size_gb": 50.0,
			"run_state": "available", "encrypted": false, "charge_type": "postpaid", "created_at": "2021-07-21T16:00:00Z",
		}},
		// 不认识的用途不写；挂载的实例只在挂载信息里时也取得到。
		"cloud_disk/vol-attached": {"vol-attached", map[string]any{
			"provider": "ksyun", "instance_id": "vol-attached", "region": region, "size_gb": 10.0, "attached_instance_id": "i-9",
			"device": "/dev/vdc", "delete_with_instance": false, "encrypted": true,
		}},
		"cloud_vpc/0ce9fb28-a56e-457c-a811-5e72e1c29a5e": {"ksc_vpc", map[string]any{
			"provider": "ksyun", "instance_id": "0ce9fb28-a56e-457c-a811-5e72e1c29a5e", "region": region, "cidr": "10.0.0.0/16",
			"is_default": false, "created_at": "2016-05-05T03:44:13Z",
		}},
		"cloud_vpc/vpc-2": {"vpc-2", map[string]any{
			"provider": "ksyun", "instance_id": "vpc-2", "region": region, "cidr": "172.16.0.0/12", "ipv6_cidr": "2401:1234:5600::/56", "is_default": true,
		}},
		"cloud_subnet/0cef1464-ade4-492b-bac5-8c2cc560a46c": {"fsh_container_subnet_A", map[string]any{
			"provider": "ksyun", "instance_id": "0cef1464-ade4-492b-bac5-8c2cc560a46c", "region": region, "zone": "cn-beijing-6a",
			"vpc_id": "e4190f8f-f732-4a42-8e4c-433410ec61dc", "cidr": "10.0.0.0/24", "available_ips": 240.0, "created_at": "2018-08-08T06:35:37Z",
		}},
		// 可用 IP 数 0 有含义，照写。
		"cloud_subnet/subnet-full": {"subnet-full", map[string]any{
			"provider": "ksyun", "instance_id": "subnet-full", "region": region, "cidr": "10.0.9.0/28", "ipv6_cidr": "2401:1234:5600:1::/64", "available_ips": 0.0,
		}},
		"cloud_eip/c2969824-96df-4b9c-a961-da962cdcafb1": {"120.92.3.4", map[string]any{
			"provider": "ksyun", "instance_id": "c2969824-96df-4b9c-a961-da962cdcafb1", "region": region, "ip_address": "120.92.3.4",
			"bandwidth_mbps": 5.0, "internet_charge_type": "bandwidth", "bound_instance_type": "Ipfwd", "bound_instance_id": "i-eip",
			"run_state": "associate", "charge_type": "postpaid", "created_at": "2016-05-05T10:27:36Z",
		}},
		"cloud_eip/eip-slb": {"120.92.3.5", map[string]any{
			"provider": "ksyun", "instance_id": "eip-slb", "region": region, "ip_address": "120.92.3.5", "bandwidth_mbps": 10.0,
			"internet_charge_type": "traffic", "bound_instance_type": "Slb", "bound_instance_id": "slb-1", "run_state": "associate",
			"charge_type": "postpaid", "created_at": "2016-05-06T05:41:58Z",
		}},
		// 包年包月看不出按带宽还是按流量，流量计费方式不写。
		"cloud_eip/eip-free": {"120.92.3.6", map[string]any{
			"provider": "ksyun", "instance_id": "eip-free", "region": region, "ip_address": "120.92.3.6", "bandwidth_mbps": 1.0,
			"run_state": "disassociate", "charge_type": "prepaid", "created_at": "2016-04-15T10:18:14Z", "expire_at": "2017-04-15T15:59:59Z",
		}},
		"cloud_security_group/9fa539c7-2e58-47f1-a8d3-d3eaaf843774": {"test_name", map[string]any{
			"provider": "ksyun", "instance_id": "9fa539c7-2e58-47f1-a8d3-d3eaaf843774", "region": region,
			"vpc_id": "4e8d1f11-264a-468b-ae37-09b465477415", "rule_count": 3.0, "created_at": "2016-04-28T02:32:18Z",
		}},
		// 规则数 0 有含义：给了空的规则列表写 0，没给规则列表不写。
		"cloud_security_group/sg-empty": {"sg-empty", map[string]any{
			"provider": "ksyun", "instance_id": "sg-empty", "region": region, "vpc_id": "vpc-2", "rule_count": 0.0,
		}},
		"cloud_security_group/sg-norules": {"bare", map[string]any{"provider": "ksyun", "instance_id": "sg-norules", "region": region}},
	})
	// 云主机声明所在子网（实例上的 SubnetId 优先，没有时取主网卡的），再接各网卡关联的安全组；云硬盘声明挂载的云主机；
	// 云数据库声明所属的专有网络。没有对端标识的不声明。
	got := byID(sink.items)
	in := cmdbcontract.DirectionIncoming
	for id, want := range map[string][]cmdbcontract.StagingRelation{
		"cloud_host/be606849-bc74-49e4-9461-ad086c068": {
			{Type: "subnet_has_host", Direction: in, PeerModel: "cloud_subnet", PeerExternalID: "c3a6af8c-b6c2-493c-847d-edc568d2a6"},
			{Type: "security_group_applies", Direction: in, PeerModel: "cloud_security_group", PeerExternalID: "3979e763-a2a1-4b52-b6c0-bbc3c393b2"},
			{Type: "security_group_applies", Direction: in, PeerModel: "cloud_security_group", PeerExternalID: "3979e763-a2a1-4b52-b6c0-bc543c33b2"},
		},
		"cloud_host/i-eip": {{Type: "subnet_has_host", Direction: in, PeerModel: "cloud_subnet", PeerExternalID: "subnet-1"}},
		"cloud_disk/162460f4-176a-4729-9b6e-750e3fee13b2":     {{Type: "host_attaches_disk", Direction: in, PeerModel: "cloud_host", PeerExternalID: "1e00e3ca-52e3-46d2-891d-e07088cfa2ea"}},
		"cloud_disk/vol-data":                                 nil,
		"cloud_disk/vol-attached":                             {{Type: "host_attaches_disk", Direction: in, PeerModel: "cloud_host", PeerExternalID: "i-9"}},
		"cloud_database/c76d46ee-fe4e-42e2-be70-2ddd3123eac5": {{Type: "vpc_has_database", Direction: in, PeerModel: "cloud_vpc", PeerExternalID: "3c12ccdf-9b8f-4d9b-8aa6-a523897e97a1"}},
		"cloud_database/db-ha":                                nil,
	} {
		if rel := got[id].Relations; !reflect.DeepEqual(rel, want) {
			t.Errorf("%s: relations = %+v, want %+v", id, rel, want)
		}
	}
}

// 关系：子网 → 所属专有网络；绑定到主机（Ipfwd）的弹性公网 IP → 云主机，绑到负载均衡的、没绑的不声明；
// 采集源也采集安全组时云主机 → 各网卡关联的安全组（两个字段合并去重）。方向都是 incoming（对端是关系的起点）。
func TestDiscover_Relations(t *testing.T) {
	t.Parallel()
	f := &fakeCloud{secret: "sk", pages: map[string][]string{
		"DescribeInstances": {`{"InstanceCount":2,"InstancesSet":[
			{"InstanceId":"i-1","NetworkInterfaceSet":[
			  {"NetworkInterfaceType":"primary","SecurityGroupSet":[{"SecurityGroupId":"sg-1"},{"SecurityGroupId":"sg-2"}],"GroupSet":[{"GroupId":"sg-1"}]},
			  {"NetworkInterfaceType":"extension","SecurityGroupSet":[{"SecurityGroupId":"sg-2"},{"SecurityGroupId":""}],"GroupSet":[{"GroupId":"sg-3"}]}]},
			{"InstanceId":"i-2"}]}`},
		"DescribeSubnets": {`{"SubnetSet":[{"SubnetId":"subnet-1","VpcId":"vpc-1"},{"SubnetId":"subnet-orphan"}]}`},
		"DescribeAddresses": {`{"AddressesSet":[
			{"AllocationId":"eip-host","PublicIp":"120.92.0.1","InstanceType":"Ipfwd","InstanceId":"i-1"},
			{"AllocationId":"eip-slb","PublicIp":"120.92.0.2","InstanceType":"Slb","InstanceId":"slb-1"},
			{"AllocationId":"eip-free","PublicIp":"120.92.0.3"},
			{"AllocationId":"eip-noid","PublicIp":"120.92.0.4","InstanceType":"Ipfwd","InstanceId":""}]}`},
	}}
	sink, err := discover(t, f, `{"regions":["cn-beijing-6"],"resources":["cloud_host","cloud_vpc","cloud_subnet","cloud_eip","cloud_security_group"],"access_key_id":"ak"}`)
	if err != nil {
		t.Fatalf("Discover() error = %v", err)
	}
	got := byID(sink.items)
	sg := func(id string) cmdbcontract.StagingRelation {
		return cmdbcontract.StagingRelation{Type: "security_group_applies", Direction: "incoming", PeerModel: "cloud_security_group", PeerExternalID: id}
	}
	for id, want := range map[string][]cmdbcontract.StagingRelation{
		"cloud_host/i-1":             {sg("sg-1"), sg("sg-2"), sg("sg-3")},
		"cloud_host/i-2":             nil,
		"cloud_subnet/subnet-1":      {{Type: "vpc_has_subnet", Direction: "incoming", PeerModel: "cloud_vpc", PeerExternalID: "vpc-1"}},
		"cloud_subnet/subnet-orphan": nil,
		"cloud_eip/eip-host":         {{Type: "host_binds_eip", Direction: "incoming", PeerModel: "cloud_host", PeerExternalID: "i-1"}},
		"cloud_eip/eip-slb":          nil,
		"cloud_eip/eip-free":         nil,
		"cloud_eip/eip-noid":         nil,
	} {
		if got[id] == nil {
			t.Errorf("%s: not discovered", id)
			continue
		}
		if rel := got[id].Relations; len(rel) != len(want) || (len(want) > 0 && !reflect.DeepEqual(rel, want)) {
			t.Errorf("%s: relations = %+v, want %+v", id, rel, want)
		}
	}
}

// 没有选安全组的采集源：云主机不声明安全组关系。
func TestDiscover_HostsDeclareSecurityGroupsOnlyWhenCollected(t *testing.T) {
	t.Parallel()
	f := &fakeCloud{secret: "sk", pages: map[string][]string{
		"DescribeInstances": {`{"InstanceCount":1,"InstancesSet":[{"InstanceId":"i-1","NetworkInterfaceSet":[{"SecurityGroupSet":[{"SecurityGroupId":"sg-1"}]}]}]}`},
	}}
	sink, err := discover(t, f, `{"regions":["cn-beijing-6"],"resources":["cloud_host","cloud_eip"],"access_key_id":"ak"}`)
	if err != nil {
		t.Fatalf("Discover() error = %v", err)
	}
	if len(sink.items) != 1 || len(sink.items[0].Relations) != 0 {
		t.Fatalf("items = %+v", sink.items[0])
	}
}

// 多地域 × 多类资源：按配置顺序逐个地域、逐类拉取，同一个产品各地域发到同一个地址、靠签名里的地域区分，
// 每条资源带上配置的地域；空范围按「类型 + 地域」报告——某个地域有云主机、没有云数据库，只报云数据库。
func TestDiscover_MultiRegion(t *testing.T) {
	t.Parallel()
	f := &fakeCloud{secret: "sk", pages: map[string][]string{
		"cn-beijing-6/kec/DescribeInstances":    {`{"InstanceCount":2,"InstancesSet":[{"InstanceId":"i-b1"},{"InstanceId":"i-b2"}]}`},
		"cn-beijing-6/krds/DescribeDBInstances": {`{"Data":{"Instances":[{"DBInstanceIdentifier":"db-b","Engine":"mysql","Region":"cn-beijing-6"}],"TotalCount":1}}`},
		"ap-singapore-1/kec/DescribeInstances":  {`{"InstanceCount":1,"InstancesSet":[{"InstanceId":"i-s1"}]}`},
	}}
	sink, err := discover(t, f, `{"regions":["cn-beijing-6","cn-shanghai-2","ap-singapore-1"],"resources":["cloud_host","cloud_database"],"access_key_id":"ak"}`)
	if err != nil {
		t.Fatalf("Discover() error = %v", err)
	}
	wantCalls := []string{
		"cn-beijing-6/kec/DescribeInstances|Marker=0|MaxResults=100", "cn-beijing-6/krds/DescribeDBInstances|Marker=0|MaxRecords=100",
		"cn-shanghai-2/kec/DescribeInstances|Marker=0|MaxResults=100", "cn-shanghai-2/krds/DescribeDBInstances|Marker=0|MaxRecords=100",
		"ap-singapore-1/kec/DescribeInstances|Marker=0|MaxResults=100", "ap-singapore-1/krds/DescribeDBInstances|Marker=0|MaxRecords=100",
	}
	wantHosts := []string{"kec.api.ksyun.com", "krds.api.ksyun.com", "kec.api.ksyun.com", "krds.api.ksyun.com", "kec.api.ksyun.com", "krds.api.ksyun.com"}
	if !slices.Equal(f.calls, wantCalls) || !slices.Equal(f.hosts, wantHosts) {
		t.Fatalf("calls = %v\nhosts = %v", f.calls, f.hosts)
	}
	got := map[string]any{}
	for _, r := range sink.items {
		got[r.ExternalID] = r.Attrs["region"]
	}
	want := map[string]any{"i-b1": "cn-beijing-6", "i-b2": "cn-beijing-6", "db-b": "cn-beijing-6", "i-s1": "ap-singapore-1"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("resources = %v", got)
	}
	if !slices.Equal(sink.empty, []string{"cloud_host:region=cn-shanghai-2", "cloud_database:region=cn-shanghai-2", "cloud_database:region=ap-singapore-1"}) {
		t.Fatalf("empty scopes = %v", sink.empty)
	}
}

// 只有一个地域时一条都没采到也不报空范围：由执行器「整次为空不做消失判定」覆盖。
func TestDiscover_SingleRegionDoesNotReportEmptyScope(t *testing.T) {
	t.Parallel()
	f := &fakeCloud{secret: "sk"}
	sink, err := discover(t, f, `{"regions":["cn-beijing-6"],"resources":["cloud_host","cloud_disk"],"access_key_id":"ak"}`)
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
	f := &fakeCloud{secret: "sk", fail: "cn-shanghai-2/krds/DescribeDBInstances", pages: map[string][]string{
		"cn-beijing-6/kec/DescribeInstances": {`{"InstanceCount":1,"InstancesSet":[{"InstanceId":"i-b"}]}`},
	}}
	sink, err := discover(t, f, `{"regions":["cn-beijing-6","cn-shanghai-2","cn-guangzhou-1"],"resources":["cloud_host","cloud_database","cloud_disk"],"access_key_id":"ak"}`)
	const want = "region cn-shanghai-2: cloud_database: ksyun: InvalidAuthenticationCode (Request was rejected because of lack of policy.) status 403"
	if err == nil || err.Error() != want {
		t.Fatalf("Discover() error = %v", err)
	}
	// 失败后不再继续拉（4xx 也不重试），也不为失败的那一类报空范围。
	wantCalls := []string{
		"cn-beijing-6/kec/DescribeInstances|Marker=0|MaxResults=100", "cn-beijing-6/krds/DescribeDBInstances|Marker=0|MaxRecords=100",
		"cn-beijing-6/ebs/DescribeVolumes|Marker=0|MaxResults=100",
		"cn-shanghai-2/kec/DescribeInstances|Marker=0|MaxResults=100", "cn-shanghai-2/krds/DescribeDBInstances|Marker=0|MaxRecords=100",
	}
	if !slices.Equal(f.calls, wantCalls) {
		t.Fatalf("calls = %v", f.calls)
	}
	if !slices.Equal(sink.empty, []string{"cloud_database:region=cn-beijing-6", "cloud_disk:region=cn-beijing-6", "cloud_host:region=cn-shanghai-2"}) {
		t.Fatalf("empty scopes = %v", sink.empty)
	}
	// 只有一个地域、没配资源类型：错误同样带地域与类型。
	g := &fakeCloud{secret: "sk", fail: "cn-beijing-6/kec/DescribeInstances"}
	if _, err := discover(t, g, `{"regions":["cn-beijing-6"],"access_key_id":"ak"}`); err == nil ||
		!strings.HasPrefix(err.Error(), "region cn-beijing-6: cloud_host: ksyun: InvalidAuthenticationCode") {
		t.Fatalf("Discover() error = %v", err)
	}
}

// 响应不是预期的结构（条目字段成了字符串、不是 JSON）时如实报错，不当成空列表。
func TestDiscover_MalformedListFails(t *testing.T) {
	t.Parallel()
	for _, body := range []string{`{"VpcSet":"oops"}`, `<DescribeVpcsResponse/>`} {
		f := &fakeCloud{secret: "sk", pages: map[string][]string{"DescribeVpcs": {body}}}
		if _, err := discover(t, f, `{"regions":["cn-beijing-6"],"resources":["cloud_vpc"],"access_key_id":"ak"}`); err == nil ||
			!strings.HasPrefix(err.Error(), "region cn-beijing-6: cloud_vpc: ksyun: decode DescribeVpcs response") {
			t.Fatalf("Discover() error = %v", err)
		}
	}
}

// ids 采集到的资源 ID（按写入顺序）。
func ids(items []*biz.Resource) []string {
	out := make([]string, 0, len(items))
	for _, r := range items {
		out = append(out, r.ExternalID)
	}
	return out
}

// pagingCalls 各次请求的翻页参数（去掉「地域/服务名/动作|」前缀）。
func pagingCalls(calls []string) []string {
	out := make([]string, 0, len(calls))
	for _, c := range calls {
		out = append(out, c[strings.Index(c, "|")+1:])
	}
	return out
}

func instancesPage(total, from, n int) string {
	return fmt.Sprintf(`{"Marker":%d,"InstanceCount":%d,"InstancesSet":%s}`, from, total, objects("InstanceId", "i", from, n))
}

func volumesPage(from, n int) string {
	return fmt.Sprintf(`{"RequestId":"r","Volumes":%s}`, objects("VolumeId", "vol", from, n))
}

func databasesPage(total, from, n int) string {
	return fmt.Sprintf(`{"Data":{"Instances":%s,"TotalCount":%d,"MaxRecords":100,"Marker":%d}}`, objects("DBInstanceIdentifier", "db", from, n), total, from)
}

// 偏移量翻页（云主机 / 云硬盘 / 云数据库）拉全的情形：Marker 是已经拉到的条数。有总数的接口到了总数且这一页不满才停，
// 不满页但没到总数接着翻（服务端每页上限比请求的小也不会漏）；没有总数的接口（云硬盘）翻到空页才停。
func TestDiscover_OffsetPaging(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, model, action string
		pages               []string
		wantCalls           []string
		wantCount           int
		wantLast            string
	}{
		{
			"hosts: total reached on a short page", "cloud_host", "DescribeInstances",
			[]string{instancesPage(250, 0, 100), instancesPage(250, 100, 100), instancesPage(250, 200, 50)},
			[]string{"Marker=0|MaxResults=100", "Marker=100|MaxResults=100", "Marker=200|MaxResults=100"},
			250, "i-249",
		},
		{
			"hosts: an exact multiple of the page size ends on the total without a probe", "cloud_host", "DescribeInstances",
			[]string{instancesPage(200, 0, 100), instancesPage(200, 100, 100)},
			[]string{"Marker=0|MaxResults=100", "Marker=100|MaxResults=100"},
			200, "i-199",
		},
		{
			"hosts: a short page before the total is not the end (server-side page cap)", "cloud_host", "DescribeInstances",
			[]string{instancesPage(120, 0, 50), instancesPage(120, 50, 50), instancesPage(120, 100, 20)},
			[]string{"Marker=0|MaxResults=100", "Marker=50|MaxResults=100", "Marker=100|MaxResults=100"},
			120, "i-119",
		},
		{
			"hosts: a count that is per page rather than a total still lists everything", "cloud_host", "DescribeInstances",
			[]string{instancesPage(100, 0, 100), instancesPage(30, 100, 30)},
			[]string{"Marker=0|MaxResults=100", "Marker=100|MaxResults=100", "Marker=130|MaxResults=100"},
			130, "i-129",
		},
		{
			"disks: no total, ends on an empty page only", "cloud_disk", "DescribeVolumes",
			[]string{volumesPage(0, 100), volumesPage(100, 30), volumesPage(130, 100)},
			[]string{"Marker=0|MaxResults=100", "Marker=100|MaxResults=100", "Marker=130|MaxResults=100", "Marker=230|MaxResults=100"},
			230, "vol-229",
		},
		{
			"databases: MaxRecords and the total under Data", "cloud_database", "DescribeDBInstances",
			[]string{databasesPage(150, 0, 100), databasesPage(150, 100, 50)},
			[]string{"Marker=0|MaxRecords=100", "Marker=100|MaxRecords=100"},
			150, "db-149",
		},
	} {
		f := &fakeCloud{secret: "sk", pages: map[string][]string{tc.action: tc.pages}}
		sink, err := discover(t, f, fmt.Sprintf(`{"regions":["cn-beijing-6"],"resources":[%q],"access_key_id":"ak"}`, tc.model))
		if err != nil {
			t.Fatalf("%s: Discover() error = %v", tc.name, err)
		}
		if calls := pagingCalls(f.calls); !slices.Equal(calls, tc.wantCalls) {
			t.Errorf("%s: calls = %v", tc.name, calls)
		}
		if len(sink.items) != tc.wantCount || sink.items[len(sink.items)-1].ExternalID != tc.wantLast {
			t.Errorf("%s: items = %d, last = %s", tc.name, len(sink.items), sink.items[len(sink.items)-1].ExternalID)
		}
		// 没有重复、没有漏。
		if seen := byID(sink.items); len(seen) != tc.wantCount {
			t.Errorf("%s: distinct items = %d, want %d", tc.name, len(seen), tc.wantCount)
		}
	}
}

// 列表在变（翻页之间有新增，后面的条目往后挪）：相邻两页有重叠的条目不算错，只是不重复写、也不重复计数。
func TestDiscover_OffsetPagingToleratesOverlap(t *testing.T) {
	t.Parallel()
	f := &fakeCloud{secret: "sk", pages: map[string][]string{"DescribeInstances": {
		instancesPage(150, 0, 100),
		fmt.Sprintf(`{"InstanceCount":150,"InstancesSet":%s}`, objects("InstanceId", "i", 90, 60)),
	}}}
	sink, err := discover(t, f, `{"regions":["cn-beijing-6"],"access_key_id":"ak"}`)
	if err != nil {
		t.Fatalf("Discover() error = %v", err)
	}
	if len(sink.items) != 150 || len(byID(sink.items)) != 150 {
		t.Fatalf("items = %d, distinct = %d", len(sink.items), len(byID(sink.items)))
	}
}

// 说不清列表全不全的状态一律失败（返回 nil 等于宣布「就这些」，没列出来的会被判消失）。每种情形都核对错误文本，
// 以及没有多发请求。
func TestDiscover_IncompleteListingFails(t *testing.T) {
	t.Parallel()
	full := objects("VpcId", "vpc", 0, 100)
	for _, tc := range []struct {
		name, model, action string
		pages               []string
		ignoreMarker        bool
		wantErr             string
		wantCalls           int
	}{
		{
			"empty page before the total", "cloud_database", "DescribeDBInstances",
			[]string{databasesPage(999, 0, 100), databasesPage(999, 100, 0)},
			false,
			"ksyun: DescribeDBInstances: listing incomplete: got 100 of 999", 2,
		},
		{
			"missing total", "cloud_host", "DescribeInstances",
			[]string{`{"InstancesSet":[{"InstanceId":"i-1"}]}`},
			false,
			"ksyun: DescribeInstances: listing incomplete: response has no total", 1,
		},
		{
			"null total", "cloud_database", "DescribeDBInstances",
			[]string{`{"Data":{"Instances":[{"DBInstanceIdentifier":"db-1"}],"TotalCount":null}}`},
			false,
			"ksyun: DescribeDBInstances: listing incomplete: response has no total", 1,
		},
		{
			"total of an unexpected type", "cloud_host", "DescribeInstances",
			[]string{`{"InstanceCount":"many","InstancesSet":[{"InstanceId":"i-1"}]}`},
			false,
			`ksyun: decode DescribeInstances response: invalid count "many"`, 1,
		},
		{
			"negative total", "cloud_host", "DescribeInstances",
			[]string{`{"InstanceCount":-1,"InstancesSet":[{"InstanceId":"i-1"}]}`},
			false,
			`ksyun: decode DescribeInstances response: invalid count -1`, 1,
		},
		{
			"missing list key with a non-zero total", "cloud_host", "DescribeInstances",
			[]string{`{"InstanceCount":3}`},
			false,
			"ksyun: DescribeInstances: listing incomplete: response has no InstancesSet", 1,
		},
		{
			"missing list key on a later page", "cloud_host", "DescribeInstances",
			[]string{instancesPage(150, 0, 100), `{"InstanceCount":150,"RequestId":"r"}`},
			false,
			"ksyun: DescribeInstances: listing incomplete: response has no InstancesSet", 2,
		},
		{
			"null list on a later page", "cloud_database", "DescribeDBInstances",
			[]string{databasesPage(150, 0, 100), `{"Data":{"Instances":null,"TotalCount":150}}`},
			false,
			"ksyun: DescribeDBInstances: listing incomplete: response has no Data.Instances", 2,
		},
		{
			"server ignores Marker and repeats page 1 (total)", "cloud_host", "DescribeInstances",
			[]string{instancesPage(120, 0, 50)},
			true,
			"ksyun: DescribeInstances: listing incomplete: page repeated after 50 items", 2,
		},
		{
			"server ignores Marker and repeats page 1 (no total)", "cloud_disk", "DescribeVolumes",
			[]string{volumesPage(0, 100)},
			true,
			"ksyun: DescribeVolumes: listing incomplete: page repeated after 100 items", 2,
		},
		{
			"token that does not advance", "cloud_vpc", "DescribeVpcs",
			[]string{`{"NextToken":"p2","VpcSet":[{"VpcId":"vpc-1"}]}`, `{"NextToken":"p2","VpcSet":[{"VpcId":"vpc-2"}]}`},
			false,
			`ksyun: DescribeVpcs: listing incomplete: NextToken "p2" repeated after 2 items`, 2,
		},
		{
			"token cycle", "cloud_subnet", "DescribeSubnets",
			[]string{
				`{"NextToken":"p2","SubnetSet":[{"SubnetId":"s-1"}]}`, `{"NextToken":"p3","SubnetSet":[{"SubnetId":"s-2"}]}`,
				`{"NextToken":"p2","SubnetSet":[{"SubnetId":"s-3"}]}`,
			},
			false,
			`ksyun: DescribeSubnets: listing incomplete: NextToken "p2" repeated after 3 items`, 3,
		},
		{
			"missing list key with a token", "cloud_eip", "DescribeAddresses",
			[]string{`{"NextToken":"p2"}`},
			false,
			"ksyun: DescribeAddresses: listing incomplete: response has no AddressesSet", 1,
		},
		{
			"token of an unexpected type", "cloud_vpc", "DescribeVpcs",
			[]string{`{"NextToken":{"a":1},"VpcSet":[{"VpcId":"vpc-1"}]}`},
			false,
			`ksyun: decode DescribeVpcs response: invalid NextToken {"a":1}`, 1,
		},
		{
			"no token but fewer than the reported total", "cloud_vpc", "DescribeVpcs",
			[]string{`{"TotalCount":120,"VpcSet":` + full + `}`},
			false,
			"ksyun: DescribeVpcs: listing incomplete: got 100 of 120", 1,
		},
		{
			"total changes while paging", "cloud_host", "DescribeInstances",
			[]string{instancesPage(250, 0, 100), instancesPage(249, 100, 100), instancesPage(249, 200, 49)},
			false,
			"ksyun: DescribeInstances: listing incomplete: total changed 250 -> 249", 2,
		},
		{
			"total missing on a later page", "cloud_database", "DescribeDBInstances",
			[]string{databasesPage(150, 0, 100), `{"Data":{"Instances":[{"DBInstanceIdentifier":"db-x"}]}}`},
			false,
			"ksyun: DescribeDBInstances: listing incomplete: response has no total", 2,
		},
		{
			"empty first page with a non-zero total", "cloud_host", "DescribeInstances",
			[]string{`{"InstanceCount":3,"InstancesSet":[]}`},
			false,
			"ksyun: DescribeInstances: listing incomplete: got 0 of 3", 1,
		},
		{
			"token listing ends short of the first reported total", "cloud_vpc", "DescribeVpcs",
			[]string{`{"TotalCount":3,"NextToken":"p2","VpcSet":[{"VpcId":"vpc-1"}]}`, `{"TotalCount":1,"VpcSet":[{"VpcId":"vpc-2"}]}`},
			false,
			"ksyun: DescribeVpcs: listing incomplete: got 2 of 3", 2,
		},
		{
			"empty pages keep handing out the same token", "cloud_vpc", "DescribeVpcs",
			[]string{`{"NextToken":"p2","VpcSet":[{"VpcId":"vpc-1"}]}`, `{"NextToken":"p2","VpcSet":[]}`},
			false,
			`ksyun: DescribeVpcs: listing incomplete: NextToken "p2" repeated after 1 items`, 2,
		},
	} {
		f := &fakeCloud{secret: "sk", ignoreMarker: tc.ignoreMarker, pages: map[string][]string{tc.action: tc.pages}}
		_, err := discover(t, f, fmt.Sprintf(`{"regions":["cn-beijing-6"],"resources":[%q],"access_key_id":"ak"}`, tc.model))
		if want := "region cn-beijing-6: " + tc.model + ": " + tc.wantErr; err == nil || err.Error() != want {
			t.Errorf("%s: error = %v\nwant %s", tc.name, err, want)
		}
		if len(f.calls) != tc.wantCalls {
			t.Errorf("%s: calls = %v, want %d", tc.name, f.calls, tc.wantCalls)
		}
	}
}

// 第一页就什么都没有、也没有任何「还有」的迹象：是这个地域没有这类资源，不管厂商怎么表达（空数组、没有这个键、null）。
// 云硬盘的文档写明没有数据时不返回 Volumes，它在后面的页上缺键同样是「到头了」。
func TestDiscover_EmptyFirstPageIsZeroItems(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ model, action, body string }{
		{"cloud_host", "DescribeInstances", `{"RequestId":"r"}`},
		{"cloud_host", "DescribeInstances", `{"InstanceCount":0,"InstancesSet":null}`},
		{"cloud_host", "DescribeInstances", `{"InstanceCount":0,"InstancesSet":[]}`},
		{"cloud_database", "DescribeDBInstances", `{"Data":{"TotalCount":0},"RequestId":"r"}`},
		{"cloud_database", "DescribeDBInstances", `{"Data":null}`},
		{"cloud_disk", "DescribeVolumes", `{"RequestId":"r"}`},
		{"cloud_vpc", "DescribeVpcs", `{"RequestId":"r"}`},
		{"cloud_vpc", "DescribeVpcs", `{"VpcSet":null,"NextToken":null,"TotalCount":0}`},
		{"cloud_subnet", "DescribeSubnets", `{"SubnetSet":[],"NextToken":""}`},
		{"cloud_eip", "DescribeAddresses", `{}`},
		{"cloud_security_group", "DescribeSecurityGroups", `{"RequestId":"r"}`},
	} {
		f := &fakeCloud{secret: "sk", pages: map[string][]string{tc.action: {tc.body}}}
		sink, err := discover(t, f, fmt.Sprintf(`{"regions":["cn-beijing-6","cn-shanghai-2"],"resources":[%q],"access_key_id":"ak"}`, tc.model))
		if err != nil {
			t.Errorf("%s %s: Discover() error = %v", tc.model, tc.body, err)
			continue
		}
		// 两个地域都是空的：各报一次空范围，各只发一次请求。
		if len(sink.items) != 0 || len(sink.empty) != 2 || len(f.calls) != 2 {
			t.Errorf("%s %s: items = %d, empty = %v, calls = %v", tc.model, tc.body, len(sink.items), sink.empty, f.calls)
		}
	}
	// 云硬盘：后面的页缺键也是结束（文档写明的行为）。
	f := &fakeCloud{secret: "sk", pages: map[string][]string{"DescribeVolumes": {volumesPage(0, 100), `{"RequestId":"r"}`}}}
	sink, err := discover(t, f, `{"regions":["cn-beijing-6"],"resources":["cloud_disk"],"access_key_id":"ak"}`)
	if err != nil || len(sink.items) != 100 || len(f.calls) != 2 {
		t.Fatalf("disks: error = %v, items = %d, calls = %v", err, len(sink.items), f.calls)
	}
}

// 总数不作数时（等于满页的条数、比这一页的条数还少、拉到的比它多）不拿它收尾，翻到空页为止；探到头的那一页可以是空数组、
// 没有列表的键，或者偏移量越界的 400。
func TestDiscover_OffsetPagingUntrustedTotal(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name         string
		pages        []string
		rejectMarker bool
		wantCalls    int
		wantCount    int
	}{
		{"exactly one full page, probe answered with an empty array", []string{instancesPage(100, 0, 100)}, false, 2, 100},
		{"exactly one full page, probe answered without the list key", []string{instancesPage(100, 0, 100), `{"RequestId":"r"}`}, false, 2, 100},
		{"exactly one full page, probe rejected as out of range", []string{instancesPage(100, 0, 100)}, true, 2, 100},
		{"a page larger than the total it reports", []string{instancesPage(3, 0, 100), instancesPage(3, 100, 20)}, false, 3, 120},
		{"more distinct items than the total", []string{instancesPage(150, 0, 100), instancesPage(150, 100, 100), instancesPage(150, 200, 10)}, false, 4, 210},
	} {
		f := &fakeCloud{secret: "sk", rejectMarker: tc.rejectMarker, pages: map[string][]string{"DescribeInstances": tc.pages}}
		sink, err := discover(t, f, `{"regions":["cn-beijing-6"],"access_key_id":"ak"}`)
		if err != nil {
			t.Errorf("%s: Discover() error = %v", tc.name, err)
			continue
		}
		if len(f.calls) != tc.wantCalls || len(byID(sink.items)) != tc.wantCount {
			t.Errorf("%s: calls = %v, items = %d", tc.name, pagingCalls(f.calls), len(sink.items))
		}
	}
	// 总数可信时偏移量越界的 400 不是「到头了」，照样失败。
	f := &fakeCloud{secret: "sk", rejectMarker: true, pages: map[string][]string{"DescribeInstances": {instancesPage(150, 0, 100)}}}
	if _, err := discover(t, f, `{"regions":["cn-beijing-6"],"access_key_id":"ak"}`); err == nil || !strings.Contains(err.Error(), "MarkerInvalidParameterValue") {
		t.Fatalf("Discover() error = %v", err)
	}
}

// 令牌翻页的第一页恰好满页、没有令牌也没有总数：用最小的每页条数探一次翻页生不生效，四个令牌翻页的接口同一条规则。
func TestDiscover_FullPageWithoutTokenIsProbed(t *testing.T) {
	t.Parallel()
	full := `{"VpcSet":` + objects("VpcId", "vpc", 0, 100) + `}`
	for _, tc := range []struct{ name, probe, wantErr string }{
		{"server ignores MaxResults: the full page was everything", full, ""},
		{"paging works: five items and a token", `{"NextToken":"p2","VpcSet":` + objects("VpcId", "vpc", 0, 5) + `}`, ""},
		{"probe reports a total that is met", `{"TotalCount":100,"VpcSet":` + objects("VpcId", "vpc", 0, 5) + `}`, ""},
		{
			"five items and no token: cannot tell", `{"VpcSet":` + objects("VpcId", "vpc", 0, 5) + `}`,
			"ksyun: DescribeVpcs: listing incomplete: a full page of 100 without NextToken, and a probe with MaxResults=5 returned 5 items without NextToken",
		},
		{"probe reports a larger total", `{"TotalCount":130,"VpcSet":` + objects("VpcId", "vpc", 0, 5) + `}`, "ksyun: DescribeVpcs: listing incomplete: got 100 of 130"},
		{"probe without the list key", `{"RequestId":"r"}`, "ksyun: DescribeVpcs: listing incomplete: response has no VpcSet"},
		{"probe answered with an error", `{"Error":{"Code":"InvalidParameterValue","Message":"bad MaxResults"}}`, "ksyun: InvalidParameterValue (bad MaxResults) status 200"},
	} {
		f := &fakeCloud{secret: "sk", pages: map[string][]string{"DescribeVpcs": {full}}, probes: map[string]string{"DescribeVpcs": tc.probe}}
		sink, err := discover(t, f, `{"regions":["cn-beijing-6"],"resources":["cloud_vpc"],"access_key_id":"ak"}`)
		if tc.wantErr == "" && err != nil || tc.wantErr != "" && (err == nil || err.Error() != "region cn-beijing-6: cloud_vpc: "+tc.wantErr) {
			t.Errorf("%s: error = %v", tc.name, err)
		}
		if calls := pagingCalls(f.calls); !slices.Equal(calls, []string{"|MaxResults=100", "|MaxResults=5"}) || len(sink.items) != 100 {
			t.Errorf("%s: calls = %v, items = %d", tc.name, calls, len(sink.items))
		}
	}
	// 另外三个接口同样探。
	for model, tc := range map[string]struct{ action, key, id string }{
		"cloud_subnet":         {"DescribeSubnets", "SubnetSet", "SubnetId"},
		"cloud_eip":            {"DescribeAddresses", "AddressesSet", "AllocationId"},
		"cloud_security_group": {"DescribeSecurityGroups", "SecurityGroupSet", "SecurityGroupId"},
	} {
		body := `{"` + tc.key + `":` + objects(tc.id, "x", 0, 100) + `}`
		f := &fakeCloud{secret: "sk", pages: map[string][]string{tc.action: {body}}, probes: map[string]string{tc.action: `{"` + tc.key + `":` + objects(tc.id, "x", 0, 5) + `}`}}
		if _, err := discover(t, f, fmt.Sprintf(`{"regions":["cn-beijing-6"],"resources":[%q],"access_key_id":"ak"}`, model)); err == nil || !strings.Contains(err.Error(), "a probe with MaxResults=5 returned 5 items without NextToken") {
			t.Errorf("%s: error = %v", model, err)
		}
		g := &fakeCloud{secret: "sk", pages: map[string][]string{tc.action: {body}}, probes: map[string]string{tc.action: body}}
		if sink, err := discover(t, g, fmt.Sprintf(`{"regions":["cn-beijing-6"],"resources":[%q],"access_key_id":"ak"}`, model)); err != nil || len(sink.items) != 100 {
			t.Errorf("%s: error = %v", model, err)
		}
	}
}

// 令牌翻页里的空页：带着新令牌就跟下去；没有令牌（或第一页之后连列表的键都没有）就是结尾；
// 已经够了总数的空页即使还带着令牌也是结尾。
func TestDiscover_TokenPagingEmptyPages(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name    string
		pages   []string
		wantIDs []string
		calls   int
	}{
		{
			"an empty page with a new token is followed",
			[]string{`{"NextToken":"p2","VpcSet":[{"VpcId":"vpc-1"}]}`, `{"NextToken":"p3","VpcSet":[]}`, `{"VpcSet":[{"VpcId":"vpc-3"}]}`},
			[]string{"vpc-1", "vpc-3"},
			3,
		},
		{
			"a key-less page after the first ends the listing",
			[]string{`{"NextToken":"p2","VpcSet":[{"VpcId":"vpc-1"}]}`, `{"RequestId":"r"}`},
			[]string{"vpc-1"},
			2,
		},
		{
			"the last page still carries a token, then an empty page with the total met",
			[]string{`{"TotalCount":1,"NextToken":"p2","VpcSet":[{"VpcId":"vpc-1"}]}`, `{"TotalCount":1,"NextToken":"p2","VpcSet":[]}`},
			[]string{"vpc-1"},
			2,
		},
		{
			"the last page still carries a token, then an empty page without one",
			[]string{`{"NextToken":"p2","VpcSet":` + objects("VpcId", "vpc", 0, 100) + `}`, `{"VpcSet":[]}`},
			nil, 2,
		},
	} {
		f := &fakeCloud{secret: "sk", pages: map[string][]string{"DescribeVpcs": tc.pages}}
		sink, err := discover(t, f, `{"regions":["cn-beijing-6"],"resources":["cloud_vpc"],"access_key_id":"ak"}`)
		if err != nil {
			t.Errorf("%s: Discover() error = %v", tc.name, err)
			continue
		}
		if got := ids(sink.items); len(f.calls) != tc.calls || (tc.wantIDs != nil && !slices.Equal(got, tc.wantIDs)) || (tc.wantIDs == nil && len(got) != 100) {
			t.Errorf("%s: calls = %v, ids = %d", tc.name, pagingCalls(f.calls), len(got))
		}
	}
}

// 200 的响应体顶层带 Error 或 Code（不管什么类型）都是失败，不是数据；服务端给的文字再长也只留开头一截。
func TestDiscover_AnyErrorFieldFails(t *testing.T) {
	t.Parallel()
	for body, want := range map[string]string{
		`{"Error":"denied"}`:               `ksyun: error response ("denied") status 200`,
		`{"Code":"Forbidden","VpcSet":[]}`: `ksyun: error response (Code "Forbidden") status 200`,
		`{"code":1001,"message":"x"}`:      `ksyun: error response (code 1001) status 200`,
		`{"Error":{"Message":"no code"}}`:  `ksyun: error response ({"Message":"no code"}) status 200`,
	} {
		f := &fakeCloud{secret: "sk", pages: map[string][]string{"DescribeVpcs": {body}}}
		_, err := discover(t, f, `{"regions":["cn-beijing-6"],"resources":["cloud_vpc"],"access_key_id":"ak"}`)
		if err == nil || err.Error() != "region cn-beijing-6: cloud_vpc: "+want {
			t.Errorf("%.60s: error = %v", body, err)
		}
	}
	// null 的 Error、为 0 的旧式 code 不算失败。
	f := &fakeCloud{secret: "sk", pages: map[string][]string{"DescribeVpcs": {`{"Error":null,"code":0,"VpcSet":[{"VpcId":"vpc-1"}]}`}}}
	if sink, err := discover(t, f, `{"regions":["cn-beijing-6"],"resources":["cloud_vpc"],"access_key_id":"ak"}`); err != nil || len(sink.items) != 1 {
		t.Fatalf("Discover() error = %v", err)
	}
	long := strings.Repeat("m", 5000)
	for name, pages := range map[string][]string{
		"message": {`{"Error":{"Code":"X","Message":"` + long + `"}}`},
		"token":   {`{"NextToken":["` + long + `"],"VpcSet":[{"VpcId":"vpc-1"}]}`},
	} {
		g := &fakeCloud{secret: "sk", pages: map[string][]string{"DescribeVpcs": pages}}
		_, err := discover(t, g, `{"regions":["cn-beijing-6"],"resources":["cloud_vpc"],"access_key_id":"ak"}`)
		if err == nil || len(err.Error()) > 400 || !strings.Contains(err.Error(), strings.Repeat("m", 150)) {
			t.Errorf("long %s: error = %.300v", name, err)
		}
	}
}

// 分项目查询里，某一组查询的响应连列表的键都没有：只有整类资源一条都没有时才能当成空；别的查询有结果时算没拉全。
func TestDiscover_KeylessSubQuery(t *testing.T) {
	t.Parallel()
	const projects = `{"ListProjectResult":{"ProjectList":[{"ProjectId":0},{"ProjectId":9007199254740993123}]}}`
	const filter = "#p=9007199254740993123"
	const one = `{"InstanceCount":1,"InstancesSet":[{"InstanceId":"i-1"}]}`
	const keyless = "ksyun: DescribeInstances: listing incomplete: a query returned no InstancesSet while others returned items"
	for _, tc := range []struct {
		name, base, sub, wantErr string
	}{
		{"default has items, project batch key-less", one, `{"RequestId":"r"}`, keyless},
		{"default key-less, project batch has items", `{"RequestId":"r"}`, one, keyless},
		{"project batch answers with an error-shaped 200", one, `{"Error":"denied"}`, `ksyun: error response ("denied") status 200`},
		{"project batch answers with a Code", one, `{"Code":"Forbidden"}`, `ksyun: error response (Code "Forbidden") status 200`},
		{"project batch present and empty", one, `{"InstanceCount":0,"InstancesSet":[]}`, ""},
		{"everything key-less: nothing there", `{"RequestId":"r"}`, `{"RequestId":"r"}`, ""},
	} {
		f := &fakeCloud{secret: "sk", projects: projects, pages: map[string][]string{"DescribeInstances": {tc.base}, "DescribeInstances" + filter: {tc.sub}}}
		_, err := discover(t, f, `{"regions":["cn-beijing-6"],"access_key_id":"ak"}`)
		if tc.wantErr == "" && err != nil || tc.wantErr != "" && (err == nil || err.Error() != "region cn-beijing-6: cloud_host: "+tc.wantErr) {
			t.Errorf("%s: error = %v", tc.name, err)
		}
		// 超出 int32 / 2^53 的项目 ID 原样（十进制）带进请求。
		if len(f.calls) != 2 || !strings.Contains(f.calls[1], filter+"|") {
			t.Errorf("%s: calls = %v", tc.name, f.calls)
		}
	}
}

// 状态码 200 但响应体是错误（带 Error.Code）：是失败，不是空列表；超过大小上限的响应明说太大，不当成坏 JSON。
func TestDiscover_ErrorEnvelopeAndOversizedBody(t *testing.T) {
	t.Parallel()
	f := &fakeCloud{secret: "sk", pages: map[string][]string{
		"DescribeVpcs": {`{"RequestId":"r","Error":{"Code":"DataParameterError","Message":"The query data does not exist."}}`},
	}}
	_, err := discover(t, f, `{"regions":["cn-beijing-6"],"resources":["cloud_vpc"],"access_key_id":"ak"}`)
	if want := "region cn-beijing-6: cloud_vpc: ksyun: DataParameterError (The query data does not exist.) status 200"; err == nil || err.Error() != want {
		t.Fatalf("error envelope: error = %v", err)
	}
	if len(f.calls) != 1 {
		t.Fatalf("error envelope must not be retried: calls = %v", f.calls)
	}
	big := `{"SecurityGroupSet":[{"SecurityGroupId":"sg-1","Description":"` + strings.Repeat("x", maxBody) + `"}]}`
	g := &fakeCloud{secret: "sk", pages: map[string][]string{"DescribeSecurityGroups": {big}}}
	sink, err := discover(t, g, `{"regions":["cn-beijing-6"],"resources":["cloud_security_group"],"access_key_id":"ak"}`)
	if want := fmt.Sprintf("region cn-beijing-6: cloud_security_group: ksyun: response too large (>%d bytes)", maxBody); err == nil || err.Error() != want {
		t.Fatalf("oversized body: error = %.200v", err)
	}
	if len(sink.items) != 0 || len(g.calls) != 1 {
		t.Fatalf("oversized body: items = %d, calls = %d", len(sink.items), len(g.calls))
	}
}

// 令牌翻页（专有网络 / 子网 / 安全组 / 弹性公网 IP）：下一页带上一页响应里的 NextToken，没有 NextToken 就是最后一页。
func TestDiscover_TokenPaging(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name      string
		pages     []string
		wantCalls []string
		wantIDs   []string
	}{
		{
			"follows NextToken across pages",
			[]string{
				`{"NextToken":"p2","VpcSet":[{"VpcId":"vpc-1"},{"VpcId":"vpc-2"}]}`,
				`{"NextToken":"p3","VpcSet":[{"VpcId":"vpc-3"}]}`,
				`{"RequestId":"r","VpcSet":[{"VpcId":"vpc-4"}]}`,
			},
			[]string{"|MaxResults=100", "NextToken=p2|MaxResults=100", "NextToken=p3|MaxResults=100"},
			[]string{"vpc-1", "vpc-2", "vpc-3", "vpc-4"},
		},
		{
			"an empty or null NextToken ends the listing",
			[]string{`{"NextToken":"","VpcSet":[{"VpcId":"vpc-1"}]}`, `{"VpcSet":[{"VpcId":"vpc-2"}]}`},
			[]string{"|MaxResults=100"},
			[]string{"vpc-1"},
		},
		{
			"the last page may be empty once the token is gone",
			[]string{`{"NextToken":"p2","VpcSet":[{"VpcId":"vpc-1"}]}`, `{"VpcSet":[]}`},
			[]string{"|MaxResults=100", "NextToken=p2|MaxResults=100"},
			[]string{"vpc-1"},
		},
		{
			"a full page without a token is complete when the reported total says so",
			[]string{`{"TotalCount":100,"VpcSet":` + objects("VpcId", "vpc", 0, 100) + `}`},
			[]string{"|MaxResults=100"},
			nil,
		},
	} {
		f := &fakeCloud{secret: "sk", pages: map[string][]string{"DescribeVpcs": tc.pages}}
		sink, err := discover(t, f, `{"regions":["cn-beijing-6"],"resources":["cloud_vpc"],"access_key_id":"ak"}`)
		if err != nil {
			t.Fatalf("%s: Discover() error = %v", tc.name, err)
		}
		if calls := pagingCalls(f.calls); !slices.Equal(calls, tc.wantCalls) {
			t.Errorf("%s: calls = %v", tc.name, calls)
		}
		if got := ids(sink.items); tc.wantIDs != nil && !slices.Equal(got, tc.wantIDs) {
			t.Errorf("%s: ids = %v", tc.name, got)
		}
		if tc.wantIDs == nil && len(sink.items) != 100 {
			t.Errorf("%s: items = %d", tc.name, len(sink.items))
		}
	}
	// 令牌是数字（文档示例是 "5"，也可能不带引号）时原样带回去；文档写明了翻页方式的接口（子网、弹性公网 IP）
	// 满页没有令牌就是最后一页；其它令牌翻页的接口同样跟着令牌走。
	f := &fakeCloud{secret: "sk", pages: map[string][]string{
		"DescribeAddresses":      {`{"NextToken":5,"AddressesSet":[{"AllocationId":"eip-1"}]}`},
		"DescribeSubnets":        {`{"NextToken":"p2","SubnetSet":[{"SubnetId":"subnet-1"}]}`, `{"SubnetSet":` + objects("SubnetId", "s", 0, 100) + `}`},
		"DescribeSecurityGroups": {`{"NextToken":"p2","SecurityGroupSet":[{"SecurityGroupId":"sg-1"}]}`, `{"SecurityGroupSet":[{"SecurityGroupId":"sg-2"}]}`},
	}}
	sink, err := discover(t, f, `{"regions":["cn-beijing-6"],"resources":["cloud_eip","cloud_subnet","cloud_security_group"],"access_key_id":"ak"}`)
	if err != nil {
		t.Fatalf("Discover() error = %v", err)
	}
	wantCalls := []string{
		"cn-beijing-6/eip/DescribeAddresses||MaxResults=100", "cn-beijing-6/eip/DescribeAddresses|NextToken=5|MaxResults=100",
		"cn-beijing-6/vpc/DescribeSubnets||MaxResults=100", "cn-beijing-6/vpc/DescribeSubnets|NextToken=p2|MaxResults=100",
		"cn-beijing-6/vpc/DescribeSecurityGroups||MaxResults=100", "cn-beijing-6/vpc/DescribeSecurityGroups|NextToken=p2|MaxResults=100",
	}
	if !slices.Equal(f.calls, wantCalls) || len(sink.items) != 104 {
		t.Fatalf("calls = %v, items = %d", f.calls, len(sink.items))
	}
}

// 项目：采集云主机 / 弹性公网 IP 前查一遍账号的项目列表（整次采集只查一次，接口不分地域），先不带 ProjectId 查，
// 再带上所有非默认项目的 ID 分批（每批至多 100 个）查，结果按 ID 去重；别的资源类型不查项目、不带 ProjectId。
func TestDiscover_Projects(t *testing.T) {
	t.Parallel()
	// 官方文档的项目列表响应示例，外加默认项目与重复的一条。
	const projects = `{"ListProjectResult":{"Total":3,"ProjectList":[
		{"ProjectId":0,"ProjectName":"默认项目"},
		{"ProjectId":110157,"AccountId":"2000155392","ProjectName":"test222","ProjectDesc":"","Status":1,"Krn":"krn:ksc:iam::2000155392:project/110157","CreateTime":"2024-01-05 15:14:14"},
		{"ProjectId":"104923","ProjectName":"test"},{"ProjectId":110157}]},"RequestId":"27ebf0c9-eedc-4c66-b143-786314860110"}`
	f := &fakeCloud{secret: "sk", projects: projects, pages: map[string][]string{
		"DescribeInstances":                 {`{"InstanceCount":1,"InstancesSet":[{"InstanceId":"i-default"}]}`},
		"DescribeInstances#p=104923,110157": {`{"InstanceCount":2,"InstancesSet":[{"InstanceId":"i-p1"},{"InstanceId":"i-default"}]}`},
		"DescribeAddresses#p=104923,110157": {`{"AddressesSet":[{"AllocationId":"eip-p1","PublicIp":"120.92.0.9"}]}`},
		"DescribeVolumes":                   {volumesPage(0, 1)},
	}}
	sink, err := discover(t, f, `{"regions":["cn-beijing-6","cn-shanghai-2"],"resources":["cloud_host","cloud_eip","cloud_disk"],"access_key_id":"ak"}`)
	if err != nil {
		t.Fatalf("Discover() error = %v", err)
	}
	if !slices.Equal(f.iamCalls, []string{"cn-beijing-6@iam.api.ksyun.com"}) {
		t.Fatalf("project list calls = %v", f.iamCalls)
	}
	var wantCalls []string
	for _, region := range []string{"cn-beijing-6", "cn-shanghai-2"} {
		wantCalls = append(wantCalls,
			region+"/kec/DescribeInstances|Marker=0|MaxResults=100", region+"/kec/DescribeInstances#p=104923,110157|Marker=0|MaxResults=100",
			region+"/eip/DescribeAddresses||MaxResults=100", region+"/eip/DescribeAddresses#p=104923,110157||MaxResults=100",
			region+"/ebs/DescribeVolumes|Marker=0|MaxResults=100", region+"/ebs/DescribeVolumes|Marker=1|MaxResults=100",
		)
	}
	if !slices.Equal(f.calls, wantCalls) {
		t.Fatalf("calls = %v", f.calls)
	}
	// 两种查法都返回的实例只写一次。
	want := []string{"i-default", "i-p1", "eip-p1", "vol-0", "i-default", "i-p1", "eip-p1", "vol-0"}
	if got := ids(sink.items); !slices.Equal(got, want) {
		t.Fatalf("ids = %v", got)
	}
	if len(sink.empty) != 0 {
		t.Fatalf("empty scopes = %v", sink.empty)
	}

	// 项目多于一批：250 个非默认项目分 3 批（100 / 100 / 50）。
	var list []string
	for i := 1; i <= 250; i++ {
		list = append(list, fmt.Sprintf(`{"ProjectId":%d}`, i))
	}
	g := &fakeCloud{secret: "sk", projects: `{"ListProjectResult":{"ProjectList":[` + strings.Join(list, ",") + `]}}`}
	if _, err := discover(t, g, `{"regions":["cn-beijing-6"],"access_key_id":"ak"}`); err != nil {
		t.Fatalf("Discover() error = %v", err)
	}
	if len(g.calls) != 4 || len(g.iamCalls) != 1 {
		t.Fatalf("calls = %d, project list calls = %d", len(g.calls), len(g.iamCalls))
	}
	for i, n := range []int{0, 100, 100, 50} {
		got := 0
		if _, filter, ok := strings.Cut(strings.SplitN(g.calls[i], "|", 2)[0], "#p="); ok {
			got = len(strings.Split(filter, ","))
		}
		if got != n {
			t.Errorf("call %d carries %d project ids, want %d", i, got, n)
		}
	}

	// 不采集云主机 / 弹性公网 IP 的采集源不查项目（不多要 IAM 的权限）。
	h := &fakeCloud{secret: "sk", failProjects: true}
	if _, err := discover(t, h, `{"regions":["cn-beijing-6"],"resources":["cloud_disk","cloud_vpc","cloud_subnet","cloud_security_group","cloud_database"],"access_key_id":"ak"}`); err != nil || len(h.iamCalls) != 0 {
		t.Fatalf("Discover() error = %v, project list calls = %v", err, h.iamCalls)
	}
}

// 项目列表查不到（没权限、响应不对）整次失败，不退回「只查默认项目」：那样别的项目里的资源会被判消失。
func TestDiscover_ProjectListFailureFailsTheRun(t *testing.T) {
	t.Parallel()
	f := &fakeCloud{secret: "sk", failProjects: true, pages: map[string][]string{
		"DescribeInstances": {`{"InstanceCount":1,"InstancesSet":[{"InstanceId":"i-1"}]}`},
	}}
	sink, err := discover(t, f, `{"regions":["cn-beijing-6"],"access_key_id":"ak"}`)
	const want = "region cn-beijing-6: cloud_host: ksyun: list projects: ksyun: InvalidAuthenticationCode (lack of policy to [iam:GetAccountAllProjectList]) status 403"
	if err == nil || err.Error() != want {
		t.Fatalf("Discover() error = %v", err)
	}
	if len(sink.items) != 0 || len(f.calls) != 0 || len(f.iamCalls) != 1 {
		t.Fatalf("items = %d, calls = %v, project list calls = %v", len(sink.items), f.calls, f.iamCalls)
	}
	for body, wantErr := range map[string]string{
		`{"RequestId":"r"}`:                                                            "ksyun: list projects: response has no ListProjectResult.ProjectList",
		`{"ListProjectResult":{"ProjectList":null}}`:                                   "ksyun: list projects: response has no ListProjectResult.ProjectList",
		`{"ListProjectResult":{"ProjectList":[{"ProjectName":"x"}]}}`:                  "ksyun: list projects: a project has no ProjectId",
		`{"ListProjectResult":{"Total":5,"ProjectList":[{"ProjectId":1}]}}`:            "ksyun: list projects: listing incomplete: got 1 of 5",
		`{"ListProjectResult":{"ProjectList":[{"ProjectId":"abc"}]}}`:                  `ksyun: list projects: decode GetAccountAllProjectList response: invalid ProjectId "abc"`,
		`{"ListProjectResult":{"ProjectList":[{"ProjectId":1.5}]}}`:                    `ksyun: list projects: decode GetAccountAllProjectList response: invalid ProjectId 1.5`,
		`{"ListProjectResult":{"ProjectList":[{"ProjectId":-3}]}}`:                     `ksyun: list projects: decode GetAccountAllProjectList response: invalid ProjectId -3`,
		`{"ListProjectResult":{"ProjectList":[{"ProjectId":"99999999999999999999"}]}}`: `ksyun: list projects: decode GetAccountAllProjectList response: invalid ProjectId "99999999999999999999"`,
	} {
		g := &fakeCloud{secret: "sk", projects: body}
		_, err := discover(t, g, `{"regions":["cn-beijing-6"],"resources":["cloud_eip"],"access_key_id":"ak"}`)
		if err == nil || err.Error() != "region cn-beijing-6: cloud_eip: "+wantErr || len(g.calls) != 0 {
			t.Errorf("%s: error = %v, calls = %v", body, err, g.calls)
		}
	}
}

func TestEnumMappings(t *testing.T) {
	t.Parallel()
	for in, want := range map[string]string{"mysql": "mysql", "MySQL": "mysql", "postgresql": "postgresql", "percona": "other", "consistent_mysql": "other", "": "other"} {
		if got := dbType(in); got != want {
			t.Errorf("dbType(%q) = %q, want %q", in, got, want)
		}
	}
	for in, want := range map[string]string{
		"HRDS": "ha", "CDS_HRDS": "ha", "ERDS": "ha", "RR": "readonly", "SINGLERDS": "standalone", "TRDS": "", "CDS_TRDS": "", "": "",
	} {
		if got := archType(in); got != want {
			t.Errorf("archType(%q) = %q, want %q", in, got, want)
		}
	}
	for in, want := range map[string]string{
		"Monthly": "prepaid", "PrePaidByMonth": "prepaid", "YEAR_MONTH": "prepaid",
		"Daily": "postpaid", "DAY": "postpaid", "HourlyInstantSettlement": "postpaid", "HourlySettlement": "postpaid", "Peak": "postpaid",
		"TrafficMonthly": "postpaid", "DailyPaidByTransfer": "postpaid", "PostPaidByPeak": "postpaid", "PostPaidByDay": "postpaid",
		"PostPaidByTransfer": "postpaid", "PostPaidByHour": "postpaid", "PostpaidByTime": "postpaid", "": "", "Spot": "", "free": "",
	} {
		if got := chargeType(in); got != want {
			t.Errorf("chargeType(%q) = %q, want %q", in, got, want)
		}
	}
	for in, want := range map[string]string{
		"TrafficMonthly": "traffic", "DailyPaidByTransfer": "traffic", "PostPaidByTransfer": "traffic", "Peak": "bandwidth", "PostPaidByPeak": "bandwidth",
		"Monthly": "", "Daily": "", "HourlyInstantSettlement": "", "": "",
	} {
		if got := internetChargeType(in); got != want {
			t.Errorf("internetChargeType(%q) = %q, want %q", in, got, want)
		}
	}
	for in, want := range map[string]string{"10.0.0.1": "10.0.0.1", "2401:1234::1": "2401:1234::1", "": "", "null": "", "10.0.0": ""} {
		if got := ipOrEmpty(in); got != want {
			t.Errorf("ipOrEmpty(%q) = %q, want %q", in, got, want)
		}
	}
}
