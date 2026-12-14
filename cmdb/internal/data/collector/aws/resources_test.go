package aws

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"slices"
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
	models := cmdbcontract.ProviderModels(cmdbcontract.ProviderAWS)
	if len(listers) != len(models) {
		t.Fatalf("listers = %d, provider models = %v", len(listers), models)
	}
	for _, m := range models {
		if listers[m] == nil {
			t.Errorf("no lister for %s", m)
		}
	}
}

// 各接口所属的产品（签名里的服务名）、API 版本、分页参数与空响应。
var actions = map[string]struct{ service, version, sizeParam, size, tokenParam, empty string }{
	"DescribeInstances":      {"ec2", "2016-11-15", "MaxResults", "1000", "NextToken", `<DescribeInstancesResponse><reservationSet/></DescribeInstancesResponse>`},
	"DescribeVolumes":        {"ec2", "2016-11-15", "MaxResults", "500", "NextToken", `<DescribeVolumesResponse><volumeSet/></DescribeVolumesResponse>`},
	"DescribeVpcs":           {"ec2", "2016-11-15", "MaxResults", "500", "NextToken", `<DescribeVpcsResponse><vpcSet/></DescribeVpcsResponse>`},
	"DescribeSubnets":        {"ec2", "2016-11-15", "MaxResults", "500", "NextToken", `<DescribeSubnetsResponse><subnetSet/></DescribeSubnetsResponse>`},
	"DescribeAddresses":      {"ec2", "2016-11-15", "", "", "", `<DescribeAddressesResponse><addressesSet/></DescribeAddressesResponse>`},
	"DescribeSecurityGroups": {"ec2", "2016-11-15", "MaxResults", "500", "NextToken", `<DescribeSecurityGroupsResponse><securityGroupInfo/></DescribeSecurityGroupsResponse>`},
	"DescribeDBInstances":    {"rds", "2014-10-31", "MaxRecords", "100", "Marker", `<DescribeDBInstancesResponse><DescribeDBInstancesResult><DBInstances/></DescribeDBInstancesResult></DescribeDBInstancesResponse>`},
}

// apiServer 模拟各产品的列表接口：按 Action 分发，地域与服务名取自 SigV4 凭据范围并据此重算签名校验，返回
// pages[Action|地域|令牌]（没有登记的返回空列表）；fail 是「Action|地域」，命中返回 403。calls 记下每次请求。
type apiServer struct {
	secret string
	pages  map[string]string
	fail   string
	calls  []string
}

func (a *apiServer) start(t *testing.T) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		form, _ := url.ParseQuery(string(body))
		action := form.Get("Action")
		api, ok := actions[action]
		now, err := time.Parse("20060102T150405Z", r.Header.Get("X-Amz-Date"))
		// Credential=AKID/<date>/<region>/<service>/aws4_request
		scope := strings.Split(r.Header.Get("Authorization"), "/")
		if !ok || err != nil || len(scope) < 5 || scope[3] != api.service || form.Get("Version") != api.version ||
			(api.sizeParam != "" && form.Get(api.sizeParam) != api.size) {
			http.Error(w, "bad request", http.StatusBadRequest)
			return
		}
		region := scope[2]
		headers := map[string]string{"content-type": r.Header.Get("Content-Type"), "host": r.Host, "x-amz-date": r.Header.Get("X-Amz-Date")}
		if r.Header.Get("Authorization") != Authorization(http.MethodPost, "/", "", headers, sha256Hex(body), now, region, api.service, "AKID", a.secret) {
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte(`<Response><Errors><Error><Code>AuthFailure</Code><Message>bad sig</Message></Error></Errors></Response>`))
			return
		}
		key := action + "|" + region
		token := ""
		if api.tokenParam != "" {
			token = form.Get(api.tokenParam)
		}
		// 不分页的接口不该带任何分页参数。
		if api.sizeParam == "" && (form.Has("MaxResults") || form.Has("NextToken")) {
			http.Error(w, "unexpected paging parameter", http.StatusBadRequest)
			return
		}
		a.calls = append(a.calls, key+"|"+token)
		if key == a.fail {
			w.WriteHeader(http.StatusForbidden)
			if api.service == "rds" {
				_, _ = w.Write([]byte(`<ErrorResponse><Error><Type>Sender</Type><Code>AccessDenied</Code><Message>not authorized</Message></Error></ErrorResponse>`))
			} else {
				_, _ = w.Write([]byte(`<Response><Errors><Error><Code>UnauthorizedOperation</Code><Message>not authorized</Message></Error></Errors></Response>`))
			}
			return
		}
		if page, ok := a.pages[key+"|"+token]; ok {
			_, _ = w.Write([]byte(page))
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
	src := &biz.Source{Provider: cmdbcontract.ProviderAWS, Config: []byte(fmt.Sprintf(config, srv.URL))}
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

// 没有配置资源类型的采集源（存量）只调云主机接口。
func TestDiscover_DefaultCollectsHostsOnly(t *testing.T) {
	t.Parallel()
	a := &apiServer{secret: "sk", pages: map[string]string{
		"DescribeInstances|us-east-1|": `<DescribeInstancesResponse><reservationSet><item><instancesSet><item><instanceId>i-1</instanceId></item></instancesSet></item></reservationSet></DescribeInstancesResponse>`,
	}}
	sink, err := discover(t, a, `{"region":"us-east-1","access_key_id":"AKID","endpoint":%q}`)
	if err != nil {
		t.Fatalf("Discover() error = %v", err)
	}
	if !slices.Equal(a.calls, []string{"DescribeInstances|us-east-1|"}) {
		t.Fatalf("calls = %v", a.calls)
	}
	if len(sink.items) != 1 || sink.items[0].ModelCode != cmdbcontract.ModelCloudHost {
		t.Fatalf("items = %+v", sink.items)
	}
}

// 多类资源：按配置顺序逐类拉取，各自用自己产品的签名、版本与分页参数，映射到自己的类型。
func TestDiscover_MultipleResources(t *testing.T) {
	t.Parallel()
	a := &apiServer{secret: "sk", pages: map[string]string{
		"DescribeInstances|us-east-1|": `<DescribeInstancesResponse><reservationSet><item><instancesSet><item><instanceId>i-1</instanceId><subnetId>subnet-1</subnetId></item></instancesSet></item></reservationSet></DescribeInstancesResponse>`,
		"DescribeDBInstances|us-east-1|": `<DescribeDBInstancesResponse xmlns="http://rds.amazonaws.com/doc/2014-10-31/"><DescribeDBInstancesResult><DBInstances>
			<DBInstance><DBInstanceIdentifier>orders</DBInstanceIdentifier><DbiResourceId>db-AAA</DbiResourceId><DBInstanceClass>db.m6g.large</DBInstanceClass>
			<Engine>aurora-postgresql</Engine><EngineVersion>15.4</EngineVersion><DBInstanceStatus>available</DBInstanceStatus><AvailabilityZone>us-east-1a</AvailabilityZone>
			<MultiAZ>false</MultiAZ><DBClusterIdentifier>orders-cluster</DBClusterIdentifier><AllocatedStorage>1</AllocatedStorage><StorageType>aurora</StorageType>
			<BackupRetentionPeriod>7</BackupRetentionPeriod><InstanceCreateTime>2024-01-02T03:04:05.678Z</InstanceCreateTime>
			<Endpoint><Address>orders.abc.us-east-1.rds.amazonaws.com</Address><Port>5432</Port></Endpoint><DBSubnetGroup><VpcId>vpc-1</VpcId></DBSubnetGroup></DBInstance>
			</DBInstances><Marker>m2</Marker></DescribeDBInstancesResult></DescribeDBInstancesResponse>`,
		"DescribeDBInstances|us-east-1|m2": `<DescribeDBInstancesResponse><DescribeDBInstancesResult><DBInstances>
			<DBInstance><DBInstanceIdentifier>legacy</DBInstanceIdentifier><DbiResourceId>db-BBB</DbiResourceId><Engine>oracle-ee</Engine><MultiAZ>true</MultiAZ>
			<AllocatedStorage>500</AllocatedStorage><Iops>3000</Iops><BackupRetentionPeriod>0</BackupRetentionPeriod></DBInstance>
			</DBInstances></DescribeDBInstancesResult></DescribeDBInstancesResponse>`,
		"DescribeVolumes|us-east-1|": `<DescribeVolumesResponse xmlns="http://ec2.amazonaws.com/doc/2016-11-15/"><volumeSet><item><volumeId>vol-1</volumeId><size>200</size>
			<status>in-use</status><volumeType>gp3</volumeType><iops>3000</iops><encrypted>true</encrypted><availabilityZone>us-east-1a</availabilityZone>
			<createTime>2024-03-04T05:06:07.000Z</createTime><attachmentSet><item><instanceId>i-1</instanceId><device>/dev/sdf</device>
			<deleteOnTermination>false</deleteOnTermination></item></attachmentSet><tagSet><item><key>Name</key><value>data</value></item></tagSet></item></volumeSet></DescribeVolumesResponse>`,
		"DescribeVpcs|us-east-1|": `<DescribeVpcsResponse><vpcSet><item><vpcId>vpc-1</vpcId><cidrBlock>10.0.0.0/16</cidrBlock><state>available</state><isDefault>false</isDefault>
			<ipv6CidrBlockAssociationSet><item><ipv6CidrBlock>2600:1f18::/56</ipv6CidrBlock></item></ipv6CidrBlockAssociationSet>
			<tagSet><item><key>env</key><value>prod</value></item><item><key>Name</key><value>prod</value></item></tagSet></item></vpcSet></DescribeVpcsResponse>`,
		"DescribeSubnets|us-east-1|": `<DescribeSubnetsResponse><subnetSet><item><subnetId>subnet-1</subnetId><vpcId>vpc-1</vpcId><cidrBlock>10.0.1.0/24</cidrBlock>
			<availabilityZone>us-east-1a</availabilityZone><availableIpAddressCount>0</availableIpAddressCount><defaultForAz>true</defaultForAz></item></subnetSet></DescribeSubnetsResponse>`,
	}}
	sink, err := discover(t, a, `{"region":"us-east-1","resources":["cloud_host","cloud_database","cloud_disk","cloud_vpc","cloud_subnet"],"access_key_id":"AKID","endpoint":%q}`)
	if err != nil {
		t.Fatalf("Discover() error = %v", err)
	}
	wantCalls := []string{
		"DescribeInstances|us-east-1|", "DescribeDBInstances|us-east-1|", "DescribeDBInstances|us-east-1|m2",
		"DescribeVolumes|us-east-1|", "DescribeVpcs|us-east-1|", "DescribeSubnets|us-east-1|",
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
		// 资源标识取地域内不变的 DbiResourceId，名称取实例名；带毫秒的时间归一成秒。
		"cloud_database/db-AAA": {"orders", map[string]any{
			"provider": "aws", "instance_id": "db-AAA", "region": "us-east-1", "db_type": "postgresql", "zone": "us-east-1a", "engine_version": "15.4",
			"run_state": "available", "arch_type": "cluster", "instance_type": "db.m6g.large", "storage_gb": 1.0, "storage_type": "aurora",
			"endpoint": "orders.abc.us-east-1.rds.amazonaws.com", "port": 5432.0, "vpc_id": "vpc-1", "backup_retention_days": 7.0,
			"created_at": "2024-01-02T03:04:05Z",
		}},
		// 备份保留 0 天有含义，照写；没给的不写。
		"cloud_database/db-BBB": {"legacy", map[string]any{
			"provider": "aws", "instance_id": "db-BBB", "region": "us-east-1", "db_type": "oracle", "arch_type": "ha", "storage_gb": 500.0, "iops": 3000.0,
			"backup_retention_days": 0.0,
		}},
		"cloud_disk/vol-1": {"data", map[string]any{
			"provider": "aws", "instance_id": "vol-1", "region": "us-east-1", "zone": "us-east-1a", "category": "gp3", "size_gb": 200.0, "run_state": "in-use",
			"iops": 3000.0, "encrypted": true, "attached_instance_id": "i-1", "device": "/dev/sdf", "delete_with_instance": false,
			"created_at": "2024-03-04T05:06:07Z",
		}},
		"cloud_vpc/vpc-1": {"prod", map[string]any{
			"provider": "aws", "instance_id": "vpc-1", "region": "us-east-1", "cidr": "10.0.0.0/16", "ipv6_cidr": "2600:1f18::/56", "run_state": "available",
			"is_default": false,
		}},
		// 没有 Name 标签时名称用标识；可用 IP 数 0 有含义，照写。
		"cloud_subnet/subnet-1": {"subnet-1", map[string]any{
			"provider": "aws", "instance_id": "subnet-1", "region": "us-east-1", "zone": "us-east-1a", "vpc_id": "vpc-1", "cidr": "10.0.1.0/24",
			"available_ips": 0.0, "is_default": true,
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
		"cloud_host/i-1":        {{Type: "subnet_has_host", Direction: in, PeerModel: "cloud_subnet", PeerExternalID: "subnet-1"}},
		"cloud_disk/vol-1":      {{Type: "host_attaches_disk", Direction: in, PeerModel: "cloud_host", PeerExternalID: "i-1"}},
		"cloud_database/db-AAA": {{Type: "vpc_has_database", Direction: in, PeerModel: "cloud_vpc", PeerExternalID: "vpc-1"}},
		"cloud_database/db-BBB": nil,
	} {
		if rel := got[id].Relations; !reflect.DeepEqual(rel, want) {
			t.Errorf("%s: relations = %+v, want %+v", id, rel, want)
		}
	}
}

// 多地域 × 多类资源：空范围按「类型 + 地域」报告；任何一类失败整次即失败，错误里带地域与类型
// （RDS 与 EC2 的错误响应结构不同，都能读出错误码）。
func TestDiscover_EmptyScopeAndFailurePerResource(t *testing.T) {
	t.Parallel()
	pages := map[string]string{
		"DescribeInstances|us-east-1|": `<DescribeInstancesResponse><reservationSet><item><instancesSet><item><instanceId>i-e</instanceId></item></instancesSet></item></reservationSet></DescribeInstancesResponse>`,
		"DescribeDBInstances|us-east-1|": `<DescribeDBInstancesResponse><DescribeDBInstancesResult><DBInstances><DBInstance><DBInstanceIdentifier>a</DBInstanceIdentifier>
			<DbiResourceId>db-A</DbiResourceId></DBInstance></DBInstances></DescribeDBInstancesResult></DescribeDBInstancesResponse>`,
		"DescribeInstances|eu-west-1|": `<DescribeInstancesResponse><reservationSet><item><instancesSet><item><instanceId>i-w</instanceId></item></instancesSet></item></reservationSet></DescribeInstancesResponse>`,
	}
	const config = `{"regions":["us-east-1","eu-west-1"],"resources":["cloud_host","cloud_database"],"access_key_id":"AKID","endpoint":%q}`
	a := &apiServer{secret: "sk", pages: pages}
	sink, err := discover(t, a, config)
	if err != nil {
		t.Fatalf("Discover() error = %v", err)
	}
	if !slices.Equal(sink.empty, []string{"cloud_database:region=eu-west-1"}) || len(sink.items) != 3 {
		t.Fatalf("empty scopes = %v, items = %d", sink.empty, len(sink.items))
	}
	b := &apiServer{secret: "sk", pages: pages, fail: "DescribeDBInstances|eu-west-1"}
	if _, err := discover(t, b, config); err == nil || !strings.Contains(err.Error(), "region eu-west-1: cloud_database: aws: AccessDenied (not authorized) status 403") {
		t.Fatalf("Discover() error = %v", err)
	}
	c := &apiServer{secret: "sk", pages: pages, fail: "DescribeInstances|eu-west-1"}
	if _, err := discover(t, c, config); err == nil || !strings.Contains(err.Error(), "region eu-west-1: cloud_host: aws: UnauthorizedOperation") {
		t.Fatalf("Discover() error = %v", err)
	}
}

func TestEnumMappings(t *testing.T) {
	t.Parallel()
	for in, want := range map[string]string{
		"mysql": "mysql", "aurora-mysql": "mysql", "postgres": "postgresql", "aurora-postgresql": "postgresql", "mariadb": "mariadb",
		"oracle-se2": "oracle", "sqlserver-ex": "sqlserver", "db2-se": "other", "": "other",
	} {
		if got := dbType(in); got != want {
			t.Errorf("dbType(%q) = %q, want %q", in, got, want)
		}
	}
	for _, tc := range []struct {
		in   dbInstance
		want string
	}{
		{dbInstance{ReplicaSource: "primary", MultiAZ: "true"}, "readonly"},
		{dbInstance{Cluster: "c", MultiAZ: "false"}, "cluster"},
		{dbInstance{MultiAZ: "true"}, "ha"},
		{dbInstance{MultiAZ: "false"}, "standalone"},
		{dbInstance{}, ""},
	} {
		if got := archType(&tc.in); got != tc.want {
			t.Errorf("archType(%+v) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

// 弹性公网 IP、安全组；选了安全组时云主机声明自己关联的安全组，弹性公网 IP 声明绑定到的云主机。
func TestDiscover_NetworkResources(t *testing.T) {
	t.Parallel()
	a := &apiServer{secret: "sk", pages: map[string]string{
		"DescribeInstances|us-east-1|": `<DescribeInstancesResponse><reservationSet><item><groupSet><item><groupId>sg-reservation</groupId></item></groupSet><instancesSet><item>
			<instanceId>i-1</instanceId><groupSet><item><groupId>sg-1</groupId><groupName>web</groupName></item></groupSet></item></instancesSet></item></reservationSet></DescribeInstancesResponse>`,
		"DescribeAddresses|us-east-1|": `<DescribeAddressesResponse xmlns="http://ec2.amazonaws.com/doc/2016-11-15/"><addressesSet>
			<item><publicIp>52.0.0.1</publicIp><allocationId>eipalloc-1</allocationId><instanceId>i-1</instanceId><networkInterfaceId>eni-1</networkInterfaceId>
			<tagSet><item><key>Name</key><value>web</value></item></tagSet></item>
			<item><publicIp>52.0.0.2</publicIp><allocationId>eipalloc-2</allocationId><networkInterfaceId>eni-2</networkInterfaceId></item>
			<item><publicIp>52.0.0.3</publicIp><allocationId>eipalloc-3</allocationId></item></addressesSet></DescribeAddressesResponse>`,
		"DescribeSecurityGroups|us-east-1|": `<DescribeSecurityGroupsResponse><securityGroupInfo><item><groupId>sg-1</groupId><groupName>web</groupName><vpcId>vpc-1</vpcId>
			<ipPermissions><item><ipProtocol>tcp</ipProtocol></item><item><ipProtocol>udp</ipProtocol></item></ipPermissions>
			<ipPermissionsEgress><item><ipProtocol>-1</ipProtocol></item></ipPermissionsEgress></item>
			<item><groupId>sg-2</groupId><groupName>empty</groupName><ipPermissions/><ipPermissionsEgress/></item></securityGroupInfo></DescribeSecurityGroupsResponse>`,
	}}
	sink, err := discover(t, a, `{"region":"us-east-1","resources":["cloud_host","cloud_eip","cloud_security_group"],"access_key_id":"AKID","endpoint":%q}`)
	if err != nil {
		t.Fatalf("Discover() error = %v", err)
	}
	wantCalls := []string{
		"DescribeInstances|us-east-1|", "DescribeAddresses|us-east-1|", "DescribeSecurityGroups|us-east-1|",
	}
	if !slices.Equal(a.calls, wantCalls) {
		t.Fatalf("calls = %v", a.calls)
	}
	got := map[string]*biz.Resource{}
	for _, r := range sink.items {
		got[r.ModelCode+"/"+r.ExternalID] = r
	}
	if len(got) != 6 {
		t.Fatalf("resources = %d, want 6", len(got))
	}
	for id, want := range map[string]struct {
		name  string
		attrs map[string]any
	}{
		"cloud_eip/eipalloc-1": {"web", map[string]any{
			"provider": "aws", "instance_id": "eipalloc-1", "region": "us-east-1", "ip_address": "52.0.0.1", "bound_instance_type": "instance", "bound_instance_id": "i-1", "run_state": "associated",
		}},
		"cloud_eip/eipalloc-2": {"52.0.0.2", map[string]any{
			"provider": "aws", "instance_id": "eipalloc-2", "region": "us-east-1", "ip_address": "52.0.0.2", "bound_instance_type": "network-interface", "bound_instance_id": "eni-2", "run_state": "associated",
		}},
		"cloud_eip/eipalloc-3":      {"52.0.0.3", map[string]any{"provider": "aws", "instance_id": "eipalloc-3", "region": "us-east-1", "ip_address": "52.0.0.3", "run_state": "unassociated"}},
		"cloud_security_group/sg-1": {"web", map[string]any{"provider": "aws", "instance_id": "sg-1", "region": "us-east-1", "vpc_id": "vpc-1", "rule_count": 3.0}},
		"cloud_security_group/sg-2": {"empty", map[string]any{"provider": "aws", "instance_id": "sg-2", "region": "us-east-1", "rule_count": 0.0}},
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
		// 只取实例自己的安全组，不取预留（reservation）层的。
		"cloud_host/i-1":       {{Type: "security_group_applies", Direction: in, PeerModel: "cloud_security_group", PeerExternalID: "sg-1"}},
		"cloud_eip/eipalloc-1": {{Type: "host_binds_eip", Direction: in, PeerModel: "cloud_host", PeerExternalID: "i-1"}},
		"cloud_eip/eipalloc-2": nil,
	} {
		if rel := got[id].Relations; !reflect.DeepEqual(rel, want) {
			t.Errorf("%s: relations = %+v, want %+v", id, rel, want)
		}
	}
}
