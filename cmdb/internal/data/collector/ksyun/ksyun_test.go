package ksyun

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/lanyulei/reborn/backend/cmdb/internal/biz"
	"github.com/lanyulei/reborn/backend/kit/cmdbcontract"
	"github.com/lanyulei/reborn/backend/kit/netguard"
)

type memSink struct{ items []*biz.Resource }

func (s *memSink) Put(_ context.Context, r *biz.Resource) error {
	s.items = append(s.items, r)
	return nil
}

// scopeSink 记下资源与采集器报告的空范围（biz.ScopeSink）。
type scopeSink struct {
	memSink
	empty []string
}

func (s *scopeSink) EmptyScope(model, attr, value string) {
	s.empty = append(s.empty, model+":"+attr+"="+value)
}

// 金山云的 AWS 签名就是标准的签名版本 4（官方文档指向 AWS 文档，官方 SDK 直接用 aws-sdk-go 的签名器），
// 用 AWS 官方测试向量（get-vanilla）核对：GET /，没有查询串，签 host 与 x-amz-date。
func TestSign_KnownVector(t *testing.T) {
	t.Parallel()
	now := time.Date(2015, 8, 30, 12, 36, 0, 0, time.UTC)
	got := Sign(http.MethodGet, "", "", map[string]string{"Host": "example.amazonaws.com", "X-Amz-Date": "20150830T123600Z"},
		now, "us-east-1", "service", "AKIDEXAMPLE", "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY")
	const want = "AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20150830/us-east-1/service/aws4_request, " +
		"SignedHeaders=host;x-amz-date, Signature=5fa00fa31553b73ebf1942676e86291e8372ff2a2260956d9b8aae1d763fbf31"
	if got != want {
		t.Fatalf("Sign() =\n%s\nwant\n%s", got, want)
	}
}

// 官方文档「公共请求参数说明（AWS4-HMAC-SHA256）」的请求示例（https://docs.ksyun.com/documents/40308）：
// GET /?Action=ListUsers&Version=2015-11-01，Host iam.api.ksyun.com，X-Amz-Date 20160914T114902Z。文档没有给出
// SecretKey，签名值无从核对；这里核对除签名值以外的部分与文档的格式一致（凭证范围里的地域、服务名，参与签名的头）。
// 密钥标识用自造的占位值，不用文档里的示例值。
func TestSign_DocumentedShape(t *testing.T) {
	t.Parallel()
	now := time.Date(2016, 9, 14, 11, 49, 2, 0, time.UTC)
	query := CanonicalQuery(map[string]string{"Version": "2015-11-01", "Action": "ListUsers"})
	if query != "Action=ListUsers&Version=2015-11-01" {
		t.Fatalf("CanonicalQuery() = %s", query)
	}
	got := Sign(http.MethodGet, "/", query, map[string]string{"host": "iam.api.ksyun.com", "x-amz-date": "20160914T114902Z"},
		now, "cn-beijing-6", "iam", "test-access-key-id", "sk")
	const prefix = "AWS4-HMAC-SHA256 Credential=test-access-key-id/20160914/cn-beijing-6/iam/aws4_request, SignedHeaders=host;x-amz-date, Signature="
	sig, ok := strings.CutPrefix(got, prefix)
	if !ok || len(sig) != 64 {
		t.Fatalf("Sign() = %s", got)
	}
	// 地域、服务名、密钥、查询串任何一个变了，签名都要变。
	for name, other := range map[string]string{
		"region":  Sign(http.MethodGet, "/", query, map[string]string{"host": "iam.api.ksyun.com", "x-amz-date": "20160914T114902Z"}, now, "cn-shanghai-2", "iam", "test-access-key-id", "sk"),
		"service": Sign(http.MethodGet, "/", query, map[string]string{"host": "iam.api.ksyun.com", "x-amz-date": "20160914T114902Z"}, now, "cn-beijing-6", "kec", "test-access-key-id", "sk"),
		"secret":  Sign(http.MethodGet, "/", query, map[string]string{"host": "iam.api.ksyun.com", "x-amz-date": "20160914T114902Z"}, now, "cn-beijing-6", "iam", "test-access-key-id", "sk2"),
		"query":   Sign(http.MethodGet, "/", query+"&Marker=1", map[string]string{"host": "iam.api.ksyun.com", "x-amz-date": "20160914T114902Z"}, now, "cn-beijing-6", "iam", "test-access-key-id", "sk"),
	} {
		if strings.HasSuffix(other, sig) {
			t.Errorf("changing the %s must change the signature", name)
		}
	}
}

// 规范查询串的编码（RFC 3986）与排序，用官方文档「签名过程示例」（https://docs.ksyun.com/documents/40299）的
// 请求参数核对：那是金山云简化签名的示例，规范查询串的构造规则与 AWS 签名相同。密钥换成了自造的占位值
// （文档里的示例密钥与真实密钥同形，会被密钥扫描拦下，不放进仓库），签名值是对占位密钥算出来的。
func TestCanonicalQuery_OfficialExample(t *testing.T) {
	t.Parallel()
	got := CanonicalQuery(map[string]string{
		"Accesskey": "test-access-key-id", "Service": "iam", "Action": "CreateUser", "Version": "2015-11-01",
		"Timestamp": "2021-08-12T02:47:36Z", "SignatureVersion": "1.0", "SignatureMethod": "HMAC-SHA256",
		"UserName": "Ttest", "RealName": "周四测试", "Email": "zsce@kkingsoft.com", "Remark": "~ce shi*%#|+",
	})
	const want = "Accesskey=test-access-key-id&Action=CreateUser&Email=zsce%40kkingsoft.com&" +
		"RealName=%E5%91%A8%E5%9B%9B%E6%B5%8B%E8%AF%95&Remark=~ce%20shi%2A%25%23%7C%2B&Service=iam&" +
		"SignatureMethod=HMAC-SHA256&SignatureVersion=1.0&Timestamp=2021-08-12T02%3A47%3A36Z&UserName=Ttest&Version=2015-11-01"
	if got != want {
		t.Fatalf("CanonicalQuery() =\n%s\nwant\n%s", got, want)
	}
	mac := hmac.New(sha256.New, []byte("test-secret-access-key"))
	mac.Write([]byte(got))
	if sig := hex.EncodeToString(mac.Sum(nil)); sig != "d87635c89a13eaf31e45a8cbb2d8d60ba8552f7e454a4d50ec7ee582f0c6a85d" {
		t.Fatalf("signature over the canonical query = %s", sig)
	}
	if CanonicalQuery(nil) != "" {
		t.Error("CanonicalQuery(nil) must be empty")
	}
}

// 缺省接入地址只按产品拼（各地域共用，地域在签名里）；配置了 endpoint 就都发到它。
func TestEndpointFor(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		endpoint string
		product  product
		want     string
	}{
		{"", kec, "https://kec.api.ksyun.com"},
		{"", ebs, "https://ebs.api.ksyun.com"},
		{"", vpc, "https://vpc.api.ksyun.com"},
		{"", eip, "https://eip.api.ksyun.com"},
		{"", krds, "https://krds.api.ksyun.com"},
		{"", iam, "https://iam.api.ksyun.com"},
		{"https://ksc.internal.example", kec, "https://ksc.internal.example"},
		{"https://ksc.internal.example/", eip, "https://ksc.internal.example"},
		{"http://10.0.0.1:8080/openapi", krds, "http://10.0.0.1:8080/openapi"},
	} {
		cfg := &cmdbcontract.CloudConfig{Regions: []string{"cn-beijing-6"}, Endpoint: tc.endpoint}
		if got := endpointFor(cfg, tc.product); got != tc.want {
			t.Errorf("endpointFor(%q, %s) = %s, want %s", tc.endpoint, tc.product.service, got, tc.want)
		}
	}
	// 每类资源走哪个产品、哪个版本、哪个动作，用哪种分页。
	for name, got := range map[string]string{
		"host":   describe(hostListing),
		"db":     describe(databaseListing),
		"disk":   describe(diskListing),
		"vpc":    describe(vpcListing),
		"subnet": describe(subnetListing),
		"eip":    describe(eipListing),
		"sg":     describe(securityGroupListing),
	} {
		want := map[string]string{
			"host":   "kec/2016-03-04/DescribeInstances/MaxResults/Marker",
			"db":     "krds/2016-07-01/DescribeDBInstances/MaxRecords/Marker",
			"disk":   "ebs/2016-03-04/DescribeVolumes/MaxResults/Marker",
			"vpc":    "vpc/2016-03-04/DescribeVpcs/MaxResults/NextToken",
			"subnet": "vpc/2016-03-04/DescribeSubnets/MaxResults/NextToken",
			"eip":    "eip/2016-03-04/DescribeAddresses/MaxResults/NextToken",
			"sg":     "vpc/2016-03-04/DescribeSecurityGroups/MaxResults/NextToken",
		}[name]
		if got != want {
			t.Errorf("%s listing = %s, want %s", name, got, want)
		}
	}
}

func describe[T any](l listing[T]) string {
	paging := "Marker"
	if l.byToken {
		paging = "NextToken"
	}
	return l.product.service + "/" + l.product.version + "/" + l.action + "/" + l.sizeParam + "/" + paging
}

// 配置了 endpoint：所有产品、所有地域的请求都发到它（路径前缀保留并参与签名），不去拼官方地址；
// 地域与服务名仍然在签名的凭证范围里。
func TestDiscover_CustomEndpoint(t *testing.T) {
	t.Parallel()
	f := &fakeCloud{secret: "sk", prefix: "/openapi", pages: map[string][]string{
		"DescribeInstances":   {`{"InstanceCount":1,"InstancesSet":[{"InstanceId":"i-1"}]}`},
		"DescribeDBInstances": {`{"Data":{"Instances":[{"DBInstanceIdentifier":"db-1","Engine":"mysql"}],"TotalCount":1}}`},
		"DescribeAddresses":   {`{"AddressesSet":[{"AllocationId":"eip-1","PublicIp":"120.92.0.1"}]}`},
	}}
	srv := httptest.NewServer(f)
	defer srv.Close()
	c := New(2*time.Second, netguard.Policy{})
	sink := &scopeSink{}
	src := &biz.Source{Provider: cmdbcontract.ProviderKsyun, Config: []byte(fmt.Sprintf(
		`{"regions":["cn-beijing-6","cn-shanghai-2"],"resources":["cloud_host","cloud_database","cloud_eip"],"access_key_id":"ak","endpoint":%q}`, srv.URL+"/openapi/"))}
	if err := c.Discover(context.Background(), src, "sk", sink); err != nil {
		t.Fatalf("Discover() error = %v", err)
	}
	host := strings.TrimPrefix(srv.URL, "http://")
	want := []string{
		"cn-beijing-6/kec/DescribeInstances|Marker=0|MaxResults=100", "cn-beijing-6/krds/DescribeDBInstances|Marker=0|MaxRecords=100",
		"cn-beijing-6/eip/DescribeAddresses||MaxResults=100",
		"cn-shanghai-2/kec/DescribeInstances|Marker=0|MaxResults=100", "cn-shanghai-2/krds/DescribeDBInstances|Marker=0|MaxRecords=100",
		"cn-shanghai-2/eip/DescribeAddresses||MaxResults=100",
	}
	if !slices.Equal(f.calls, want) {
		t.Fatalf("calls = %v, want %v", f.calls, want)
	}
	for _, h := range f.hosts {
		if h != host {
			t.Fatalf("request went to %s, want %s", h, host)
		}
	}
	// 项目列表也发到自定义 endpoint，整次采集只查一遍（签名用第一个地域）。
	if !slices.Equal(f.iamCalls, []string{"cn-beijing-6@" + host}) {
		t.Fatalf("project list calls = %v", f.iamCalls)
	}
	if len(sink.items) != 6 || sink.items[0].Attrs["region"] != "cn-beijing-6" || sink.items[5].Attrs["region"] != "cn-shanghai-2" {
		t.Fatalf("items = %+v", sink.items)
	}
	// 密钥不对：服务端验签失败，整次失败。
	if err := c.Discover(context.Background(), src, "wrong", &memSink{}); err == nil || !strings.Contains(err.Error(), "SignatureDoesNotMatch") {
		t.Fatalf("wrong secret: error = %v", err)
	}
}

// 5xx、429（不管响应体是什么样，网关的 HTML 页也算）与流控（409 + LimitExceeded / FlowLimitExceeded）重试后成功。
func TestCall_RetriesServerErrorsAndThrottling(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		status int
		body   string
	}{
		{http.StatusInternalServerError, `{"RequestId":"r","Error":{"Type":"Receiver","Code":"ServiceUnavailable","Message":"Exception x"}}`},
		{http.StatusBadGateway, `<html>bad gateway</html>`},
		{http.StatusTooManyRequests, `<html>too many requests</html>`},
		{http.StatusTooManyRequests, `{"RequestId":"r","Error":{"Code":"Whatever","Message":"slow down"}}`},
		{http.StatusConflict, `{"RequestId":"r","Error":{"Code":"LimitExceeded","Message":"Request was rejected because the request speed of this openAPI is beyond the current flow control limit"}}`},
		{http.StatusConflict, `{"RequestId":"r","Error":{"Code":"FlowLimitExceeded","Message":"flow control"}}`},
	} {
		var hits int
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			hits++
			if hits == 1 {
				http.Error(w, tc.body, tc.status)
				return
			}
			_, _ = w.Write([]byte(`{"Data":{"Instances":[{"DBInstanceIdentifier":"db-1","Engine":"mysql"}],"TotalCount":1}}`))
		}))
		c := New(2*time.Second, netguard.Policy{})
		sink := &memSink{}
		src := &biz.Source{Provider: cmdbcontract.ProviderKsyun, Config: []byte(fmt.Sprintf(`{"regions":["cn-beijing-6"],"resources":["cloud_database"],"access_key_id":"ak","endpoint":%q}`, srv.URL))}
		err := c.Discover(context.Background(), src, "sk", sink)
		srv.Close()
		if err != nil {
			t.Fatalf("status %d: Discover() error = %v", tc.status, err)
		}
		if hits != 2 || len(sink.items) != 1 {
			t.Fatalf("status %d: hits = %d, items = %d", tc.status, hits, len(sink.items))
		}
	}
}

// 次数用尽仍失败则报错（不无限重试）。
func TestCall_GivesUpAfterMaxRetries(t *testing.T) {
	t.Parallel()
	var hits int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits++
		http.Error(w, `{"RequestId":"r","Error":{"Code":"ServiceTimeout","Message":"Internal Service is unavailable because of timeout."}}`, http.StatusInternalServerError)
	}))
	defer srv.Close()
	c := New(2*time.Second, netguard.Policy{})
	src := &biz.Source{Provider: cmdbcontract.ProviderKsyun, Config: []byte(fmt.Sprintf(`{"regions":["cn-beijing-6"],"resources":["cloud_database"],"access_key_id":"ak","endpoint":%q}`, srv.URL))}
	err := c.Discover(context.Background(), src, "sk", &memSink{})
	const want = "region cn-beijing-6: cloud_database: ksyun: ServiceTimeout (Internal Service is unavailable because of timeout.) status 500"
	if err == nil || err.Error() != want {
		t.Fatalf("Discover() error = %v", err)
	}
	if hits != maxRetries {
		t.Fatalf("hits = %d, want %d", hits, maxRetries)
	}
}

// 鉴权 / 权限 / 参数类的 4xx 不重试（重试也不会好，还会拖长失败的时间）；错误里带错误码、说明与状态码，
// 网关层返回的非 JSON 失败只报状态码。409 只有流控才重试。
func TestCall_DoesNotRetryClientErrors(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		status int
		body   string
		want   string
	}{
		{
			http.StatusForbidden, `{"RequestId":"r","Error":{"Type":"Sender","Code":"InvalidAuthenticationCode","Message":"Request was rejected because of lack of policy."}}`,
			"region cn-beijing-6: cloud_database: ksyun: InvalidAuthenticationCode (Request was rejected because of lack of policy.) status 403",
		},
		{
			http.StatusBadRequest, `{"RequestId":"r","Error":{"Code":"SignatureNotMatch","Message":"The Signature is not matched"}}`,
			"region cn-beijing-6: cloud_database: ksyun: SignatureNotMatch (The Signature is not matched) status 400",
		},
		{
			http.StatusConflict, `{"RequestId":"r","Error":{"Code":"ResourceConflict","Message":"conflict"}}`,
			"region cn-beijing-6: cloud_database: ksyun: ResourceConflict (conflict) status 409",
		},
		{http.StatusNotFound, `<html>not found</html>`, "region cn-beijing-6: cloud_database: ksyun: status 404"},
	} {
		var hits int
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			hits++
			http.Error(w, tc.body, tc.status)
		}))
		c := New(2*time.Second, netguard.Policy{})
		src := &biz.Source{Provider: cmdbcontract.ProviderKsyun, Config: []byte(fmt.Sprintf(`{"regions":["cn-beijing-6"],"resources":["cloud_database"],"access_key_id":"ak","endpoint":%q}`, srv.URL))}
		err := c.Discover(context.Background(), src, "top-secret", &memSink{})
		srv.Close()
		if err == nil || err.Error() != tc.want {
			t.Errorf("status %d: error = %v, want %s", tc.status, err, tc.want)
		}
		if hits != 1 {
			t.Errorf("status %d: hits = %d, want 1", tc.status, hits)
		}
	}
}

// 请求失败（连接被拒 / DNS / 超时）时，错误信息里不得带凭据：它会落进任务 / 运行记录并随失败通知外发。
// 签名在请求头里，URL 里本来就没有；主机保留（排障要用），错误链不变。
func TestCollector_RequestErrorCarriesNoCredential(t *testing.T) {
	t.Parallel()
	// 起一个立刻关掉的服务：端口确定无人监听，请求必然在连接阶段失败。
	srv := httptest.NewServer(http.NotFoundHandler())
	endpoint := srv.URL
	srv.Close()

	c := New(time.Second, netguard.Policy{})
	src := &biz.Source{Provider: cmdbcontract.ProviderKsyun, Config: []byte(fmt.Sprintf(`{"regions":["cn-beijing-6"],"resources":["cloud_database"],"access_key_id":"AKLTEXAMPLE","endpoint":%q}`, endpoint))}
	err := c.Discover(context.Background(), src, "top-secret", &memSink{})
	if err == nil {
		t.Fatal("request to a closed port must fail")
	}
	msg := err.Error()
	for _, leaked := range []string{"AKLTEXAMPLE", "top-secret", "AWS4-HMAC-SHA256", "Authorization", "Signature"} {
		if strings.Contains(msg, leaked) {
			t.Errorf("error must not carry %q: %s", leaked, msg)
		}
	}
	if !strings.HasPrefix(msg, "region cn-beijing-6: cloud_database: ksyun: request failed") || !strings.Contains(msg, strings.TrimPrefix(endpoint, "http://")) {
		t.Errorf("error should name the scope and keep the host: %s", msg)
	}
	var ue *url.Error
	if !errors.As(err, &ue) {
		t.Fatalf("error chain must keep *url.Error, got %T: %v", err, err)
	}
}

// 配置不合法（没有地域）直接报错，不发请求。
func TestDiscover_InvalidConfig(t *testing.T) {
	t.Parallel()
	c := New(time.Second, netguard.Policy{})
	src := &biz.Source{Provider: cmdbcontract.ProviderKsyun, Config: []byte(`{"access_key_id":"ak"}`)}
	if err := c.Discover(context.Background(), src, "sk", &memSink{}); !errors.Is(err, cmdbcontract.ErrConfigInvalid) {
		t.Fatalf("Discover() error = %v", err)
	}
	if c.Provider() != "ksyun" {
		t.Fatalf("Provider() = %s", c.Provider())
	}
}
