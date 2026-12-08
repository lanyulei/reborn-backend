package baidu

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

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

// 官方文档「生成认证字符串」的完整示例（https://cloud.baidu.com/doc/Reference/s/njwvz1yfu）：
// PUT /v1/test/myfolder/readme.txt?partNumber=9&uploadId=…，AK 32 个 a、SK 32 个 b，2015-04-27T08:23:49Z。
// 文档里 signedHeaders 留空（用缺省集合），签名值与列出头名时相同——签名只覆盖规范请求。
func TestSign_OfficialExample(t *testing.T) {
	t.Parallel()
	ak, sk := strings.Repeat("a", 32), strings.Repeat("b", 32)
	prefix := "bce-auth-v1/" + ak + "/2015-04-27T08:23:49Z/1800"
	if got := hmacSHA256Hex(sk, prefix); got != "1d5ce5f464064cbee060330d973218821825ac6952368a482a592e6615aef479" {
		t.Fatalf("signing key = %s", got)
	}
	got := Sign(ak, sk, http.MethodPut, "/v1/test/myfolder/readme.txt",
		map[string]string{"partNumber": "9", "uploadId": "a44cc9bab11cbd156984767aad637851"},
		map[string]string{
			"Host": "bj.bcebos.com", "Content-Type": "text/plain", "Content-Length": "8",
			"Content-Md5": "NFzcPqhviddjRNnSOGo4rw==", "x-bce-date": "2015-04-27T08:23:49Z",
		},
		time.Date(2015, 4, 27, 16, 23, 49, 0, time.FixedZone("CST", 8*3600)))
	want := prefix + "/content-length;content-md5;content-type;host;x-bce-date/d74a04362e6a848f5b39b15421cb449427f419c95a480fd6b8cf9fc783e2999e"
	if got != want {
		t.Fatalf("Sign() = %s\nwant    %s", got, want)
	}
}

// 规范编码：非保留字符原样，其余按字节编码成大写 %XX；路径里的 / 不编码。查询串按编码后的整项排序，
// authorization 参数不参与，值为空写成 key=。
func TestCanonicalEncoding(t *testing.T) {
	t.Parallel()
	if got := uriEncode("a b*c~d/e:=中", true); got != "a%20b%2Ac~d%2Fe%3A%3D%E4%B8%AD" {
		t.Errorf("uriEncode(slash encoded) = %q", got)
	}
	if got := uriEncode("v1/my folder/a+b", false); got != "v1/my%20folder/a%2Bb" {
		t.Errorf("uriEncode(path) = %q", got)
	}
	got := CanonicalQuery(map[string]string{"maxKeys": "1000", "marker": "a/b c", "Authorization": "x", "empty": ""})
	if got != "empty=&marker=a%2Fb%20c&maxKeys=1000" {
		t.Errorf("CanonicalQuery() = %q", got)
	}
	if CanonicalQuery(nil) != "" {
		t.Error("CanonicalQuery(nil) must be empty")
	}
	// 空路径按 / 签名；值为空的头不参与签名。
	a := Sign("ak", "sk", http.MethodGet, "", nil, map[string]string{"host": "h", "x-bce-date": " "}, time.Unix(0, 0))
	b := Sign("ak", "sk", http.MethodGet, "/", nil, map[string]string{"host": "h"}, time.Unix(0, 0))
	if a != b || !strings.Contains(a, "/1800/host/") {
		t.Errorf("Sign(empty path) = %s, Sign(/) = %s", a, b)
	}
}

// 缺省接入地址按产品与地域拼：云主机、云硬盘、安全组、专有网络、子网都在 bcc 上，弹性公网 IP、云数据库各有自己的；
// 配置了 endpoint 就都发到它。
func TestEndpointFor(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		endpoint string
		product  product
		region   string
		want     string
	}{
		{"", bcc, "bj", "https://bcc.bj.baidubce.com"},
		{"", bcc, "hkg", "https://bcc.hkg.baidubce.com"},
		{"", eip, "gz", "https://eip.gz.baidubce.com"},
		{"", rds, "su", "https://rds.su.baidubce.com"},
		{"https://bce.internal.example", bcc, "bj", "https://bce.internal.example"},
		{"https://bce.internal.example/", eip, "gz", "https://bce.internal.example"},
		{"http://10.0.0.1:8080/bce", rds, "su", "http://10.0.0.1:8080/bce"},
	} {
		cfg := &cmdbcontract.CloudConfig{Regions: []string{tc.region}, Endpoint: tc.endpoint}
		if got := endpointFor(cfg, tc.product, tc.region); got != tc.want {
			t.Errorf("endpointFor(%q, %s, %s) = %s, want %s", tc.endpoint, tc.product.host, tc.region, got, tc.want)
		}
	}
	// 每类资源走哪个产品、哪个路径（含 API 版本）。
	for name, got := range map[string]string{
		"host":   hostListing.product.host + hostListing.path,
		"db":     databaseListing.product.host + databaseListing.path,
		"disk":   diskListing.product.host + diskListing.path,
		"vpc":    vpcListing.product.host + vpcListing.path,
		"subnet": subnetListing.product.host + subnetListing.path,
		"eip":    eipListing.product.host + eipListing.path,
		"sg":     securityGroupListing.product.host + securityGroupListing.path,
	} {
		want := map[string]string{
			"host": "bcc/v2/instance", "db": "rds/v1/instance", "disk": "bcc/v2/volume", "vpc": "bcc/v1/vpc",
			"subnet": "bcc/v1/subnet", "eip": "eip/v1/eip", "sg": "bcc/v2/securityGroup",
		}[name]
		if got != want {
			t.Errorf("%s listing = %s, want %s", name, got, want)
		}
	}
}

// 配置了 endpoint：所有产品的请求都发到它（路径前缀保留并参与签名），不去拼官方地址。
func TestDiscover_CustomEndpoint(t *testing.T) {
	t.Parallel()
	f := &fakeCloud{secret: "sk", prefix: "/bce", pages: map[string][]string{
		"/v2/instance": {`{"isTruncated":false,"instances":[{"id":"i-1"}]}`},
		"/v1/instance": {`{"isTruncated":false,"instances":[{"instanceId":"rds-1","engine":"MySQL"}]}`},
		"/v1/eip":      {`{"isTruncated":false,"eipList":[{"eipId":"ip-1","eip":"180.76.0.1"}]}`},
	}}
	srv := httptest.NewServer(f)
	defer srv.Close()
	host := strings.TrimPrefix(srv.URL, "http://")
	c := New(2*time.Second, netguard.Policy{})
	sink := &scopeSink{}
	src := &biz.Source{Provider: cmdbcontract.ProviderBaidu, Config: []byte(fmt.Sprintf(
		`{"regions":["bj"],"resources":["cloud_host","cloud_database","cloud_eip"],"access_key_id":"ak","endpoint":%q}`, srv.URL+"/bce/"))}
	if err := c.Discover(context.Background(), src, "sk", sink); err != nil {
		t.Fatalf("Discover() error = %v", err)
	}
	want := []string{host + "/v2/instance||100", host + "/v1/instance||100", host + "/v1/eip||100"}
	if !slices.Equal(f.calls, want) {
		t.Fatalf("calls = %v, want %v", f.calls, want)
	}
	if len(sink.items) != 3 || sink.items[0].Attrs["region"] != "bj" {
		t.Fatalf("items = %+v", sink.items)
	}
	// 密钥不对：服务端验签失败，整次失败。
	if err := c.Discover(context.Background(), src, "wrong", &memSink{}); err == nil || !strings.Contains(err.Error(), "SignatureDoesNotMatch") {
		t.Fatalf("wrong secret: error = %v", err)
	}
}

// 5xx / 429 不看响应体长什么样都重试（网关的 HTML 页也算），重试后成功；每次重试重新签名。
func TestCall_RetriesServerErrorsAndThrottling(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		status int
		body   string
	}{
		{http.StatusInternalServerError, `{"requestId":"r","code":"ServiceInternalError","message":"Internal service occurs error."}`},
		{http.StatusTooManyRequests, `<html><body>Too Many Requests</body></html>`},
		{http.StatusBadGateway, `<html><body>Bad Gateway</body></html>`},
		{http.StatusServiceUnavailable, ``},
	} {
		var hits int
		var auths []string
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			hits++
			auths = append(auths, r.Header.Get("Authorization"))
			if hits == 1 {
				http.Error(w, tc.body, tc.status)
				return
			}
			_, _ = w.Write([]byte(`{"isTruncated":false,"instances":[{"id":"i-1"}]}`))
		}))
		c := New(2*time.Second, netguard.Policy{})
		// 时钟每次调用前进一秒：两次尝试的签名应当不同（各自重新取时间、重新签名）。
		tick := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
		c.now = func() time.Time { tick = tick.Add(time.Second); return tick }
		sink := &memSink{}
		src := &biz.Source{Provider: cmdbcontract.ProviderBaidu, Config: []byte(fmt.Sprintf(`{"regions":["bj"],"access_key_id":"ak","endpoint":%q}`, srv.URL))}
		err := c.Discover(context.Background(), src, "sk", sink)
		srv.Close()
		if err != nil {
			t.Errorf("status %d: Discover() error = %v", tc.status, err)
			continue
		}
		if hits != 2 || len(sink.items) != 1 || auths[0] == auths[1] {
			t.Errorf("status %d: hits = %d, items = %d, auths = %v", tc.status, hits, len(sink.items), auths)
		}
	}
}

// 一直 5xx：试满 3 次后报错，不当成空列表。
func TestCall_GivesUpAfterMaxRetries(t *testing.T) {
	t.Parallel()
	var hits int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits++
		http.Error(w, `<html>bad gateway</html>`, http.StatusBadGateway)
	}))
	defer srv.Close()
	c := New(2*time.Second, netguard.Policy{})
	sink := &memSink{}
	src := &biz.Source{Provider: cmdbcontract.ProviderBaidu, Config: []byte(fmt.Sprintf(`{"regions":["bj"],"access_key_id":"ak","endpoint":%q}`, srv.URL))}
	err := c.Discover(context.Background(), src, "sk", sink)
	if err == nil || err.Error() != "region bj: cloud_host: baidu: status 502" || hits != maxRetries || len(sink.items) != 0 {
		t.Fatalf("Discover() error = %v, hits = %d", err, hits)
	}
}

// 超出上限的响应体明确报错、不重试，不拿截断的内容去解码（截断的 JSON 可能恰好解得出一部分）。
func TestCall_ResponseTooLarge(t *testing.T) {
	t.Parallel()
	var hits int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits++
		_, _ = w.Write([]byte(`{"isTruncated":false,"instances":[{"id":"i-1"}],"pad":"`))
		_, _ = w.Write(bytes.Repeat([]byte("x"), maxBody))
		_, _ = w.Write([]byte(`"}`))
	}))
	defer srv.Close()
	c := New(10*time.Second, netguard.Policy{})
	sink := &memSink{}
	src := &biz.Source{Provider: cmdbcontract.ProviderBaidu, Config: []byte(fmt.Sprintf(`{"regions":["bj"],"access_key_id":"ak","endpoint":%q}`, srv.URL))}
	err := c.Discover(context.Background(), src, "sk", sink)
	if err == nil || !strings.Contains(err.Error(), "region bj: cloud_host: baidu: response too large") || hits != 1 || len(sink.items) != 0 {
		t.Fatalf("Discover() error = %v, hits = %d, items = %d", err, hits, len(sink.items))
	}
}

// 服务端给的错误码、说明、marker 放进错误信息前截短：错误会落进运行记录并随通知外发。
func TestErrorsClipServerText(t *testing.T) {
	t.Parallel()
	long := strings.Repeat("中", 5000)
	for _, body := range []string{
		`{"code":"` + long + `","message":"` + long + `"}`,
		`{"isTruncated":true,"nextMarker":"` + long + `","instances":[{"id":"i-1"}]}`,
	} {
		for _, status := range []int{http.StatusOK, http.StatusForbidden} {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(status)
				_, _ = w.Write([]byte(body))
			}))
			c := New(2*time.Second, netguard.Policy{})
			src := &biz.Source{Provider: cmdbcontract.ProviderBaidu, Config: []byte(fmt.Sprintf(`{"regions":["bj"],"access_key_id":"ak","endpoint":%q}`, srv.URL))}
			err := c.Discover(context.Background(), src, "sk", &memSink{})
			srv.Close()
			if err == nil || len(err.Error()) > 700 || !utf8.ValidString(err.Error()) {
				t.Errorf("status %d: error = %v", status, err)
			}
		}
	}
	if clip("short") != "short" || len(clip(strings.Repeat("a", 300))) != maxErrText+3 {
		t.Error("clip() must keep short text and cut long text")
	}
}

// 鉴权 / 权限类的 4xx 不重试（重试也不会好，还会拖长失败的时间）；错误里带错误码、说明与状态码，
// 网关层返回的非 JSON 失败只报状态码。
func TestCall_DoesNotRetryClientErrors(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		status int
		body   string
		want   string
	}{
		{http.StatusForbidden, `{"requestId":"r","code":"AccessDenied","message":"Access denied."}`, "region bj: cloud_host: baidu: AccessDenied (Access denied.) status 403"},
		{http.StatusBadRequest, `{"code":"SignatureDoesNotMatch","message":"bad signature"}`, "region bj: cloud_host: baidu: SignatureDoesNotMatch (bad signature) status 400"},
		{http.StatusNotFound, `<html>not found</html>`, "region bj: cloud_host: baidu: status 404"},
	} {
		var hits int
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			hits++
			http.Error(w, tc.body, tc.status)
		}))
		c := New(2*time.Second, netguard.Policy{})
		src := &biz.Source{Provider: cmdbcontract.ProviderBaidu, Config: []byte(fmt.Sprintf(`{"regions":["bj"],"access_key_id":"ak","endpoint":%q}`, srv.URL))}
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
	src := &biz.Source{Provider: cmdbcontract.ProviderBaidu, Config: []byte(fmt.Sprintf(`{"regions":["bj"],"access_key_id":"AKIDEXAMPLE","endpoint":%q}`, endpoint))}
	err := c.Discover(context.Background(), src, "top-secret", &memSink{})
	if err == nil {
		t.Fatal("request to a closed port must fail")
	}
	msg := err.Error()
	for _, leaked := range []string{"AKIDEXAMPLE", "top-secret", "bce-auth-v1", "Authorization"} {
		if strings.Contains(msg, leaked) {
			t.Errorf("error must not carry %q: %s", leaked, msg)
		}
	}
	if !strings.HasPrefix(msg, "region bj: cloud_host: baidu: request failed") || !strings.Contains(msg, strings.TrimPrefix(endpoint, "http://")) {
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
	src := &biz.Source{Provider: cmdbcontract.ProviderBaidu, Config: []byte(`{"access_key_id":"ak"}`)}
	if err := c.Discover(context.Background(), src, "sk", &memSink{}); !errors.Is(err, cmdbcontract.ErrConfigInvalid) {
		t.Fatalf("Discover() error = %v", err)
	}
	if c.Provider() != "baidu" {
		t.Fatalf("Provider() = %s", c.Provider())
	}
}
