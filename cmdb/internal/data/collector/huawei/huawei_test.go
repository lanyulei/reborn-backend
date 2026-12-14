package huawei

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lanyulei/reborn/backend/kit/cloudsign"

	"github.com/lanyulei/reborn/backend/cmdb/internal/biz"
	"github.com/lanyulei/reborn/backend/kit/cmdbcontract"
	"github.com/lanyulei/reborn/backend/kit/netguard"
)

type memSink struct{ items []*biz.Resource }

func (s *memSink) Put(_ context.Context, r *biz.Resource) error {
	s.items = append(s.items, r)
	return nil
}

// 官方 SDK 自带的签名用例（core/auth/signer/signer_test.go：AccessKey / SecretKey，
// https://example.huaweicloud.com/path）：已知输入 → 已知签名。名字带下划线的头不参与签名。
func TestSign_SDKVectors(t *testing.T) {
	t.Parallel()
	headers := map[string]string{"X-Sdk-Date": "20060102T150405Z", "TEST_UNDERSCORE": "TEST_VALUE"}
	got := Sign(http.MethodGet, "/path", url.Values{"limit": {"1"}}, headers, nil, "AccessKey", "SecretKey")
	want := "SDK-HMAC-SHA256 Access=AccessKey, SignedHeaders=x-sdk-date, Signature=5a2ce64c865e0e6046321c6f3d5a77ba8413eeaf355c3166c03d58d02ac79624"
	if got != want {
		t.Fatalf("GET vector:\n got %s\nwant %s", got, want)
	}
	// 带请求体的用例：Content-Type 不参与签名，请求体的哈希参与（SDK 序列化出的请求体以换行结尾）。
	headers["Content-Type"] = "application/json"
	got = Sign(http.MethodPost, "/path", url.Values{"key": {"value"}}, headers, []byte(`{"Name":"test","Id":1}`+"\n"), "AccessKey", "SecretKey")
	want = "SDK-HMAC-SHA256 Access=AccessKey, SignedHeaders=x-sdk-date, Signature=cecc2af119b18ab70b4d094c0750f3b42c02f254903179a0fc2cc72fc9db4f59"
	if got != want {
		t.Fatalf("POST vector:\n got %s\nwant %s", got, want)
	}
}

// 规范查询串：官方 SDK 的用例（TestSigner_canonicalQueryString）。
func TestCanonicalQuery(t *testing.T) {
	t.Parallel()
	got := cloudsign.HuaweiCanonicalQuery(url.Values{
		"limit": {"1"}, "enable": {"true"}, "test": {"一 (&=?!#%.*)"}, "path": {"/tmp/123"}, "multi": {"3", "1", "2"},
	})
	want := "enable=true&limit=1&multi=1&multi=2&multi=3&path=%2Ftmp%2F123&test=%E4%B8%80%20%28%26%3D%3F%21%23%25.%2A%29"
	if got != want {
		t.Fatalf("canonicalQuery = %s\nwant %s", got, want)
	}
	if got := cloudsign.HuaweiCanonicalURI("/v1/p 1/cloudservers/detail"); got != "/v1/p%201/cloudservers/detail/" {
		t.Fatalf("canonicalURI = %s", got)
	}
	if got := cloudsign.HuaweiCanonicalURI("/v3/projects/"); got != "/v3/projects/" {
		t.Fatalf("canonicalURI = %s", got)
	}
}

func TestSign_Inputs(t *testing.T) {
	t.Parallel()
	headers := map[string]string{"X-Sdk-Date": "20260101T000000Z", "X-Project-Id": "p1"}
	base := Sign("GET", "/v1/p1/vpcs", url.Values{"limit": {"100"}}, headers, nil, "ak", "sk")
	if !strings.Contains(base, "SignedHeaders=x-project-id;x-sdk-date,") {
		t.Fatalf("signed headers: %s", base)
	}
	for name, other := range map[string]string{
		"secret": Sign("GET", "/v1/p1/vpcs", url.Values{"limit": {"100"}}, headers, nil, "ak", "other"),
		"path":   Sign("GET", "/v1/p2/vpcs", url.Values{"limit": {"100"}}, headers, nil, "ak", "sk"),
		"query":  Sign("GET", "/v1/p1/vpcs", url.Values{"limit": {"50"}}, headers, nil, "ak", "sk"),
		"header": Sign("GET", "/v1/p1/vpcs", url.Values{"limit": {"100"}}, map[string]string{"X-Sdk-Date": "20260101T000000Z", "X-Project-Id": "p2"}, nil, "ak", "sk"),
	} {
		if other == base {
			t.Errorf("%s must influence the signature", name)
		}
	}
}

// verify 服务端验签：按 Authorization 里列出的签名头，用同一个 Sign 重算。
func verify(r *http.Request, accessKey, secret string) bool {
	auth := r.Header.Get("Authorization")
	i, j := strings.Index(auth, "SignedHeaders="), strings.Index(auth, ", Signature=")
	if i < 0 || j < i {
		return false
	}
	headers := map[string]string{}
	for _, name := range strings.Split(auth[i+len("SignedHeaders="):j], ";") {
		headers[name] = r.Header.Get(name)
	}
	if headers["x-sdk-date"] == "" {
		return false
	}
	return Sign(r.Method, r.URL.Path, r.URL.Query(), headers, nil, accessKey, secret) == auth
}

// 错误响应的几种写法都能取出错误码与说明；都不是时给出响应体开头。
func TestParseError(t *testing.T) {
	t.Parallel()
	for body, want := range map[string]string{
		`{"error_code":"APIG.0301","error_msg":"Incorrect IAM authentication information"}`:                            "APIG.0301|Incorrect IAM authentication information",
		`{"code":"VPC.0101","message":"bad marker"}`:                                                                   "VPC.0101|bad marker",
		`{"error":{"code":"Ecs.0000","message":"denied"}}`:                                                             "Ecs.0000|denied",
		`{"error":{"code":401,"message":"The request you have made requires authentication.","title":"Unauthorized"}}`: "401|The request you have made requires authentication.",
		`<html>bad gateway</html>`:                                                                                     "Error|<html>bad gateway</html>",
		`{"unexpected":true}`:                                                                                          `Error|{"unexpected":true}`,
	} {
		code, msg := parseError([]byte(body), 0)
		if got := code + "|" + msg; got != want {
			t.Errorf("parseError(%s) = %s, want %s", body, got, want)
		}
	}
	if _, msg := parseError([]byte(strings.Repeat("x", 1000)), 0); len(msg) != 200 {
		t.Errorf("long body must be truncated, got %d", len(msg))
	}
}

// 接入地址：配置了 endpoint 都发到它（含 IAM）；否则按产品与地域拼，IAM 只有一部分地域有自己的地址。
func TestEndpointFor(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		endpoint string
		product  product
		region   string
		want     string
	}{
		{"", ecs, "cn-north-4", "https://ecs.cn-north-4.myhuaweicloud.com"},
		{"", evs, "cn-south-1", "https://evs.cn-south-1.myhuaweicloud.com"},
		{"", rds, "ap-southeast-1", "https://rds.ap-southeast-1.myhuaweicloud.com"},
		{"", rds, "eu-west-101", "https://rds.eu-west-101.myhuaweicloud.eu"},
		{"", ecs, "eu-west-101", "https://ecs.eu-west-101.myhuaweicloud.com"},
		{"", vpc, "cn-east-3", "https://vpc.cn-east-3.myhuaweicloud.com"},
		{"", iam, "cn-north-4", "https://iam.cn-north-4.myhuaweicloud.com"},
		{"", iam, "cn-southwest-3", "https://iam.myhuaweicloud.com"},
		{"https://api.internal.example", ecs, "cn-north-4", "https://api.internal.example"},
		{"https://api.internal.example/", iam, "cn-north-4", "https://api.internal.example"},
		{"https://api.internal.example/hw", rds, "eu-west-101", "https://api.internal.example/hw"},
	} {
		cfg := &cmdbcontract.CloudConfig{Regions: []string{tc.region}, Endpoint: tc.endpoint}
		if got := endpointFor(cfg, tc.product, tc.region); got != tc.want {
			t.Errorf("endpointFor(%q, %s, %s) = %s, want %s", tc.endpoint, tc.product.name, tc.region, got, tc.want)
		}
	}
}

// 5xx / 限流重试后成功；鉴权失败（4xx）不重试。
func TestCollector_Retry(t *testing.T) {
	t.Parallel()
	const secret = "sk"
	var projectCalls, serverCalls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !verify(r, "ak", secret) {
			http.Error(w, `{"error_code":"APIG.0301","error_msg":"Incorrect IAM authentication information: verify aksk signature fail"}`, http.StatusUnauthorized)
			return
		}
		switch r.URL.Path {
		case "/v3/projects":
			// 首次限流：须重试。
			if projectCalls.Add(1) == 1 {
				http.Error(w, `{"error_code":"APIG.0308","error_msg":"throttled"}`, http.StatusTooManyRequests)
				return
			}
			_, _ = w.Write([]byte(`{"projects":[{"id":"p1","name":"cn-north-4"}]}`))
		case "/v1/p1/cloudservers/detail":
			// 首次 5xx：须重试。
			if serverCalls.Add(1) == 1 {
				http.Error(w, `{"error":{"code":"Ecs.0001","message":"internal"}}`, http.StatusInternalServerError)
				return
			}
			// 带 marker 的是确认用的下一页：空。
			if r.URL.Query().Get("marker") != "" {
				_, _ = w.Write([]byte(`{"count":1,"servers":[]}`))
				return
			}
			_, _ = w.Write([]byte(`{"count":1,"servers":[{"id":"s-1","name":"web-1"}]}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	c := New(2*time.Second, netguard.Policy{})
	src := &biz.Source{Provider: cmdbcontract.ProviderHuawei, Config: []byte(fmt.Sprintf(`{"regions":["cn-north-4"],"access_key_id":"ak","endpoint":%q}`, srv.URL))}
	sink := &memSink{}
	if err := c.Discover(context.Background(), src, secret, sink); err != nil {
		t.Fatalf("Discover() error = %v", err)
	}
	if len(sink.items) != 1 || sink.items[0].ExternalID != "s-1" || projectCalls.Load() != 2 || serverCalls.Load() != 3 {
		t.Fatalf("items = %d, project calls = %d, server calls = %d", len(sink.items), projectCalls.Load(), serverCalls.Load())
	}

	// 错误凭据：非重试错误直接返回（只多了一次请求），错误里带上范围与厂商的错误码，不带凭据。
	const wrong = "wrong-secret-value"
	before := projectCalls.Load()
	err := c.Discover(context.Background(), src, wrong, &memSink{})
	if err == nil {
		t.Fatal("wrong secret must fail")
	}
	msg := err.Error()
	if !strings.HasPrefix(msg, "region cn-north-4: cloud_host: ") || !strings.Contains(msg, "APIG.0301") || !strings.Contains(msg, "status 401") {
		t.Errorf("error = %s", msg)
	}
	if strings.Contains(msg, wrong) || strings.Contains(msg, "Signature=") {
		t.Errorf("error must not carry credentials: %s", msg)
	}
	if projectCalls.Load() != before {
		t.Errorf("auth failure must not be retried or reach the handler")
	}
}

// 一直 5xx：重试到上限后失败。
func TestCollector_RetryGivesUp(t *testing.T) {
	t.Parallel()
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		http.Error(w, `bad gateway`, http.StatusBadGateway)
	}))
	defer srv.Close()
	c := New(2*time.Second, netguard.Policy{})
	src := &biz.Source{Provider: cmdbcontract.ProviderHuawei, Config: []byte(fmt.Sprintf(`{"regions":["cn-north-4"],"access_key_id":"ak","endpoint":%q}`, srv.URL))}
	err := c.Discover(context.Background(), src, "sk", &memSink{})
	if err == nil || !strings.Contains(err.Error(), "status 502") || calls.Load() != maxRetries {
		t.Fatalf("error = %v, calls = %d", err, calls.Load())
	}
}

// 请求失败（连接被拒）时错误里保留主机（排障要用），不带凭据。
func TestCollector_RequestErrorCarriesNoCredentials(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(http.NotFoundHandler())
	endpoint := srv.URL
	srv.Close()

	c := New(time.Second, netguard.Policy{})
	src := &biz.Source{Provider: cmdbcontract.ProviderHuawei, Config: []byte(fmt.Sprintf(`{"regions":["cn-north-4"],"access_key_id":"AKIDEXAMPLE","endpoint":%q}`, endpoint))}
	err := c.Discover(context.Background(), src, "very-secret", &memSink{})
	if err == nil {
		t.Fatal("request to a closed port must fail")
	}
	msg := err.Error()
	for _, leaked := range []string{"AKIDEXAMPLE", "very-secret", "Signature", "Authorization"} {
		if strings.Contains(msg, leaked) {
			t.Errorf("error must not carry %q: %s", leaked, msg)
		}
	}
	if !strings.Contains(msg, strings.TrimPrefix(endpoint, "http://")) || !strings.HasPrefix(msg, "region cn-north-4: cloud_host: ") {
		t.Errorf("error should keep the scope and the host: %s", msg)
	}
}

// 配置非法、类型不对的采集源直接报错。
func TestCollector_BadConfig(t *testing.T) {
	t.Parallel()
	c := New(time.Second, netguard.Policy{})
	if c.Provider() != cmdbcontract.ProviderHuawei {
		t.Fatalf("Provider() = %s", c.Provider())
	}
	for _, cfg := range []string{``, `{"access_key_id":"ak"}`, `{"regions":["cn-north-4"]}`, `{"regions":["cn-north-4"],"access_key_id":"ak","resources":["cloud_lb"]}`} {
		src := &biz.Source{Provider: cmdbcontract.ProviderHuawei, Config: []byte(cfg)}
		if err := c.Discover(context.Background(), src, "sk", &memSink{}); err == nil {
			t.Errorf("config %q must be rejected", cfg)
		}
	}
	if !slices.Contains(cmdbcontract.Providers(), c.Provider()) {
		t.Fatal("provider must be a known one")
	}
}

// 429 / 5xx 不看响应体长什么样都重试（网关的 HTML 页也一样），每次重试重新签名。
func TestCollector_RetriesNonJSONThrottle(t *testing.T) {
	t.Parallel()
	var calls atomic.Int32
	var dates []string
	c := New(2*time.Second, netguard.Policy{})
	tick := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	c.now = func() time.Time { tick = tick.Add(time.Second); return tick }
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !verify(r, "ak", "sk") {
			http.Error(w, `{"error_code":"APIG.0301","error_msg":"bad signature"}`, http.StatusUnauthorized)
			return
		}
		switch r.URL.Path {
		case "/v3/projects":
			_, _ = w.Write([]byte(`{"projects":[{"id":"p1"}]}`))
		default:
			dates = append(dates, r.Header.Get("X-Sdk-Date"))
			switch calls.Add(1) {
			case 1:
				http.Error(w, `<html><body>429 Too Many Requests</body></html>`, http.StatusTooManyRequests)
			case 2:
				http.Error(w, `<html><body>503</body></html>`, http.StatusServiceUnavailable)
			case 3:
				_, _ = w.Write([]byte(`{"count":1,"servers":[{"id":"s-1"}]}`))
			default:
				_, _ = w.Write([]byte(`{"count":1,"servers":[]}`))
			}
		}
	}))
	defer srv.Close()
	src := &biz.Source{Provider: cmdbcontract.ProviderHuawei, Config: []byte(fmt.Sprintf(`{"regions":["cn-north-4"],"access_key_id":"ak","endpoint":%q}`, srv.URL))}
	sink := &memSink{}
	if err := c.Discover(context.Background(), src, "sk", sink); err != nil {
		t.Fatalf("Discover() error = %v", err)
	}
	if len(sink.items) != 1 || calls.Load() != 4 {
		t.Fatalf("items = %d, calls = %d", len(sink.items), calls.Load())
	}
	if len(dates) != 4 || dates[0] == dates[1] || dates[1] == dates[2] {
		t.Fatalf("each attempt must carry a fresh timestamp: %v", dates)
	}
}

// 超出上限的响应单独报出来（不重试）：截断后再解码的话与「格式错误」分不清。
func TestCollector_ResponseTooLarge(t *testing.T) {
	t.Parallel()
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v3/projects" {
			_, _ = w.Write([]byte(`{"projects":[{"id":"p1"}]}`))
			return
		}
		calls.Add(1)
		_, _ = w.Write([]byte(`{"security_groups":[{"id":"sg-1","description":"`))
		_, _ = w.Write([]byte(strings.Repeat("x", maxBody)))
		_, _ = w.Write([]byte(`"}]}`))
	}))
	defer srv.Close()
	c := New(5*time.Second, netguard.Policy{})
	src := &biz.Source{Provider: cmdbcontract.ProviderHuawei, Config: []byte(fmt.Sprintf(`{"regions":["cn-north-4"],"resources":["cloud_security_group"],"access_key_id":"ak","endpoint":%q}`, srv.URL))}
	sink := &memSink{}
	err := c.Discover(context.Background(), src, "sk", sink)
	if err == nil || !strings.Contains(err.Error(), "region cn-north-4: cloud_security_group: huawei: response too large") || calls.Load() != 1 || len(sink.items) != 0 {
		t.Fatalf("error = %v, calls = %d, items = %d", err, calls.Load(), len(sink.items))
	}
}

// IAM 返回的项目 ID 会拼进路径与请求头：不合格式的拒绝，该地域失败，不发后续请求。
func TestCollector_MalformedProjectID(t *testing.T) {
	t.Parallel()
	for _, id := range []string{"", "p1/../../v3/other", "p1?x=1", "p 1", strings.Repeat("a", 65), "p1\r\nX-Evil: 1"} {
		var calls atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			calls.Add(1)
			_ = json.NewEncoder(w).Encode(map[string]any{"projects": []map[string]any{{"id": id, "name": "cn-north-4"}}})
		}))
		c := New(2*time.Second, netguard.Policy{})
		src := &biz.Source{Provider: cmdbcontract.ProviderHuawei, Config: []byte(fmt.Sprintf(`{"regions":["cn-north-4"],"access_key_id":"ak","endpoint":%q}`, srv.URL))}
		err := c.Discover(context.Background(), src, "sk", &memSink{})
		srv.Close()
		if err == nil || !strings.Contains(err.Error(), "region cn-north-4: cloud_host: huawei: project of region") || calls.Load() != 1 {
			t.Errorf("id %q: error = %v, calls = %d", id, err, calls.Load())
		}
	}
	// 同名项目不止一个：不替用户挑。
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"projects":[{"id":"p1"},{"id":"p2"}]}`))
	}))
	defer srv.Close()
	c := New(2*time.Second, netguard.Policy{})
	src := &biz.Source{Provider: cmdbcontract.ProviderHuawei, Config: []byte(fmt.Sprintf(`{"regions":["cn-north-4"],"access_key_id":"ak","endpoint":%q}`, srv.URL))}
	if err := c.Discover(context.Background(), src, "sk", &memSink{}); err == nil || !strings.Contains(err.Error(), "2 projects named") {
		t.Errorf("error = %v", err)
	}
}
