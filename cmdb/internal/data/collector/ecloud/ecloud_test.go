package ecloud

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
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

const (
	testAK     = "ak-test"
	testSecret = "sk-test"
)

// call 网关收到的一次请求（签名已校验过）。
type call struct {
	method, path, pool string
	query              map[string]string
	body               map[string]any
}

// gateway 模拟 OpenAPI 网关：校验签名与公共参数后把请求交给 handle，handle 返回 HTTP 状态码与响应体。
func gateway(t *testing.T, handle func(c call) (int, string)) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		params := map[string]string{}
		for k := range r.URL.Query() {
			params[k] = r.URL.Query().Get(k)
		}
		fail := func(msg string) {
			t.Errorf("gateway: %s (%s %s)", msg, r.Method, r.URL.Path)
			http.Error(w, `{"state":"ERROR","errorCode":"TEST","errorMessage":"`+msg+`"}`, http.StatusBadRequest)
		}
		switch {
		case params["AccessKey"] != testAK:
			fail("bad AccessKey")
		case params["SignatureMethod"] != "HmacSHA256" || params["SignatureVersion"] != "V2.0":
			fail("bad signature method / version")
		case len(params["SignatureNonce"]) != 32:
			fail("bad nonce")
		case params["Signature"] == "" || Sign(r.Method, r.URL.Path, params, testSecret) != params["Signature"]:
			fail("signature mismatch")
		case r.Header.Get("Pool-Id") == "":
			fail("missing Pool-Id header")
		default:
			if _, err := time.Parse("2006-01-02T15:04:05Z", params["Timestamp"]); err != nil {
				fail("bad timestamp")
				return
			}
			c := call{method: r.Method, path: r.URL.Path, pool: r.Header.Get("Pool-Id"), query: params}
			if r.Method == http.MethodPost {
				raw, _ := io.ReadAll(r.Body)
				if r.Header.Get("Content-Type") != "application/json" || json.Unmarshal(raw, &c.body) != nil {
					fail("bad POST body")
					return
				}
			}
			status, body := handle(c)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(status)
			_, _ = io.WriteString(w, body)
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

func source(endpoint string, regions []string, resources ...string) *biz.Source {
	cfg := map[string]any{"regions": regions, "access_key_id": testAK, "endpoint": endpoint}
	if len(resources) > 0 {
		cfg["resources"] = resources
	}
	raw, _ := json.Marshal(cfg)
	return &biz.Source{Provider: cmdbcontract.ProviderEcloud, Config: raw}
}

func okPage(total int, items ...map[string]any) string {
	if items == nil {
		items = []map[string]any{}
	}
	raw, _ := json.Marshal(map[string]any{"state": "OK", "requestId": "req", "body": map[string]any{"total": total, "content": items}})
	return string(raw)
}

func TestProvider(t *testing.T) {
	t.Parallel()
	if got := New(time.Second, netguard.Policy{}).Provider(); got != "ecloud" {
		t.Fatalf("Provider() = %s", got)
	}
}

// 帮助中心「签名机制」的完整示例（文件存储 EFS / 并行文件存储 PFS 使用说明，
// https://ecloud.10086.cn/op-help-center/doc/article/41719）：GET /api/keypair，AccessKey testid、
// SecretKey testsecret，签名方式 HmacSHA1。文档给出了规范查询串、它的 SHA-256 与最终签名。
func TestSign_OfficialExample(t *testing.T) {
	t.Parallel()
	params := map[string]string{
		"Version": "2016-12-05", "AccessKey": "testid", "Timestamp": "2017-01-11T15:15:11Z",
		"SignatureMethod": "HmacSHA1", "SignatureVersion": "V2.0", "SignatureNonce": "9d81ffbeaaf7477390db5df577bb3299",
	}
	const canonical = "AccessKey=testid&SignatureMethod=HmacSHA1&SignatureNonce=9d81ffbeaaf7477390db5df577bb3299" +
		"&SignatureVersion=V2.0&Timestamp=2017-01-11T15%3A15%3A11Z&Version=2016-12-05"
	if got := Encode(params); got != canonical {
		t.Fatalf("Encode() = %s", got)
	}
	if got := Sign(http.MethodGet, "/api/keypair", params, "testsecret"); got != "2976158792407a581305786b2a82c56d9b007362" {
		t.Fatalf("Sign() = %s", got)
	}
	// 已带上 Signature 的参数表（服务端验签时的样子）结果不变；方法名大小写不敏感。
	params["Signature"] = "whatever"
	if got := Sign("get", "/api/keypair", params, "testsecret"); got != "2976158792407a581305786b2a82c56d9b007362" {
		t.Fatalf("Sign(with Signature) = %s", got)
	}
}

// 现行方式 HmacSHA256（官方 SDK ecloudsdkcore 1.0.6 的 AKSKCredential.Sign）：待签名串的构造与上面的示例
// 相同，只是 HMAC 换成 SHA-256。官方没有公布这种方式的示例值，这里固定住结构（64 位 hex、与 SHA-1 不同、
// 对路径 / 参数 / 密钥敏感）。
func TestSign_SHA256(t *testing.T) {
	t.Parallel()
	params := map[string]string{
		"AccessKey": "testid", "Timestamp": "2017-01-11T15:15:11Z", "SignatureMethod": "HmacSHA256",
		"SignatureVersion": "V2.0", "SignatureNonce": "9d81ffbeaaf7477390db5df577bb3299", "page": "1",
	}
	base := Sign(http.MethodGet, "/api/openapi-vpc/customer/v3/vpc", params, "testsecret")
	if len(base) != 64 || strings.ToLower(base) != base {
		t.Fatalf("Sign() = %s", base)
	}
	if Sign(http.MethodPost, "/api/openapi-vpc/customer/v3/vpc", params, "testsecret") == base ||
		Sign(http.MethodGet, "/api/openapi-vpc/customer/v3/subnet", params, "testsecret") == base ||
		Sign(http.MethodGet, "/api/openapi-vpc/customer/v3/vpc", params, "other") == base {
		t.Fatal("signature must depend on method, path and secret")
	}
	params["page"] = "2"
	if Sign(http.MethodGet, "/api/openapi-vpc/customer/v3/vpc", params, "testsecret") == base {
		t.Fatal("signature must depend on query parameters")
	}
}

// 规范编码：空格 %20、* %2A、~ 不编码，中文按 UTF-8 字节编码。
func TestPercentEncode(t *testing.T) {
	t.Parallel()
	if got := percentEncode("a b*c~d/e:=中"); got != "a%20b%2Ac~d%2Fe%3A%3D%E4%B8%AD" {
		t.Fatalf("percentEncode() = %q", got)
	}
	if got := Encode(map[string]string{"b": "2 3", "a": "1", "Signature": "x"}); got != "a=1&b=2%203" {
		t.Fatalf("Encode() = %q", got)
	}
}

// 缺省都发到 OpenAPI 网关（不分产品、资源池）；配置了 endpoint 就都发到它。各类资源走哪个方法、路径固定住。
func TestEndpointFor(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ endpoint, want string }{
		{"", "https://ecloud.10086.cn"},
		{"https://ecloud.internal.example", "https://ecloud.internal.example"},
		{"https://ecloud.internal.example/", "https://ecloud.internal.example"},
		{"http://10.0.0.1:8080/gw", "http://10.0.0.1:8080/gw"},
	} {
		for _, region := range []string{"CIDC-RP-25", "CIDC-RP-29"} {
			cfg := &cmdbcontract.CloudConfig{Regions: []string{region}, Endpoint: tc.endpoint}
			if got := endpointFor(cfg); got != tc.want {
				t.Errorf("endpointFor(%q) = %s, want %s", tc.endpoint, got, tc.want)
			}
		}
	}
	got := map[string]string{
		"host":   hostListing.method + " " + hostListing.path,
		"db":     databaseListing.method + " " + databaseListing.path,
		"disk":   diskListing.method + " " + diskListing.path,
		"vpc":    vpcListing.method + " " + vpcListing.path,
		"subnet": subnetListing.method + " " + subnetListing.path,
		"eip":    eipListing.method + " " + eipListing.path,
		"sg":     securityGroupListing.method + " " + securityGroupListing.path,
	}
	want := map[string]string{
		"host":   "POST /api/openapi-instance/v4/list/describe-instances",
		"db":     "GET /api/openapi-mysql/v2/instances",
		"disk":   "GET /api/ebs/acl/v3/volume/volume/list/with/server",
		"vpc":    "GET /api/openapi-vpc/customer/v3/vpc",
		"subnet": "GET /api/openapi-vpc/customer/v3/subnet",
		"eip":    "GET /api/openapi-eip/acl/v3/floatingip/listWithBw",
		"sg":     "GET /api/openapi-vpc/customer/v3/SecurityGroup",
	}
	for k, w := range want {
		if got[k] != w {
			t.Errorf("%s = %s, want %s", k, got[k], w)
		}
	}
}

func TestListersCoverProviderModels(t *testing.T) {
	t.Parallel()
	want := cmdbcontract.ProviderModels(cmdbcontract.ProviderEcloud)
	if len(listers) != len(want) {
		t.Fatalf("listers = %d models, want %d", len(listers), len(want))
	}
	for _, m := range want {
		if _, ok := listers[m]; !ok {
			t.Errorf("no lister for %s", m)
		}
	}
}

// 请求的样子：资源池在 Pool-Id 头，时间戳是北京时间的墙上时间，POST 的分页参数在请求体里。
func TestCollector_RequestShape(t *testing.T) {
	t.Parallel()
	var got call
	srv := gateway(t, func(c call) (int, string) {
		got = c
		return http.StatusOK, okPage(0)
	})
	c := New(2*time.Second, netguard.Policy{})
	c.now = func() time.Time { return time.Date(2026, 12, 7, 20, 30, 0, 0, time.UTC) }
	if err := c.Discover(context.Background(), source(srv.URL, []string{"CIDC-RP-25"}), testSecret, &memSink{}); err != nil {
		t.Fatalf("Discover() error = %v", err)
	}
	if got.method != http.MethodPost || got.path != hostPath || got.pool != "CIDC-RP-25" {
		t.Fatalf("request = %s %s pool=%s", got.method, got.path, got.pool)
	}
	if got.query["Timestamp"] != "2026-12-08T04:30:00Z" {
		t.Fatalf("Timestamp = %s", got.query["Timestamp"])
	}
	if got.body["page"] != float64(1) || got.body["pageSize"] != float64(100) || got.body["withNetwork"] != true || got.body["chargeModeNeeded"] != true {
		t.Fatalf("body = %v", got.body)
	}
	if _, ok := got.query["page"]; ok {
		t.Fatalf("POST must not carry paging in query: %v", got.query)
	}
}

// 分页：按总数翻页直到拉完（GET 的页码与每页条数在查询串里）。
func TestCollector_Paging(t *testing.T) {
	t.Parallel()
	var pages []string
	srv := gateway(t, func(c call) (int, string) {
		if c.path != vpcPath || c.query["size"] != "50" || c.query["pageSize"] != "50" {
			t.Errorf("unexpected request %s %v", c.path, c.query)
		}
		pages = append(pages, c.query["page"])
		switch c.query["page"] {
		case "1":
			return http.StatusOK, okPage(3, map[string]any{"id": "v1"}, map[string]any{"id": "v2"})
		case "2":
			return http.StatusOK, okPage(3, map[string]any{"id": "v3"})
		default:
			return http.StatusOK, okPage(3)
		}
	})
	sink := &memSink{}
	c := New(2*time.Second, netguard.Policy{})
	if err := c.Discover(context.Background(), source(srv.URL, []string{"CIDC-RP-25"}, cmdbcontract.ModelCloudVPC), testSecret, sink); err != nil {
		t.Fatalf("Discover() error = %v", err)
	}
	if !slices.Equal(pages, []string{"1", "2"}) || len(sink.items) != 3 {
		t.Fatalf("pages = %v, items = %d", pages, len(sink.items))
	}
}

// sgPage 一页安全组（ID 从 from 起连续 n 个）。
func sgPage(from, n int) []map[string]any {
	out := make([]map[string]any, n)
	for i := range out {
		out[i] = map[string]any{"id": fmt.Sprintf("sg-%d", from+i)}
	}
	return out
}

// 分页拿不准完整就报错：返回 nil 等于说「列表是完整的」，没列出来的资源会被判消失。
func TestCollector_PagingFailsClosed(t *testing.T) {
	t.Parallel()
	const prefix = "region CIDC-RP-25: cloud_security_group: ecloud: " + securityGroupPath + ": "
	page1 := okPage(120, sgPage(0, 50)...)
	for name, tc := range map[string]struct {
		pages   []string // 第 n 页的响应；超出的页返回最后一个
		wantErr string
		puts    int
	}{
		"empty page before total":   {[]string{page1, okPage(120, sgPage(50, 1)...), okPage(120)}, "listing incomplete: got 51 of 120", 51},
		"null body on page 2":       {[]string{page1, `{"state":"OK","body":null}`}, "listing incomplete: page 2 has no list (got 50)", 50},
		"missing body on page 2":    {[]string{page1, `{"state":"OK"}`}, "listing incomplete: page 2 has no list (got 50)", 50},
		"null content on page 2":    {[]string{page1, `{"state":"OK","body":{"total":120,"content":null}}`}, "listing incomplete: page 2 has no list (got 50)", 50},
		"missing content, total>0":  {[]string{`{"state":"OK","body":{"total":3}}`}, "listing incomplete: page 1 has no list (got 0)", 0},
		"missing total with items":  {[]string{`{"state":"OK","body":{"content":[{"id":"sg-0"}]}}`}, "listing incomplete: page 1 has no total (got 0)", 0},
		"missing total on page 2":   {[]string{page1, `{"state":"OK","body":{"content":[{"id":"sg-50"}]}}`}, "listing incomplete: page 2 has no total (got 50)", 50},
		"server ignores page":       {[]string{page1}, "listing incomplete: page 2 repeated (got 50 of 120)", 50},
		"empty total>0 first page":  {[]string{okPage(5)}, "listing incomplete: got 0 of 5", 0},
		"item without id":           {[]string{okPage(2, map[string]any{"id": "sg-0"}, map[string]any{"name": "x"})}, "item without id on page 1", 1},
		"total shrinks mid-listing": {[]string{page1, okPage(119, sgPage(51, 50)...), okPage(119, sgPage(101, 19)...)}, "listing incomplete: total changed 120 -> 119", 50},
		"total shrinks, empty page": {[]string{okPage(4, sgPage(0, 3)...), okPage(3)}, "listing incomplete: total changed 4 -> 3", 3},
		"total grows mid-listing":   {[]string{page1, okPage(121, sgPage(50, 50)...)}, "listing incomplete: total changed 120 -> 121", 50},
		"untrusted total repeats":   {[]string{okPage(1, sgPage(0, 50)...)}, "listing incomplete: page 2 repeated (got 50 of 1)", 50},
		"total 0 then missing list": {[]string{okPage(0, sgPage(0, 50)...), `{"state":"OK","body":null}`}, "listing incomplete: page 2 has no list (got 50)", 50},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			srv := gateway(t, func(c call) (int, string) {
				n := 0
				_, _ = fmt.Sscanf(c.query["page"], "%d", &n)
				return http.StatusOK, tc.pages[min(n, len(tc.pages))-1]
			})
			sink := &scopeSink{}
			c := New(2*time.Second, netguard.Policy{})
			err := c.Discover(context.Background(), source(srv.URL, []string{"CIDC-RP-25", "CIDC-RP-29"}, cmdbcontract.ModelCloudSecurityGroup), testSecret, sink)
			if err == nil || err.Error() != prefix+tc.wantErr {
				t.Fatalf("Discover() error = %v\nwant %s", err, prefix+tc.wantErr)
			}
			if len(sink.items) != tc.puts || len(sink.empty) != 0 {
				t.Fatalf("puts = %d (want %d), empty = %v", len(sink.items), tc.puts, sink.empty)
			}
		})
	}
}

// 总数与列表的类型不对是解码错误，不能宽松地当成 0 / 空。
func TestCollector_StrictPagingFields(t *testing.T) {
	t.Parallel()
	for name, body := range map[string]string{
		"total not a number": `{"state":"OK","body":{"total":"many","content":[]}}`,
		"total is bool":      `{"state":"OK","body":{"total":true,"content":[]}}`,
		"total negative":     `{"state":"OK","body":{"total":-1,"content":[]}}`,
		"total fractional":   `{"state":"OK","body":{"total":1.5,"content":[]}}`,
		"content not a list": `{"state":"OK","body":{"total":0,"content":{}}}`,
		"body not an object": `{"state":"OK","body":"none"}`,
		"state not a string": `{"state":0,"body":{"total":0,"content":[]}}`,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			srv := gateway(t, func(call) (int, string) { return http.StatusOK, body })
			sink := &scopeSink{}
			c := New(2*time.Second, netguard.Policy{})
			err := c.Discover(context.Background(), source(srv.URL, []string{"CIDC-RP-25", "CIDC-RP-29"}, cmdbcontract.ModelCloudSecurityGroup), testSecret, sink)
			if err == nil || !strings.Contains(err.Error(), "decode") {
				t.Fatalf("Discover() error = %v, want decode error", err)
			}
			if len(sink.items) != 0 || len(sink.empty) != 0 {
				t.Fatalf("must not emit: %d %v", len(sink.items), sink.empty)
			}
		})
	}
	// 数字字符串的总数可以接受。
	srv := gateway(t, func(call) (int, string) {
		return http.StatusOK, `{"state":"OK","body":{"total":"1","content":[{"id":"sg-0"}]}}`
	})
	sink := &memSink{}
	c := New(2*time.Second, netguard.Policy{})
	if err := c.Discover(context.Background(), source(srv.URL, []string{"CIDC-RP-25"}, cmdbcontract.ModelCloudSecurityGroup), testSecret, sink); err != nil || len(sink.items) != 1 {
		t.Fatalf("err = %v, items = %d", err, len(sink.items))
	}
}

// 能确认完整的情形：服务端每页给得比要的少（上限更小）照样翻到总数；翻页期间列表移位、同一条出现两次时
// 不重复写也不重复计数；总数是 0 却有条目时翻到空页为止；第一页什么都没有（各种写法）是合法的空。
func TestCollector_PagingCompletes(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		pages     []string
		wantPages int
		wantItems int
	}{
		"server clamps page size": {[]string{okPage(5, sgPage(0, 2)...), okPage(5, sgPage(2, 2)...), okPage(5, sgPage(4, 1)...)}, 3, 5},
		"overlap between pages":   {[]string{okPage(4, sgPage(0, 3)...), okPage(4, sgPage(2, 2)...)}, 2, 4},
		"total below page size":   {[]string{okPage(1, sgPage(0, 50)...), okPage(1, sgPage(50, 1)...), okPage(1)}, 3, 51},
		"zero total with items":   {[]string{okPage(0, sgPage(0, 50)...), okPage(0, sgPage(50, 1)...), okPage(0)}, 3, 51},
		"empty array":             {[]string{okPage(0)}, 1, 0},
		"empty array no total":    {[]string{`{"state":"OK","body":{"content":[]}}`}, 1, 0},
		"null content":            {[]string{`{"state":"OK","body":{"total":0,"content":null}}`}, 1, 0},
		"empty body object":       {[]string{`{"state":"OK","body":{}}`}, 1, 0},
		"null body":               {[]string{`{"state":"OK","body":null}`}, 1, 0},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			pages := 0
			srv := gateway(t, func(c call) (int, string) {
				pages++
				n := 0
				_, _ = fmt.Sscanf(c.query["page"], "%d", &n)
				if n > len(tc.pages) {
					t.Errorf("unexpected page %d", n)
					return http.StatusOK, okPage(0)
				}
				return http.StatusOK, tc.pages[n-1]
			})
			sink := &memSink{}
			c := New(2*time.Second, netguard.Policy{})
			err := c.Discover(context.Background(), source(srv.URL, []string{"CIDC-RP-25"}, cmdbcontract.ModelCloudSecurityGroup), testSecret, sink)
			if err != nil || pages != tc.wantPages || len(sink.items) != tc.wantItems {
				t.Fatalf("err = %v, pages = %d, items = %d", err, pages, len(sink.items))
			}
			ids := map[string]bool{}
			for _, r := range sink.items {
				if ids[r.ExternalID] {
					t.Fatalf("%s written twice", r.ExternalID)
				}
				ids[r.ExternalID] = true
			}
		})
	}
}

// 跳过不采集的条目（已删除的）也计入「拉到了多少」：不能因为跳过了就以为没拉够。
func TestCollector_SkippedItemsCount(t *testing.T) {
	t.Parallel()
	srv := gateway(t, func(call) (int, string) {
		return http.StatusOK, okPage(2, map[string]any{"id": "v1"}, map[string]any{"id": "v2", "deleted": true})
	})
	sink := &memSink{}
	c := New(2*time.Second, netguard.Policy{})
	if err := c.Discover(context.Background(), source(srv.URL, []string{"CIDC-RP-25"}, cmdbcontract.ModelCloudVPC), testSecret, sink); err != nil || len(sink.items) != 1 {
		t.Fatalf("err = %v, items = %d", err, len(sink.items))
	}
}

// 云数据库的分页信息在 body.meta 里，同样从严：缺列表、缺总数、没拉够都报错。
func TestCollector_DatabasePagingFailsClosed(t *testing.T) {
	t.Parallel()
	const prefix = "region CIDC-RP-25: cloud_database: ecloud: " + databasePath + ": "
	for name, tc := range map[string]struct{ page1, page2, want string }{
		"missing items on page 2": {`{"state":"OK","body":{"items":[{"id":"a"}],"meta":{"total":2}}}`, `{"state":"OK","body":{"meta":{"total":2}}}`, "listing incomplete: page 2 has no list (got 1)"},
		"missing meta":            {`{"state":"OK","body":{"items":[{"id":"a"}]}}`, "", "listing incomplete: page 1 has no total (got 0)"},
		"repeated page":           {`{"state":"OK","body":{"items":[{"id":"a"}],"meta":{"total":2}}}`, `{"state":"OK","body":{"items":[{"id":"a"}],"meta":{"total":2}}}`, "listing incomplete: page 2 repeated (got 1 of 2)"},
		"empty before total":      {`{"state":"OK","body":{"items":[{"id":"a"}],"meta":{"total":2}}}`, `{"state":"OK","body":{"items":[],"meta":{"total":2}}}`, "listing incomplete: got 1 of 2"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			srv := gateway(t, func(c call) (int, string) {
				if c.query["page"] == "1" {
					return http.StatusOK, tc.page1
				}
				return http.StatusOK, tc.page2
			})
			c := New(2*time.Second, netguard.Policy{})
			err := c.Discover(context.Background(), source(srv.URL, []string{"CIDC-RP-25"}, cmdbcontract.ModelCloudDatabase), testSecret, &memSink{})
			if err == nil || err.Error() != prefix+tc.want {
				t.Fatalf("Discover() error = %v\nwant %s", err, prefix+tc.want)
			}
		})
	}
	srv := gateway(t, func(call) (int, string) {
		return http.StatusOK, `{"state":"OK","body":{"items":[],"meta":{"total":"x"}}}`
	})
	c := New(2*time.Second, netguard.Policy{})
	err := c.Discover(context.Background(), source(srv.URL, []string{"CIDC-RP-25"}, cmdbcontract.ModelCloudDatabase), testSecret, &memSink{})
	if err == nil || !strings.Contains(err.Error(), "decode "+databasePath) {
		t.Fatalf("Discover() error = %v", err)
	}
}

// 失败的错误带上资源池与资源类型；HTTP 200 里 state 不是 OK 也是失败，不能当成空列表；4xx 不重试。
func TestCollector_Errors(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		status int
		body   string
		want   string
	}{
		"auth error":         {http.StatusForbidden, `{"state":"FORBIDDEN","errorCode":"GLOBAL_REST_BIZ_FORBIDDEN","errorMessage":"no permission"}`, "region CIDC-RP-25: cloud_host: ecloud: FORBIDDEN GLOBAL_REST_BIZ_FORBIDDEN (no permission) status 403"},
		"error envelope 200": {http.StatusOK, `{"state":"ERROR","errorCode":"InvalidParameter","errorMessage":"bad pool"}`, `region CIDC-RP-25: cloud_host: ecloud: state "ERROR" InvalidParameter (bad pool)`},
		"missing state 200":  {http.StatusOK, `{"body":{"total":0,"content":[]}}`, `region CIDC-RP-25: cloud_host: ecloud: state "" `},
		"not json 200":       {http.StatusOK, `<html>login</html>`, "region CIDC-RP-25: cloud_host: ecloud: decode response"},
		"plain 401":          {http.StatusUnauthorized, `denied`, "region CIDC-RP-25: cloud_host: ecloud: status 401"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var calls atomic.Int32
			srv := gateway(t, func(call) (int, string) {
				calls.Add(1)
				return tc.status, tc.body
			})
			sink := &scopeSink{}
			c := New(2*time.Second, netguard.Policy{})
			err := c.Discover(context.Background(), source(srv.URL, []string{"CIDC-RP-25"}), testSecret, sink)
			if err == nil || !strings.HasPrefix(err.Error(), tc.want) {
				t.Fatalf("Discover() error = %v, want prefix %q", err, tc.want)
			}
			if calls.Load() != 1 {
				t.Fatalf("calls = %d, want 1 (no retry)", calls.Load())
			}
			if len(sink.items) != 0 || len(sink.empty) != 0 {
				t.Fatalf("failed run must not emit anything: %v %v", sink.items, sink.empty)
			}
			if strings.Contains(err.Error(), testSecret) {
				t.Fatalf("error leaks secret: %v", err)
			}
		})
	}
}

// 5xx / 限流重试后成功；一直 5xx 则在第 3 次后放弃。
func TestCollector_Retry(t *testing.T) {
	t.Parallel()
	var calls atomic.Int32
	var nonces []string
	srv := gateway(t, func(c call) (int, string) {
		nonces = append(nonces, c.query["SignatureNonce"])
		switch calls.Add(1) {
		case 1:
			return http.StatusBadGateway, `bad gateway`
		case 2:
			return http.StatusTooManyRequests, `<html>Too Many Requests</html>`
		default:
			return http.StatusOK, okPage(1, map[string]any{"instanceId": "i-1"})
		}
	})
	sink := &memSink{}
	c := New(2*time.Second, netguard.Policy{})
	if err := c.Discover(context.Background(), source(srv.URL, []string{"CIDC-RP-25"}), testSecret, sink); err != nil {
		t.Fatalf("Discover() error = %v", err)
	}
	if calls.Load() != 3 || len(sink.items) != 1 {
		t.Fatalf("calls = %d, items = %d", calls.Load(), len(sink.items))
	}
	// 每次重试都重新签名（新的随机数）。
	if len(nonces) != 3 || nonces[0] == nonces[1] || nonces[1] == nonces[2] {
		t.Fatalf("nonces = %v", nonces)
	}

	var failing atomic.Int32
	down := gateway(t, func(call) (int, string) {
		failing.Add(1)
		return http.StatusInternalServerError, `{"state":"EXCEPTION","errorCode":"INTERNAL","errorMessage":"boom"}`
	})
	err := c.Discover(context.Background(), source(down.URL, []string{"CIDC-RP-25"}), testSecret, &memSink{})
	if err == nil || !strings.Contains(err.Error(), "EXCEPTION INTERNAL (boom) status 500") || failing.Load() != maxRetries {
		t.Fatalf("err = %v, calls = %d", err, failing.Load())
	}
}

// 网络错误里不能带查询串：AccessKey、签名、随机数都在里面。
func TestCollector_NetworkErrorRedactsQuery(t *testing.T) {
	t.Parallel()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	c := New(time.Second, netguard.Policy{})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	// 第一次失败后就取消，不等重试的退避。
	c.now = func() time.Time { cancel(); return time.Now() }
	err = c.Discover(ctx, source("http://"+addr, []string{"CIDC-RP-25"}, cmdbcontract.ModelCloudVPC), testSecret, &memSink{})
	if err == nil {
		t.Fatal("Discover() must fail")
	}
	msg := err.Error()
	for _, leak := range []string{"Signature", "AccessKey", testAK, testSecret, "?"} {
		if strings.Contains(msg, leak) {
			t.Fatalf("error leaks %q: %s", leak, msg)
		}
	}
	if !strings.HasPrefix(msg, "region CIDC-RP-25: cloud_vpc: ") {
		t.Fatalf("error = %s", msg)
	}
}

func TestRedactQuery(t *testing.T) {
	t.Parallel()
	plain := fmt.Errorf("boom")
	if redactQuery(plain) != plain {
		t.Fatal("non url.Error must pass through")
	}
}

// 自定义 endpoint：所有产品、所有资源池的请求都发到它（带路径前缀时前缀保留并参与签名）。
func TestCollector_CustomEndpointRouting(t *testing.T) {
	t.Parallel()
	var seen []string
	srv := gateway(t, func(c call) (int, string) {
		seen = append(seen, c.pool+" "+c.method+" "+c.path)
		if c.path == "/gw"+databasePath {
			return http.StatusOK, `{"state":"OK","body":{"items":[],"meta":{"page":1,"pageSize":50,"total":0}}}`
		}
		return http.StatusOK, okPage(0)
	})
	all := cmdbcontract.ProviderModels(cmdbcontract.ProviderEcloud)
	c := New(2*time.Second, netguard.Policy{})
	if err := c.Discover(context.Background(), source(srv.URL+"/gw/", []string{"CIDC-RP-25", "CIDC-RP-29"}, all...), testSecret, &memSink{}); err != nil {
		t.Fatalf("Discover() error = %v", err)
	}
	var want []string
	for _, pool := range []string{"CIDC-RP-25", "CIDC-RP-29"} {
		for _, p := range []string{
			"POST /gw" + hostPath, "GET /gw" + databasePath, "GET /gw" + diskPath, "GET /gw" + vpcPath,
			"GET /gw" + subnetPath, "GET /gw" + eipPath, "GET /gw" + securityGroupPath,
		} {
			want = append(want, pool+" "+p)
		}
	}
	if !slices.Equal(seen, want) {
		t.Fatalf("requests =\n%s\nwant\n%s", strings.Join(seen, "\n"), strings.Join(want, "\n"))
	}
}

// 响应超过上限要明说（不重试），不能把截断的响应拿去解码。
func TestCollector_ResponseTooLarge(t *testing.T) {
	t.Parallel()
	var calls atomic.Int32
	huge := `{"state":"OK","body":{"total":0,"content":[]},"pad":"` + strings.Repeat("x", maxBody) + `"}`
	srv := gateway(t, func(call) (int, string) {
		calls.Add(1)
		return http.StatusOK, huge
	})
	sink := &scopeSink{}
	c := New(5*time.Second, netguard.Policy{})
	err := c.Discover(context.Background(), source(srv.URL, []string{"CIDC-RP-25", "CIDC-RP-29"}), testSecret, sink)
	if err == nil || !strings.HasSuffix(err.Error(), "cloud_host: ecloud: response too large (>8388608 bytes)") {
		t.Fatalf("Discover() error = %v", err)
	}
	if calls.Load() != 1 || len(sink.items) != 0 || len(sink.empty) != 0 {
		t.Fatalf("calls = %d, items = %d, empty = %v", calls.Load(), len(sink.items), sink.empty)
	}
}
