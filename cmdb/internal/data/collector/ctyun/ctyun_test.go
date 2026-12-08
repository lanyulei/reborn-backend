package ctyun

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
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
	testAK   = "0123456789abcdef0123456789abcdef"
	testSK   = "fedcba9876543210fedcba9876543210"
	testPool = "bb9fdb42056f11eda1610242ac110002"
)

// route 一个列表接口的约定：方法、页码参数名、资源池 ID 是否在请求头里。
type route struct {
	method       string
	pageKey      string
	regionHeader bool
}

// routes 各列表接口的约定（取自官方 SDK）：fakeCloud 按它校验请求，方法或参数位置不对的请求直接拒绝。
var routes = map[string]route{
	"/v4/ecs/describe-instances":               {http.MethodPost, "pageNo", false},
	"/RDS2/v1/open-api/instance/instance-list": {http.MethodPost, "pageNow", true},
	"/v4/ebs/list-ebs":                         {http.MethodGet, "pageNo", false},
	"/v4/vpc/new-list":                         {http.MethodGet, "pageNo", false},
	"/v4/vpc/new-list-subnet":                  {http.MethodGet, "pageNo", false},
	"/v4/eip/new-list":                         {http.MethodPost, "pageNo", false},
	"/v4/vpc/new-query-security-groups":        {http.MethodGet, "pageNo", false},
}

// fakeCloud 模拟 EOP 网关：校验方法、签名、参数位置，再交给 respond 决定回什么（HTTP 状态码与响应体）。
// calls 记下每次通过校验的请求：路径|资源池|页码|每页条数。
type fakeCloud struct {
	secret string
	// prefix 自定义 endpoint 自带的路径前缀。
	prefix  string
	respond func(path, region string, page int) (int, string)

	mu    sync.Mutex
	calls []string
	hosts []string
	dates []string
	ids   []string
}

func reject(w http.ResponseWriter, msg string) {
	w.WriteHeader(http.StatusBadRequest)
	_ = json.NewEncoder(w).Encode(map[string]any{"statusCode": 900, "errorCode": "Test.Request.Invalid", "message": msg})
}

func (f *fakeCloud) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	path := strings.TrimPrefix(r.URL.Path, f.prefix)
	rt, ok := routes[path]
	if !ok || r.Method != rt.method {
		reject(w, "unexpected "+r.Method+" "+r.URL.Path)
		return
	}
	// 顶替传输层时 GET 请求没有 Body，主机名在 URL 里。
	var body []byte
	if r.Body != nil {
		body, _ = io.ReadAll(r.Body)
	}
	host := r.Host
	if host == "" {
		host = r.URL.Host
	}
	date, id := r.Header.Get("Eop-date"), r.Header.Get("ctyun-eop-request-id")
	if _, err := time.Parse(dateFormat, date); err != nil || len(id) != 36 {
		reject(w, "bad eop-date / request id")
		return
	}
	// GET 没有请求体：按空串算摘要。
	var signed []byte
	if r.Method == http.MethodPost {
		signed = body
	}
	if r.Header.Get("Eop-Authorization") != Sign(testAK, f.secret, r.URL.RawQuery, signed, date, id) {
		reject(w, "signature mismatch")
		return
	}
	params := map[string]string{}
	if r.Method == http.MethodGet {
		for k := range r.URL.Query() {
			params[k] = r.URL.Query().Get(k)
		}
	} else {
		var decoded map[string]any
		if r.URL.RawQuery != "" || r.Header.Get("Content-Type") != "application/json" || json.Unmarshal(body, &decoded) != nil {
			reject(w, "POST must carry a JSON body and no query")
			return
		}
		for k, v := range decoded {
			params[k] = fmt.Sprint(v)
		}
	}
	region := params["regionID"]
	if rt.regionHeader {
		if region != "" {
			reject(w, "region must travel in the regionId header")
			return
		}
		region = r.Header.Get("regionId")
	}
	page, _ := strconv.Atoi(params[rt.pageKey])
	if region == "" || page < 1 || len(params) > 3 {
		reject(w, "bad paging / region parameters")
		return
	}
	f.mu.Lock()
	f.calls = append(f.calls, path+"|"+region+"|"+params[rt.pageKey]+"|"+params["pageSize"])
	f.hosts = append(f.hosts, host)
	f.dates = append(f.dates, date)
	f.ids = append(f.ids, id)
	f.mu.Unlock()
	status, out := f.respond(path, region, page)
	w.WriteHeader(status)
	_, _ = io.WriteString(w, out)
}

// RoundTrip 让 fakeCloud 顶替采集器的传输层：不出网地检验缺省接入地址。
func (f *fakeCloud) RoundTrip(r *http.Request) (*http.Response, error) {
	rec := httptest.NewRecorder()
	f.ServeHTTP(rec, r)
	return rec.Result(), nil
}

// ok 成功的信封。
func ok(returnObj string) string {
	return `{"statusCode":800,"errorCode":"","message":"SUCCESS","description":"成功","returnObj":` + returnObj + `}`
}

// emptyPages 各接口没有资源时的 returnObj。
var emptyPages = map[string]string{
	"/v4/ecs/describe-instances":               `{"currentCount":0,"totalCount":0,"totalPage":0,"results":[]}`,
	"/RDS2/v1/open-api/instance/instance-list": `{"pageNum":1,"pageSize":100,"total":0,"list":[]}`,
	"/v4/ebs/list-ebs":                         `{"diskList":[],"diskTotal":0,"currentCount":0,"totalCount":0,"totalPage":0}`,
	"/v4/vpc/new-list":                         `{"vpcs":[],"totalCount":0,"currentCount":0,"totalPage":0}`,
	"/v4/vpc/new-list-subnet":                  `{"subnets":[],"totalCount":0,"currentCount":0,"totalPage":0}`,
	"/v4/eip/new-list":                         `{"eips":[],"totalCount":0,"currentCount":0,"totalPage":0}`,
	"/v4/vpc/new-query-security-groups":        `{"securityGroups":[],"totalCount":0,"currentCount":0,"totalPage":0}`,
}

// pages 按「路径」或「路径|资源池」登记各页的 returnObj（第 N 页是第 N 个；没登记的、翻过头的返回空列表）。
func pages(m map[string][]string) func(path, region string, page int) (int, string) {
	return func(path, region string, page int) (int, string) {
		list, found := m[path+"|"+region]
		if !found {
			list = m[path]
		}
		if page <= len(list) {
			return http.StatusOK, ok(list[page-1])
		}
		return http.StatusOK, ok(emptyPages[path])
	}
}

// discover 起一个 fakeCloud 当自定义 endpoint，跑一次采集。config 里不用写 endpoint。
func discover(t *testing.T, f *fakeCloud, config string) (*scopeSink, error) {
	t.Helper()
	if f.secret == "" {
		f.secret = testSK
	}
	srv := httptest.NewServer(f)
	defer srv.Close()
	var cfg map[string]any
	if err := json.Unmarshal([]byte(config), &cfg); err != nil {
		t.Fatalf("bad test config: %v", err)
	}
	cfg["endpoint"] = srv.URL + f.prefix
	if _, has := cfg["access_key_id"]; !has {
		cfg["access_key_id"] = testAK
	}
	raw, _ := json.Marshal(cfg)
	sink := &scopeSink{}
	c := New(5*time.Second, netguard.Policy{})
	err := c.Discover(context.Background(), &biz.Source{Provider: cmdbcontract.ProviderCtyun, Config: raw}, f.secret, sink)
	return sink, err
}

// 签名的已知答案。官方没有公布示例值；这两组是照官方 SDK 的 GetSign 步骤用 openssl 逐步算出来的
// （HMAC 链：sk→eop-date→ak→年月日→待签名串），独立于本包的实现：一组 GET（参数在查询串、请求体为空），
// 一组 POST（参数在 JSON 请求体、查询串为空）。
func TestSign_KnownAnswers(t *testing.T) {
	t.Parallel()
	const date, id = "20261207T163000Z", "27cfe4dc-e640-45f6-92ca-492ca73e8680"
	prefix := testAK + " Headers=ctyun-eop-request-id;eop-date Signature="
	got := Sign(testAK, testSK, "pageNo=1&pageSize=50&regionID="+testPool, nil, date, id)
	if want := prefix + "rDsD/tyb/bzQuNDPz1cFJBAilUt7SZwvqW1Dvcf3EI0="; got != want {
		t.Errorf("Sign(GET) = %s\nwant        %s", got, want)
	}
	got = Sign(testAK, testSK, "", []byte(`{"pageNo":1,"pageSize":50,"regionID":"`+testPool+`"}`), date, id)
	if want := prefix + "ZT4NSJo4/HMx3Ah/msCeMav6AJS4HW43eZCvo+a8djs="; got != want {
		t.Errorf("Sign(POST) = %s\nwant         %s", got, want)
	}
	// 没有请求体与空请求体是一回事。
	if Sign(testAK, testSK, "a=1", nil, date, id) != Sign(testAK, testSK, "a=1", []byte{}, date, id) {
		t.Error("nil body and empty body must sign the same")
	}
}

// 每个输入都参与签名：改任何一个，签名都变。
func TestSign_CoversEveryInput(t *testing.T) {
	t.Parallel()
	base := Sign("ak", "sk", "a=1", []byte("{}"), "20261207T163000Z", "id-1")
	for name, got := range map[string]string{
		"secret":     Sign("ak", "sk2", "a=1", []byte("{}"), "20261207T163000Z", "id-1"),
		"query":      Sign("ak", "sk", "a=2", []byte("{}"), "20261207T163000Z", "id-1"),
		"body":       Sign("ak", "sk", "a=1", []byte("{ }"), "20261207T163000Z", "id-1"),
		"time":       Sign("ak", "sk", "a=1", []byte("{}"), "20261207T163001Z", "id-1"),
		"day":        Sign("ak", "sk", "a=1", []byte("{}"), "20261208T163000Z", "id-1"),
		"request id": Sign("ak", "sk", "a=1", []byte("{}"), "20261207T163000Z", "id-2"),
	} {
		if got == base {
			t.Errorf("changing the %s must change the signature", name)
		}
	}
	other := Sign("ak2", "sk", "a=1", []byte("{}"), "20261207T163000Z", "id-1")
	if !strings.HasPrefix(other, "ak2 Headers=") || strings.TrimPrefix(other, "ak2") == strings.TrimPrefix(base, "ak") {
		t.Errorf("changing the access key must change the signature: %s", other)
	}
}

// 请求编号是随机的 UUID（v4），每次不同。
func TestNewRequestID(t *testing.T) {
	t.Parallel()
	a, err := newRequestID()
	if err != nil {
		t.Fatal(err)
	}
	b, _ := newRequestID()
	if a == b || len(a) != 36 || a[14] != '4' || !strings.ContainsRune("89ab", rune(a[19])) || strings.Count(a, "-") != 4 {
		t.Fatalf("request ids = %s, %s", a, b)
	}
}

// 缺省接入地址按产品拼，与资源池无关；配置了 endpoint 就都发到它。每类资源走哪个产品、方法与路径（含 API 版本）
// 取自官方 SDK。
func TestEndpointFor(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		endpoint string
		product  product
		want     string
	}{
		{"", ecs, "https://ctecs-global.ctapi.ctyun.cn"},
		{"", ebs, "https://ebs-global.ctapi.ctyun.cn"},
		{"", vpc, "https://ctvpc-global.ctapi.ctyun.cn"},
		{"", rds, "https://rds2-global.ctapi.ctyun.cn"},
		{"https://eop.internal.example", ecs, "https://eop.internal.example"},
		{"https://eop.internal.example/", vpc, "https://eop.internal.example"},
		{"http://10.0.0.1:8080/eop", rds, "http://10.0.0.1:8080/eop"},
	} {
		cfg := &cmdbcontract.CloudConfig{Regions: []string{testPool}, Endpoint: tc.endpoint}
		if got := endpointFor(cfg, tc.product); got != tc.want {
			t.Errorf("endpointFor(%q, %s) = %s, want %s", tc.endpoint, tc.product.host, got, tc.want)
		}
	}
	for name, tc := range map[string]struct {
		api  api
		want string
	}{
		"host":           {hostListing.api, "POST ctecs /v4/ecs/describe-instances pageNo"},
		"database":       {databaseListing.api, "POST rds2 /RDS2/v1/open-api/instance/instance-list pageNow"},
		"disk":           {diskListing.api, "GET ebs /v4/ebs/list-ebs pageNo"},
		"vpc":            {vpcListing.api, "GET ctvpc /v4/vpc/new-list pageNo"},
		"subnet":         {subnetListing.api, "GET ctvpc /v4/vpc/new-list-subnet pageNo"},
		"eip":            {eipListing.api, "POST ctvpc /v4/eip/new-list pageNo"},
		"security group": {securityGroupListing.api, "GET ctvpc /v4/vpc/new-query-security-groups pageNo"},
	} {
		if got := tc.api.method + " " + tc.api.product.host + " " + tc.api.path + " " + tc.api.pageKey; got != tc.want {
			t.Errorf("%s api = %s, want %s", name, got, tc.want)
		}
		// 只有云数据库把资源池 ID 放在请求头里。
		if tc.api.regionHeader != (name == "database") {
			t.Errorf("%s regionHeader = %v", name, tc.api.regionHeader)
		}
	}
}

// 没配 endpoint：每类资源发到自己产品的全局地址（https），资源池 ID 在参数里；eop-date 是北京时间。
func TestDiscover_DefaultEndpoints(t *testing.T) {
	t.Parallel()
	f := &fakeCloud{secret: testSK, respond: pages(nil)}
	c := New(time.Second, netguard.Policy{})
	c.client = &http.Client{Transport: f}
	c.now = func() time.Time { return time.Date(2026, 12, 7, 18, 30, 0, 0, time.UTC) }
	cfg := fmt.Sprintf(`{"regions":[%q],"access_key_id":%q,"resources":["cloud_host","cloud_database","cloud_disk","cloud_vpc","cloud_subnet","cloud_eip","cloud_security_group"]}`, testPool, testAK)
	if err := c.Discover(context.Background(), &biz.Source{Provider: cmdbcontract.ProviderCtyun, Config: []byte(cfg)}, testSK, &scopeSink{}); err != nil {
		t.Fatalf("Discover() error = %v", err)
	}
	wantHosts := []string{
		"ctecs-global.ctapi.ctyun.cn", "rds2-global.ctapi.ctyun.cn", "ebs-global.ctapi.ctyun.cn", "ctvpc-global.ctapi.ctyun.cn",
		"ctvpc-global.ctapi.ctyun.cn", "ctvpc-global.ctapi.ctyun.cn", "ctvpc-global.ctapi.ctyun.cn",
	}
	if !slices.Equal(f.hosts, wantHosts) {
		t.Fatalf("hosts = %v", f.hosts)
	}
	wantCalls := []string{
		"/v4/ecs/describe-instances|" + testPool + "|1|50", "/RDS2/v1/open-api/instance/instance-list|" + testPool + "|1|100",
		"/v4/ebs/list-ebs|" + testPool + "|1|100", "/v4/vpc/new-list|" + testPool + "|1|50", "/v4/vpc/new-list-subnet|" + testPool + "|1|50",
		"/v4/eip/new-list|" + testPool + "|1|50", "/v4/vpc/new-query-security-groups|" + testPool + "|1|50",
	}
	if !slices.Equal(f.calls, wantCalls) {
		t.Fatalf("calls = %v", f.calls)
	}
	// 18:30 UTC 是北京时间次日 02:30：日期也跟着变（签名密钥按这个日期派生）。
	for _, d := range f.dates {
		if d != "20261208T023000Z" {
			t.Fatalf("eop-date = %s", d)
		}
	}
}

// 配了 endpoint：所有产品的请求都发到它，自带的路径前缀保留。
func TestDiscover_CustomEndpoint(t *testing.T) {
	t.Parallel()
	f := &fakeCloud{prefix: "/eop", respond: pages(nil)}
	_, err := discover(t, f, `{"regions":["pool1"],"resources":["cloud_host","cloud_database","cloud_disk","cloud_vpc","cloud_subnet","cloud_eip","cloud_security_group"]}`)
	if err != nil {
		t.Fatalf("Discover() error = %v", err)
	}
	if len(f.calls) != 7 || len(slices.Compact(slices.Clone(f.hosts))) != 1 {
		t.Fatalf("calls = %v, hosts = %v", f.calls, f.hosts)
	}
}

// 5xx 重试，之后成功。
func TestCall_RetriesServerErrors(t *testing.T) {
	t.Parallel()
	n := 0
	f := &fakeCloud{respond: func(path, _ string, _ int) (int, string) {
		n++
		if n == 1 {
			return http.StatusBadGateway, "<html>bad gateway</html>"
		}
		return http.StatusOK, ok(`{"totalCount":1,"results":[{"instanceID":"i-1"}]}`)
	}}
	sink, err := discover(t, f, `{"regions":["pool1"]}`)
	if err != nil || len(sink.items) != 1 || n != 2 {
		t.Fatalf("Discover() error = %v, items = %d, requests = %d", err, len(sink.items), n)
	}
}

// 一直 5xx：重试到上限后失败，错误里带状态码。
func TestCall_GivesUpAfterMaxRetries(t *testing.T) {
	t.Parallel()
	n := 0
	f := &fakeCloud{respond: func(string, string, int) (int, string) {
		n++
		return http.StatusServiceUnavailable, `{"statusCode":900,"errorCode":"Gateway.Busy","message":"try later"}`
	}}
	_, err := discover(t, f, `{"regions":["pool1"]}`)
	if err == nil || n != maxRetries || err.Error() != "region pool1: cloud_host: ctyun: Gateway.Busy (try later) status 503" {
		t.Fatalf("Discover() error = %v, requests = %d", err, n)
	}
}

// 鉴权失败（4xx）不重试；签名不对的请求也是这条路。
func TestCall_DoesNotRetryClientErrors(t *testing.T) {
	t.Parallel()
	n := 0
	f := &fakeCloud{respond: func(string, string, int) (int, string) {
		n++
		return http.StatusUnauthorized, `{"statusCode":900,"errorCode":"CTAPI_10005","message":"invalid ak"}`
	}}
	_, err := discover(t, f, `{"regions":["pool1"]}`)
	if err == nil || n != 1 || err.Error() != "region pool1: cloud_host: ctyun: CTAPI_10005 (invalid ak) status 401" {
		t.Fatalf("Discover() error = %v, requests = %d", err, n)
	}
	// 密钥不对：服务端验签不过。
	g := &fakeCloud{secret: testSK, respond: pages(nil)}
	srv := httptest.NewServer(g)
	defer srv.Close()
	c := New(time.Second, netguard.Policy{})
	src := &biz.Source{Provider: cmdbcontract.ProviderCtyun, Config: []byte(fmt.Sprintf(`{"regions":["pool1"],"access_key_id":%q,"endpoint":%q}`, testAK, srv.URL))}
	err = c.Discover(context.Background(), src, "wrong-secret", &memSink{})
	if err == nil || !strings.Contains(err.Error(), "signature mismatch") || len(g.calls) != 0 {
		t.Fatalf("Discover() error = %v, calls = %v", err, g.calls)
	}
}

// 网关对业务失败也回 HTTP 200：信封里 statusCode 不是成功的一律算失败（不重试），不能当成空列表；
// 没有 statusCode、没有 returnObj、不是 JSON 的响应同理。
func TestCall_ErrorEnvelopeIsAFailure(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct{ body, want string }{
		"error code":    {`{"statusCode":900,"errorCode":"Openapi.Parameter.Error","message":"regionID invalid","description":"资源池不存在","returnObj":null}`, "ctyun: Openapi.Parameter.Error (regionID invalid) statusCode 900"},
		"error only":    {`{"statusCode":"900","error":"Ecs.Auth.Denied","description":"无权限"}`, "ctyun: Ecs.Auth.Denied (无权限) statusCode 900"},
		"bare failure":  {`{"statusCode":900}`, "ctyun: statusCode 900"},
		"zero status":   {`{"statusCode":0,"returnObj":{"results":[]}}`, "ctyun: statusCode 0"},
		"no status":     {`{"returnObj":{"results":[]}}`, "ctyun: response has no statusCode"},
		"null status":   {`{"statusCode":null,"returnObj":{"results":[]}}`, "ctyun: response has no statusCode"},
		"text status":   {`{"statusCode":"FAILED","message":"boom","returnObj":{"totalCount":0,"results":[]}}`, `ctyun: response statusCode: not an integer: "FAILED"`},
		"bool status":   {`{"statusCode":true,"returnObj":{"totalCount":0,"results":[]}}`, "ctyun: response statusCode: not an integer"},
		"long message":  {`{"statusCode":900,"errorCode":"E","message":"` + strings.Repeat("长", 300) + `"}`, "ctyun: E (" + strings.Repeat("长", 66) + "...) statusCode 900"},
		"float status":  {`{"statusCode":800.5,"returnObj":{"totalCount":0,"results":[]}}`, "ctyun: response statusCode: not an integer"},
		"bad total":     {`{"statusCode":800,"returnObj":{"totalCount":"many","results":[{"instanceID":"i-1"}]}}`, "ctyun: decode /v4/ecs/describe-instances response: totalCount: not an integer"},
		"no total":      {`{"statusCode":800,"returnObj":{"results":[{"instanceID":"i-1"}]}}`, "ctyun: /v4/ecs/describe-instances: listing incomplete: no totalCount in page 1 (got 0 of unknown)"},
		"total no list": {`{"statusCode":800,"returnObj":{"totalCount":3}}`, "ctyun: /v4/ecs/describe-instances: listing incomplete: no results in page 1 (got 0 of 3)"},
		"total, empty":  {`{"statusCode":800,"returnObj":{"totalCount":3,"results":[]}}`, "ctyun: /v4/ecs/describe-instances: listing incomplete: empty page 1 (got 0 of 3)"},
		"no id":         {`{"statusCode":800,"returnObj":{"totalCount":2,"results":[{"instanceID":"i-1"},{"displayName":"x"}]}}`, "ctyun: /v4/ecs/describe-instances: item 2 of page 1 has no ID"},
		"not json":      {`<html>ok</html>`, "ctyun: decode response: "},
		"bad list":      {`{"statusCode":800,"returnObj":{"results":{"oops":1}}}`, "ctyun: decode /v4/ecs/describe-instances response: "},
		"bad returnObj": {`{"statusCode":800,"returnObj":[]}`, "ctyun: decode /v4/ecs/describe-instances response: "},
	} {
		n := 0
		f := &fakeCloud{respond: func(string, string, int) (int, string) {
			n++
			return http.StatusOK, tc.body
		}}
		sink, err := discover(t, f, `{"regions":["pool1","pool2"]}`)
		if err == nil || !strings.HasPrefix(err.Error(), "region pool1: cloud_host: "+tc.want) || n != 1 {
			t.Errorf("%s: Discover() error = %v, requests = %d", name, err, n)
		}
		if len(sink.empty) != 0 {
			t.Errorf("%s: a failed run must not report empty scopes: %v", name, sink.empty)
		}
	}
	// 云数据库的接口 0 也算成功，更不能让不是整数的状态码混成 0。
	f := &fakeCloud{respond: func(string, string, int) (int, string) {
		return http.StatusOK, `{"statusCode":"FAILED","message":"boom","returnObj":{"total":0,"list":[]}}`
	}}
	if _, err := discover(t, f, `{"regions":["pool1"],"resources":["cloud_database"]}`); err == nil || !strings.Contains(err.Error(), `statusCode: not an integer: "FAILED"`) {
		t.Errorf("database text status: Discover() error = %v", err)
	}
}

// 第一页为空总是可以接受，不管写成什么样（空数组、没有条目数组、没有 returnObj）：这类资源一条都没有时执行器
// 不做消失判定。前提是信封说成功、总数没说还有。
func TestDiscover_EmptyFirstPageShapes(t *testing.T) {
	t.Parallel()
	for name, body := range map[string]string{
		"empty array":    `{"statusCode":800,"returnObj":{"totalCount":0,"results":[]}}`,
		"no total":       `{"statusCode":800,"returnObj":{"results":[]}}`,
		"null list":      `{"statusCode":"800","returnObj":{"totalCount":"0","results":null}}`,
		"no list":        `{"statusCode":800,"returnObj":{}}`,
		"null returnObj": `{"statusCode":800,"returnObj":null}`,
		"no returnObj":   `{"statusCode":800,"message":"SUCCESS"}`,
	} {
		f := &fakeCloud{respond: func(string, string, int) (int, string) { return http.StatusOK, body }}
		sink, err := discover(t, f, `{"regions":["pool1","pool2"]}`)
		if err != nil || len(sink.items) != 0 || len(f.calls) != 2 {
			t.Errorf("%s: Discover() error = %v, items = %d, calls = %v", name, err, len(sink.items), f.calls)
		}
		if !slices.Equal(sink.empty, []string{"cloud_host:region=pool1", "cloud_host:region=pool2"}) {
			t.Errorf("%s: empty scopes = %v", name, sink.empty)
		}
	}
}

// 状态码写成小数部分为 0 的数（800.0）也认，官方 SDK 也容忍。
func TestCall_IntegralFloatStatus(t *testing.T) {
	t.Parallel()
	f := &fakeCloud{respond: func(string, string, int) (int, string) {
		return http.StatusOK, `{"statusCode":800.0,"returnObj":{"totalCount":1.0,"totalPage":1,"results":[{"instanceID":"i-1"}]}}`
	}}
	sink, err := discover(t, f, `{"regions":["pool1"]}`)
	if err != nil || len(sink.items) != 1 {
		t.Fatalf("Discover() error = %v, items = %d", err, len(sink.items))
	}
}

// 超出上限的响应直接报错（不重试），不去解析截断的内容。
func TestCall_ResponseTooLarge(t *testing.T) {
	t.Parallel()
	n := 0
	big := ok(`{"totalCount":1,"results":[{"instanceID":"i-1","displayName":"` + strings.Repeat("x", maxBody) + `"}]}`)
	f := &fakeCloud{respond: func(string, string, int) (int, string) {
		n++
		return http.StatusOK, big
	}}
	sink, err := discover(t, f, `{"regions":["pool1"]}`)
	if err == nil || !strings.Contains(err.Error(), "ctyun: response too large") || n != 1 || len(sink.items) != 0 {
		t.Fatalf("Discover() error = %v, requests = %d, items = %d", err, n, len(sink.items))
	}
}

// 429 与 5xx 不管响应体是什么（网关的 HTML 页）都重试；每次尝试重新生成请求编号与签名。
func TestCall_RetriesThrottlingWithNonJSONBody(t *testing.T) {
	t.Parallel()
	n := 0
	f := &fakeCloud{respond: func(string, string, int) (int, string) {
		n++
		if n < 3 {
			return http.StatusTooManyRequests, "<html>slow down</html>"
		}
		return http.StatusOK, ok(`{"totalCount":1,"results":[{"instanceID":"i-1"}]}`)
	}}
	sink, err := discover(t, f, `{"regions":["pool1"]}`)
	if err != nil || len(sink.items) != 1 || n != 3 {
		t.Fatalf("Discover() error = %v, items = %d, requests = %d", err, len(sink.items), n)
	}
	if len(slices.Compact(slices.Sorted(slices.Values(f.ids)))) != 3 {
		t.Fatalf("every attempt must carry a fresh request id: %v", f.ids)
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
	src := &biz.Source{Provider: cmdbcontract.ProviderCtyun, Config: []byte(fmt.Sprintf(
		`{"regions":["pool1"],"resources":["cloud_vpc"],"access_key_id":"AKIDEXAMPLE","endpoint":%q}`, endpoint))}
	err := c.Discover(context.Background(), src, "top-secret", &memSink{})
	if err == nil {
		t.Fatal("request to a closed port must fail")
	}
	msg := err.Error()
	for _, leaked := range []string{"AKIDEXAMPLE", "top-secret", "Signature", "Authorization"} {
		if strings.Contains(msg, leaked) {
			t.Errorf("error must not carry %q: %s", leaked, msg)
		}
	}
	if !strings.HasPrefix(msg, "region pool1: cloud_vpc: ctyun: request failed") || !strings.Contains(msg, strings.TrimPrefix(endpoint, "http://")) {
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
	src := &biz.Source{Provider: cmdbcontract.ProviderCtyun, Config: []byte(`{"access_key_id":"ak"}`)}
	if err := c.Discover(context.Background(), src, "sk", &memSink{}); !errors.Is(err, cmdbcontract.ErrConfigInvalid) {
		t.Fatalf("Discover() error = %v", err)
	}
	if c.Provider() != "ctyun" {
		t.Fatalf("Provider() = %s", c.Provider())
	}
}
