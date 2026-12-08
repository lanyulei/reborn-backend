package volcengine

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"sync/atomic"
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

// 签名的已知答案：请求（方法、接口、时间、地域、请求体）取自官方签名文档的示例
// （https://www.volcengine.com/docs/6369/67269），GET 与 POST 各一组。密钥是自造的占位值——文档里的示例密钥
// 与真实密钥同形，会被代码托管平台的密钥扫描拦下，所以不放进仓库；期望的签名值是本实现在核对过文档原始示例值
// 之后，对占位密钥算出来的，用来防止签名算法被改坏。
func TestSign_KnownAnswers(t *testing.T) {
	t.Parallel()
	const (
		ak = "test-access-key-id"
		sk = "test-secret-access-key"
	)
	headers := map[string]string{"host": "billing.volcengineapi.com", "x-date": "20250329T180937Z"}
	prefix := "HMAC-SHA256 Credential=" + ak + "/20250329/cn-beijing/billing/request, SignedHeaders=host;x-date, Signature="
	for _, tc := range []struct {
		method, action, body, signature string
	}{
		{http.MethodGet, "QueryBalanceAcct", "", "110e238c20c6909ee8ff022b6d0ed86fed911b9e502f7277f3130926bc2eea22"},
		{http.MethodPost, "ListBill", `{"Limit":10,"BillPeriod":"2023-08"}`, "d6985fd7dcbbc73a1ed8e4f4c5db8ba459c26078d635b398d7faa6bfbb373947"},
	} {
		query := url.Values{"Action": {tc.action}, "Version": {"2022-01-01"}}
		got := Sign(tc.method, "/", query, headers, []byte(tc.body), ak, sk, "cn-beijing", "billing")
		if got != prefix+tc.signature {
			t.Errorf("Sign(%s %s) = %s, want signature %s", tc.method, tc.action, got, tc.signature)
		}
	}
}

// 签名覆盖请求的每个部分：方法、路径、查询串、请求头、请求体、密钥、地域、服务，改任何一个结果都不同。
func TestSign_CoversEveryInput(t *testing.T) {
	t.Parallel()
	type input struct {
		method, path        string
		query               url.Values
		headers             map[string]string
		body                string
		secret, region, svc string
		accessKeyID         string
	}
	base := func() input {
		return input{
			method: http.MethodGet, path: "/", query: url.Values{"Action": {"DescribeInstances"}},
			headers: map[string]string{"host": "open.volcengineapi.com", "x-date": "20260101T000000Z"},
			secret:  "s", region: "cn-beijing", svc: "ecs", accessKeyID: "ak",
		}
	}
	sign := func(in input) string {
		return Sign(in.method, in.path, in.query, in.headers, []byte(in.body), in.accessKeyID, in.secret, in.region, in.svc)
	}
	want := sign(base())
	if want != sign(base()) {
		t.Fatal("signature must be deterministic")
	}
	for name, mutate := range map[string]func(*input){
		"method":  func(in *input) { in.method = http.MethodPost },
		"path":    func(in *input) { in.path = "/v2" },
		"query":   func(in *input) { in.query.Set("MaxResults", "100") },
		"header":  func(in *input) { in.headers["x-date"] = "20260101T000001Z" },
		"body":    func(in *input) { in.body = "{}" },
		"secret":  func(in *input) { in.secret = "other" },
		"region":  func(in *input) { in.region = "cn-shanghai" },
		"service": func(in *input) { in.svc = "vpc" },
	} {
		in := base()
		mutate(&in)
		if sign(in) == want {
			t.Errorf("%s must influence the signature", name)
		}
	}
}

// 规范化：查询串按参数名排序、空格编码成 %20；路径逐段编码；缺省端口不参与签名。
func TestCanonicalization(t *testing.T) {
	t.Parallel()
	if got := canonicalQuery(url.Values{"b": {"x y"}, "a": {"1*~"}}); got != "a=1%2A~&b=x%20y" {
		t.Errorf("canonicalQuery = %q", got)
	}
	for in, want := range map[string]string{"": "/", "/": "/", "/a b/c": "/a%20b/c"} {
		if got := canonicalPath(in); got != want {
			t.Errorf("canonicalPath(%q) = %q, want %q", in, got, want)
		}
	}
	for in, want := range map[string]string{"h.example:443": "h.example", "h.example:80": "h.example", "h.example:8443": "h.example:8443", "h.example": "h.example"} {
		if got := signedHost(in); got != want {
			t.Errorf("signedHost(%q) = %q, want %q", in, got, want)
		}
	}
}

// verifySignature 桩服务侧校验：按请求头里声明的签名范围，用同一个 Sign 重新计算，须与 Authorization 一致；
// 请求体摘要须与 X-Content-Sha256 一致。返回签名里的地域、服务与读出的请求体。
func verifySignature(r *http.Request, accessKeyID, secret string) (region, service string, body []byte, ok bool) {
	body, _ = io.ReadAll(r.Body)
	auth := r.Header.Get("Authorization")
	rest, found := strings.CutPrefix(auth, "HMAC-SHA256 Credential="+accessKeyID+"/")
	if !found {
		return "", "", body, false
	}
	scope, rest, _ := strings.Cut(rest, ", SignedHeaders=")
	signed, _, _ := strings.Cut(rest, ", Signature=")
	parts := strings.Split(scope, "/")
	if len(parts) != 4 || parts[3] != "request" {
		return "", "", body, false
	}
	headers := map[string]string{}
	for _, name := range strings.Split(signed, ";") {
		if name == "host" {
			headers[name] = r.Host
		} else {
			headers[name] = r.Header.Get(name)
		}
	}
	sum := sha256.Sum256(body)
	if headers["host"] == "" || headers["x-date"] == "" || !strings.HasPrefix(headers["x-date"], parts[0]) ||
		headers["x-content-sha256"] != hex.EncodeToString(sum[:]) {
		return "", "", body, false
	}
	want := Sign(r.Method, r.URL.Path, r.URL.Query(), headers, body, accessKeyID, secret, parts[1], parts[2])
	return parts[1], parts[2], body, auth == want
}

func writeError(w http.ResponseWriter, status int, code, message string) {
	w.WriteHeader(status)
	_, _ = fmt.Fprintf(w, `{"ResponseMetadata":{"RequestId":"r","Error":{"Code":%q,"Message":%q}}}`, code, message)
}

func writeResult(w http.ResponseWriter, result string) {
	_, _ = fmt.Fprintf(w, `{"ResponseMetadata":{"RequestId":"r"},"Result":%s}`, result)
}

func newSource(config string, args ...any) *biz.Source {
	return &biz.Source{Provider: cmdbcontract.ProviderVolcengine, Config: []byte(fmt.Sprintf(config, args...))}
}

// 桩服务校验签名、请求形态、续页凭证翻页与限流重试。
func TestCollector_Discover(t *testing.T) {
	t.Parallel()
	const secret = "sk"
	var calls atomic.Int32
	var tokens []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		region, service, _, ok := verifySignature(r, "ak", secret)
		if !ok {
			writeError(w, http.StatusUnauthorized, "SignatureDoesNotMatch", "bad sig")
			return
		}
		q := r.URL.Query()
		if r.Method != http.MethodGet || r.URL.Path != "/" || region != "cn-beijing" || service != "ecs" ||
			q.Get("Action") != "DescribeInstances" || q.Get("Version") != "2020-04-01" || q.Get("MaxResults") != "100" {
			writeError(w, http.StatusBadRequest, "InvalidParameter", "bad request shape")
			return
		}
		if calls.Add(1) == 1 {
			// 首次限流：须重试。
			writeError(w, http.StatusTooManyRequests, "FlowLimitExceeded", "slow down")
			return
		}
		tokens = append(tokens, q.Get("NextToken"))
		switch q.Get("NextToken") {
		case "":
			writeResult(w, `{"Instances":[{"InstanceId":"i-1","InstanceName":"web-1"},{"InstanceId":"i-2"}],"NextToken":"t1"}`)
		case "t1":
			writeResult(w, `{"Instances":[{"InstanceId":"i-3"}],"NextToken":""}`)
		default:
			writeError(w, http.StatusBadRequest, "InvalidNextToken", "unexpected token")
		}
	}))
	defer srv.Close()
	c := New(2*time.Second, netguard.Policy{})
	sink := &memSink{}
	if err := c.Discover(context.Background(), newSource(`{"regions":["cn-beijing"],"access_key_id":"ak","endpoint":%q}`, srv.URL), secret, sink); err != nil {
		t.Fatalf("Discover() error = %v", err)
	}
	if !slices.Equal(tokens, []string{"", "t1"}) {
		t.Fatalf("tokens requested = %v", tokens)
	}
	var got []string
	for _, r := range sink.items {
		got = append(got, r.ExternalID+"="+r.Name)
	}
	if !slices.Equal(got, []string{"i-1=web-1", "i-2=i-2", "i-3=i-3"}) {
		t.Fatalf("resources = %v", got)
	}
}

// 5xx 重试后成功；重试次数有上限。
func TestCollector_RetriesServerErrors(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		failures  int32
		wantCalls int32
		wantErr   string
	}{
		{failures: 2, wantCalls: 3},
		{failures: 5, wantCalls: maxRetries, wantErr: "InternalError"},
	} {
		var calls atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			if calls.Add(1) <= tc.failures {
				writeError(w, http.StatusInternalServerError, "InternalError", "oops")
				return
			}
			writeResult(w, `{"Instances":[{"InstanceId":"i-1"}]}`)
		}))
		c := New(2*time.Second, netguard.Policy{})
		sink := &memSink{}
		err := c.Discover(context.Background(), newSource(`{"regions":["cn-beijing"],"access_key_id":"ak","endpoint":%q}`, srv.URL), "sk", sink)
		srv.Close()
		if tc.wantErr == "" && (err != nil || len(sink.items) != 1) {
			t.Fatalf("Discover() error = %v, items = %d", err, len(sink.items))
		}
		if tc.wantErr != "" && (err == nil || !strings.Contains(err.Error(), tc.wantErr)) {
			t.Fatalf("Discover() error = %v, want %s", err, tc.wantErr)
		}
		if calls.Load() != tc.wantCalls {
			t.Fatalf("calls = %d, want %d", calls.Load(), tc.wantCalls)
		}
	}
}

// 鉴权失败（4xx）不重试；错误里带厂商的错误码，不带密钥。带 200 返回的业务错误同样算失败。
func TestCollector_DoesNotRetryClientErrors(t *testing.T) {
	t.Parallel()
	for _, status := range []int{http.StatusForbidden, http.StatusOK} {
		var calls atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			calls.Add(1)
			writeError(w, status, "AccessDenied", "User is not authorized")
		}))
		c := New(2*time.Second, netguard.Policy{})
		err := c.Discover(context.Background(), newSource(`{"regions":["cn-beijing"],"access_key_id":"ak","endpoint":%q}`, srv.URL), "top-secret", &memSink{})
		srv.Close()
		if err == nil || !strings.Contains(err.Error(), "AccessDenied") || !strings.Contains(err.Error(), "region cn-beijing: cloud_host:") {
			t.Fatalf("status %d: Discover() error = %v", status, err)
		}
		if strings.Contains(err.Error(), "top-secret") {
			t.Fatalf("error leaks the secret: %v", err)
		}
		if calls.Load() != 1 {
			t.Fatalf("status %d: calls = %d, want 1", status, calls.Load())
		}
	}
}

// 网络错误（连不上）会重试，最终的错误里没有密钥与签名：它们只在请求头里，不在地址里。
func TestCollector_NetworkErrorHidesCredentials(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	endpoint := srv.URL
	srv.Close()
	c := New(time.Second, netguard.Policy{})
	err := c.Discover(context.Background(), newSource(`{"regions":["cn-beijing"],"access_key_id":"AKLTexample","endpoint":%q}`, endpoint), "top-secret", &memSink{})
	if err == nil || !strings.Contains(err.Error(), "request failed") {
		t.Fatalf("Discover() error = %v", err)
	}
	for _, leak := range []string{"top-secret", "AKLTexample", "Signature"} {
		if strings.Contains(err.Error(), leak) {
			t.Fatalf("error leaks %q: %v", leak, err)
		}
	}
}

// 续页凭证不前进（服务端一直返回同一个）当作失败，不无限翻页。
func TestCollector_StuckTokenFails(t *testing.T) {
	t.Parallel()
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		writeResult(w, `{"Instances":[{"InstanceId":"i-1"}],"NextToken":"same"}`)
	}))
	defer srv.Close()
	c := New(2*time.Second, netguard.Policy{})
	err := c.Discover(context.Background(), newSource(`{"regions":["cn-beijing"],"access_key_id":"ak","endpoint":%q}`, srv.URL), "sk", &memSink{})
	if err == nil || !strings.Contains(err.Error(), "next token repeated") || calls.Load() != 2 {
		t.Fatalf("Discover() error = %v, calls = %d", err, calls.Load())
	}
}

// 429 / 5xx 的响应体不是 JSON（网关页）也重试；带了 Error 就算失败（错误码为空或不是字符串也一样）；非 200 一律是失败。
func TestCollector_OddResponses(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		status    int
		body      string
		failures  int32
		wantErr   string
		wantCalls int32
	}{
		"429 html then ok":        {http.StatusTooManyRequests, "<html>slow down</html>", 1, "", 2},
		"502 html then ok":        {http.StatusBadGateway, "<html>bad gateway</html>", 2, "", 3},
		"429 html forever":        {http.StatusTooManyRequests, "<html>slow down</html>", 9, "decode response (status 429)", maxRetries},
		"error without code":      {http.StatusOK, `{"ResponseMetadata":{"Error":{"Message":"boom"}}}`, 9, "(boom) status 200", 1},
		"error code not a string": {http.StatusOK, `{"ResponseMetadata":{"Error":{"CodeN":100013,"Code":403}}}`, 9, "volcengine: 403 () status 200", 1},
		"403 html":                {http.StatusForbidden, "<html>denied</html>", 9, "decode response (status 403)", 1},
		"404 without error":       {http.StatusNotFound, `{"ResponseMetadata":{}}`, 9, "unexpected response status 404", 1},
	} {
		var calls atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			if calls.Add(1) <= tc.failures {
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.body))
				return
			}
			writeResult(w, `{"Instances":[{"InstanceId":"i-1"}]}`)
		}))
		sink := &memSink{}
		err := New(2*time.Second, netguard.Policy{}).Discover(context.Background(),
			newSource(`{"regions":["cn-beijing"],"access_key_id":"ak","endpoint":%q}`, srv.URL), "sk", sink)
		srv.Close()
		if tc.wantErr == "" && (err != nil || len(sink.items) != 1) {
			t.Errorf("%s: Discover() error = %v, items = %d", name, err, len(sink.items))
		}
		if tc.wantErr != "" && (err == nil || !strings.Contains(err.Error(), tc.wantErr)) {
			t.Errorf("%s: Discover() error = %v, want %q", name, err, tc.wantErr)
		}
		if calls.Load() != tc.wantCalls {
			t.Errorf("%s: calls = %d, want %d", name, calls.Load(), tc.wantCalls)
		}
	}
}

// 超过上限的响应是明确的错误，不重试，也不拿截断的内容去解析。
func TestCollector_ResponseTooLarge(t *testing.T) {
	t.Parallel()
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		// 截到上限处恰好是一段合法的 JSON 前缀也不行。
		_, _ = w.Write([]byte(`{"ResponseMetadata":{},"Result":{"Instances":[],"Pad":"`))
		_, _ = w.Write(bytes.Repeat([]byte("x"), maxBody))
		_, _ = w.Write([]byte(`"}}`))
	}))
	defer srv.Close()
	sink := &memSink{}
	err := New(5*time.Second, netguard.Policy{}).Discover(context.Background(),
		newSource(`{"regions":["cn-beijing"],"access_key_id":"ak","endpoint":%q}`, srv.URL), "sk", sink)
	if err == nil || !strings.Contains(err.Error(), "response too large") || calls.Load() != 1 || len(sink.items) != 0 {
		t.Fatalf("Discover() error = %v, calls = %d", err, calls.Load())
	}
}

// 服务端给的错误文本进错误信息前截短。
func TestCollector_ClipsServerText(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		writeError(w, http.StatusBadRequest, strings.Repeat("C", 5000), strings.Repeat("错", 5000))
	}))
	defer srv.Close()
	err := New(2*time.Second, netguard.Policy{}).Discover(context.Background(),
		newSource(`{"regions":["cn-beijing"],"access_key_id":"ak","endpoint":%q}`, srv.URL), "sk", &memSink{})
	if err == nil || len(err.Error()) > 600 || !utf8.ValidString(err.Error()) || !strings.Contains(err.Error(), "status 400") {
		t.Fatalf("Discover() error length = %d, err = %v", len(err.Error()), err)
	}
	if got := clip("short"); got != "short" {
		t.Fatalf("clip(short) = %q", got)
	}
}

// 配置不合法、响应不是 JSON 都是失败。
func TestCollector_BadInput(t *testing.T) {
	t.Parallel()
	c := New(2*time.Second, netguard.Policy{})
	if err := c.Discover(context.Background(), newSource(`{"regions":`), "sk", &memSink{}); err == nil {
		t.Fatal("invalid config must fail")
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("<html>gateway</html>"))
	}))
	defer srv.Close()
	err := c.Discover(context.Background(), newSource(`{"regions":["cn-beijing"],"access_key_id":"ak","endpoint":%q}`, srv.URL), "sk", &memSink{})
	if err == nil || !strings.Contains(err.Error(), "decode response") {
		t.Fatalf("Discover() error = %v", err)
	}
}

func TestCollector_Provider(t *testing.T) {
	t.Parallel()
	if got := New(time.Second, netguard.Policy{}).Provider(); got != cmdbcontract.ProviderVolcengine {
		t.Fatalf("Provider() = %s", got)
	}
}
