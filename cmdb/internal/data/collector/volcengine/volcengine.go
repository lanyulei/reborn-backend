// Package volcengine 火山引擎采集器：OpenAPI（Action + Version 放在查询串里），HMAC-SHA256 签名放在
// Authorization 请求头，分页全量拉取。只用标准库：签名算法稳定、可审计，避免引入庞大的 SDK 依赖树。
//
// 采集哪些资源由采集源配置的 resources 决定（缺省只有云主机），各自映射到一个内置类型（见 resources.go）：
// 云主机 cloud_host（ECS DescribeInstances）、云数据库 cloud_database（RDS MySQL DescribeDBInstances）、
// 云硬盘 cloud_disk（EBS DescribeVolumes）、专有网络 cloud_vpc（VPC DescribeVpcs）、子网 cloud_subnet
// （VPC DescribeSubnets）、弹性公网 IP cloud_eip（VPC DescribeEipAddresses）、
// 安全组 cloud_security_group（VPC DescribeSecurityGroups）。
package volcengine

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"time"

	"github.com/lanyulei/reborn/backend/cmdb/internal/biz"
	"github.com/lanyulei/reborn/backend/cmdb/internal/data/collector/attrs"
	"github.com/lanyulei/reborn/backend/kit/cmdbcontract"
	"github.com/lanyulei/reborn/backend/kit/netguard"
)

const (
	// defaultEndpoint 统一接入地址：请求发到哪个地域由签名里的地域决定，不看域名。
	defaultEndpoint = "https://open.volcengineapi.com"
	endpointSuffix  = ".volcengineapi.com"
	pageSize        = 100
	maxPages        = 10000
	maxRetries      = 3
	maxBody         = 8 << 20

	algorithm   = "HMAC-SHA256"
	dateLayout  = "20060102T150405Z"
	contentJSON = "application/json; charset=utf-8"
)

// product 一个云产品的接口：签名用的服务名（地域接入地址里的产品段也由它得出）与 API 版本。
type product struct{ service, version string }

var (
	ecs = product{service: "ecs", version: "2020-04-01"}
	ebs = product{service: "storage_ebs", version: "2020-04-01"}
	vpc = product{service: "vpc", version: "2020-04-01"}
	rds = product{service: "rds_mysql", version: "2022-01-01"}
)

// regionalOnly 统一接入地址不服务的地域（与官方 SDK 的名单一致），它们只能用各地域自己的接入地址。
var regionalOnly = map[string]bool{
	"cn-beijing-autodriving":  true,
	"cn-shanghai-autodriving": true,
	"cn-beijing-selfdrive":    true,
	"ap-southeast-2":          true,
	"ap-southeast-3":          true,
}

// Collector implements biz.Collector（provider=volcengine）。
type Collector struct {
	client *http.Client
	now    func() time.Time
}

// New new a Collector（连接复用、禁跳转、请求级超时）；policy 是 endpoint 的出站策略（kit/netguard，
// 每次建连时对解析出的地址判定）。
func New(timeout time.Duration, policy netguard.Policy) *Collector {
	return &Collector{
		client: &http.Client{
			Timeout: timeout,
			Transport: netguard.NewDialer(policy, timeout).Transport(&http.Transport{
				MaxIdleConns: 16, MaxIdleConnsPerHost: 4, IdleConnTimeout: 90 * time.Second, TLSHandshakeTimeout: timeout,
			}),
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
		now: time.Now,
	}
}

// Provider implements biz.Collector.
func (c *Collector) Provider() string { return cmdbcontract.ProviderVolcengine }

// Discover implements biz.Collector：逐个地域、逐类资源按页拉取。任何一个地域的任何一类资源失败整次即失败
// （不进入对账）——把失败的当成「没有」会让那些资源被判消失。多地域里某类资源一条都没采到的地域报给 sink
// （biz.ScopeSink），由执行器做按地域的空集保护。
func (c *Collector) Discover(ctx context.Context, src *biz.Source, credential string, sink biz.Sink) error {
	cfg, err := cmdbcontract.DecodeConfig(cmdbcontract.ProviderVolcengine, src.Config)
	if err != nil {
		return err
	}
	vc, ok := cfg.(*cmdbcontract.CloudConfig)
	if !ok {
		return errors.New("volcengine: unexpected config type")
	}
	regions := vc.RegionList()
	for _, region := range regions {
		for _, model := range vc.ResourceList() {
			list, ok := listers[model]
			if !ok {
				return fmt.Errorf("volcengine: resource type %q is not supported", model)
			}
			seen, err := list(ctx, c, vc, region, credential, sink)
			if err != nil {
				return fmt.Errorf("region %s: %s: %w", region, model, err)
			}
			if seen == 0 && len(regions) > 1 {
				biz.ReportEmptyScope(sink, model, cmdbcontract.RegionAttr, region)
			}
		}
	}
	return nil
}

// endpointFor 某个产品在某个地域的接入地址：配置了 endpoint 就都发到它（私有化 / 测试）。否则与官方 SDK
// 一致——统一接入地址，只有它不服务的那几个地域用「产品.地域」的地址（服务名里的下划线换成连字符）。
func endpointFor(cfg *cmdbcontract.CloudConfig, p product, region string) string {
	switch {
	case cfg.Endpoint != "":
		return cfg.Endpoint
	case regionalOnly[region]:
		return "https://" + strings.ReplaceAll(strings.ToLower(p.service), "_", "-") + "." + region + endpointSuffix
	default:
		return defaultEndpoint
	}
}

// paging 列表接口的翻页方式：各产品不一样，同一个产品的新旧接口也不一样。
type paging int

const (
	// byToken NextToken + MaxResults：响应里的 NextToken 为空即末页。
	byToken paging = iota
	// byPage PageNumber + PageSize：累计条数达到响应里的总数即末页。
	byPage
)

// page 一页响应里取出的条目，以及判断是否还有下一页要用的续页凭证 / 总数（续页凭证翻页的接口报了总数时只用来核对）。
// items、total 用指针：响应里没有这个键（nil）与「空列表 / 0」是两回事——前者说明响应不完整，不能当成采完了。
type page[T any] struct {
	items *[]T
	next  string
	total *int
}

// listing 一类资源的分页列表接口：产品、动作、请求方法、翻页方式，怎么从一页响应的 Result 里取出条目，
// 怎么把一条转成资源。
type listing[T any] struct {
	product product
	action  string
	// method GET 时参数放查询串；POST 时参数放 JSON 请求体（RDS 只接受这种）。
	method  string
	paging  paging
	items   func(result []byte) (page[T], error)
	convert func(item *T, region string) *biz.Resource
}

// run 拉取一个地域的全部条目并写入 sink，返回条数。
func run[T any](ctx context.Context, c *Collector, l listing[T], cfg *cmdbcontract.CloudConfig, region, secret string, sink biz.Sink) (int, error) {
	req := request{
		endpoint: endpointFor(cfg, l.product, region), accessKeyID: cfg.AccessKeyID, secret: secret,
		product: l.product, action: l.action, method: l.method, region: region,
	}
	// Discover 返回 nil 即「这就是全部」，没列出来的资源会被判消失：凡是可能没拉全的状态一律报错，不能当成末页。
	// fetched 是写入 sink 的条数：同一个 ID 只算一次、只写一次（ids 记下本次列表见过的 ID）。
	// first 是第一次报出的总数；untrusted 表示这个总数已被响应自己否定（一页的条数或累计条数超过了它）。
	fetched, token, seenTokens, ids := 0, "", map[string]bool{}, map[string]bool{}
	var first *int
	untrusted := false
	for n := 1; n <= maxPages; n++ {
		if l.paging == byToken {
			req.params = map[string]any{"MaxResults": pageSize}
			if token != "" {
				req.params["NextToken"] = token
			}
		} else {
			req.params = map[string]any{"PageNumber": n, "PageSize": pageSize}
		}
		raw, err := c.call(ctx, &req)
		if err != nil {
			return fetched, err
		}
		// 成功的响应没有 Result（或是 null）时按「什么都没给」处理，由下面的规则决定算空还是算失败。
		var p page[T]
		if res := bytes.TrimSpace(raw); len(res) > 0 && string(res) != "null" {
			if p, err = l.items(raw); err != nil {
				return fetched, fmt.Errorf("volcengine: decode %s response: %w", l.action, err)
			}
		}
		var items []T
		if p.items != nil {
			items = *p.items
		}
		// 第一页为空且没有任何「还有」的信号（续页凭证、非零总数）：这个地域确实没有这类资源，不管厂商是用空数组、
		// 缺键还是 null 来表达。空结果不会触发消失判定，接受它是安全的；否则没有资源的地域会让每次采集都失败。
		if n == 1 && len(items) == 0 && p.next == "" && (p.total == nil || *p.total == 0) {
			return 0, nil
		}
		// 除此之外缺了列表键就是响应不完整。
		if p.items == nil {
			return fetched, fmt.Errorf("volcengine: %s: listing incomplete: response has no item list", l.action)
		}
		added := 0
		for i := range items {
			res := l.convert(&items[i], region)
			// 列表在翻页过程中有增删时，同一条可能在相邻两页各出现一次：不重复写、不重复计数。
			if ids[res.ExternalID] {
				continue
			}
			ids[res.ExternalID] = true
			if err := sink.Put(ctx, res); err != nil {
				return fetched, err
			}
			added++
		}
		fetched += added
		if p.total != nil && first == nil {
			first = p.total
		}
		if l.paging == byPage {
			switch {
			case p.total == nil:
				return fetched, fmt.Errorf("volcengine: %s: listing incomplete: response has no total", l.action)
			case *p.total != *first:
				// 翻页途中总数变了：列表有增删，后面的页会错位，可能有一条永远翻不到。下次采集再来。
				return fetched, fmt.Errorf("volcengine: %s: listing incomplete: total changed %d -> %d", l.action, *first, *p.total)
			}
			// 一页的条数或累计条数超过了总数：总数不可信，不拿它判断结束，一直翻到空页为止。
			untrusted = untrusted || len(items) > *first || fetched > *first
			switch {
			case untrusted && len(items) == 0, !untrusted && fetched >= *first:
				return fetched, nil
			case len(items) == 0:
				// 总数还没到就拿到空页：后面的条目没拿到。不满一页的非空页继续往下翻，由总数决定何时结束。
				return fetched, fmt.Errorf("volcengine: %s: listing incomplete: got %d of %d", l.action, fetched, *first)
			case added == 0:
				// 整页都是见过的：服务端没理会页码、又给了一遍旧页。累计条数再多也不说明拉全了。
				return fetched, fmt.Errorf("volcengine: %s: listing incomplete: page repeated, got %d of %d", l.action, fetched, *first)
			}
			continue
		}
		// 续页凭证翻页：只有凭证为空才是末页。
		switch {
		case p.next == "" && first != nil && fetched < *first:
			// 这些接口也支持旧的页码翻页并报总数：凭证为空但条数不到总数，说明服务端可能按页码方式只给了
			// 第一页。总数只用来核对，不用来判断结束。
			return fetched, fmt.Errorf("volcengine: %s: listing incomplete: got %d of %d", l.action, fetched, *first)
		case p.next == "":
			return fetched, nil
		case len(items) == 0:
			return fetched, fmt.Errorf("volcengine: %s: listing incomplete: empty page with a next token after %d items", l.action, fetched)
		case p.next == token || seenTokens[p.next]:
			// 凭证没有前进或绕回了以前的：再翻只会拿到重复的页，永远到不了末页。
			return fetched, fmt.Errorf("volcengine: %s: listing incomplete: next token repeated after %d items", l.action, fetched)
		}
		seenTokens[p.next] = true
		token = p.next
	}
	return fetched, fmt.Errorf("volcengine: %s: listing incomplete: too many pages (>%d)", l.action, maxPages)
}

// maxErrText 错误信息里引用服务端文本的上限（字节）：错误会写进运行记录并随通知外发，不能任由对端撑大。
const maxErrText = 200

// clip 把服务端给的文本截到 maxErrText 字节以内（不截断半个字符）。
func clip(s string) string {
	if len(s) <= maxErrText {
		return s
	}
	return strings.ToValidUTF8(s[:maxErrText], "") + "…"
}

// request 一次列表调用：发到哪、用谁的密钥签、调哪个产品的哪个动作、带哪些参数。
type request struct {
	endpoint, accessKeyID, secret string
	product                       product
	action, method, region        string
	params                        map[string]any
}

// envelope 响应的外层：失败时 ResponseMetadata.Error 有值、没有 Result。
type envelope struct {
	ResponseMetadata struct {
		Error *struct {
			Code    attrs.String `json:"Code"`
			Message attrs.String `json:"Message"`
		} `json:"Error"`
	} `json:"ResponseMetadata"`
	Result json.RawMessage `json:"Result"`
}

// call 调一次列表接口的一页，返回响应里的 Result（成功的响应也可能没有 Result 或是 null，由调用方判断）；单页 5xx / 网络错误 / 限流重试 ≤ maxRetries 次。
func (c *Collector) call(ctx context.Context, r *request) ([]byte, error) {
	var lastErr error
	for attempt := 0; attempt < maxRetries; attempt++ {
		if attempt > 0 {
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(time.Duration(attempt) * 500 * time.Millisecond):
			}
		}
		raw, retry, err := c.callOnce(ctx, r)
		if err == nil {
			return raw, nil
		}
		lastErr = err
		if !retry || ctx.Err() != nil {
			break
		}
	}
	return nil, lastErr
}

// callOnce 单次请求；retry 标记是否可重试（5xx / 网络错误 / 限流）。签名与密钥标识都在请求头里，
// 查询串只有动作、版本与翻页参数，网络错误原样包装不会带出凭据。
func (c *Collector) callOnce(ctx context.Context, r *request) ([]byte, bool, error) {
	query := url.Values{"Action": {r.action}, "Version": {r.product.version}}
	var body []byte
	if r.method == http.MethodPost {
		var err error
		if body, err = json.Marshal(r.params); err != nil {
			return nil, false, err
		}
	} else {
		for k, v := range r.params {
			query.Set(k, fmt.Sprint(v))
		}
	}
	req, err := http.NewRequestWithContext(ctx, r.method, strings.TrimRight(r.endpoint, "/")+"/?"+canonicalQuery(query), bytes.NewReader(body))
	if err != nil {
		return nil, false, err
	}
	sum := sha256.Sum256(body)
	headers := map[string]string{
		"host":             signedHost(req.URL.Host),
		"x-date":           c.now().UTC().Format(dateLayout),
		"x-content-sha256": hex.EncodeToString(sum[:]),
	}
	if r.method == http.MethodPost {
		headers["content-type"] = contentJSON
		req.Header.Set("Content-Type", contentJSON)
	}
	req.Header.Set("X-Date", headers["x-date"])
	req.Header.Set("X-Content-Sha256", headers["x-content-sha256"])
	req.Header.Set("Authorization", Sign(r.method, req.URL.Path, query, headers, body, r.accessKeyID, r.secret, r.region, r.product.service))
	req.Header.Set("Accept", "application/json")
	resp, err := c.client.Do(req)
	if err != nil {
		return nil, true, fmt.Errorf("volcengine: request failed: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxBody+1))
	if err != nil {
		return nil, true, fmt.Errorf("volcengine: read response: %w", err)
	}
	// 超过上限的响应直接报错：截断后的内容不能拿去解析，重试也还是这么大。
	if len(raw) > maxBody {
		return nil, false, fmt.Errorf("volcengine: %s: response too large (>%d bytes)", r.action, maxBody)
	}
	// 429 与 5xx 不管响应体是什么（网关的 HTML 页也算）都重试。
	retry := resp.StatusCode >= 500 || resp.StatusCode == http.StatusTooManyRequests
	var out envelope
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, retry, fmt.Errorf("volcengine: decode response (status %d): %w", resp.StatusCode, err)
	}
	// 业务错误也可能随 200 返回：只要带了 Error 就是失败，哪怕错误码是空的。
	if e := out.ResponseMetadata.Error; e != nil {
		return nil, retry || e.Code == "FlowLimitExceeded", fmt.Errorf("volcengine: %s (%s) status %d", clip(string(e.Code)), clip(string(e.Message)), resp.StatusCode)
	}
	if resp.StatusCode != http.StatusOK {
		return nil, retry, fmt.Errorf("volcengine: unexpected response status %d", resp.StatusCode)
	}
	return out.Result, false, nil
}

// signedHost 参与签名的 Host：缺省端口（80 / 443）不算在内，与官方 SDK 一致。
func signedHost(host string) string {
	for _, port := range []string{":80", ":443"} {
		if h, ok := strings.CutSuffix(host, port); ok {
			return h
		}
	}
	return host
}

// canonicalQuery 规范化查询串：按参数名排序，RFC 3986 编码（空格 %20）。发出去的查询串也用它，
// 两边逐字节一致。
func canonicalQuery(query url.Values) string {
	return strings.ReplaceAll(query.Encode(), "+", "%20")
}

// canonicalPath 规范化资源路径：逐段 RFC 3986 编码，空路径当作 /。
func canonicalPath(path string) string {
	if path == "" {
		return "/"
	}
	parts := strings.Split(path, "/")
	for i, p := range parts {
		parts[i] = strings.ReplaceAll(url.QueryEscape(p), "+", "%20")
	}
	return strings.Join(parts, "/")
}

// Sign 计算 Authorization 请求头的值：
//
//	HMAC-SHA256 Credential=<ak>/<日期>/<地域>/<服务>/request, SignedHeaders=<头名>, Signature=<hex>
//
// headers 是参与签名的请求头（名字小写；必须有 host 与 x-date，日期取自 x-date），全部参与签名。
// 签名密钥由 secret 依次对日期、地域、服务、"request" 做 HMAC-SHA256 派生。
func Sign(method, path string, query url.Values, headers map[string]string, body []byte, accessKeyID, secret, region, service string) string {
	names := make([]string, 0, len(headers))
	for k := range headers {
		names = append(names, k)
	}
	sort.Strings(names)
	var canonicalHeaders strings.Builder
	for _, k := range names {
		canonicalHeaders.WriteString(k + ":" + strings.TrimSpace(headers[k]) + "\n")
	}
	signedHeaders := strings.Join(names, ";")
	payload := sha256.Sum256(body)
	canonicalRequest := strings.Join([]string{
		method, canonicalPath(path), canonicalQuery(query), canonicalHeaders.String(), signedHeaders, hex.EncodeToString(payload[:]),
	}, "\n")

	xDate := headers["x-date"]
	date := xDate
	if len(date) > 8 {
		date = date[:8]
	}
	scope := date + "/" + region + "/" + service + "/request"
	hashed := sha256.Sum256([]byte(canonicalRequest))
	stringToSign := strings.Join([]string{algorithm, xDate, scope, hex.EncodeToString(hashed[:])}, "\n")

	key := []byte(secret)
	for _, part := range []string{date, region, service, "request"} {
		key = hmacSHA256(key, part)
	}
	signature := hex.EncodeToString(hmacSHA256(key, stringToSign))
	return algorithm + " Credential=" + accessKeyID + "/" + scope + ", SignedHeaders=" + signedHeaders + ", Signature=" + signature
}

func hmacSHA256(key []byte, data string) []byte {
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte(data))
	return mac.Sum(nil)
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if v != "" {
			return v
		}
	}
	return ""
}
