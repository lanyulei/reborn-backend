// Package baidu 百度智能云采集器：REST 风格 API（GET + JSON），bce-auth-v1 签名（HMAC-SHA256，放在
// Authorization 头），marker 分页全量拉取。只用标准库：签名算法稳定、可审计，避免引入庞大的 SDK 依赖树。
//
// 采集哪些资源由采集源配置的 resources 决定（缺省只有云主机），各自映射到一个内置类型（见 resources.go）：
// 云主机 cloud_host（BCC GET /v2/instance）、云数据库 cloud_database（RDS GET /v1/instance）、
// 云硬盘 cloud_disk（CDS GET /v2/volume）、专有网络 cloud_vpc（VPC GET /v1/vpc）、子网 cloud_subnet
// （VPC GET /v1/subnet）、弹性公网 IP cloud_eip（EIP GET /v1/eip）、
// 安全组 cloud_security_group（BCC GET /v2/securityGroup）。
//
// 百度智能云的接口不带地域参数，地域只体现在接入地址的主机名里（bcc.bj.baidubce.com）：配置了自定义
// endpoint 时所有地域的请求都发到同一个地址，对端分不出地域，所以自定义 endpoint 只适合配一个地域。
package baidu

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/lanyulei/reborn/backend/cmdb/internal/biz"
	"github.com/lanyulei/reborn/backend/cmdb/internal/data/collector/attrs"
	"github.com/lanyulei/reborn/backend/kit/cmdbcontract"
	"github.com/lanyulei/reborn/backend/kit/netguard"
)

const (
	// pageSize 每页条数（maxKeys，接口上限 1000）。取小一些：安全组列表把每条规则都带在响应里，一页太大
	// 容易超出请求超时与响应体上限；marker 分页多翻几页没有额外代价。
	pageSize   = 100
	maxPages   = 10000
	maxRetries = 3
	maxBody    = 8 << 20
	// maxErrText 错误信息里引用服务端文本（错误码、说明、marker）的长度上限：错误会落进运行记录并随通知外发。
	maxErrText = 200

	authVersion = "bce-auth-v1"
	// expireSeconds 签名有效期（秒），与官方 SDK 的缺省值一致。
	expireSeconds = 1800
	// timeFormat 签名时间戳与 x-bce-date 头的写法（UTC）。
	timeFormat = "2006-01-02T15:04:05Z"
)

// product 一个云产品的接口：缺省接入地址的主机名前缀。专有网络、子网的接口与云主机在同一个地址上（bcc）。
type product struct{ host string }

var (
	bcc = product{host: "bcc"}
	eip = product{host: "eip"}
	rds = product{host: "rds"}
)

// Collector implements biz.Collector（provider=baidu）。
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
func (c *Collector) Provider() string { return cmdbcontract.ProviderBaidu }

// apiError 失败响应里的错误码与说明。
type apiError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

// Discover implements biz.Collector：逐个地域、逐类资源按页拉取。任何一个地域的任何一类资源失败整次即失败
// （不进入对账）——把失败的当成「没有」会让那些资源被判消失。多地域里某类资源一条都没采到的地域报给 sink
// （biz.ScopeSink），由执行器做按地域的空集保护。
func (c *Collector) Discover(ctx context.Context, src *biz.Source, credential string, sink biz.Sink) error {
	decoded, err := cmdbcontract.DecodeConfig(cmdbcontract.ProviderBaidu, src.Config)
	if err != nil {
		return err
	}
	cfg, ok := decoded.(*cmdbcontract.CloudConfig)
	if !ok {
		return errors.New("baidu: unexpected config type")
	}
	regions := cfg.RegionList()
	for _, region := range regions {
		for _, model := range cfg.ResourceList() {
			list, ok := listers[model]
			if !ok {
				return fmt.Errorf("baidu: resource type %q is not supported", model)
			}
			seen, err := list(ctx, c, cfg, region, credential, sink)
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

// endpointFor 某个产品在某个地域的接入地址：配置了 endpoint 就都发到它（私有化 / 测试）；否则是
// https://<产品>.<地域>.baidubce.com（地域是 bj / gz / su 这样的短代码）。
func endpointFor(cfg *cmdbcontract.CloudConfig, p product, region string) string {
	if cfg.Endpoint != "" {
		return strings.TrimRight(cfg.Endpoint, "/")
	}
	return "https://" + p.host + "." + region + ".baidubce.com"
}

// listing 一类资源的分页列表接口：产品、路径（含 API 版本）、响应里装条目的键，怎么把一条转成资源
// （返回 nil 表示这一条不采集）。
type listing[T any] struct {
	product product
	path    string
	key     string
	convert func(item *T, region string) *biz.Resource
}

// decodePage 解出一页的条目、是否还有后续、下一页的 marker。翻页用的字段严格解码（类型不对即报错），
// 拿不准「是不是最后一页」的响应报错：采集返回成功等于「这就是全部」，没列出来的资源会被判消失。
//   - 200 的响应体里带着非空 code（错误体）报错；
//   - 是否还有后续读 isTruncated，云硬盘接口的文档示例里叫 truncated，两个名字都认（任一为 true 即还有）；
//     两个都没有时看 nextMarker：文档说它只在还有后续时出现，有就继续、没有就是最后一页；
//   - 装条目的键不存在或是 null：第一页且没有任何「还有后续」的信号时当作没有资源（一条都没采到的类型不做
//     消失判定，接受它是安全的，否则没有这类资源的地域会一直失败）；其余情况报错（空数组才是「没有」）。
func decodePage[T any](raw []byte, key string, first bool) (items []T, more bool, next string, err error) {
	var head struct {
		Code        json.RawMessage `json:"code"`
		Message     attrs.String    `json:"message"`
		IsTruncated *bool           `json:"isTruncated"`
		Truncated   *bool           `json:"truncated"`
		NextMarker  *string         `json:"nextMarker"`
	}
	if err := json.Unmarshal(raw, &head); err != nil {
		return nil, false, "", err
	}
	if code := strings.Trim(string(head.Code), `"`); code != "" && code != "null" {
		return nil, false, "", fmt.Errorf("error body with status 200: %s (%s)", clip(code), clip(string(head.Message)))
	}
	if head.NextMarker != nil {
		next = *head.NextMarker
	}
	if head.IsTruncated == nil && head.Truncated == nil {
		more = next != ""
	} else {
		more = (head.IsTruncated != nil && *head.IsTruncated) || (head.Truncated != nil && *head.Truncated)
	}
	var body map[string]json.RawMessage
	if err := json.Unmarshal(raw, &body); err != nil {
		return nil, false, "", err
	}
	list, ok := body[key]
	if !ok || string(list) == "null" {
		if first && !more && next == "" {
			return nil, false, "", nil
		}
		return nil, false, "", fmt.Errorf("listing incomplete: response has no %q", key)
	}
	if err := json.Unmarshal(list, &items); err != nil {
		return nil, false, "", err
	}
	return items, more, next, nil
}

// run 拉取一个地域的全部条目并写入 sink，返回写入的条数。只有服务端明确说没有后续了才算拉完。
func run[T any](ctx context.Context, c *Collector, l listing[T], cfg *cmdbcontract.CloudConfig, region, secret string, sink biz.Sink) (int, error) {
	endpoint := endpointFor(cfg, l.product, region)
	seen, fetched, marker := 0, 0, ""
	visited := map[string]struct{}{"": {}}
	for page := 0; page < maxPages; page++ {
		raw, err := c.call(ctx, endpoint, cfg.AccessKeyID, secret, l.path, marker)
		if err != nil {
			return seen, err
		}
		items, more, next, err := decodePage[T](raw, l.key, page == 0)
		if err != nil {
			return seen, fmt.Errorf("baidu: decode %s response: %w", l.path, err)
		}
		fetched += len(items)
		for i := range items {
			res := l.convert(&items[i], region)
			if res == nil {
				continue
			}
			if err := sink.Put(ctx, res); err != nil {
				return seen, err
			}
			seen++
		}
		if !more {
			return seen, nil
		}
		// 还有后续却没给 marker、或给了一个用过的（原地不动 / 成环）：再翻只会重复，停下又不完整，只能报错。
		// 空页但 marker 在前进的继续翻（页数有上限）。
		if next == "" {
			return seen, fmt.Errorf("baidu: GET %s: listing incomplete: truncated without nextMarker after %d items", l.path, fetched)
		}
		if _, dup := visited[next]; dup {
			return seen, fmt.Errorf("baidu: GET %s: listing incomplete: nextMarker %q repeats after %d items", l.path, clip(next), fetched)
		}
		visited[next] = struct{}{}
		marker = next
	}
	return seen, fmt.Errorf("baidu: GET %s: listing incomplete: too many pages (>%d)", l.path, maxPages)
}

// call 调一次列表接口的一页，返回响应体；单页 5xx / 429 / 网络错误重试 ≤ maxRetries 次（不看响应体长什么样，
// 网关的 HTML 页也重试），每次重试重新取时间、重新签名。
func (c *Collector) call(ctx context.Context, endpoint, accessKeyID, secret, path, marker string) ([]byte, error) {
	var lastErr error
	for attempt := 0; attempt < maxRetries; attempt++ {
		if attempt > 0 {
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(time.Duration(attempt) * 500 * time.Millisecond):
			}
		}
		raw, retry, err := c.callOnce(ctx, endpoint, accessKeyID, secret, path, marker)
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

// callOnce 单次请求；retry 标记是否可重试（5xx / 网络错误 / 限流）。签名在 Authorization 头里，不进 URL，
// 请求失败的错误信息（带 URL）里没有凭据。
func (c *Collector) callOnce(ctx context.Context, endpoint, accessKeyID, secret, path, marker string) ([]byte, bool, error) {
	query := map[string]string{"maxKeys": strconv.Itoa(pageSize)}
	if marker != "" {
		query["marker"] = marker
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint+path+"?"+CanonicalQuery(query), nil)
	if err != nil {
		return nil, false, err
	}
	now := c.now().UTC()
	date := now.Format(timeFormat)
	req.Header.Set("Accept", "application/json")
	req.Header.Set("x-bce-date", date)
	// 路径取请求实际发出的那一个：自定义 endpoint 可能自带路径前缀，签名要覆盖完整路径。
	req.Header.Set("Authorization", Sign(accessKeyID, secret, http.MethodGet, req.URL.Path, query,
		map[string]string{"host": req.URL.Host, "x-bce-date": date}, now))
	resp, err := c.client.Do(req)
	if err != nil {
		return nil, true, fmt.Errorf("baidu: request failed: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	// 多读一个字节：超出上限的响应明确报错（不重试，再来一次还是这么大），不拿截断的响应体去解码。
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxBody+1))
	if err != nil {
		return nil, true, fmt.Errorf("baidu: read response: %w", err)
	}
	if len(body) > maxBody {
		return nil, false, fmt.Errorf("baidu: response too large (>%d bytes, status %d)", maxBody, resp.StatusCode)
	}
	if resp.StatusCode != http.StatusOK {
		retry := resp.StatusCode >= 500 || resp.StatusCode == http.StatusTooManyRequests
		var out apiError
		// 网关层的失败（502 的 HTML 页等）不是约定的 JSON，只报状态码。
		if json.Unmarshal(body, &out) != nil || out.Code == "" {
			return nil, retry, fmt.Errorf("baidu: status %d", resp.StatusCode)
		}
		return nil, retry, fmt.Errorf("baidu: %s (%s) status %d", clip(out.Code), clip(out.Message), resp.StatusCode)
	}
	return body, false, nil
}

// clip 把服务端给的文本截到 maxErrText 字节以内再放进错误信息。
func clip(s string) string {
	if len(s) <= maxErrText {
		return s
	}
	return strings.ToValidUTF8(s[:maxErrText], "") + "..."
}

// uriEncode 百度智能云的规范编码：RFC 3986 的非保留字符（字母、数字、- _ . ~）原样，其余按字节编码成
// 大写的 %XX；encodeSlash 为 false 时 / 也原样（用于路径）。
func uriEncode(s string, encodeSlash bool) string {
	const upperHex = "0123456789ABCDEF"
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		ch := s[i]
		switch {
		case ch >= 'A' && ch <= 'Z', ch >= 'a' && ch <= 'z', ch >= '0' && ch <= '9',
			ch == '-', ch == '_', ch == '.', ch == '~', ch == '/' && !encodeSlash:
			b.WriteByte(ch)
		default:
			b.WriteByte('%')
			b.WriteByte(upperHex[ch>>4])
			b.WriteByte(upperHex[ch&0x0f])
		}
	}
	return b.String()
}

// CanonicalQuery 规范查询串：键与值各自编码成 key=value（值为空是 key=），按编码后的整项排序用 & 连接；
// authorization 参数不参与。请求实际发出的查询串也用它，保证与签名里的一致。
func CanonicalQuery(params map[string]string) string {
	items := make([]string, 0, len(params))
	for k, v := range params {
		if strings.EqualFold(k, "authorization") {
			continue
		}
		items = append(items, uriEncode(k, true)+"="+uriEncode(v, true))
	}
	sort.Strings(items)
	return strings.Join(items, "&")
}

func hmacSHA256Hex(key, msg string) string {
	mac := hmac.New(sha256.New, []byte(key))
	mac.Write([]byte(msg))
	return hex.EncodeToString(mac.Sum(nil))
}

// Sign 计算 bce-auth-v1 的 Authorization 头：
//
//	前缀    = bce-auth-v1/{accessKeyID}/{UTC 时间}/{有效期秒数}
//	派生密钥 = HMAC-SHA256-HEX(secret, 前缀)
//	签名    = HMAC-SHA256-HEX(派生密钥, method \n 规范路径 \n 规范查询串 \n 规范头)
//	结果    = 前缀/{参与签名的头名，分号连接}/签名
//
// headers 里的头全部参与签名（至少要有 host），头名转小写，值为空的忽略；结果里总是列出参与签名的头名，
// 不依赖服务端的缺省集合。
func Sign(accessKeyID, secret, method, path string, query, headers map[string]string, now time.Time) string {
	prefix := authVersion + "/" + accessKeyID + "/" + now.UTC().Format(timeFormat) + "/" + strconv.Itoa(expireSeconds)
	names := make([]string, 0, len(headers))
	lines := make([]string, 0, len(headers))
	for k, v := range headers {
		name, value := strings.ToLower(k), strings.TrimSpace(v)
		if value == "" {
			continue
		}
		names = append(names, name)
		lines = append(lines, uriEncode(name, true)+":"+uriEncode(value, true))
	}
	sort.Strings(names)
	sort.Strings(lines)
	canonical := method + "\n" + "/" + uriEncode(strings.TrimPrefix(path, "/"), false) + "\n" +
		CanonicalQuery(query) + "\n" + strings.Join(lines, "\n")
	return prefix + "/" + strings.Join(names, ";") + "/" + hmacSHA256Hex(hmacSHA256Hex(secret, prefix), canonical)
}
