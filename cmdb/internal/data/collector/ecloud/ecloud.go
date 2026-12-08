// Package ecloud 移动云采集器：OpenAPI 网关（ecloud.10086.cn）上的 REST 接口，签名在查询串里
// （SignatureVersion V2.0），分页全量拉取。只用标准库：签名算法照官方 SDK（ecloudsdkcore）与帮助中心
// 「签名机制」实现，可审计，不引入 SDK 依赖。
//
// 移动云的「地域」是资源池编号（Pool-Id，如 CIDC-RP-25）：所有产品、所有资源池都发到同一个网关，
// 资源池放在请求头 Pool-Id 里。
//
// 采集哪些资源由采集源配置的 resources 决定（缺省只有云主机），各自映射到一个内置类型（见 resources.go）：
// 云主机 cloud_host（ECS 查询实例详情列表）、云数据库 cloud_database（云数据库 MySQL 实例列表）、
// 云硬盘 cloud_disk（EBS 硬盘列表带挂载主机信息）、专有网络 cloud_vpc（VPC 列表）、子网 cloud_subnet
// （子网列表）、弹性公网 IP cloud_eip（公网 IP 列表含带宽）、安全组 cloud_security_group（安全组列表）。
package ecloud

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha1" //nolint:gosec // 移动云旧版签名方式 HmacSHA1（帮助中心示例用它），只用于核对官方示例
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/lanyulei/reborn/backend/cmdb/internal/biz"
	"github.com/lanyulei/reborn/backend/kit/cmdbcontract"
	"github.com/lanyulei/reborn/backend/kit/netguard"
)

const (
	// defaultEndpoint OpenAPI 网关：官方 SDK 缺省（CentralTransportEnabled）把所有产品、所有资源池的请求都发到这里。
	defaultEndpoint = "https://ecloud.10086.cn"
	pageSize        = 50
	maxPages        = 10000
	maxRetries      = 3
	maxBody         = 8 << 20

	// SignatureSHA256 官方 SDK（ecloudsdkcore 1.0.6）现在用的签名方式；SignatureSHA1 是帮助中心示例里的旧方式。
	SignatureSHA256  = "HmacSHA256"
	SignatureSHA1    = "HmacSHA1"
	signatureVersion = "V2.0"
	secretPrefix     = "BC_SIGNATURE&"
	timestampFormat  = "2006-01-02T15:04:05Z"
	stateOK          = "OK"
)

// beijing 移动云的时间都是北京时间：请求的 Timestamp 按东八区的墙上时间写（末尾的 Z 只是字面，官方 SDK
// 固定取 Asia/Shanghai，文档也要求运行环境是东八区），响应里不带时区的时间同样按它解释。
var beijing = time.FixedZone("CST", 8*3600)

// Collector implements biz.Collector（provider=ecloud）。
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
func (c *Collector) Provider() string { return cmdbcontract.ProviderEcloud }

// envelope 网关的统一响应：state 不是 OK 就是失败（HTTP 状态码可能仍是 200），数据在 body 里。
type envelope struct {
	State        string          `json:"state"`
	ErrorCode    string          `json:"errorCode"`
	ErrorMessage string          `json:"errorMessage"`
	Body         json.RawMessage `json:"body"`
}

// Discover implements biz.Collector：逐个资源池、逐类资源按页拉取；单页 5xx/网络错误重试 ≤3 次。
// 任何一个资源池的任何一类资源失败整次即失败（不进入对账）——把失败的当成「没有」会让那些资源被判消失。
// 多资源池里某类资源一条都没采到的资源池报给 sink（biz.ScopeSink），由执行器做按地域的空集保护。
func (c *Collector) Discover(ctx context.Context, src *biz.Source, credential string, sink biz.Sink) error {
	decoded, err := cmdbcontract.DecodeConfig(cmdbcontract.ProviderEcloud, src.Config)
	if err != nil {
		return err
	}
	cfg, ok := decoded.(*cmdbcontract.CloudConfig)
	if !ok {
		return errors.New("ecloud: unexpected config type")
	}
	regions := cfg.RegionList()
	for _, region := range regions {
		for _, model := range cfg.ResourceList() {
			list, ok := listers[model]
			if !ok {
				return fmt.Errorf("ecloud: resource type %q is not supported", model)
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

// endpointFor 接入地址：配置了 endpoint 就都发到它（私有化 / 测试），否则是 OpenAPI 网关。移动云不按产品、
// 资源池分域名——产品由路径区分（见各 listing 的 path），资源池由请求头 Pool-Id 区分。
func endpointFor(cfg *cmdbcontract.CloudConfig) string {
	if cfg.Endpoint != "" {
		return strings.TrimRight(cfg.Endpoint, "/")
	}
	return defaultEndpoint
}

// pageData 一页响应解码后的样子：条目、列表键在不在（null 算不在）、总数（没给是 nil）。
type pageData[T any] struct {
	items   []T
	present bool
	total   *int
}

// strictInt 严格解码的非负整数（数字或数字字符串）：总数决定「拉完了没有」，解不出来必须报错，
// 不能像次要字段那样宽松地当成 0。
type strictInt int

// UnmarshalJSON implements json.Unmarshaler.
func (v *strictInt) UnmarshalJSON(b []byte) error {
	n, err := strconv.Atoi(strings.Trim(strings.TrimSpace(string(b)), `"`))
	if err != nil || n < 0 {
		return fmt.Errorf("not a non-negative integer: %.32s", b)
	}
	*v = strictInt(n)
	return nil
}

// listing 一类资源的分页列表接口：方法与网关路径，第 page 页的查询参数（GET）或请求体（POST），
// 怎么从响应的 body 里取出一页，条目的 ID，怎么把一条转成资源（返回 nil 表示这条不采集，如已删除的）。
type listing[T any] struct {
	method  string
	path    string
	size    int
	query   func(page, size int) map[string]string
	body    func(page, size int) any
	items   func(raw json.RawMessage) (pageData[T], error)
	id      func(item *T) string
	convert func(item *T, region string) *biz.Resource
}

// run 拉取一个资源池的全部条目并写入 sink，返回写入的条数。
//
// 返回 nil 就等于说「这是完整的列表」，没列出来的会被判消失，所以拿不准完整的一律报错：只有不重复的条数
// 达到接口给的总数才算拉完；没拉够就遇到空页、缺列表、缺总数、整页都是见过的（接口没按页码翻页）都是错误。
// 唯一的例外是第一页就什么都没有（空数组、缺列表、body 为 null）——那是「这个资源池没有这类资源」。
func run[T any](ctx context.Context, c *Collector, l listing[T], cfg *cmdbcontract.CloudConfig, region, secret string, sink biz.Sink) (int, error) {
	endpoint := endpointFor(cfg)
	seen := 0
	ids := map[string]struct{}{}
	// first 第一页报的总数；trusted 为假表示总数与实际条数自相矛盾，只能翻到空页为止。
	first, trusted := 0, true
	for page := 1; page <= maxPages; page++ {
		var query map[string]string
		if l.query != nil {
			query = l.query(page, l.size)
		}
		var payload []byte
		if l.body != nil {
			var err error
			if payload, err = json.Marshal(l.body(page, l.size)); err != nil {
				return seen, err
			}
		}
		raw, err := c.call(ctx, endpoint, cfg.AccessKeyID, secret, region, l.method, l.path, query, payload)
		if err != nil {
			return seen, err
		}
		p, err := l.items(raw)
		if err != nil {
			return seen, fmt.Errorf("ecloud: decode %s response: %w", l.path, err)
		}
		if page == 1 && len(p.items) == 0 && (p.total == nil || *p.total == 0) {
			return 0, nil
		}
		if !p.present {
			return seen, fmt.Errorf("ecloud: %s: listing incomplete: page %d has no list (got %d)", l.path, page, len(ids))
		}
		if p.total == nil {
			return seen, fmt.Errorf("ecloud: %s: listing incomplete: page %d has no total (got %d)", l.path, page, len(ids))
		}
		if page == 1 {
			first = *p.total
		}
		// 翻页期间总数变了说明列表有增删：后面的页整体移位，可能有一条哪一页都没出现。这是暂时性的失败，下次再采。
		if *p.total != first {
			return seen, fmt.Errorf("ecloud: %s: listing incomplete: total changed %d -> %d", l.path, first, *p.total)
		}
		total, fresh := first, 0
		if len(p.items) > total {
			trusted = false
		}
		for i := range p.items {
			id := l.id(&p.items[i])
			if id == "" {
				return seen, fmt.Errorf("ecloud: %s: item without id on page %d", l.path, page)
			}
			// 翻页期间列表有增删时同一条可能出现两次：不重复写，也不重复计数。
			if _, dup := ids[id]; dup {
				continue
			}
			ids[id] = struct{}{}
			fresh++
			res := l.convert(&p.items[i], region)
			if res == nil {
				continue
			}
			if err := sink.Put(ctx, res); err != nil {
				return seen, err
			}
			seen++
		}
		// 条数比总数还多：这个总数不可信，不能凭它收尾。
		if len(ids) > total {
			trusted = false
		}
		switch {
		case len(p.items) == 0 && len(ids) >= total:
			return seen, nil
		case len(p.items) == 0:
			return seen, fmt.Errorf("ecloud: %s: listing incomplete: got %d of %d", l.path, len(ids), total)
		case fresh == 0:
			return seen, fmt.Errorf("ecloud: %s: listing incomplete: page %d repeated (got %d of %d)", l.path, page, len(ids), total)
		case trusted && len(ids) >= total:
			return seen, nil
		}
	}
	return seen, fmt.Errorf("ecloud: too many pages (>%d)", maxPages)
}

// redactQuery 去掉 *url.Error 里请求 URL 的 query。AccessKey / Signature / SignatureNonce 都在 query 里，
// 而 net/http 的错误只遮蔽 userinfo 里的口令：原样包装的话，DNS / 超时失败时它们会随错误信息写进任务与
// 运行记录，并经 cmdb.sync.failed 事件随邮件 / Webhook 外发（签名在时间戳有效期内可重放）。
// 错误链（Unwrap / Timeout）保持不变。
func redactQuery(err error) error {
	var ue *url.Error
	if !errors.As(err, &ue) {
		return err
	}
	i := strings.IndexByte(ue.URL, '?')
	if i < 0 {
		return err
	}
	return &url.Error{Op: ue.Op, URL: ue.URL[:i], Err: ue.Err}
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if v != "" {
			return v
		}
	}
	return ""
}

// call 调一次列表接口的一页，返回响应里的 body；单页 5xx / 网络错误 / 限流重试 ≤ maxRetries 次。
func (c *Collector) call(ctx context.Context, endpoint, accessKey, secret, region, method, path string, query map[string]string, payload []byte) (json.RawMessage, error) {
	var lastErr error
	for attempt := 0; attempt < maxRetries; attempt++ {
		if attempt > 0 {
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(time.Duration(attempt) * 500 * time.Millisecond):
			}
		}
		raw, retry, err := c.callOnce(ctx, endpoint, accessKey, secret, region, method, path, query, payload)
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

// callOnce 单次请求；retry 标记是否可重试（5xx / 网络错误 / 限流）。
func (c *Collector) callOnce(ctx context.Context, endpoint, accessKey, secret, region, method, path string, query map[string]string, payload []byte) (json.RawMessage, bool, error) {
	nonce := make([]byte, 16)
	if _, err := rand.Read(nonce); err != nil {
		return nil, false, err
	}
	u, err := url.Parse(endpoint + path)
	if err != nil {
		return nil, false, fmt.Errorf("ecloud: invalid endpoint: %w", err)
	}
	params := make(map[string]string, len(query)+5)
	for k, v := range query {
		params[k] = v
	}
	params["AccessKey"] = accessKey
	params["SignatureMethod"] = SignatureSHA256
	params["SignatureVersion"] = signatureVersion
	params["SignatureNonce"] = hex.EncodeToString(nonce)
	params["Timestamp"] = c.now().In(beijing).Format(timestampFormat)
	// 签的是实际发出去的路径（自定义 endpoint 带路径前缀时含前缀）。
	u.RawQuery = Encode(params) + "&Signature=" + percentEncode(Sign(method, u.Path, params, secret))

	var reader io.Reader
	if payload != nil {
		reader = bytes.NewReader(payload)
	}
	req, err := http.NewRequestWithContext(ctx, method, u.String(), reader)
	if err != nil {
		return nil, false, errors.New("ecloud: build request failed")
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("Pool-Id", region)
	if payload != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.client.Do(req)
	if err != nil {
		return nil, true, fmt.Errorf("ecloud: request failed: %w", redactQuery(err))
	}
	defer func() { _ = resp.Body.Close() }()
	// 多读一个字节：超过上限要明说，不能把截断的响应拿去解码。
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxBody+1))
	if err != nil {
		return nil, true, fmt.Errorf("ecloud: read response: %w", err)
	}
	tooLarge := len(body) > maxBody
	var out envelope
	decodeErr := errors.New("response too large")
	if !tooLarge {
		decodeErr = json.Unmarshal(body, &out)
	}
	if resp.StatusCode != http.StatusOK {
		retry := resp.StatusCode >= 500 || resp.StatusCode == http.StatusTooManyRequests
		if decodeErr != nil || (out.ErrorCode == "" && out.State == "") {
			return nil, retry, fmt.Errorf("ecloud: status %d", resp.StatusCode)
		}
		return nil, retry, fmt.Errorf("ecloud: %s %s (%s) status %d", out.State, out.ErrorCode, out.ErrorMessage, resp.StatusCode)
	}
	if tooLarge {
		return nil, false, fmt.Errorf("ecloud: response too large (>%d bytes)", maxBody)
	}
	if decodeErr != nil {
		return nil, false, fmt.Errorf("ecloud: decode response: %w", decodeErr)
	}
	// 失败也可能是 HTTP 200：state 不是 OK（含缺失）一律当失败，绝不能当成空列表——那会让资源被判消失。
	if out.State != stateOK {
		return nil, false, fmt.Errorf("ecloud: state %q %s (%s)", out.State, out.ErrorCode, out.ErrorMessage)
	}
	return out.Body, false, nil
}

// hmacHash 签名方式对应的哈希。
func hmacHash(method string) func() hash.Hash {
	if method == SignatureSHA1 {
		return sha1.New
	}
	return sha256.New
}

// percentEncode 移动云规范编码：RFC 3986（空格 %20、* %2A、~ 不编码）。
func percentEncode(s string) string {
	e := url.QueryEscape(s)
	e = strings.ReplaceAll(e, "+", "%20")
	e = strings.ReplaceAll(e, "*", "%2A")
	return strings.ReplaceAll(e, "%7E", "~")
}

// Encode 按键排序编码为规范查询串（不含 Signature）。
func Encode(params map[string]string) string {
	keys := make([]string, 0, len(params))
	for k := range params {
		if k != "Signature" {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	var b strings.Builder
	for i, k := range keys {
		if i > 0 {
			b.WriteByte('&')
		}
		b.WriteString(percentEncode(k))
		b.WriteByte('=')
		b.WriteString(percentEncode(params[k]))
	}
	return b.String()
}

// Sign 计算 V2.0 签名：hex(HMAC(“BC_SIGNATURE&”+secret, METHOD \n percentEncode(path) \n hex(sha256(规范查询串))))。
// HMAC 的哈希由 params 里的 SignatureMethod 决定：HmacSHA1 用 SHA-1，其余（HmacSHA256）用 SHA-256。
// params 是全部查询参数（公共参数 + 接口参数），其中的 Signature 键不参与；请求体不参与签名。
func Sign(method, path string, params map[string]string, secret string) string {
	digest := sha256.Sum256([]byte(Encode(params)))
	stringToSign := strings.ToUpper(method) + "\n" + percentEncode(path) + "\n" + hex.EncodeToString(digest[:])
	mac := hmac.New(hmacHash(params["SignatureMethod"]), []byte(secretPrefix+secret))
	mac.Write([]byte(stringToSign))
	return hex.EncodeToString(mac.Sum(nil))
}
