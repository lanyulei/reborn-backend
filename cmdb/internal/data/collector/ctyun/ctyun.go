// Package ctyun 天翼云采集器：OpenAPI（EOP 网关，GET 带查询串或 POST 带 JSON），EOP 签名（HMAC-SHA256，放在
// Eop-Authorization 头），按页码全量拉取。只用标准库：签名算法稳定、可审计，避免引入庞大的 SDK 依赖树。
//
// 采集哪些资源由采集源配置的 resources 决定（缺省只有云主机），各自映射到一个内置类型（见 resources.go）：
// 云主机 cloud_host（ECS POST /v4/ecs/describe-instances）、云数据库 cloud_database（关系数据库 MySQL 版
// POST /RDS2/v1/open-api/instance/instance-list）、云硬盘 cloud_disk（EBS GET /v4/ebs/list-ebs）、
// 专有网络 cloud_vpc（VPC GET /v4/vpc/new-list）、子网 cloud_subnet（VPC GET /v4/vpc/new-list-subnet）、
// 弹性公网 IP cloud_eip（VPC POST /v4/eip/new-list）、安全组 cloud_security_group
// （VPC GET /v4/vpc/new-query-security-groups）。
//
// 天翼云的「地域」是资源池 ID（bb9fdb42056f11eda1610242ac110002 这样的一长串），随请求参数（regionID）或请求头
// （云数据库的 regionId）带上，不在接入地址的主机名里：各产品只有一个全局接入地址。
package ctyun

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/lanyulei/reborn/backend/cmdb/internal/biz"
	"github.com/lanyulei/reborn/backend/cmdb/internal/data/collector/attrs"
	"github.com/lanyulei/reborn/backend/kit/cmdbcontract"
	"github.com/lanyulei/reborn/backend/kit/netguard"
)

const (
	maxPages   = 10000
	maxRetries = 3
	maxBody    = 8 << 20

	// statusOK 响应信封里表示成功的 statusCode（失败是 900）。
	statusOK = 800
	// dateFormat eop-date 头的写法：北京时间，末尾的 Z 是字面量（官方 SDK 如此，不是 UTC）。
	dateFormat = "20060102T150405Z"
)

// beijing eop-date 用的时区。固定偏移，不依赖运行环境里有没有时区数据库。
var beijing = time.FixedZone("CST", 8*3600)

// product 一个云产品的接口：缺省接入地址的主机名前缀（https://<前缀>-global.ctapi.ctyun.cn）。
type product struct{ host string }

var (
	ecs = product{host: "ctecs"}
	ebs = product{host: "ebs"}
	vpc = product{host: "ctvpc"}
	rds = product{host: "rds2"}
)

// Collector implements biz.Collector（provider=ctyun）。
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
func (c *Collector) Provider() string { return cmdbcontract.ProviderCtyun }

// Discover implements biz.Collector：逐个资源池、逐类资源按页拉取。任何一个资源池的任何一类资源失败整次即失败
// （不进入对账）——把失败的当成「没有」会让那些资源被判消失。多个资源池里某类资源一条都没采到的资源池报给 sink
// （biz.ScopeSink），由执行器做按地域的空集保护。
func (c *Collector) Discover(ctx context.Context, src *biz.Source, credential string, sink biz.Sink) error {
	decoded, err := cmdbcontract.DecodeConfig(cmdbcontract.ProviderCtyun, src.Config)
	if err != nil {
		return err
	}
	cfg, ok := decoded.(*cmdbcontract.CloudConfig)
	if !ok {
		return errors.New("ctyun: unexpected config type")
	}
	regions := cfg.RegionList()
	for _, region := range regions {
		for _, model := range cfg.ResourceList() {
			list, ok := listers[model]
			if !ok {
				return fmt.Errorf("ctyun: resource type %q is not supported", model)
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

// endpointFor 某个产品的接入地址：配置了 endpoint 就都发到它（私有化 / 测试）；否则是各产品的全局地址
// https://<产品>-global.ctapi.ctyun.cn（与资源池无关）。
func endpointFor(cfg *cmdbcontract.CloudConfig, p product) string {
	if cfg.Endpoint != "" {
		return strings.TrimRight(cfg.Endpoint, "/")
	}
	return "https://" + p.host + "-global.ctapi.ctyun.cn"
}

// api 一个列表接口怎么调：产品、方法（GET 的参数在查询串，POST 的在 JSON 请求体）、路径（含 API 版本）、
// 页码参数名。regionHeader 为 true 时资源池 ID 放在 regionId 请求头而不是参数里（云数据库）。
// success 是信封里算成功的 statusCode，缺省只有 800。
type api struct {
	product      product
	method       string
	path         string
	pageKey      string
	regionHeader bool
	success      []int
}

// listing 一类资源的分页列表接口：怎么调、每页条数，returnObj 里条目数组与总数的字段名，怎么取一条的标识，
// 怎么把一条转成资源。
type listing[T any] struct {
	api
	size     int
	listKey  string
	totalKey string
	// pagesKey returnObj 里总页数的字段名（各接口都给；用来确认最后一页）。
	pagesKey string
	id       func(item *T) string
	convert  func(item *T, region string) *biz.Resource
}

// strictInt 严格解码整数：JSON 整数、写成字符串的整数，或小数部分为 0 的写法（800.0，官方 SDK 也容忍）；没给（缺失 / null）present 为 false；其余报错。
// 状态码、总数这类决定「成没成功、取没取完」的字段用它：宽松解码会把乱七八糟的值变成 0，而 0 可能正好表示成功。
func strictInt(raw json.RawMessage) (value int, present bool, err error) {
	text := strings.TrimSpace(string(raw))
	if text == "" || text == "null" {
		return 0, false, nil
	}
	if strings.HasPrefix(text, `"`) {
		var quoted string
		if err := json.Unmarshal(raw, &quoted); err != nil {
			return 0, false, err
		}
		text = strings.TrimSpace(quoted)
	}
	if n, err := strconv.Atoi(text); err == nil {
		return n, true, nil
	}
	if f, err := strconv.ParseFloat(text, 64); err == nil && f == math.Trunc(f) && math.Abs(f) < 1<<31 {
		return int(f), true, nil
	}
	return 0, false, fmt.Errorf("not an integer: %.32q", text)
}

// page 一页响应：条目（listed 表示条目数组在响应里且不是 null）、总数与总页数（没给为 nil）。
type page[T any] struct {
	items  []T
	listed bool
	total  *int
	pages  *int
}

// decodePage 从 returnObj 里取出一页。returnObj 缺失 / null 时得到一个什么都没有的页，由 run 按页码决定算不算错。
func decodePage[T any](returnObj []byte, listKey, totalKey, pagesKey string) (page[T], error) {
	var out page[T]
	if len(returnObj) == 0 || string(returnObj) == "null" {
		return out, nil
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(returnObj, &fields); err != nil {
		return out, err
	}
	total, present, err := strictInt(fields[totalKey])
	if err != nil {
		return out, fmt.Errorf("%s: %w", totalKey, err)
	}
	if present {
		if total < 0 {
			return out, fmt.Errorf("%s: negative (%d)", totalKey, total)
		}
		out.total = &total
	}
	pages, present, err := strictInt(fields[pagesKey])
	if err != nil {
		return out, fmt.Errorf("%s: %w", pagesKey, err)
	}
	if present {
		out.pages = &pages
	}
	if raw := fields[listKey]; len(raw) > 0 && string(raw) != "null" {
		if err := json.Unmarshal(raw, &out.items); err != nil {
			return out, err
		}
		out.listed = true
	}
	return out, nil
}

// run 拉取一个资源池的全部条目并写入 sink，返回条数（按标识去重后的）。
//
// 返回 nil 就是在说「这是完整的列表」，没列出来的资源会被判消失，所以分不清取没取完的状态一律报错：
//   - 后面的页没有条目数组、总数没到就来了空页、有条目却没给总数；
//   - 一页里全是见过的标识（服务端无视页码反复给同一页）；
//   - 翻页途中总数变了（列表有增删，后面的页会错位漏掉一条；下次采集重来）。
//
// 结束的条件：不同的标识数达到第一页给的总数，并且这一页不满（或已到接口给的总页数）；满页时再取一页，
// 是空页才算完。总数与页里的条数自相矛盾（一页的条数比总数还多、取到的比总数多）时总数不可信，
// 一直翻到空页为止。第一页是例外：这类资源一条都没有时执行器不做消失判定，所以第一页为空不管写成什么样
// （空数组、没有条目数组、没有 returnObj）都按零条接受，只要总数没说还有。
func run[T any](ctx context.Context, c *Collector, l listing[T], cfg *cmdbcontract.CloudConfig, region, secret string, sink biz.Sink) (int, error) {
	endpoint := endpointFor(cfg, l.product)
	seen := map[string]struct{}{}
	// total 第一页给的总数；trusted 为 false 表示它与实际取到的条数矛盾，不再拿它判断取没取完。
	var total *int
	trusted := true
	incomplete := func(what string) error {
		want := "unknown"
		if total != nil {
			want = strconv.Itoa(*total)
		}
		return fmt.Errorf("ctyun: %s: listing incomplete: %s (got %d of %s)", l.path, what, len(seen), want)
	}
	for pageNo := 1; pageNo <= maxPages; pageNo++ {
		raw, err := c.call(ctx, endpoint, cfg.AccessKeyID, secret, l.api, region, pageNo, l.size)
		if err != nil {
			return len(seen), err
		}
		pg, err := decodePage[T](raw, l.listKey, l.totalKey, l.pagesKey)
		if err != nil {
			return len(seen), fmt.Errorf("ctyun: decode %s response: %w", l.path, err)
		}
		if pageNo == 1 {
			total = pg.total
		} else if trusted && pg.total != nil && total != nil && *pg.total != *total {
			return len(seen), incomplete(fmt.Sprintf("total changed %d -> %d", *total, *pg.total))
		}
		if len(pg.items) == 0 {
			switch {
			case pageNo == 1 && (pg.total == nil || *pg.total == 0):
				return 0, nil
			case !pg.listed:
				return len(seen), incomplete("no " + l.listKey + " in page " + strconv.Itoa(pageNo))
			case pageNo > 1 && (!trusted || (total != nil && len(seen) >= *total)):
				return len(seen), nil
			default:
				return len(seen), incomplete("empty page " + strconv.Itoa(pageNo))
			}
		}
		if pg.total == nil {
			return len(seen), incomplete("no " + l.totalKey + " in page " + strconv.Itoa(pageNo))
		}
		fresh := 0
		for i := range pg.items {
			id := l.id(&pg.items[i])
			if id == "" {
				return len(seen), fmt.Errorf("ctyun: %s: item %d of page %d has no ID", l.path, i+1, pageNo)
			}
			// 翻页途中列表有增删时同一条可能出现在相邻两页：不算错，也不重复写入、不重复计数。
			if _, dup := seen[id]; dup {
				continue
			}
			seen[id] = struct{}{}
			fresh++
			if err := sink.Put(ctx, l.convert(&pg.items[i], region)); err != nil {
				return len(seen), err
			}
		}
		if fresh == 0 {
			return len(seen), incomplete("page " + strconv.Itoa(pageNo) + " repeated")
		}
		if total == nil || len(pg.items) > *pg.total || len(seen) > *total {
			trusted = false
		}
		last := len(pg.items) < l.size || (pg.pages != nil && pageNo >= *pg.pages)
		if trusted && len(seen) >= *total && last {
			return len(seen), nil
		}
	}
	return len(seen), fmt.Errorf("ctyun: %s: too many pages (>%d)", l.path, maxPages)
}

// call 调一次列表接口的一页，返回信封里的 returnObj（可能为空）；每次尝试都重新签名；单页 5xx / 网络错误 / 限流重试 ≤ maxRetries 次。
func (c *Collector) call(ctx context.Context, endpoint, accessKeyID, secret string, a api, region string, page, size int) ([]byte, error) {
	var lastErr error
	for attempt := 0; attempt < maxRetries; attempt++ {
		if attempt > 0 {
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(time.Duration(attempt) * 500 * time.Millisecond):
			}
		}
		raw, retry, err := c.callOnce(ctx, endpoint, accessKeyID, secret, a, region, page, size)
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

// envelope 各接口共用的响应信封。statusCode 留着原文严格解码（strictInt）：没给或不是整数的不是约定的信封，
// 不能当成功。
type envelope struct {
	StatusCode  json.RawMessage `json:"statusCode"`
	ErrorCode   attrs.String    `json:"errorCode"`
	Error       attrs.String    `json:"error"`
	Message     attrs.String    `json:"message"`
	Description attrs.String    `json:"description"`
	ReturnObj   json.RawMessage `json:"returnObj"`
}

// failure 信封里的错误码与说明（哪个有用哪个）；都没有时为空。
func (e *envelope) failure() string {
	code := clip(firstNonEmpty(string(e.ErrorCode), string(e.Error)))
	msg := clip(firstNonEmpty(string(e.Message), string(e.Description)))
	switch {
	case code != "" && msg != "":
		return code + " (" + msg + ")"
	default:
		return code + msg
	}
}

// maxErrorText 错误信息里引用服务端文字的上限（字节）：它会落进任务 / 运行记录并随失败通知外发。
const maxErrorText = 200

// clip 把服务端给的文字截到 maxErrorText 以内（不截出半个字符）。
func clip(s string) string {
	if len(s) <= maxErrorText {
		return s
	}
	return strings.ToValidUTF8(s[:maxErrorText], "") + "..."
}

// callOnce 单次请求；retry 标记是否可重试（5xx / 网络错误 / 限流）。签名在请求头里，不进 URL，请求失败的
// 错误信息（带 URL）里没有凭据。
func (c *Collector) callOnce(ctx context.Context, endpoint, accessKeyID, secret string, a api, region string, page, size int) ([]byte, bool, error) {
	query, body, err := encodeParams(a, region, page, size)
	if err != nil {
		return nil, false, err
	}
	target := endpoint + a.path
	var reader io.Reader
	if a.method == http.MethodGet {
		target += "?" + query
	} else {
		reader = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, a.method, target, reader)
	if err != nil {
		return nil, false, err
	}
	requestID, err := newRequestID()
	if err != nil {
		return nil, false, err
	}
	date := c.now().In(beijing).Format(dateFormat)
	req.Header.Set("Accept", "application/json")
	req.Header.Set("ctyun-eop-request-id", requestID)
	req.Header.Set("Eop-date", date)
	req.Header.Set("Eop-Authorization", Sign(accessKeyID, secret, query, body, date, requestID))
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if a.regionHeader {
		req.Header.Set("regionId", region)
	}
	resp, err := c.client.Do(req)
	if err != nil {
		return nil, true, fmt.Errorf("ctyun: request failed: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxBody+1))
	if err != nil {
		return nil, true, fmt.Errorf("ctyun: read response: %w", err)
	}
	// 超出上限的响应不解析：截断的 JSON 要么解析失败，要么更糟——恰好还是合法的。
	if len(raw) > maxBody {
		return nil, false, fmt.Errorf("ctyun: response too large (>%d bytes) status %d", maxBody, resp.StatusCode)
	}
	var out envelope
	decodeErr := json.Unmarshal(raw, &out)
	if resp.StatusCode != http.StatusOK {
		retry := resp.StatusCode >= 500 || resp.StatusCode == http.StatusTooManyRequests
		// 网关层的失败（502 的 HTML 页等）不是约定的 JSON，只报状态码。
		if decodeErr != nil || out.failure() == "" {
			return nil, retry, fmt.Errorf("ctyun: status %d", resp.StatusCode)
		}
		return nil, retry, fmt.Errorf("ctyun: %s status %d", out.failure(), resp.StatusCode)
	}
	if decodeErr != nil {
		return nil, false, fmt.Errorf("ctyun: decode response: %w", decodeErr)
	}
	// 网关对业务失败也回 HTTP 200，成败看信封里的 statusCode：失败的信封不能当成空列表。
	code, present, err := strictInt(out.StatusCode)
	switch {
	case err != nil:
		return nil, false, fmt.Errorf("ctyun: response statusCode: %w", err)
	case !present:
		return nil, false, errors.New("ctyun: response has no statusCode")
	case !a.succeeded(code):
		if out.failure() == "" {
			return nil, false, fmt.Errorf("ctyun: statusCode %d", code)
		}
		return nil, false, fmt.Errorf("ctyun: %s statusCode %d", out.failure(), code)
	}
	// returnObj 可能没有（null）：算不算错看是第几页，由 run 判断。
	return out.ReturnObj, false, nil
}

func (a api) succeeded(code int) bool {
	if len(a.success) == 0 {
		return code == statusOK
	}
	return slices.Contains(a.success, code)
}

// encodeParams 一页请求的参数：GET 编码成查询串（按键排序，签名与实际发出的用同一个串），POST 编码成 JSON 请求体。
func encodeParams(a api, region string, page, size int) (query string, body []byte, err error) {
	if a.method == http.MethodGet {
		values := url.Values{a.pageKey: {strconv.Itoa(page)}, "pageSize": {strconv.Itoa(size)}}
		if !a.regionHeader {
			values.Set("regionID", region)
		}
		return values.Encode(), nil, nil
	}
	params := map[string]any{a.pageKey: page, "pageSize": size}
	if !a.regionHeader {
		params["regionID"] = region
	}
	body, err = json.Marshal(params)
	return "", body, err
}

// newRequestID 每次请求一个随机的 UUID（v4），放进 ctyun-eop-request-id 头并参与签名。
func newRequestID() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	h := hex.EncodeToString(b[:])
	return h[:8] + "-" + h[8:12] + "-" + h[12:16] + "-" + h[16:20] + "-" + h[20:], nil
}

func hmacSHA256(key []byte, msg string) []byte {
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte(msg))
	return mac.Sum(nil)
}

// Sign 计算 EOP 签名，返回 Eop-Authorization 头的值：
//
//	待签名串 = "ctyun-eop-request-id:{requestID}\neop-date:{date}\n" + "\n" + {查询串} + "\n" + hex(SHA256(请求体))
//	kTime   = HMAC-SHA256(key=secret, date)
//	kAk     = HMAC-SHA256(key=kTime, accessKeyID)
//	kDate   = HMAC-SHA256(key=kAk, date 的前 8 位，即年月日)
//	签名    = base64(HMAC-SHA256(key=kDate, 待签名串))
//	结果    = {accessKeyID} Headers=ctyun-eop-request-id;eop-date Signature={签名}
//
// query 是实际发出的查询串（按键排序、已编码，没有为空），body 是实际发出的请求体（没有为 nil，按空串算摘要），
// date 是 eop-date 头的值，requestID 是 ctyun-eop-request-id 头的值。
func Sign(accessKeyID, secret, query string, body []byte, date, requestID string) string {
	digest := sha256.Sum256(body)
	toSign := "ctyun-eop-request-id:" + requestID + "\neop-date:" + date + "\n\n" + query + "\n" + hex.EncodeToString(digest[:])
	day := date
	if len(day) > 8 {
		day = day[:8]
	}
	kTime := hmacSHA256([]byte(secret), date)
	kAk := hmacSHA256(kTime, accessKeyID)
	kDate := hmacSHA256(kAk, day)
	signature := base64.StdEncoding.EncodeToString(hmacSHA256(kDate, toSign))
	return accessKeyID + " Headers=ctyun-eop-request-id;eop-date Signature=" + signature
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if v != "" {
			return v
		}
	}
	return ""
}
