// Package huawei 华为云采集器：REST 风格 API，AK/SK 签名（SDK-HMAC-SHA256，签名放在 Authorization 头），
// 分页全量拉取。只用标准库：签名算法稳定、可审计，避免引入庞大的 SDK 依赖树。
//
// 采集哪些资源由采集源配置的 resources 决定（缺省只有云主机），各自映射到一个内置类型（见 resources.go）：
// 云主机 cloud_host（ECS /v1/{project_id}/cloudservers/detail）、云数据库 cloud_database
// （RDS /v3/{project_id}/instances）、云硬盘 cloud_disk（EVS /v2/{project_id}/cloudvolumes/detail）、
// 专有网络 cloud_vpc（VPC /v1/{project_id}/vpcs）、子网 cloud_subnet（VPC /v1/{project_id}/subnets）、
// 弹性公网 IP cloud_eip（EIP /v3/{project_id}/eip/publicips）、安全组 cloud_security_group
// （VPC /v1/{project_id}/security-groups）。
//
// 这些接口的路径里都带项目 ID，而配置里没有：每个地域先用同一对 AK/SK 调 IAM（GET /v3/projects?name=<地域>）
// 查出来，一次采集里每个地域只查一次（做法与官方 SDK 相同）。
package huawei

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
	"net/url"
	"regexp"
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
	pageSize   = 100
	maxPages   = 10000
	maxRetries = 3
	maxBody    = 8 << 20
	// securityGroupPageSize 安全组列表的每页条数：响应里带着每个安全组的全部规则，一页不能太多。
	securityGroupPageSize = 20

	algorithm = "SDK-HMAC-SHA256"
	// dateFormat X-Sdk-Date 头的时间写法（UTC）。
	dateFormat    = "20060102T150405Z"
	headerDate    = "X-Sdk-Date"
	headerProject = "X-Project-Id"

	// allGrantedEPs 企业项目过滤参数 enterprise_project_id 的取值：权限范围内的所有企业项目。不带这个参数时，
	// 只被授予了部分企业项目的子账号在一些接口上只能看到默认企业项目，甚至被拒绝。
	allGrantedEPs = "all_granted_eps"
)

// projectIDPattern 项目 ID 的格式。它来自 IAM 的响应，会拼进路径与请求头：不合格式的一律拒绝。
var projectIDPattern = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)

// product 一个云产品：接入地址主机名里的产品名。
type product struct{ name string }

var (
	iam = product{name: "iam"}
	ecs = product{name: "ecs"}
	evs = product{name: "evs"}
	rds = product{name: "rds"}
	// vpc 专有网络、子网、安全组与弹性公网 IP 的接口都在 VPC 的接入地址上。
	vpc = product{name: "vpc"}
)

// iamRegions 有自己的 IAM 接入地址（iam.<地域>.myhuaweicloud.com）的地域，其余地域用全局地址。
// 取自官方 SDK（core/auth/internal/iam_endpoint.go）。
var iamRegions = map[string]struct{}{
	"cn-north-2": {}, "cn-north-4": {}, "cn-north-1": {}, "cn-east-2": {}, "cn-east-3": {}, "cn-south-1": {},
	"cn-south-2": {}, "cn-southwest-2": {}, "ap-southeast-1": {}, "ap-southeast-2": {}, "ap-southeast-3": {},
	"af-south-1": {}, "sa-brazil-1": {}, "la-south-2": {}, "na-mexico-1": {}, "la-north-2": {}, "cn-north-9": {},
	"eu-west-0": {}, "my-kualalumpur-1": {}, "ru-moscow-1": {}, "me-east-1": {}, "ap-southeast-4": {}, "ae-ad-1": {},
	"cn-east-4": {}, "cn-east-5": {}, "tr-west-1": {}, "cn-north-12": {},
}

// Collector implements biz.Collector（provider=huawei）。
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
func (c *Collector) Provider() string { return cmdbcontract.ProviderHuawei }

// session 一次采集的上下文：配置、凭据，以及各地域已经查到的项目 ID（一次采集里每个地域只查一次）。
type session struct {
	c        *Collector
	cfg      *cmdbcontract.CloudConfig
	secret   string
	projects map[string]string
}

// Discover implements biz.Collector：逐个地域、逐类资源按页拉取。任何一个地域的任何一类资源失败整次即失败
// （不进入对账）——把失败的当成「没有」会让那些资源被判消失。多地域里某类资源一条都没采到的地域报给 sink
// （biz.ScopeSink），由执行器做按地域的空集保护。
func (c *Collector) Discover(ctx context.Context, src *biz.Source, credential string, sink biz.Sink) error {
	cfg, err := cmdbcontract.DecodeConfig(cmdbcontract.ProviderHuawei, src.Config)
	if err != nil {
		return err
	}
	hc, ok := cfg.(*cmdbcontract.CloudConfig)
	if !ok {
		return errors.New("huawei: unexpected config type")
	}
	s := &session{c: c, cfg: hc, secret: credential, projects: map[string]string{}}
	regions := hc.RegionList()
	for _, region := range regions {
		for _, model := range hc.ResourceList() {
			list, ok := listers[model]
			if !ok {
				return fmt.Errorf("huawei: resource type %q is not supported", model)
			}
			seen, err := list(ctx, s, region, sink)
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

// endpointFor 某个产品在某个地域的接入地址：配置了 endpoint 就都发到它（私有化 / 代理 / 测试，查项目 ID 的
// IAM 请求也一样）。否则是 https://<产品>.<地域>.myhuaweicloud.com；IAM 只有一部分地域有自己的地址，其余用
// 全局地址；欧洲站 eu-west-101 的 RDS 在 .eu 域名下（都与官方 SDK 的地域表一致）。
func endpointFor(cfg *cmdbcontract.CloudConfig, p product, region string) string {
	switch {
	case cfg.Endpoint != "":
		return strings.TrimRight(cfg.Endpoint, "/")
	case p == iam:
		if _, ok := iamRegions[region]; !ok {
			return "https://iam.myhuaweicloud.com"
		}
	case p == rds && region == "eu-west-101":
		return "https://rds.eu-west-101.myhuaweicloud.eu"
	}
	return "https://" + p.name + "." + region + ".myhuaweicloud.com"
}

// projectID 地域对应的项目 ID：IAM 里与地域同名的项目。查不到（地域写错、这对 AK/SK 所属账号没有开通该地域）
// 时该地域失败，不能当成「没有资源」。
func (s *session) projectID(ctx context.Context, region string) (string, error) {
	if id, ok := s.projects[region]; ok {
		return id, nil
	}
	raw, err := s.c.call(ctx, s.cfg, s.secret, endpointFor(s.cfg, iam, region), "/v3/projects", url.Values{"name": {region}}, "")
	if err != nil {
		return "", fmt.Errorf("resolve project of region %s: %w", region, err)
	}
	var out struct {
		Projects []struct {
			ID   string `json:"id"`
			Name string `json:"name"`
		} `json:"projects"`
	}
	if err := json.Unmarshal(raw, &out); err != nil {
		return "", fmt.Errorf("huawei: decode projects response: %w", err)
	}
	switch {
	case len(out.Projects) == 0:
		return "", fmt.Errorf("huawei: no project named %q is visible to this access key (check the region id and that the account has the region enabled)", region)
	case len(out.Projects) > 1:
		return "", fmt.Errorf("huawei: %d projects named %q, cannot pick one", len(out.Projects), region)
	case !projectIDPattern.MatchString(out.Projects[0].ID):
		return "", fmt.Errorf("huawei: project of region %q has a malformed id", region)
	}
	s.projects[region] = out.Projects[0].ID
	return out.Projects[0].ID, nil
}

// 分页方式。能用 marker 的接口都用 marker：列表是活的，按页码 / 偏移量翻页时中途删掉一条会让后面的整体前移、
// 漏掉一条本来还在的资源。
const (
	// pageByMarkerTotal marker 是上一页最后一条的 ID，响应里有总数（ECS、EVS）：翻到空页才算结束，
	// 总数只用来核对。
	pageByMarkerTotal = iota
	// pageByOffsetTotal offset 是跳过的条数，响应里有总数（RDS：接口没有 marker）：取够总数结束；
	// 中途总数变了说明列表在变、后面的页已经移位，整次报错（下次采集重来）。
	pageByOffsetTotal
	// pageByMarker marker 是上一页最后一条的 ID，没有可用的总数（VPC、EIP）：翻到空页才算结束。
	pageByMarker
)

// page 一页响应：条目（present 表示响应里有这个列表键且不是 null）、总数（nil 表示响应没给）、
// 下一页的 marker（按 marker 分页的接口才用）。envelope 表示响应虽然没有列表，但带着能说明「这是一页正常
// 的空结果」的外层信息（总数，或 EIP 的 page_info）：翻过最后一页时有的接口不再给出列表键。
type page[T any] struct {
	items    []T
	present  bool
	envelope bool
	total    *int
	next     string
}

// listing 一类资源的分页列表接口：产品、路径（%s 处填项目 ID）、分页方式、每页条数（0 为 pageSize）、
// 额外的查询参数，怎么从一页响应里取出条目、怎么取一条的 ID、怎么把一条转成资源。
type listing[T any] struct {
	product product
	path    string
	paging  int
	size    int
	query   url.Values
	items   func(raw []byte) (page[T], error)
	id      func(item *T) string
	convert func(item *T, region string) *biz.Resource
}

// newPage 组装一页：list 为 nil 即列表键不存在或是 null；next 为空时用最后一条的 ID 当下一页的 marker。
func newPage[T any](list *[]T, total *int, next string, id func(*T) string) page[T] {
	pg := page[T]{total: total, next: next, envelope: total != nil}
	if list != nil {
		pg.items, pg.present = *list, true
	}
	if pg.next == "" && len(pg.items) > 0 {
		pg.next = id(&pg.items[len(pg.items)-1])
	}
	return pg
}

// run 拉取一个地域的全部条目并写入 sink，返回条数。返回 nil 即「这就是全部」——没列出的资源会被判消失，
// 所以任何可能不完整的状态都报错，不当成结束。
func run[T any](ctx context.Context, s *session, l listing[T], region string, sink biz.Sink) (int, error) {
	project, err := s.projectID(ctx, region)
	if err != nil {
		return 0, err
	}
	endpoint := endpointFor(s.cfg, l.product, region)
	path := fmt.Sprintf(l.path, project)
	size := l.size
	if size <= 0 {
		size = pageSize
	}
	incomplete := func(format string, args ...any) error {
		return fmt.Errorf("huawei: %s: listing incomplete: %s", path, fmt.Sprintf(format, args...))
	}
	// fetched 已取到的条数（offset 用它）；ids 本次列表里见过的 ID，完整与否按不重复的条数判断——服务端无视
	// 翻页参数、反复返回同一页时，条数会凑够总数，资源却只有一页。first 是第一页报的总数。
	fetched, marker := 0, ""
	ids, markers := map[string]struct{}{}, map[string]struct{}{}
	var first *int
	hasTotal := l.paging != pageByMarker
	for n := 0; n < maxPages; n++ {
		query := url.Values{"limit": {strconv.Itoa(size)}}
		for k, v := range l.query {
			query[k] = v
		}
		if marker != "" {
			query.Set("marker", marker)
		}
		if l.paging == pageByOffsetTotal && fetched > 0 {
			query.Set("offset", strconv.Itoa(fetched))
		}
		raw, err := s.c.call(ctx, s.cfg, s.secret, endpoint, path, query, project)
		if err != nil {
			return len(ids), err
		}
		pg, err := l.items(raw)
		if err != nil {
			return len(ids), fmt.Errorf("huawei: decode %s response: %w", path, err)
		}
		if pg.total != nil && *pg.total < 0 {
			return len(ids), incomplete("negative total %d", *pg.total)
		}
		if hasTotal && pg.total != nil {
			switch {
			case first == nil:
				first = pg.total
			case l.paging == pageByOffsetTotal && *pg.total != *first:
				// 偏移量翻页途中总数变了：有资源增删，后面的页已经移位，可能漏掉还在的资源。
				return len(ids), incomplete("total changed %d -> %d", *first, *pg.total)
			}
		}
		if len(pg.items) == 0 {
			// 空的第一页：没有任何「还有更多」的信号时就是「这里什么都没有」，不论厂商怎么表达（空数组、
			// 没有列表键、没有总数）——一条都没采到的类型本来就不做消失判定，接受它是安全的。
			more := pg.next != "" || (hasTotal && pg.total != nil && *pg.total > 0)
			if n == 0 && !more {
				return 0, nil
			}
			// 响应给的总数（有的话）比取到的多：还没取完。
			short := pg.total != nil && len(ids) < *pg.total
			switch {
			case !pg.present && (!pg.envelope || short || pg.next != ""):
				// 没有列表键：只有外层信息还在、且它不说「还有」时才当成翻过了最后一页。
				return len(ids), incomplete("response has no list after %d items", len(ids))
			case hasTotal && first != nil && len(ids) < *first:
				return len(ids), incomplete("got %d of %d", len(ids), *first)
			case hasTotal && short:
				return len(ids), incomplete("got %d of %d", len(ids), *pg.total)
			case !hasTotal && pg.next != "":
				return len(ids), incomplete("empty page but the server gave a next marker")
			}
			return len(ids), nil
		}
		if hasTotal && pg.total == nil {
			return len(ids), incomplete("response has no total")
		}
		added := 0
		for i := range pg.items {
			id := l.id(&pg.items[i])
			if id == "" {
				return len(ids), incomplete("an item has no id")
			}
			// 重复的 ID（活的列表翻页时前后移位）不算错，只是不重复写、不重复计数。
			if _, dup := ids[id]; dup {
				continue
			}
			ids[id] = struct{}{}
			added++
			if err := sink.Put(ctx, l.convert(&pg.items[i], region)); err != nil {
				return len(ids), err
			}
		}
		fetched += len(pg.items)
		if added == 0 {
			return len(ids), incomplete("page repeated: no new item after %d", len(ids))
		}
		if l.paging == pageByOffsetTotal {
			// 正好取够总数才结束。取到的比总数还多，说明总数不可信：不凭它结束，翻到空页为止。
			if len(ids) == *first && len(pg.items) <= *first {
				return len(ids), nil
			}
			continue
		}
		// 按 marker 翻页的一律翻到空页才结束（有总数的也一样，总数只在结束时核对）。
		// marker 出现过，说明翻页在兜圈子：报错好过死循环。
		if _, dup := markers[pg.next]; dup {
			return len(ids), incomplete("paging marker repeats after %d items", len(ids))
		}
		markers[pg.next] = struct{}{}
		marker = pg.next
	}
	return len(ids), incomplete("too many pages (>%d)", maxPages)
}

// call 调一次 GET 接口，返回响应体；5xx / 网络错误 / 限流重试 ≤ maxRetries 次。project 非空时带上 X-Project-Id。
func (c *Collector) call(ctx context.Context, cfg *cmdbcontract.CloudConfig, secret, endpoint, path string, query url.Values, project string) ([]byte, error) {
	var lastErr error
	for attempt := 0; attempt < maxRetries; attempt++ {
		if attempt > 0 {
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(time.Duration(attempt) * 500 * time.Millisecond):
			}
		}
		raw, retry, err := c.callOnce(ctx, cfg, secret, endpoint, path, query, project)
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

// callOnce 单次请求；retry 标记是否可重试（5xx / 网络错误 / 限流）。签名在请求头里，URL 里没有凭据，
// 网络错误可以原样带出（保留主机与路径，排障要用）。
func (c *Collector) callOnce(ctx context.Context, cfg *cmdbcontract.CloudConfig, secret, endpoint, path string, query url.Values, project string) ([]byte, bool, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint+path+"?"+query.Encode(), nil)
	if err != nil {
		return nil, false, err
	}
	// 参与签名的头：时间，以及项目 ID（与官方 SDK 一样随请求带上）。
	signed := map[string]string{headerDate: c.now().UTC().Format(dateFormat)}
	if project != "" {
		signed[headerProject] = project
	}
	for k, v := range signed {
		req.Header.Set(k, v)
	}
	// 按实际发出的路径签名：endpoint 自带路径前缀（代理）时两边才对得上。
	req.Header.Set("Authorization", Sign(http.MethodGet, req.URL.Path, query, signed, nil, cfg.AccessKeyID, secret))
	req.Header.Set("Accept", "application/json")
	resp, err := c.client.Do(req)
	if err != nil {
		return nil, true, fmt.Errorf("huawei: request failed: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxBody+1))
	if err != nil {
		return nil, true, fmt.Errorf("huawei: read response: %w", err)
	}
	// 超出上限的响应被截断后与「格式错误」分不清，单独报出来（重试也没用）。
	if len(body) > maxBody {
		return nil, false, fmt.Errorf("huawei: response too large (>%d bytes) status %d", maxBody, resp.StatusCode)
	}
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		retry := resp.StatusCode >= 500 || resp.StatusCode == http.StatusTooManyRequests
		code, msg := parseError(body, 0)
		return nil, retry, fmt.Errorf("huawei: %s (%s) status %d", code, msg, resp.StatusCode)
	}
	return body, false, nil
}

// parseError 从失败响应里取错误码与说明。各产品的写法不一：{"error_code","error_msg"}（网关与多数产品）、
// {"code","message"}（VPC），或者再包一层（ECS / IAM 的 {"error":{"code","message"}}，IAM 的 code 是数字）。
// 都不是时返回响应体的开头，便于排障。
func parseError(body []byte, depth int) (code, msg string) {
	var m map[string]json.RawMessage
	if err := json.Unmarshal(body, &m); err == nil {
		for _, keys := range [][2]string{{"error_code", "error_msg"}, {"code", "message"}} {
			var c, s attrs.String
			_ = json.Unmarshal(m[keys[0]], &c)
			_ = json.Unmarshal(m[keys[1]], &s)
			if c != "" && s != "" {
				return string(c), string(s)
			}
		}
		if depth == 0 {
			// 键排序后再找：同一个响应每次给出同样的错误文本。
			keys := make([]string, 0, len(m))
			for k := range m {
				keys = append(keys, k)
			}
			sort.Strings(keys)
			for _, k := range keys {
				if c, s := parseError(m[k], depth+1); c != "" {
					return c, s
				}
			}
		}
	}
	if depth > 0 {
		return "", ""
	}
	const limit = 200
	text := strings.TrimSpace(string(body))
	if len(text) > limit {
		text = text[:limit]
	}
	return "Error", text
}

func sha256Hex(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

// escape 规范编码：RFC 3986（只有字母、数字与 - _ . ~ 不编码）。
func escape(s string) string {
	e := url.QueryEscape(s)
	e = strings.ReplaceAll(e, "+", "%20")
	e = strings.ReplaceAll(e, "*", "%2A")
	return strings.ReplaceAll(e, "%7E", "~")
}

// canonicalURI 规范路径：逐段编码，以 / 结尾。
func canonicalURI(path string) string {
	segments := strings.Split(path, "/")
	for i, seg := range segments {
		segments[i] = escape(seg)
	}
	out := strings.Join(segments, "/")
	if !strings.HasSuffix(out, "/") {
		out += "/"
	}
	return out
}

// canonicalQuery 规范查询串：按键排序，同一个键的多个值再按值排序。
func canonicalQuery(query url.Values) string {
	keys := make([]string, 0, len(query))
	for k := range query {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var parts []string
	for _, k := range keys {
		values := append([]string(nil), query[k]...)
		sort.Strings(values)
		for _, v := range values {
			parts = append(parts, escape(k)+"="+escape(v))
		}
	}
	return strings.Join(parts, "&")
}

// Sign 计算 SDK-HMAC-SHA256 的 Authorization 头。headers 是参与签名的请求头，必须含 X-Sdk-Date
// （20060102T150405Z，签名时间取自它）；与官方 SDK 一样，Content-Type 与名字里带下划线的头不参与签名。
//
//	规范请求 = 方法 \n 规范路径 \n 规范查询串 \n 各签名头「小写名:值\n」 \n 签名头名（; 连接）\n hex(sha256(请求体))
//	待签串   = SDK-HMAC-SHA256 \n X-Sdk-Date \n hex(sha256(规范请求))
//	签名     = hex(hmac-sha256(secret, 待签串))
func Sign(method, path string, query url.Values, headers map[string]string, body []byte, accessKey, secret string) string {
	values := make(map[string]string, len(headers))
	names := make([]string, 0, len(headers))
	date := ""
	for k, v := range headers {
		lower := strings.ToLower(k)
		if lower == strings.ToLower(headerDate) {
			date = strings.TrimSpace(v)
		}
		if strings.HasPrefix(lower, "content-type") || strings.Contains(k, "_") {
			continue
		}
		values[lower] = strings.TrimSpace(v)
		names = append(names, lower)
	}
	sort.Strings(names)
	var canonicalHeaders strings.Builder
	for _, name := range names {
		canonicalHeaders.WriteString(name + ":" + values[name] + "\n")
	}
	signedHeaders := strings.Join(names, ";")
	canonicalRequest := strings.Join([]string{
		method, canonicalURI(path), canonicalQuery(query), canonicalHeaders.String(), signedHeaders, sha256Hex(body),
	}, "\n")
	stringToSign := algorithm + "\n" + date + "\n" + sha256Hex([]byte(canonicalRequest))
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(stringToSign))
	return algorithm + " Access=" + accessKey + ", SignedHeaders=" + signedHeaders + ", Signature=" + hex.EncodeToString(mac.Sum(nil))
}
