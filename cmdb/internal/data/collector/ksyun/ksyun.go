// Package ksyun 金山云采集器：Query 风格 API（GET + JSON 响应），AWS 签名版本 4（放在 Authorization 头），
// 分页全量拉取。只用标准库与仓库内的 kit/sigv4：签名算法稳定、可审计，避免引入庞大的 SDK 依赖树。
//
// 采集哪些资源由采集源配置的 resources 决定（缺省只有云主机），各自映射到一个内置类型（见 resources.go）：
// 云主机 cloud_host（KEC DescribeInstances）、云数据库 cloud_database（KRDS DescribeDBInstances）、
// 云硬盘 cloud_disk（EBS DescribeVolumes）、专有网络 cloud_vpc（VPC DescribeVpcs）、子网 cloud_subnet
// （VPC DescribeSubnets）、弹性公网 IP cloud_eip（EIP DescribeAddresses）、
// 安全组 cloud_security_group（VPC DescribeSecurityGroups）。采集云主机或弹性公网 IP 时还要查一次账号的项目列表
// （IAM GetAccountAllProjectList，见 listAcrossProjects）。
//
// 金山云的接入地址只按产品区分（kec.api.ksyun.com），地域不在主机名里也不是请求参数，而是写在签名的
// 凭证范围里（AccessKey/日期/地域/服务名/aws4_request），服务端据此路由到对应地域。
package ksyun

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"net/http"
	"net/url"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/lanyulei/reborn/backend/cmdb/internal/biz"
	"github.com/lanyulei/reborn/backend/kit/cmdbcontract"
	"github.com/lanyulei/reborn/backend/kit/netguard"
	"github.com/lanyulei/reborn/backend/kit/sigv4"
)

const (
	// pageSize 每页条数。各接口的上限不一（云主机、云硬盘 1000，云数据库、子网 100），取都接受的 100。
	pageSize   = 100
	maxPages   = 10000
	maxRetries = 3
	maxBody    = 8 << 20
)

// product 一个云产品的接口：服务名（缺省接入地址的主机名前缀，也是签名里的服务名）与 API 版本。
type product struct{ service, version string }

var (
	kec  = product{service: "kec", version: "2016-03-04"}
	ebs  = product{service: "ebs", version: "2016-03-04"}
	vpc  = product{service: "vpc", version: "2016-03-04"}
	eip  = product{service: "eip", version: "2016-03-04"}
	krds = product{service: "krds", version: "2016-07-01"}
	// iam 只用来查项目列表（见 projectIDs）。
	iam = product{service: "iam", version: "2015-11-01"}
)

// Collector implements biz.Collector（provider=ksyun）。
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
func (c *Collector) Provider() string { return cmdbcontract.ProviderKsyun }

// errorResponse 失败响应：{"RequestId":"…","Error":{"Type":"Sender","Code":"…","Message":"…"}}。
type errorResponse struct {
	Error struct {
		Code    string `json:"Code"`
		Message string `json:"Message"`
	} `json:"Error"`
}

// session 一次 Discover 的上下文：配置、凭据、输出，以及整次采集只查一遍的项目列表。
type session struct {
	c      *Collector
	cfg    *cmdbcontract.CloudConfig
	secret string
	sink   biz.Sink
	// projects 账号下除默认项目外的项目 ID（见 projectIDs）；loaded 标记查过没有。
	projects []string
	loaded   bool
}

// Discover implements biz.Collector：逐个地域、逐类资源按页拉取。任何一个地域的任何一类资源失败整次即失败
// （不进入对账）——把失败的当成「没有」会让那些资源被判消失。多地域里某类资源一条都没采到的地域报给 sink
// （biz.ScopeSink），由执行器做按地域的空集保护。
func (c *Collector) Discover(ctx context.Context, src *biz.Source, credential string, sink biz.Sink) error {
	decoded, err := cmdbcontract.DecodeConfig(cmdbcontract.ProviderKsyun, src.Config)
	if err != nil {
		return err
	}
	cfg, ok := decoded.(*cmdbcontract.CloudConfig)
	if !ok {
		return errors.New("ksyun: unexpected config type")
	}
	s := &session{c: c, cfg: cfg, secret: credential, sink: sink}
	regions := cfg.RegionList()
	for _, region := range regions {
		for _, model := range cfg.ResourceList() {
			list, ok := listers[model]
			if !ok {
				return fmt.Errorf("ksyun: resource type %q is not supported", model)
			}
			seen, err := list(ctx, s, region)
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

// endpointFor 某个产品的接入地址：配置了 endpoint 就都发到它（私有化 / 测试）；否则是
// https://<服务名>.api.ksyun.com。各地域共用这一个地址，地域由签名的凭证范围带给服务端。
func endpointFor(cfg *cmdbcontract.CloudConfig, p product) string {
	if cfg.Endpoint != "" {
		return strings.TrimRight(cfg.Endpoint, "/")
	}
	return "https://" + p.service + ".api.ksyun.com"
}

// count 翻页用的条数 / 总数，严格解码：非负整数，或写成字符串、带 .000000 的同一个数（金山云的文档示例里两种都有）；
// 别的一律报错——把解不出来的总数当成 0 会让没拉全的列表被当成拉全了。
type count int

// UnmarshalJSON implements json.Unmarshaler.
func (c *count) UnmarshalJSON(b []byte) error {
	s := strings.Trim(strings.TrimSpace(string(b)), `"`)
	f, err := strconv.ParseFloat(s, 64)
	if err != nil || f < 0 || f != math.Trunc(f) || f > math.MaxInt32 {
		return fmt.Errorf("invalid count %s", clip(string(b)))
	}
	*c = count(f)
	return nil
}

// token 翻页令牌，严格解码：字符串原样，数字取字面（文档示例是 "5"），null 是没有；对象、数组、布尔报错。
type token string

// UnmarshalJSON implements json.Unmarshaler.
func (t *token) UnmarshalJSON(b []byte) error {
	b = bytes.TrimSpace(b)
	switch {
	case string(b) == "null":
		*t = ""
	case len(b) > 0 && b[0] == '"':
		var s string
		if err := json.Unmarshal(b, &s); err != nil {
			return err
		}
		*t = token(s)
	default:
		if _, err := strconv.ParseFloat(string(b), 64); err != nil {
			return fmt.Errorf("invalid NextToken %s", clip(string(b)))
		}
		*t = token(b)
	}
	return nil
}

// page 一页响应里与翻页有关的部分。list 为 nil 表示响应里没有列表这个键（或是 null），与「空数组」不是一回事。
type page[T any] struct {
	list  *[]T
	total *count
	next  token
}

// listing 一类资源的分页列表接口：产品、动作、分页方式，怎么从一页响应里取出条目与翻页信息，怎么把一条转成资源。
type listing[T any] struct {
	product product
	action  string
	// listKey 响应里列表的键名（只用在错误信息里）。
	listKey string
	// sizeParam 每页条数的参数名（云数据库是 MaxRecords，其余是 MaxResults）。
	sizeParam string
	// byToken 翻页方式：true 是令牌（请求带上一页响应里的 NextToken，专有网络 / 弹性公网 IP 的接口）；
	// false 是偏移量（请求的 Marker 是起始条数，云主机 / 云硬盘 / 云数据库的接口）。
	byToken bool
	// hasTotal 偏移量翻页的接口是否返回总数（云主机 InstanceCount、云数据库 TotalCount）；云硬盘不返回
	// （它的文档还写明没有数据时不返回 Volumes，所以只能翻到空页或缺键的页为止）。
	hasTotal bool
	items    func(raw []byte) (page[T], error)
	id       func(item *T) string
	convert  func(item *T, region string) *biz.Resource
}

// probeSize 探测翻页是否生效时用的每页条数（文档里 MaxResults 的下限）。
const probeSize = 5

// clip 服务端给的文本进错误信息前截短：错误会落库并随通知外发，不能任由对端决定长度。
func clip(s string) string {
	const limit = 200
	if len(s) <= limit {
		return s
	}
	return strings.ToValidUTF8(s[:limit], "") + "…"
}

// lister 一次列表（一个地域、一类资源、一组查询条件）的翻页状态。
type lister[T any] struct {
	s      *session
	l      listing[T]
	region string
	extra  map[string]string
	// ids 这组条件下见过的 ID；distinct 是不重复的条数（没有 ID 的条目无从去重，各算一条）；fetched 是原始条数（偏移量）。
	ids               map[string]struct{}
	tokens            map[string]struct{}
	fetched, distinct int
	// first 第一页报的总数。trusted：偏移量翻页里这个总数可信（是累计的总数），到数就结束；不可信时只在空页结束。
	first   *int
	trusted bool
}

func (r *lister[T]) incomplete(format string, args ...any) error {
	return fmt.Errorf("ksyun: %s: listing incomplete: %s", r.l.action, fmt.Sprintf(format, args...))
}

// fetch 取一页并解码。
func (r *lister[T]) fetch(ctx context.Context, size int, paging map[string]string) (page[T], error) {
	params := map[string]string{"Action": r.l.action, "Version": r.l.product.version, r.l.sizeParam: strconv.Itoa(size)}
	maps.Copy(params, r.extra)
	maps.Copy(params, paging)
	raw, err := r.s.c.call(ctx, endpointFor(r.s.cfg, r.l.product), r.s.cfg.AccessKeyID, r.s.secret, r.region, r.l.product.service, params)
	if err != nil {
		return page[T]{}, err
	}
	pg, err := r.l.items(raw)
	if err != nil {
		return pg, fmt.Errorf("ksyun: decode %s response: %w", r.l.action, err)
	}
	return pg, nil
}

// run 用一组查询条件（extra，可为空）拉取一个地域的全部条目并写入 sink，返回新写入的条数。put 是这个地域这类资源
// 已经写过的 ID：同一类资源分几组条件查时（见 listAcrossProjects）结果可能重叠，重叠的不重复写。
// keyless 表示第一页的响应里根本没有列表的键、也没有总数——只能在整类资源一条都没有时当成「空」（见 listAcrossProjects）。
//
// 返回 nil 就是「这组条件下的列表是完整的」——没列出来的会被判消失，所以凡是说不清全不全的状态一律报错：
// 令牌重复、没到总数就没了、总数中途变了、翻页参数不起作用（整页都是见过的）、列表的键不见了。
func run[T any](ctx context.Context, s *session, l listing[T], region string, extra map[string]string, put map[string]struct{}) (added int, keyless bool, err error) {
	r := &lister[T]{s: s, l: l, region: region, extra: extra, ids: map[string]struct{}{}, tokens: map[string]struct{}{}}
	next := ""
	for n := 0; n < maxPages; n++ {
		paging := map[string]string{}
		switch {
		case !l.byToken:
			paging["Marker"] = strconv.Itoa(r.fetched)
		case next != "":
			paging["NextToken"] = next
		}
		pg, err := r.fetch(ctx, pageSize, paging)
		if err != nil {
			// 总数不可信、靠探空页收尾时，偏移量越界被拒（云主机的错误码表里有 MarkerInvalidParameterValue）也是到头了。
			var ae *apiError
			if n > 0 && !l.byToken && !r.trusted && errors.As(err, &ae) && ae.status == http.StatusBadRequest && ae.code == "MarkerInvalidParameterValue" {
				return added, false, nil
			}
			return added, false, err
		}
		var items []T
		switch {
		case pg.list != nil:
			items = *pg.list
		case n > 0:
			// 第一页之后缺键按空页走各自的收尾规则（该报错的在那里报）。
		case pg.next == "" && (pg.total == nil || *pg.total == 0):
			// 第一页就没有列表、也没有任何「还有」的迹象：没有这类资源（各接口表达「没有」的写法不一）。
			return added, pg.total == nil, nil
		default:
			return added, false, r.incomplete("response has no %s", l.listKey)
		}
		fresh := 0
		for i := range items {
			id := l.id(&items[i])
			if id != "" {
				if _, dup := r.ids[id]; dup {
					continue
				}
				r.ids[id] = struct{}{}
			}
			fresh++
			if _, dup := put[id]; dup && id != "" {
				continue
			}
			put[id] = struct{}{}
			if err := s.sink.Put(ctx, l.convert(&items[i], region)); err != nil {
				return added, false, err
			}
			added++
		}
		r.fetched += len(items)
		r.distinct += fresh
		if len(items) > 0 && fresh == 0 {
			return added, false, r.incomplete("page repeated after %d items", r.distinct)
		}
		if r.first == nil && pg.total != nil && (n == 0 || l.byToken) {
			t := int(*pg.total)
			r.first = &t
		}
		var done bool
		if l.byToken {
			done, err = r.tokenStep(ctx, n, pg, len(items), next)
			next = string(pg.next)
		} else {
			done, err = r.offsetStep(n, pg, len(items))
		}
		if err != nil || done {
			return added, false, err
		}
	}
	return added, false, fmt.Errorf("ksyun: %s: too many pages (>%d)", l.action, maxPages)
}

// offsetStep 偏移量翻页：这一页之后是否结束。
//
// 第一页定下总数可不可信：总数比这一页的条数多，它显然是累计的总数——之后到数就结束（不再多探一页），中途总数变了
// （翻页期间有增删，后面的页会错位漏项）或没到数就来了空页都算没拉全。总数等于这一页条数且不满页，就是全部。
// 其余情形（总数等于满页的条数——云主机的 InstanceCount 文档只说「实例数量」，可能只是本页条数；总数比这一页的条数还少；
// 接口不返回总数）总数不作数，一直翻到空页（或缺键的页、偏移量越界）为止。
func (r *lister[T]) offsetStep(n int, pg page[T], size int) (bool, error) {
	if n == 0 {
		switch {
		case size == 0 && pg.total != nil && *pg.total > 0:
			return false, r.incomplete("got 0 of %d", int(*pg.total))
		case size == 0:
			return true, nil
		case !r.l.hasTotal:
			return false, nil
		case pg.total == nil:
			return false, r.incomplete("response has no total")
		}
		total := int(*pg.total)
		r.trusted = total > size
		return total == size && size < pageSize, nil
	}
	if !r.trusted {
		return size == 0, nil
	}
	total := *r.first
	switch {
	case pg.total == nil && pg.list == nil:
		return false, r.incomplete("response has no %s", r.l.listKey)
	case pg.total == nil:
		return false, r.incomplete("response has no total")
	case int(*pg.total) != total:
		return false, r.incomplete("total changed %d -> %d", total, int(*pg.total))
	case pg.list == nil:
		return false, r.incomplete("response has no %s", r.l.listKey)
	case r.distinct > total:
		// 拉到的比总数还多：总数不作数了，改成翻到空页为止。
		r.trusted = false
		return false, nil
	case r.distinct == total:
		return true, nil
	case size == 0:
		return false, r.incomplete("got %d of %d", r.distinct, total)
	}
	return false, nil
}

// tokenStep 令牌翻页：这一页之后是否结束。只按令牌收尾，总数（第一次报的那个）只用来核对：
// 有新令牌就接着翻（空页也跟，令牌重复算错；但已经够数的空页就是结尾——有的服务端最后一页还带着令牌）；
// 没有令牌就是最后一页，不够总数算没拉全；既没有总数、又是第一页就满页而没给令牌的，探一次翻页到底生不生效。
func (r *lister[T]) tokenStep(ctx context.Context, n int, pg page[T], size int, sent string) (bool, error) {
	if next := string(pg.next); next != "" {
		if size == 0 && r.first != nil && r.distinct >= *r.first {
			return true, nil
		}
		if _, dup := r.tokens[next]; dup || next == sent {
			return false, r.incomplete("NextToken %q repeated after %d items", clip(next), r.distinct)
		}
		r.tokens[next] = struct{}{}
		return false, nil
	}
	switch {
	case r.first != nil && r.distinct < *r.first:
		return false, r.incomplete("got %d of %d", r.distinct, *r.first)
	case r.first != nil || n > 0 || size < pageSize:
		return true, nil
	}
	return true, r.probe(ctx)
}

// probe 第一页恰好满页、没有令牌也没有总数：是正好这么多，还是被截断了？专有网络、安全组的文档页没有列出
// MaxResults / NextToken（只在官方 SDK 里有），官方 Terraform 实现对弹性公网 IP 也不读响应里的令牌，光看这一页说不清。
// 用最小的每页条数再查一次：回来的比要的多，说明服务端不理会 MaxResults，刚才那页就是全部；正好这么多且带着令牌，
// 说明翻页是生效的，刚才没给令牌就是没有下一页；其余情形说不清，按没拉全报错。
func (r *lister[T]) probe(ctx context.Context) error {
	pg, err := r.fetch(ctx, probeSize, nil)
	if err != nil {
		return err
	}
	if pg.list == nil {
		return r.incomplete("response has no %s", r.l.listKey)
	}
	got := len(*pg.list)
	switch {
	case pg.total != nil && r.distinct >= int(*pg.total), got > probeSize, got == probeSize && pg.next != "":
		return nil
	case pg.total != nil:
		return r.incomplete("got %d of %d", r.distinct, int(*pg.total))
	}
	return r.incomplete("a full page of %d without NextToken, and a probe with %s=%d returned %d items without NextToken",
		pageSize, r.l.sizeParam, probeSize, got)
}

// list 拉取不带项目维度的资源。
func list[T any](ctx context.Context, s *session, l listing[T], region string) (int, error) {
	seen, _, err := run(ctx, s, l, region, nil, map[string]struct{}{})
	return seen, err
}

// maxProjectIDs 一次请求最多带多少个 ProjectId.N（云主机接口的文档：N 的取值范围为 1～100；弹性公网 IP 的文档没写，同用）。
const maxProjectIDs = 100

// listAcrossProjects 拉取带项目维度的资源（云主机、弹性公网 IP）。不带 ProjectId 时返回哪些项目的资源，官方的说法不一：
// 云主机的文档说只查默认项目，官方 Terraform 实现的注释说是全部项目、且默认项目（0）不能作为过滤条件下发。
// 所以两样都查——先不带 ProjectId 查一遍，再带上账号下所有非默认项目的 ID 分批查，结果按 ID 去重：
// 哪种说法对都不会漏。
//
// 「响应里没有列表的键」只有在整类资源一条都没有时才能当成空（那时执行器不做消失判定）：别的查询有结果、
// 某一组查询却连键都没有，更像是这一组没查成，当成空会让那些项目里的资源被判消失。
func listAcrossProjects[T any](ctx context.Context, s *session, l listing[T], region string) (int, error) {
	projects, err := s.projectIDs(ctx)
	if err != nil {
		return 0, err
	}
	put := map[string]struct{}{}
	seen, anyKeyless, err := run(ctx, s, l, region, nil, put)
	if err != nil {
		return seen, err
	}
	for batch := range slices.Chunk(projects, maxProjectIDs) {
		params := make(map[string]string, len(batch))
		for i, id := range batch {
			params["ProjectId."+strconv.Itoa(i+1)] = id
		}
		n, keyless, err := run(ctx, s, l, region, params, put)
		seen += n
		if err != nil {
			return seen, err
		}
		anyKeyless = anyKeyless || keyless
	}
	if anyKeyless && seen > 0 {
		return seen, fmt.Errorf("ksyun: %s: listing incomplete: a query returned no %s while others returned items", l.action, l.listKey)
	}
	return seen, nil
}

// projectID 项目 ID，严格解码：十进制数字（文档里是 Long），写成数字或字符串都认；别的报错。
type projectID string

// UnmarshalJSON implements json.Unmarshaler.
func (p *projectID) UnmarshalJSON(b []byte) error {
	s := strings.Trim(strings.TrimSpace(string(b)), `"`)
	if _, err := strconv.ParseUint(s, 10, 63); err != nil || strings.HasPrefix(s, "+") {
		return fmt.Errorf("invalid ProjectId %s", clip(string(b)))
	}
	*p = projectID(strings.TrimLeft(s[:len(s)-1], "0") + s[len(s)-1:])
	return nil
}

// projectIDs 账号下除默认项目（0）外的项目 ID，整次采集只查一遍：IAM GetAccountAllProjectList（官方 Terraform 实现
// 用的就是它，不带参数、一次返回全部）。项目是账号级的，接口不分地域，签名用配置的第一个地域。
// 查不到就失败，不退回「只查默认项目」：那样别的项目里的资源会被判消失。
func (s *session) projectIDs(ctx context.Context) ([]string, error) {
	if s.loaded {
		return s.projects, nil
	}
	raw, err := s.c.call(ctx, endpointFor(s.cfg, iam), s.cfg.AccessKeyID, s.secret, s.cfg.RegionList()[0], iam.service,
		map[string]string{"Action": "GetAccountAllProjectList", "Version": iam.version})
	if err != nil {
		return nil, fmt.Errorf("ksyun: list projects: %w", err)
	}
	var out struct {
		Result *struct {
			Total *count `json:"Total"`
			List  *[]struct {
				ID *projectID `json:"ProjectId"`
			} `json:"ProjectList"`
		} `json:"ListProjectResult"`
	}
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, fmt.Errorf("ksyun: list projects: decode GetAccountAllProjectList response: %w", err)
	}
	if out.Result == nil || out.Result.List == nil {
		return nil, errors.New("ksyun: list projects: response has no ListProjectResult.ProjectList")
	}
	list := *out.Result.List
	// 这个接口不分页；万一响应里带了总数而列表不够数，就是没给全。
	if t := out.Result.Total; t != nil && int(*t) > len(list) {
		return nil, fmt.Errorf("ksyun: list projects: listing incomplete: got %d of %d", len(list), int(*t))
	}
	ids := make([]string, 0, len(list))
	for _, p := range list {
		if p.ID == nil {
			return nil, errors.New("ksyun: list projects: a project has no ProjectId")
		}
		if id := string(*p.ID); id != "0" && !slices.Contains(ids, id) {
			ids = append(ids, id)
		}
	}
	s.projects, s.loaded = ids, true
	return ids, nil
}

// call 调一次接口，返回响应体；5xx / 429 / 网络错误 / 流控重试 ≤ maxRetries 次，每次重新取时间、重新签名。
func (c *Collector) call(ctx context.Context, endpoint, accessKeyID, secret, region, service string, params map[string]string) ([]byte, error) {
	var lastErr error
	for attempt := 0; attempt < maxRetries; attempt++ {
		if attempt > 0 {
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(time.Duration(attempt) * 500 * time.Millisecond):
			}
		}
		raw, retry, err := c.callOnce(ctx, endpoint, accessKeyID, secret, region, service, params)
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

// callOnce 单次请求；retry 标记是否可重试（5xx / 网络错误 / 限流）。参数都在查询串里（GET），签名在
// Authorization 头里不进 URL，请求失败的错误信息（带 URL）里没有凭据。
func (c *Collector) callOnce(ctx context.Context, endpoint, accessKeyID, secret, region, service string, params map[string]string) ([]byte, bool, error) {
	query := CanonicalQuery(params)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint+"/?"+query, nil)
	if err != nil {
		return nil, false, err
	}
	now := c.now().UTC()
	date := now.Format(sigv4.DateFormat)
	// 响应缺省是 XML，要 JSON 得带这个头。
	req.Header.Set("Accept", "application/json")
	req.Header.Set("X-Amz-Date", date)
	// 路径取请求实际发出的那一个：自定义 endpoint 可能自带路径前缀，签名要覆盖完整路径。
	req.Header.Set("Authorization", Sign(http.MethodGet, req.URL.EscapedPath(), query,
		map[string]string{"host": req.URL.Host, "x-amz-date": date}, now, region, service, accessKeyID, secret))
	resp, err := c.client.Do(req)
	if err != nil {
		return nil, true, fmt.Errorf("ksyun: request failed: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	// 多读一个字节：超过上限要明说，不能截断后当成「响应不是合法的 JSON」（安全组列表带着全部规则，可能很大）。
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxBody+1))
	if err != nil {
		return nil, true, fmt.Errorf("ksyun: read response: %w", err)
	}
	if len(body) > maxBody {
		return nil, false, fmt.Errorf("ksyun: response too large (>%d bytes)", maxBody)
	}
	env := decodeEnvelope(body)
	if resp.StatusCode != http.StatusOK {
		// 网关层的失败（502 的 HTML 页等）不是约定的 JSON，只报状态码。
		if env == nil || env.code == "" {
			return nil, retryable(resp.StatusCode, ""), fmt.Errorf("ksyun: status %d", resp.StatusCode)
		}
		env.status = resp.StatusCode
		return nil, retryable(resp.StatusCode, env.code), env
	}
	// 状态码 200 也可能是失败（文档里有 http_code 为 200 的错误码）：带着 Error / Code 的不是数据，不管它们是什么类型。
	if env != nil {
		env.status = resp.StatusCode
		return nil, retryable(resp.StatusCode, env.code), env
	}
	return body, false, nil
}

// apiError 接口返回的失败：错误码、说明（都截短过）与状态码。
type apiError struct {
	code, message string
	status        int
}

func (e *apiError) Error() string {
	if e.code == "" {
		return fmt.Sprintf("ksyun: error response (%s) status %d", e.message, e.status)
	}
	return fmt.Sprintf("ksyun: %s (%s) status %d", e.code, e.message, e.status)
}

// decodeEnvelope 响应体是不是失败：顶层带 Error（约定是 {"Code","Message"}，别的类型也算）或 Code，
// 或旧格式的 code 不为 0（官方 SDK 里的 DeprecatedAPIErrorResponse）。不是失败返回 nil。
func decodeEnvelope(body []byte) *apiError {
	var top map[string]json.RawMessage
	if json.Unmarshal(body, &top) != nil {
		return nil
	}
	present := func(key string) (string, bool) {
		raw := strings.TrimSpace(string(top[key]))
		return raw, raw != "" && raw != "null"
	}
	if raw, ok := present("Error"); ok {
		var out errorResponse
		_ = json.Unmarshal(body, &out)
		if out.Error.Code != "" {
			return &apiError{code: clip(out.Error.Code), message: clip(out.Error.Message)}
		}
		return &apiError{message: clip(raw)}
	}
	if raw, ok := present("Code"); ok {
		return &apiError{message: clip("Code " + raw)}
	}
	if raw, ok := present("code"); ok && raw != "0" && raw != `"0"` {
		return &apiError{message: clip("code " + raw)}
	}
	return nil
}

// retryable 这次失败值不值得重试：5xx、429，以及流控（金山云用 409 + LimitExceeded / FlowLimitExceeded 表示）。
func retryable(status int, code string) bool {
	return status >= 500 || status == http.StatusTooManyRequests || code == "LimitExceeded" || code == "FlowLimitExceeded"
}

// CanonicalQuery 规范查询串：键与值按 RFC 3986 编码（字母、数字、- _ . ~ 原样，空格 %20），按键排序用 & 连接。
// 请求实际发出的查询串也用它，保证与签名里的一致。
func CanonicalQuery(params map[string]string) string {
	keys := make([]string, 0, len(params))
	for k := range params {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var b strings.Builder
	for i, k := range keys {
		if i > 0 {
			b.WriteByte('&')
		}
		b.WriteString(escape(k))
		b.WriteByte('=')
		b.WriteString(escape(params[k]))
	}
	return b.String()
}

// escape url.QueryEscape 除了把空格写成 + 之外就是 RFC 3986 的编码。
func escape(s string) string {
	return strings.ReplaceAll(url.QueryEscape(s), "+", "%20")
}

// Sign 计算 AWS 签名版本 4 的 Authorization 头（金山云推荐的签名方式，实现在 kit/sigv4）：
//
//	AWS4-HMAC-SHA256 Credential={accessKeyID}/{日期}/{region}/{service}/aws4_request, SignedHeaders=…, Signature=…
//
// path 是规范路径（空按 / 算），query 是规范查询串（CanonicalQuery 的结果）；headers 里的头全部参与签名
// （至少要有 host 与 x-amz-date，后者须与 now 一致）。请求没有请求体（GET），payload 按空串算。
func Sign(method, path, query string, headers map[string]string, now time.Time, region, service, accessKeyID, secret string) string {
	if path == "" {
		path = "/"
	}
	return sigv4.Authorization(method, path, query, headers, sigv4.HashHex(nil), now, region, service, accessKeyID, secret)
}
