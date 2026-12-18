// Package aliyun 阿里云采集器：RPC 风格 API，HMAC-SHA1 签名（V1），分页全量拉取。只用标准库：签名算法
// 稳定、可审计，避免引入庞大的 SDK 依赖树。
//
// 采集哪些资源由采集源配置的 resources 决定（缺省只有云主机），各自映射到一个内置类型（见 resources.go）：
// 云主机 cloud_host（ECS DescribeInstances）、云数据库 cloud_database（RDS DescribeDBInstances）、
// 云硬盘 cloud_disk（ECS DescribeDisks）、专有网络 cloud_vpc（VPC DescribeVpcs）、子网 cloud_subnet
// （VPC DescribeVSwitches）、弹性公网 IP cloud_eip（VPC DescribeEipAddresses）、
// 安全组 cloud_security_group（ECS DescribeSecurityGroups）。
package aliyun

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/lanyulei/reborn/backend/cmdb/internal/biz"
	collectorattrs "github.com/lanyulei/reborn/backend/cmdb/internal/data/collector/attrs"
	"github.com/lanyulei/reborn/backend/kit/cloudsign"
	"github.com/lanyulei/reborn/backend/kit/cmdbcontract"
	"github.com/lanyulei/reborn/backend/kit/netguard"
)

const (
	defaultEndpoint = "https://ecs.aliyuncs.com"
	pageSize        = 100
	maxPages        = 10000
	maxRetries      = 3
	maxBody         = 8 << 20
)

// product 一个云产品的接口：接入地址里的产品名与 API 版本。
type product struct{ name, version string }

var (
	ecs = product{name: "ecs", version: "2014-05-26"}
	rds = product{name: "rds", version: "2014-08-15"}
	vpc = product{name: "vpc", version: "2016-04-28"}
)

// Collector implements biz.Collector（provider=aliyun）。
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
func (c *Collector) Provider() string { return cmdbcontract.ProviderAliyun }

// describeResponse DescribeInstances 响应（仅用到的字段）。
type describeResponse struct {
	TotalCount int `json:"TotalCount"`
	Instances  struct {
		Instance []instance `json:"Instance"`
	} `json:"Instances"`
}

// apiError 失败响应里的错误码与说明。
type apiError struct {
	Code    string `json:"Code"`
	Message string `json:"Message"`
}

type ipList struct {
	IPAddress []string `json:"IpAddress"`
}

type instance struct {
	// Tags 云上标签（各产品返回的形状不一，宽松解码）。
	Tags         collectorattrs.Tags `json:"Tags"`
	InstanceID   string              `json:"InstanceId"`
	InstanceName string              `json:"InstanceName"`
	RegionID     string              `json:"RegionId"`
	ZoneID       string              `json:"ZoneId"`
	InstanceType string              `json:"InstanceType"`
	CPU          int                 `json:"Cpu"`
	Memory       int                 `json:"Memory"`
	OSName       string              `json:"OSName"`
	Status       string              `json:"Status"`
	// InstanceChargeType PrePaid（包年包月）/ PostPaid（按量）；ExpiredTime 到期时间（按量实例是一个很远的日期）。
	InstanceChargeType string `json:"InstanceChargeType"`
	ExpiredTime        string `json:"ExpiredTime"`
	VpcAttributes      struct {
		PrivateIPAddress ipList `json:"PrivateIpAddress"`
		VSwitchID        string `json:"VSwitchId"`
	} `json:"VpcAttributes"`
	// SecurityGroupIDs 实例所在的安全组（只在采集源也采集安全组时用来声明关系）。
	SecurityGroupIDs struct {
		SecurityGroupID []string `json:"SecurityGroupId"`
	} `json:"SecurityGroupIds"`
	InnerIPAddress  ipList `json:"InnerIpAddress"`
	PublicIPAddress ipList `json:"PublicIpAddress"`
	EipAddress      struct {
		IPAddress string `json:"IpAddress"`
	} `json:"EipAddress"`
}

// Discover implements biz.Collector：逐个地域、逐类资源按页拉取直至总数覆盖；单页 5xx/网络错误重试 ≤3 次。
// 任何一个地域的任何一类资源失败整次即失败（不进入对账）——把失败的当成「没有」会让那些资源被判消失。
// 多地域里某类资源一条都没采到的地域报给 sink（biz.ScopeSink），由执行器做按地域的空集保护。
func (c *Collector) Discover(ctx context.Context, src *biz.Source, credential string, sink biz.Sink) error {
	cfg, err := cmdbcontract.DecodeConfig(cmdbcontract.ProviderAliyun, src.Config)
	if err != nil {
		return err
	}
	ac, ok := cfg.(*cmdbcontract.AliyunConfig)
	if !ok {
		return errors.New("aliyun: unexpected config type")
	}
	regions := ac.RegionList()
	for _, region := range regions {
		for _, model := range ac.ResourceList() {
			list, ok := listers[model]
			if !ok {
				return fmt.Errorf("aliyun: resource type %q is not supported", model)
			}
			seen, err := list(ctx, c, ac, region, credential, sink)
			if err != nil {
				// 错误里带上出错的范围；没有配置多地域 / 资源类型的采集源保持原来的错误文本。
				if len(ac.Resources) > 0 {
					err = fmt.Errorf("%s: %w", model, err)
				}
				if len(ac.Regions) > 0 {
					err = fmt.Errorf("region %s: %w", region, err)
				}
				return err
			}
			if seen == 0 && len(regions) > 1 {
				biz.ReportEmptyScope(sink, model, cmdbcontract.RegionAttr, region)
			}
		}
	}
	return nil
}

// endpointFor 某个产品在某个地域的接入地址：配置了 endpoint 就都发到它（私有化 / 测试）。否则 ECS 接口
// （云主机、云硬盘）在单地域配置（region_id）下沿用中心地址，多地域配置（regions）用各地域自己的地址——
// 中心地址只服务一部分地域；其它产品一律用各地域自己的地址。
func endpointFor(cfg *cmdbcontract.AliyunConfig, p product, region string) string {
	switch {
	case cfg.Endpoint != "":
		return cfg.Endpoint
	case p == ecs && len(cfg.Regions) == 0:
		return defaultEndpoint
	default:
		return "https://" + p.name + "." + region + ".aliyuncs.com"
	}
}

// listing 一类资源的分页列表接口：产品、动作、每页条数，怎么从一页响应里取出条目与总数，怎么把一条转成资源。
type listing[T any] struct {
	product product
	action  string
	size    int
	items   func(raw []byte) ([]T, int, error)
	convert func(item *T, region string) *biz.Resource
}

// run 拉取一个地域的全部条目并写入 sink，返回条数。
func run[T any](ctx context.Context, c *Collector, l listing[T], cfg *cmdbcontract.AliyunConfig, region, secret string, sink biz.Sink) (int, error) {
	endpoint := endpointFor(cfg, l.product, region)
	seen := 0
	for page := 1; page <= maxPages; page++ {
		raw, err := c.call(ctx, endpoint, cfg, secret, l.product, l.action, region, page, l.size)
		if err != nil {
			return seen, err
		}
		items, total, err := l.items(raw)
		if err != nil {
			return seen, fmt.Errorf("aliyun: decode %s response: %w", l.action, err)
		}
		for i := range items {
			if err := sink.Put(ctx, l.convert(&items[i], region)); err != nil {
				return seen, err
			}
		}
		seen += len(items)
		if len(items) == 0 || seen >= total {
			return seen, nil
		}
	}
	return seen, fmt.Errorf("aliyun: too many pages (>%d)", maxPages)
}

func toResource(in *instance, region string) *biz.Resource {
	attrs := map[string]any{
		"provider":      cmdbcontract.ProviderAliyun,
		"instance_id":   in.InstanceID,
		"region":        firstNonEmpty(in.RegionID, region),
		"zone":          in.ZoneID,
		"instance_type": in.InstanceType,
		"cpu_cores":     in.CPU,
		"memory_gb":     in.Memory / 1024,
		"os":            in.OSName,
		"power_state":   in.Status,
	}
	collectorattrs.Map(attrs).Tags(cmdbcontract.AttrCloudTags, in.Tags)
	if ip := firstIP(in.VpcAttributes.PrivateIPAddress.IPAddress, in.InnerIPAddress.IPAddress); ip != "" {
		attrs["private_ip"] = ip
	}
	if ip := firstIP(in.PublicIPAddress.IPAddress, []string{in.EipAddress.IPAddress}); ip != "" {
		attrs["public_ip"] = ip
	}
	// 付费方式与到期时间：只有包年包月的实例写到期时间（按量实例的 ExpiredTime 是占位的远期日期，没有意义）。
	if ct := chargeType(in.InstanceChargeType); ct != "" {
		attrs["charge_type"] = ct
		if ct == "prepaid" {
			if t, ok := collectorattrs.ParseTime(in.ExpiredTime, time.UTC, timeLayouts...); ok {
				attrs["expire_at"] = t.UTC().Format(time.RFC3339)
			}
		}
	}
	return &biz.Resource{
		ModelCode: cmdbcontract.ModelCloudHost, ExternalID: in.InstanceID, Name: firstNonEmpty(in.InstanceName, in.InstanceID), Attrs: attrs,
		// 所在子网（关系 subnet_has_host）：同一个采集源也采集了子网时才会生效。
		Relations: boundTo(cmdbcontract.RelationSubnetHasHost, cmdbcontract.ModelCloudSubnet, in.VpcAttributes.VSwitchID),
	}
}

// redactQuery 去掉 *url.Error 里请求 URL 的 query。V1 签名的 AccessKeyId / Signature / SignatureNonce
// 都在 query 里，而 net/http 的错误只遮蔽 userinfo 里的口令：原样包装的话，DNS / 超时失败时它们会
// 随错误信息写进任务与运行记录，并经 cmdb.sync.failed 事件随邮件 / Webhook 外发（签名在 15 分钟
// 窗口内可重放）。错误链（Unwrap / Timeout）保持不变。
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

func firstIP(lists ...[]string) string {
	for _, l := range lists {
		for _, ip := range l {
			if ip != "" {
				return ip
			}
		}
	}
	return ""
}

// call 调一次列表接口的一页，返回响应体；单页 5xx / 网络错误 / 限流重试 ≤ maxRetries 次。
func (c *Collector) call(ctx context.Context, endpoint string, cfg *cmdbcontract.AliyunConfig, secret string, p product, action, region string, page, size int) ([]byte, error) {
	var lastErr error
	for attempt := 0; attempt < maxRetries; attempt++ {
		if attempt > 0 {
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(time.Duration(attempt) * 500 * time.Millisecond):
			}
		}
		raw, retry, err := c.callOnce(ctx, endpoint, cfg, secret, p, action, region, page, size)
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
func (c *Collector) callOnce(ctx context.Context, endpoint string, cfg *cmdbcontract.AliyunConfig, secret string, p product, action, region string, page, size int) ([]byte, bool, error) {
	nonce := make([]byte, 16)
	if _, err := rand.Read(nonce); err != nil {
		return nil, false, err
	}
	params := map[string]string{
		"Action": action, "Version": p.version, "Format": "JSON", "RegionId": region,
		"PageSize": strconv.Itoa(size), "PageNumber": strconv.Itoa(page),
		"AccessKeyId": cfg.AccessKeyID, "SignatureMethod": "HMAC-SHA1", "SignatureVersion": "1.0",
		"SignatureNonce": hex.EncodeToString(nonce), "Timestamp": c.now().UTC().Format("2006-01-02T15:04:05Z"),
	}
	params["Signature"] = Sign(http.MethodGet, params, secret)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint+"/?"+Encode(params), nil)
	if err != nil {
		return nil, false, err
	}
	req.Header.Set("Accept", "application/json")
	resp, err := c.client.Do(req)
	if err != nil {
		return nil, true, fmt.Errorf("aliyun: request failed: %w", redactQuery(err))
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxBody))
	if err != nil {
		return nil, true, fmt.Errorf("aliyun: read response: %w", err)
	}
	var out apiError
	if err := json.Unmarshal(body, &out); err != nil {
		return nil, resp.StatusCode >= 500, fmt.Errorf("aliyun: decode response (status %d): %w", resp.StatusCode, err)
	}
	if resp.StatusCode != http.StatusOK {
		retry := resp.StatusCode >= 500 || resp.StatusCode == http.StatusTooManyRequests || out.Code == "Throttling"
		return nil, retry, fmt.Errorf("aliyun: %s (%s) status %d", out.Code, out.Message, resp.StatusCode)
	}
	return body, false, nil
}

// Encode 按键排序编码为查询串（kit/cloudsign 的规范化编码）。
func Encode(params map[string]string) string { return cloudsign.AliyunQuery(params) }

// Sign 计算 V1 签名（算法在 kit/cloudsign，三个服务共用一份）。params 里的 Signature 键不参与。
func Sign(method string, params map[string]string, secret string) string {
	return cloudsign.AliyunRPC(method, params, secret)
}
