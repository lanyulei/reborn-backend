// Package tencent 腾讯云采集器：API 3.0（JSON），TC3-HMAC-SHA256 签名，Offset/Limit 分页全量拉取。只用标准库。
//
// 采集哪些资源由采集源配置的 resources 决定（缺省只有云主机），各自映射到一个内置类型（见 resources.go）：
// 云主机 cloud_host（CVM DescribeInstances）、云数据库 cloud_database（云数据库 MySQL DescribeDBInstances）、
// 云硬盘 cloud_disk（CBS DescribeDisks）、专有网络 cloud_vpc（VPC DescribeVpcs）、子网 cloud_subnet
// （VPC DescribeSubnets）、弹性公网 IP cloud_eip（VPC DescribeAddresses）、
// 安全组 cloud_security_group（VPC DescribeSecurityGroups）。
package tencent

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/lanyulei/reborn/backend/cmdb/internal/biz"
	collectorattrs "github.com/lanyulei/reborn/backend/cmdb/internal/data/collector/attrs"
	"github.com/lanyulei/reborn/backend/kit/cloudsign"
	"github.com/lanyulei/reborn/backend/kit/cmdbcontract"
	"github.com/lanyulei/reborn/backend/kit/netguard"
)

const (
	pageSize   = 100
	maxPages   = 10000
	maxRetries = 3
	maxBody    = 8 << 20
)

// product 一个云产品的接口：服务名（缺省接入地址的主机名前缀，也是签名里的服务名）与 API 版本。
type product struct{ service, version string }

var (
	cvm = product{service: "cvm", version: "2017-03-12"}
	cdb = product{service: "cdb", version: "2017-03-20"}
	cbs = product{service: "cbs", version: "2017-03-12"}
	vpc = product{service: "vpc", version: "2017-03-12"}
)

// Collector implements biz.Collector（provider=tencent）。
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
func (c *Collector) Provider() string { return cmdbcontract.ProviderTencent }

type instance struct {
	// Tags 云上标签（各产品返回的形状不一，宽松解码）。
	Tags          collectorattrs.Tags `json:"Tags"`
	InstanceID    string              `json:"InstanceId"`
	InstanceName  string              `json:"InstanceName"`
	InstanceType  string              `json:"InstanceType"`
	CPU           int                 `json:"CPU"`
	Memory        int                 `json:"Memory"`
	OsName        string              `json:"OsName"`
	InstanceState string              `json:"InstanceState"`
	// InstanceChargeType PREPAID / POSTPAID_BY_HOUR / SPOTPAID / CDHPAID；ExpiredTime 包年包月实例的到期时间（ISO 8601）。
	InstanceChargeType string   `json:"InstanceChargeType"`
	ExpiredTime        string   `json:"ExpiredTime"`
	PrivateIPAddresses []string `json:"PrivateIpAddresses"`
	PublicIPAddresses  []string `json:"PublicIpAddresses"`
	// SecurityGroupIDs 实例所在的安全组（只在采集源也采集安全组时用来声明关系）。
	SecurityGroupIDs []string `json:"SecurityGroupIds"`
	Placement        struct {
		Zone string `json:"Zone"`
	} `json:"Placement"`
	// VirtualPrivateCloud 实例所在的私有网络 / 子网（只用来声明所在子网的关系）。
	VirtualPrivateCloud struct {
		SubnetID string `json:"SubnetId"`
	} `json:"VirtualPrivateCloud"`
}

type describeResponse struct {
	Response struct {
		TotalCount  int        `json:"TotalCount"`
		InstanceSet []instance `json:"InstanceSet"`
	} `json:"Response"`
}

// errorResponse 响应里的错误（成功时没有 Error）。
type errorResponse struct {
	Response struct {
		Error *struct {
			Code    string `json:"Code"`
			Message string `json:"Message"`
		} `json:"Error"`
	} `json:"Response"`
}

// Discover implements biz.Collector：逐个地域、逐类资源按页拉取。任何一个地域的任何一类资源失败整次即失败
// （不进入对账）——把失败的当成「没有」会让那些资源被判消失。多地域里某类资源一条都没采到的地域报给 sink
// （biz.ScopeSink），由执行器做按地域的空集保护。
func (c *Collector) Discover(ctx context.Context, src *biz.Source, credential string, sink biz.Sink) error {
	cfg, err := cmdbcontract.DecodeConfig(cmdbcontract.ProviderTencent, src.Config)
	if err != nil {
		return err
	}
	tc, ok := cfg.(*cmdbcontract.TencentConfig)
	if !ok {
		return errors.New("tencent: unexpected config type")
	}
	regions := tc.RegionList()
	for _, region := range regions {
		for _, model := range tc.ResourceList() {
			list, ok := listers[model]
			if !ok {
				return fmt.Errorf("tencent: resource type %q is not supported", model)
			}
			seen, err := list(ctx, c, tc, region, credential, sink)
			if err != nil {
				// 错误里带上出错的范围；没有配置多地域 / 资源类型的采集源保持原来的错误文本。
				if len(tc.Resources) > 0 {
					err = fmt.Errorf("%s: %w", model, err)
				}
				if len(tc.Regions) > 0 {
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

// endpointFor 某个产品的接入地址：配置了 endpoint 就都发到它（代理 / 测试）；否则是该产品的公网地址
// （地域由请求头给出，所有地域同一个地址）。
func endpointFor(cfg *cmdbcontract.TencentConfig, p product) string {
	if cfg.Endpoint != "" {
		return cfg.Endpoint
	}
	return "https://" + p.service + ".tencentcloudapi.com"
}

// listing 一类资源的分页列表接口：产品、动作、每页条数，怎么从一页响应里取出条目与总数，怎么把一条转成资源。
type listing[T any] struct {
	product product
	action  string
	// stringPaging 分页参数是字符串（VPC 的接口如此），否则是整数。
	stringPaging bool
	items        func(raw []byte) ([]T, int, error)
	convert      func(item *T, region string) *biz.Resource
}

// run 拉取一个地域的全部条目并写入 sink，返回条数。
func run[T any](ctx context.Context, c *Collector, l listing[T], cfg *cmdbcontract.TencentConfig, region, secret string, sink biz.Sink) (int, error) {
	endpoint := endpointFor(cfg, l.product)
	seen := 0
	for page := 0; page < maxPages; page++ {
		raw, err := c.call(ctx, endpoint, cfg, secret, l.product, l.action, region, page*pageSize, l.stringPaging)
		if err != nil {
			return seen, err
		}
		items, total, err := l.items(raw)
		if err != nil {
			return seen, fmt.Errorf("tencent: decode %s response: %w", l.action, err)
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
	return seen, fmt.Errorf("tencent: too many pages (>%d)", maxPages)
}

func toResource(in *instance, region string) *biz.Resource {
	attrs := map[string]any{
		"provider": cmdbcontract.ProviderTencent, "instance_id": in.InstanceID, "region": region, "zone": in.Placement.Zone,
		"instance_type": in.InstanceType, "cpu_cores": in.CPU, "memory_gb": in.Memory, "os": in.OsName, "power_state": in.InstanceState,
	}
	collectorattrs.Map(attrs).Tags(cmdbcontract.AttrCloudTags, in.Tags)
	if len(in.PrivateIPAddresses) > 0 && in.PrivateIPAddresses[0] != "" {
		attrs["private_ip"] = in.PrivateIPAddresses[0]
	}
	if len(in.PublicIPAddresses) > 0 && in.PublicIPAddresses[0] != "" {
		attrs["public_ip"] = in.PublicIPAddresses[0]
	}
	switch ct := chargeType(in.InstanceChargeType); {
	case in.InstanceChargeType == "SPOTPAID":
		attrs["charge_type"] = "spot"
	case ct == "prepaid":
		attrs["charge_type"] = ct
		if t, ok := collectorattrs.ParseTime(in.ExpiredTime, beijing, timeLayouts...); ok {
			attrs["expire_at"] = t.UTC().Format(time.RFC3339)
		}
	case ct != "":
		attrs["charge_type"] = ct
	}
	name := in.InstanceName
	if name == "" {
		name = in.InstanceID
	}
	return &biz.Resource{
		ModelCode: cmdbcontract.ModelCloudHost, ExternalID: in.InstanceID, Name: name, Attrs: attrs,
		// 所在子网（关系 subnet_has_host）：同一个采集源也采集了子网时才会生效。
		Relations: boundTo(cmdbcontract.RelationSubnetHasHost, cmdbcontract.ModelCloudSubnet, in.VirtualPrivateCloud.SubnetID),
	}
}

// call 调一次列表接口的一页，返回响应体；单页 5xx / 网络错误 / 限流重试 ≤ maxRetries 次。
func (c *Collector) call(ctx context.Context, endpoint string, cfg *cmdbcontract.TencentConfig, secret string, p product, action, region string, offset int, stringPaging bool) ([]byte, error) {
	var lastErr error
	for attempt := 0; attempt < maxRetries; attempt++ {
		if attempt > 0 {
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(time.Duration(attempt) * 500 * time.Millisecond):
			}
		}
		raw, retry, err := c.callOnce(ctx, endpoint, cfg, secret, p, action, region, offset, stringPaging)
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

// pagingPayload 分页请求体：整数或字符串形式的 Offset / Limit。
func pagingPayload(offset int, asString bool) ([]byte, error) {
	if asString {
		return json.Marshal(map[string]string{"Offset": strconv.Itoa(offset), "Limit": strconv.Itoa(pageSize)})
	}
	return json.Marshal(map[string]int{"Offset": offset, "Limit": pageSize})
}

func (c *Collector) callOnce(ctx context.Context, endpoint string, cfg *cmdbcontract.TencentConfig, secret string, p product, action, region string, offset int, stringPaging bool) ([]byte, bool, error) {
	payload, err := pagingPayload(offset, stringPaging)
	if err != nil {
		return nil, false, err
	}
	u, err := url.Parse(endpoint)
	if err != nil {
		return nil, false, err
	}
	now := c.now().UTC()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint+"/", bytes.NewReader(payload))
	if err != nil {
		return nil, false, err
	}
	req.Header.Set("Content-Type", "application/json; charset=utf-8")
	req.Header.Set("X-TC-Action", action)
	req.Header.Set("X-TC-Version", p.version)
	req.Header.Set("X-TC-Region", region)
	req.Header.Set("X-TC-Timestamp", strconv.FormatInt(now.Unix(), 10))
	req.Header.Set("Authorization", Sign(cfg.SecretID, secret, p.service, action, u.Host, payload, now))
	resp, err := c.client.Do(req)
	if err != nil {
		return nil, true, fmt.Errorf("tencent: request failed: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxBody))
	if err != nil {
		return nil, true, fmt.Errorf("tencent: read response: %w", err)
	}
	var out errorResponse
	if err := json.Unmarshal(body, &out); err != nil {
		return nil, resp.StatusCode >= 500, fmt.Errorf("tencent: decode response (status %d): %w", resp.StatusCode, err)
	}
	if out.Response.Error != nil {
		code := out.Response.Error.Code
		retry := resp.StatusCode >= 500 || code == "RequestLimitExceeded" || code == "InternalError"
		return nil, retry, fmt.Errorf("tencent: %s (%s)", code, out.Response.Error.Message)
	}
	if resp.StatusCode != http.StatusOK {
		return nil, resp.StatusCode >= 500 || resp.StatusCode == http.StatusTooManyRequests, fmt.Errorf("tencent: status %d", resp.StatusCode)
	}
	return body, false, nil
}

// Authorization 云主机列表接口（CVM DescribeInstances）的 Authorization 头，见 Sign。
func Authorization(secretID, secretKey, host string, payload []byte, now time.Time) string {
	return Sign(secretID, secretKey, cvm.service, "DescribeInstances", host, payload, now)
}

// Sign 计算 TC3-HMAC-SHA256 的 Authorization 头（POST /，签名头 content-type;host;x-tc-action；算法在 kit/cloudsign）；
// service 是产品的服务名（cvm / cdb / cbs / vpc），action 是接口名。
func Sign(secretID, secretKey, service, action, host string, payload []byte, now time.Time) string {
	return cloudsign.TC3{
		SecretID: secretID, SecretKey: secretKey, Service: service, Host: host,
		ContentType: "application/json; charset=utf-8", Action: action,
	}.Authorization(payload, now)
}
