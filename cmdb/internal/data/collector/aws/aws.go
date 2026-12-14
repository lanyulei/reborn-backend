// Package aws AWS 采集器：Query API（XML 响应），SigV4 签名，令牌分页。只用标准库（encoding/xml 解析响应）。
//
// 采集哪些资源由采集源配置的 resources 决定（缺省只有云主机），各自映射到一个内置类型（见 resources.go）：
// 云主机 cloud_host（EC2 DescribeInstances）、云数据库 cloud_database（RDS DescribeDBInstances）、
// 云硬盘 cloud_disk（EC2 DescribeVolumes）、专有网络 cloud_vpc（EC2 DescribeVpcs）、子网 cloud_subnet
// （EC2 DescribeSubnets）、弹性公网 IP cloud_eip（EC2 DescribeAddresses）、
// 安全组 cloud_security_group（EC2 DescribeSecurityGroups）。
package aws

import (
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/lanyulei/reborn/backend/cmdb/internal/biz"
	"github.com/lanyulei/reborn/backend/kit/cmdbcontract"
	"github.com/lanyulei/reborn/backend/kit/netguard"
	"github.com/lanyulei/reborn/backend/kit/sigv4"
)

const (
	pageSize   = "1000"
	maxPages   = 10000
	maxRetries = 3
	maxBody    = 16 << 20
)

// product 一个云产品的接口：服务名（缺省接入地址的主机名前缀，也是签名里的服务名）与 API 版本。
type product struct{ service, version string }

var (
	ec2 = product{service: "ec2", version: "2016-11-15"}
	rds = product{service: "rds", version: "2014-10-31"}
)

// Collector implements biz.Collector（provider=aws）。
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
func (c *Collector) Provider() string { return cmdbcontract.ProviderAWS }

// XML 响应结构（只声明用到的字段）。
type (
	tagItem struct {
		Key   string `xml:"key"`
		Value string `xml:"value"`
	}
	instanceItem struct {
		InstanceID      string `xml:"instanceId"`
		InstanceType    string `xml:"instanceType"`
		PlatformDetails string `xml:"platformDetails"`
		PrivateIP       string `xml:"privateIpAddress"`
		PublicIP        string `xml:"ipAddress"`
		// SubnetID 实例所在的子网（只用来声明所在子网的关系）。
		SubnetID string `xml:"subnetId"`
		State    struct {
			Name string `xml:"name"`
		} `xml:"instanceState"`
		Placement struct {
			Zone string `xml:"availabilityZone"`
		} `xml:"placement"`
		CPUOptions struct {
			CoreCount      int `xml:"coreCount"`
			ThreadsPerCore int `xml:"threadsPerCore"`
		} `xml:"cpuOptions"`
		Tags []tagItem `xml:"tagSet>item"`
		// Groups 实例所在的安全组（只在采集源也采集安全组时用来声明关系）。
		Groups []struct {
			ID string `xml:"groupId"`
		} `xml:"groupSet>item"`
	}
	describeResponse struct {
		XMLName      xml.Name      `xml:"DescribeInstancesResponse"`
		Reservations []reservation `xml:"reservationSet>item"`
		NextToken    string        `xml:"nextToken"`
	}
	reservation struct {
		Instances []instanceItem `xml:"instancesSet>item"`
	}
	apiError struct {
		Code    string `xml:"Code"`
		Message string `xml:"Message"`
	}
	// errorResponse 失败响应：EC2 是 <Response><Errors><Error>，RDS 是 <ErrorResponse><Error>，两种都认。
	errorResponse struct {
		Errors []apiError `xml:"Errors>Error"`
		Error  *apiError  `xml:"Error"`
	}
)

// Discover implements biz.Collector：逐个地域、逐类资源按页拉取。任何一个地域的任何一类资源失败整次即失败
// （不进入对账）——把失败的当成「没有」会让那些资源被判消失。多地域里某类资源一条都没采到的地域报给 sink
// （biz.ScopeSink），由执行器做按地域的空集保护。
func (c *Collector) Discover(ctx context.Context, src *biz.Source, credential string, sink biz.Sink) error {
	cfg, err := cmdbcontract.DecodeConfig(cmdbcontract.ProviderAWS, src.Config)
	if err != nil {
		return err
	}
	ac, ok := cfg.(*cmdbcontract.AWSConfig)
	if !ok {
		return errors.New("aws: unexpected config type")
	}
	regions := ac.RegionList()
	for _, region := range regions {
		for _, model := range ac.ResourceList() {
			list, ok := listers[model]
			if !ok {
				return fmt.Errorf("aws: resource type %q is not supported", model)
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

// endpointFor 某个产品在某个地域的接入地址：配置了 endpoint 就都发到它；否则按产品与地域拼（中国区 cn-* 的
// 域名是 amazonaws.com.cn）。
func endpointFor(cfg *cmdbcontract.AWSConfig, p product, region string) string {
	if cfg.Endpoint != "" {
		return cfg.Endpoint
	}
	if strings.HasPrefix(region, "cn-") {
		return "https://" + p.service + "." + region + ".amazonaws.com.cn"
	}
	return "https://" + p.service + "." + region + ".amazonaws.com"
}

// listing 一类资源的分页列表接口：产品、动作、每页条数与分页参数名，怎么从一页响应里取出条目与下一页的令牌，
// 怎么把一条转成资源。
type listing[T any] struct {
	product product
	action  string
	// sizeParam / size 每页条数的参数名与取值；tokenParam 翻页令牌的参数名（EC2 是 MaxResults / NextToken，
	// RDS 是 MaxRecords / Marker）。不分页的接口（一次返回全部）三者都留空。
	sizeParam, size, tokenParam string
	items                       func(raw []byte) ([]T, string, error)
	convert                     func(item *T, region string) *biz.Resource
}

// run 拉取一个地域的全部条目并写入 sink，返回条数。
func run[T any](ctx context.Context, c *Collector, l listing[T], cfg *cmdbcontract.AWSConfig, region, secret string, sink biz.Sink) (int, error) {
	endpoint := endpointFor(cfg, l.product, region)
	seen, token := 0, ""
	for page := 0; page < maxPages; page++ {
		form := url.Values{"Action": {l.action}, "Version": {l.product.version}}
		if l.sizeParam != "" {
			form.Set(l.sizeParam, l.size)
		}
		if token != "" {
			form.Set(l.tokenParam, token)
		}
		raw, err := c.call(ctx, endpoint, cfg, region, secret, l.product, form)
		if err != nil {
			return seen, err
		}
		items, next, err := l.items(raw)
		if err != nil {
			return seen, fmt.Errorf("aws: decode response: %w", err)
		}
		for i := range items {
			if err := sink.Put(ctx, l.convert(&items[i], region)); err != nil {
				return seen, err
			}
			seen++
		}
		if next == "" {
			return seen, nil
		}
		token = next
	}
	return seen, fmt.Errorf("aws: too many pages (>%d)", maxPages)
}

func toResource(in *instanceItem, region string) *biz.Resource {
	name := in.InstanceID
	for _, tag := range in.Tags {
		if tag.Key == "Name" && tag.Value != "" {
			name = tag.Value
		}
	}
	attrs := map[string]any{
		"provider": cmdbcontract.ProviderAWS, "instance_id": in.InstanceID, "region": region, "zone": in.Placement.Zone,
		"instance_type": in.InstanceType, "os": in.PlatformDetails, "power_state": in.State.Name,
	}
	if cores := in.CPUOptions.CoreCount * max(in.CPUOptions.ThreadsPerCore, 1); cores > 0 {
		attrs["cpu_cores"] = cores
	}
	if in.PrivateIP != "" {
		attrs["private_ip"] = in.PrivateIP
	}
	if in.PublicIP != "" {
		attrs["public_ip"] = in.PublicIP
	}
	return &biz.Resource{
		ModelCode: cmdbcontract.ModelCloudHost, ExternalID: in.InstanceID, Name: name, Attrs: attrs,
		// 所在子网（关系 subnet_has_host）：同一个采集源也采集了子网时才会生效。
		Relations: boundTo(cmdbcontract.RelationSubnetHasHost, cmdbcontract.ModelCloudSubnet, in.SubnetID),
	}
}

// call 调一次接口，返回响应体；5xx / 网络错误 / 限流重试 ≤ maxRetries 次。
func (c *Collector) call(ctx context.Context, endpoint string, cfg *cmdbcontract.AWSConfig, region, secret string, p product, form url.Values) ([]byte, error) {
	var lastErr error
	for attempt := 0; attempt < maxRetries; attempt++ {
		if attempt > 0 {
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(time.Duration(attempt) * 500 * time.Millisecond):
			}
		}
		raw, retry, err := c.callOnce(ctx, endpoint, cfg, region, secret, p, form)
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

func (c *Collector) callOnce(ctx context.Context, endpoint string, cfg *cmdbcontract.AWSConfig, region, secret string, p product, form url.Values) ([]byte, bool, error) {
	body := form.Encode()
	u, err := url.Parse(endpoint)
	if err != nil {
		return nil, false, err
	}
	now := c.now().UTC()
	headers := map[string]string{
		"content-type": "application/x-www-form-urlencoded; charset=utf-8",
		"host":         u.Host,
		"x-amz-date":   now.Format("20060102T150405Z"),
	}
	auth := Authorization(http.MethodPost, "/", "", headers, sha256Hex([]byte(body)), now, region, p.service, cfg.AccessKeyID, secret)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(endpoint, "/")+"/", strings.NewReader(body))
	if err != nil {
		return nil, false, err
	}
	req.Header.Set("Content-Type", headers["content-type"])
	req.Header.Set("X-Amz-Date", headers["x-amz-date"])
	req.Header.Set("Authorization", auth)
	resp, err := c.client.Do(req)
	if err != nil {
		return nil, true, fmt.Errorf("aws: request failed: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxBody))
	if err != nil {
		return nil, true, fmt.Errorf("aws: read response: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		var er errorResponse
		code, msg := "", ""
		if xml.Unmarshal(raw, &er) == nil {
			switch {
			case len(er.Errors) > 0:
				code, msg = er.Errors[0].Code, er.Errors[0].Message
			case er.Error != nil:
				code, msg = er.Error.Code, er.Error.Message
			}
		}
		retry := resp.StatusCode >= 500 || resp.StatusCode == http.StatusTooManyRequests || code == "RequestLimitExceeded" || code == "Throttling"
		return nil, retry, fmt.Errorf("aws: %s (%s) status %d", code, msg, resp.StatusCode)
	}
	return raw, false, nil
}

func sha256Hex(b []byte) string { return sigv4.HashHex(b) }

// Authorization 计算 SigV4 Authorization 头（实现在 kit/sigv4，与对象存储驱动共用）。
func Authorization(method, path, query string, headers map[string]string, payloadHash string, now time.Time, region, svc, accessKey, secret string) string {
	return sigv4.Authorization(method, path, query, headers, payloadHash, now, region, svc, accessKey, secret)
}
