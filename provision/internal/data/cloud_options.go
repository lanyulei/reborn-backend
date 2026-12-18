package data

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
	"strings"
	"time"

	"github.com/lanyulei/reborn/backend/kit/cloudsign"
	"github.com/lanyulei/reborn/backend/kit/netguard"
	"github.com/lanyulei/reborn/backend/kit/provisioncontract"
	"github.com/lanyulei/reborn/backend/provision/internal/biz"
)

// 云上候选项的查询接口（阿里云 ECS / 专有网络、腾讯云云服务器 / 私有网络）。地址由固定的域名拼出，地域与参数在 biz
// 已校验（只含小写字母、数字、连字符 / 标识字符）。
//
// 这些接口的请求与应答字段是按云厂商的公开文档写的，没有用真实账号验证过：解析一律宽松（字段缺失、类型不同都
// 只是那条候选项取不到相应的信息），云返回的错误只带错误码与说明（限长），凭据不进任何错误。
const (
	aliyunECSHost  = "ecs.aliyuncs.com"
	aliyunECSVer   = "2014-05-26"
	aliyunVPCVer   = "2016-04-01"
	tencentCVMHost = "cvm.tencentcloudapi.com"
	tencentVPCHost = "vpc.tencentcloudapi.com"
	tencentAPIVer  = "2017-03-12"

	// optionsTimeout 单次查询的超时（AGENTS.md §7：出站请求 ≤ 3s）；不在这里重试。
	optionsTimeout = 3 * time.Second
	// optionsMaxBody 应答体上限（一页至多 100 条规格，每条几百字节；留足余量）。
	optionsMaxBody = 8 << 20
	// optionsPageSize / optionsMaxPages 分页：一页的条数与至多取几页。
	optionsPageSize = 100
	optionsMaxPages = 10
)

// cloudOptions implements biz.CloudCatalog.
type cloudOptions struct {
	client *http.Client
	// hosts 只有测试会改。
	aliyunECS, tencentCVM, tencentVPC string
	now                               func() time.Time
}

var _ biz.CloudCatalog = (*cloudOptions)(nil)

// NewCloudOptions new a cloudOptions。不跟随重定向；出站经 kit/netguard 的拨号器（目标是固定的云厂商公网域名，
// 用零值策略：只拒绝任何策略下都不允许的地址）。
func NewCloudOptions() *cloudOptions {
	return &cloudOptions{
		client: &http.Client{
			Timeout:       optionsTimeout,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
			Transport:     netguard.NewDialer(netguard.Policy{}, optionsTimeout).Transport(nil),
		},
		aliyunECS: "https://" + aliyunECSHost + "/", tencentCVM: "https://" + tencentCVMHost + "/",
		tencentVPC: "https://" + tencentVPCHost + "/", now: time.Now,
	}
}

// Options implements biz.CloudCatalog.
func (c *cloudOptions) Options(ctx context.Context, q biz.OptionQuery) ([]provisioncontract.OptionItem, error) {
	if q.CredKey == "" || q.CredSec == "" {
		return nil, errors.New("the cloud account has no read credential")
	}
	switch q.Kind {
	case provisioncontract.STSAliyun:
		return c.aliyun(ctx, q)
	case provisioncontract.STSTencent:
		return c.tencent(ctx, q)
	}
	return nil, fmt.Errorf("vendor %q has no live options", q.Kind)
}

// ---------------------------------------------------------------------------
// HTTP
// ---------------------------------------------------------------------------

// post 发一个请求：超时、不跟重定向、应答限长。返回状态码与应答体；错误文字里不带请求内容。
func (c *cloudOptions) post(ctx context.Context, endpoint string, header http.Header, body []byte) (int, []byte, error) {
	ctx, cancel := context.WithTimeout(ctx, optionsTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return 0, nil, errors.New("build cloud request failed")
	}
	req.Header = header
	resp, err := c.client.Do(req)
	if err != nil {
		var ue *url.Error
		if errors.As(err, &ue) {
			err = ue.Err
		}
		return 0, nil, fmt.Errorf("cloud request failed: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, optionsMaxBody+1))
	if err != nil {
		return 0, nil, fmt.Errorf("read cloud response: %w", err)
	}
	if len(raw) > optionsMaxBody {
		return 0, nil, errors.New("cloud response is too large")
	}
	return resp.StatusCode, raw, nil
}

// cloudFailure 云返回的错误：5xx / 429 说明是暂时的；文字收成一行、限长。
func cloudFailure(status int, code, message string) error {
	detail := "HTTP " + strconv.Itoa(status)
	if code != "" {
		detail += " " + stsText(code)
	}
	if message != "" {
		detail += ": " + stsText(message)
	}
	return errors.New("cloud query failed: " + detail)
}

// item 一个候选项的原始字段（各云的响应不同，解码时按需取）。
type rawItem map[string]json.RawMessage

func (r rawItem) str(keys ...string) string {
	for _, k := range keys {
		if v, ok := r[k]; ok {
			var s string
			if json.Unmarshal(v, &s) == nil && s != "" {
				return strings.TrimSpace(s)
			}
			// 有些字段是数字（实例规格的核数等）：按原文返回。
			if json.Unmarshal(v, &s) != nil {
				if n := strings.TrimSpace(string(v)); n != "" && n != "null" {
					return n
				}
			}
		}
	}
	return ""
}

// itemsOf 取响应里 `key` 下的数组（响应形状各异：有的包在 Zones / InstanceTypes / Vpcs / VSwitches / SecurityGroups /
// ImageSet / SubnetSet / SecurityGroupSet / InstanceTypeConfigSet 下）。
func itemsOf(raw []byte, envelope string, keys ...string) []rawItem {
	var top map[string]json.RawMessage
	if json.Unmarshal(raw, &top) != nil {
		return nil
	}
	body := top
	if envelope != "" {
		var inner map[string]json.RawMessage
		if json.Unmarshal(top[envelope], &inner) != nil {
			return nil
		}
		body = inner
	}
	for _, k := range keys {
		if v, ok := body[k]; ok {
			var out []rawItem
			if json.Unmarshal(v, &out) == nil {
				return out
			}
		}
	}
	return nil
}

// paged 分页取到底（或到上限）后合并。
type pageFetcher func(page int) ([]rawItem, error)

func paged(fetch pageFetcher) ([]rawItem, error) {
	var out []rawItem
	for page := 1; page <= optionsMaxPages; page++ {
		items, err := fetch(page)
		if err != nil {
			return nil, err
		}
		out = append(out, items...)
		if len(items) < optionsPageSize {
			break
		}
	}
	return out, nil
}

// ---------------------------------------------------------------------------
// 阿里云（RPC 风格：表单体，SignatureVersion 1.0）
// ---------------------------------------------------------------------------

// aliyunCall 调一个阿里云 RPC 接口并取回指定键下的数组。
func (c *cloudOptions) aliyunCall(ctx context.Context, q biz.OptionQuery, version, action string, extra map[string]string, keys ...string) ([]rawItem, error) {
	return paged(func(page int) ([]rawItem, error) {
		nonce, err := stsNonce()
		if err != nil {
			return nil, err
		}
		params := map[string]string{
			"Action": action, "Version": version, "Format": "JSON", "RegionId": q.Region,
			"AccessKeyId": q.CredKey, "SignatureMethod": "HMAC-SHA1", "SignatureVersion": "1.0",
			"SignatureNonce": nonce, "Timestamp": c.now().UTC().Format("2006-01-02T15:04:05Z"),
			"PageSize": strconv.Itoa(optionsPageSize), "PageNumber": strconv.Itoa(page),
		}
		for k, v := range extra {
			params[k] = v
		}
		params["Signature"] = cloudsign.AliyunRPC(http.MethodPost, params, q.CredSec)
		header := http.Header{"Content-Type": {"application/x-www-form-urlencoded"}, "Accept": {"application/json"}}
		status, raw, err := c.post(ctx, c.aliyunECS, header, []byte(cloudsign.AliyunQuery(params)))
		if err != nil {
			return nil, err
		}
		var e struct {
			Code    string `json:"Code"`
			Message string `json:"Message"`
		}
		if jerr := json.Unmarshal(raw, &e); jerr != nil {
			return nil, cloudFailure(status, "", "unexpected response")
		}
		if status >= 300 || e.Code != "" {
			return nil, cloudFailure(status, e.Code, e.Message)
		}
		return itemsOf(raw, "", keys...), nil
	})
}

// aliyun 阿里云的候选项：可用区（DescribeZones）、实例规格（DescribeInstanceTypes）、镜像（DescribeImages）、
// 专有网络（DescribeVpcs）、交换机（DescribeVSwitches）、安全组（DescribeSecurityGroups）。
func (c *cloudOptions) aliyun(ctx context.Context, q biz.OptionQuery) ([]provisioncontract.OptionItem, error) {
	extra := map[string]string{}
	switch q.Query {
	case provisioncontract.OptionsZones:
		items, err := c.aliyunCall(ctx, q, aliyunECSVer, "DescribeZones", map[string]string{"AcceptLanguage": "zh-CN"}, "Zones")
		if err != nil {
			return nil, err
		}
		out := make([]provisioncontract.OptionItem, 0, len(items))
		for _, it := range items {
			// 只留可用的可用区（状态类别为 Normal）。
			if cat := it.str("Status.Category"); cat != "" && cat != "Normal" {
				continue
			}
			out = append(out, provisioncontract.OptionItem{Value: it.str("ZoneId"), Label: firstNonEmpty(it.str("LocalName"), it.str("ZoneId"))})
		}
		return out, nil
	case provisioncontract.OptionsInstanceTypes:
		if zone := q.Params["zone"]; zone != "" {
			extra["ZoneId"] = zone
		}
		// 只列按量付费可用的规格（包年包月与按量的可售状态可能不同；规格清单本身一样）。
		extra["InstanceChargeType"] = "PostPaid"
		items, err := c.aliyunCall(ctx, q, aliyunECSVer, "DescribeInstanceTypes", extra, "InstanceTypes")
		if err != nil {
			return nil, err
		}
		out := make([]provisioncontract.OptionItem, 0, len(items))
		for _, it := range items {
			out = append(out, provisioncontract.OptionItem{
				Value: it.str("InstanceTypeId"), Label: it.str("InstanceTypeId"),
				Detail: fmt.Sprintf("%s vCPU %s GiB", it.str("CpuCoreCount"), it.str("MemorySize")),
			})
		}
		return out, nil
	case provisioncontract.OptionsImages:
		// 平台镜像（公共镜像）；可按可用区筛。
		if zone := q.Params["zone"]; zone != "" {
			extra["ZoneId"] = zone
		}
		extra["ImageOwnerAlias"] = "system"
		items, err := c.aliyunCall(ctx, q, aliyunECSVer, "DescribeImages", extra, "Images", "Image")
		if err != nil {
			return nil, err
		}
		out := make([]provisioncontract.OptionItem, 0, len(items))
		for _, it := range items {
			out = append(out, provisioncontract.OptionItem{
				Value: it.str("ImageId"), Label: firstNonEmpty(it.str("ImageName"), firstNonEmpty(it.str("OSName"), it.str("ImageId"))),
				Detail: strings.TrimSpace(it.str("OSType") + " " + it.str("Architecture")),
			})
		}
		return out, nil
	case provisioncontract.OptionsVPCs:
		items, err := c.aliyunCall(ctx, q, aliyunVPCVer, "DescribeVpcs", extra, "Vpcs", "Vpc")
		if err != nil {
			return nil, err
		}
		out := make([]provisioncontract.OptionItem, 0, len(items))
		for _, it := range items {
			out = append(out, provisioncontract.OptionItem{
				Value: it.str("VpcId"), Label: firstNonEmpty(it.str("VpcName"), it.str("VpcId")), Detail: it.str("CidrBlock"),
			})
		}
		return out, nil
	case provisioncontract.OptionsVSwitches:
		// 必须限定专有网络：不限定会把账号下全部交换机列出来。
		if q.Params["vpc"] == "" {
			return nil, fmt.Errorf("%w: a vpc is required to list vswitches", biz.ErrOptionsInvalid)
		}
		extra["VpcId"] = q.Params["vpc"]
		if zone := q.Params["zone"]; zone != "" {
			extra["ZoneId"] = zone
		}
		items, err := c.aliyunCall(ctx, q, aliyunVPCVer, "DescribeVSwitches", extra, "VSwitches", "VSwitch")
		if err != nil {
			return nil, err
		}
		out := make([]provisioncontract.OptionItem, 0, len(items))
		for _, it := range items {
			out = append(out, provisioncontract.OptionItem{
				Value: it.str("VSwitchId"), Label: firstNonEmpty(it.str("VSwitchName"), it.str("VSwitchId")),
				Detail: strings.TrimSpace(it.str("ZoneId") + " " + it.str("CidrBlock")),
			})
		}
		return out, nil
	case provisioncontract.OptionsSecurityGroups:
		if vpc := q.Params["vpc"]; vpc != "" {
			extra["VpcId"] = vpc
		}
		items, err := c.aliyunCall(ctx, q, aliyunECSVer, "DescribeSecurityGroups", extra, "SecurityGroups", "SecurityGroup")
		if err != nil {
			return nil, err
		}
		out := make([]provisioncontract.OptionItem, 0, len(items))
		for _, it := range items {
			out = append(out, provisioncontract.OptionItem{
				Value: it.str("SecurityGroupId"), Label: firstNonEmpty(it.str("SecurityGroupName"), it.str("SecurityGroupId")),
			})
		}
		return out, nil
	}
	return nil, fmt.Errorf("%w: unknown query %q", biz.ErrOptionsInvalid, q.Query)
}

// ---------------------------------------------------------------------------
// 腾讯云（API 3.0：JSON 体，TC3-HMAC-SHA256）
// ---------------------------------------------------------------------------

// tencentCall 调一个腾讯云 API 3.0 接口并取回响应里的数组。offset 分页（Limit / Offset）。
func (c *cloudOptions) tencentCall(ctx context.Context, q biz.OptionQuery, host, service, action string, req map[string]any, keys ...string) ([]rawItem, error) {
	return paged(func(page int) ([]rawItem, error) {
		body := map[string]any{}
		for k, v := range req {
			body[k] = v
		}
		body["Limit"], body["Offset"] = optionsPageSize, (page-1)*optionsPageSize
		payload, err := json.Marshal(body)
		if err != nil {
			return nil, fmt.Errorf("encode cloud request: %w", err)
		}
		now := c.now()
		header := http.Header{
			"Content-Type":   {tencentContentType},
			"X-TC-Action":    {action},
			"X-TC-Version":   {tencentAPIVer},
			"X-TC-Region":    {q.Region},
			"X-TC-Timestamp": {strconv.FormatInt(now.Unix(), 10)},
			"Authorization": {cloudsign.TC3{
				SecretID: q.CredKey, SecretKey: q.CredSec, Service: service, Host: host,
				ContentType: tencentContentType, Action: action,
			}.Authorization(payload, now)},
		}
		endpoint := c.tencentCVM
		if host == tencentVPCHost {
			endpoint = c.tencentVPC
		}
		status, raw, err := c.post(ctx, endpoint, header, payload)
		if err != nil {
			return nil, err
		}
		var out struct {
			Response *struct {
				Error *struct {
					Code    string `json:"Code"`
					Message string `json:"Message"`
				} `json:"Error"`
			} `json:"Response"`
		}
		if jerr := json.Unmarshal(raw, &out); jerr != nil || out.Response == nil {
			return nil, cloudFailure(status, "", "unexpected response")
		}
		if e := out.Response.Error; e != nil {
			return nil, cloudFailure(status, e.Code, e.Message)
		}
		if status >= 300 {
			return nil, cloudFailure(status, "", "")
		}
		return itemsOf(raw, "Response", keys...), nil
	})
}

// tencent 腾讯云的候选项：可用区（DescribeZones）、实例规格（DescribeInstanceTypeConfigs）、镜像（DescribeImages）、
// 私有网络（DescribeVpcs）、子网（DescribeSubnets）、安全组（DescribeSecurityGroups）。
func (c *cloudOptions) tencent(ctx context.Context, q biz.OptionQuery) ([]provisioncontract.OptionItem, error) {
	req := map[string]any{}
	// 腾讯云的筛选写法：Filters: [{Name: "zone", Values: ["ap-guangzhou-1"]}]。
	if zone := q.Params["zone"]; zone != "" {
		req["Filters"] = []map[string]any{{"Name": "zone", "Values": []string{zone}}}
	}
	switch q.Query {
	case provisioncontract.OptionsZones:
		items, err := c.tencentCall(ctx, q, tencentCVMHost, "cvm", "DescribeZones", req, "ZoneList")
		if err != nil {
			return nil, err
		}
		out := make([]provisioncontract.OptionItem, 0, len(items))
		for _, it := range items {
			if state := it.str("ZoneState"); state != "" && state != "AVAILABLE" {
				continue
			}
			out = append(out, provisioncontract.OptionItem{Value: it.str("Zone"), Label: firstNonEmpty(it.str("ZoneName"), it.str("Zone"))})
		}
		return out, nil
	case provisioncontract.OptionsInstanceTypes:
		// 一页至多 100 条：实例规格清单通常几十到几百条。
		items, err := c.tencentCall(ctx, q, tencentCVMHost, "cvm", "DescribeInstanceTypeConfigs", req, "InstanceTypeConfigSet")
		if err != nil {
			return nil, err
		}
		out := make([]provisioncontract.OptionItem, 0, len(items))
		for _, it := range items {
			if state := it.str("Status"); state != "" && state != "AVAILABLE" {
				continue
			}
			out = append(out, provisioncontract.OptionItem{
				Value: it.str("InstanceType"), Label: it.str("InstanceType"),
				Detail: fmt.Sprintf("%s vCPU %s GiB", it.str("CPU"), it.str("Memory")),
			})
		}
		return out, nil
	case provisioncontract.OptionsImages:
		// 公共镜像；指定了实例规格时只列该规格可用的镜像。
		req["ImageType"] = "PUBLIC_IMAGE"
		items, err := c.tencentCall(ctx, q, tencentCVMHost, "cvm", "DescribeImages", req, "ImageSet")
		if err != nil {
			return nil, err
		}
		out := make([]provisioncontract.OptionItem, 0, len(items))
		for _, it := range items {
			out = append(out, provisioncontract.OptionItem{
				Value: it.str("ImageId"), Label: firstNonEmpty(it.str("ImageName"), firstNonEmpty(it.str("OsName"), it.str("ImageId"))),
				Detail: it.str("Architecture"),
			})
		}
		return out, nil
	case provisioncontract.OptionsVPCs:
		items, err := c.tencentCall(ctx, q, tencentVPCHost, "vpc", "DescribeVpcs", req, "VpcSet")
		if err != nil {
			return nil, err
		}
		out := make([]provisioncontract.OptionItem, 0, len(items))
		for _, it := range items {
			out = append(out, provisioncontract.OptionItem{
				Value: it.str("VpcId"), Label: firstNonEmpty(it.str("VpcName"), it.str("VpcId")), Detail: it.str("CidrBlock"),
			})
		}
		return out, nil
	case provisioncontract.OptionsVSwitches:
		if q.Params["vpc"] == "" {
			return nil, fmt.Errorf("%w: a vpc is required to list subnets", biz.ErrOptionsInvalid)
		}
		req["Filters"] = []map[string]any{{"Name": "vpc-id", "Values": []string{q.Params["vpc"]}}}
		if zone := q.Params["zone"]; zone != "" {
			req["Filters"] = append(req["Filters"].([]map[string]any), map[string]any{"Name": "zone", "Values": []string{zone}})
		}
		items, err := c.tencentCall(ctx, q, tencentVPCHost, "vpc", "DescribeSubnets", req, "SubnetSet")
		if err != nil {
			return nil, err
		}
		out := make([]provisioncontract.OptionItem, 0, len(items))
		for _, it := range items {
			out = append(out, provisioncontract.OptionItem{
				Value: it.str("SubnetId"), Label: firstNonEmpty(it.str("SubnetName"), it.str("SubnetId")),
				Detail: strings.TrimSpace(it.str("Zone") + " " + it.str("CidrBlock")),
			})
		}
		return out, nil
	case provisioncontract.OptionsSecurityGroups:
		filters := []map[string]any{}
		if vpc := q.Params["vpc"]; vpc != "" {
			filters = append(filters, map[string]any{"Name": "vpc-id", "Values": []string{vpc}})
		}
		if len(filters) > 0 {
			req["Filters"] = filters
		} else {
			delete(req, "Filters")
		}
		items, err := c.tencentCall(ctx, q, tencentVPCHost, "vpc", "DescribeSecurityGroups", req, "SecurityGroupSet")
		if err != nil {
			return nil, err
		}
		out := make([]provisioncontract.OptionItem, 0, len(items))
		for _, it := range items {
			out = append(out, provisioncontract.OptionItem{
				Value: it.str("SecurityGroupId"), Label: firstNonEmpty(it.str("SecurityGroupName"), it.str("SecurityGroupId")),
			})
		}
		return out, nil
	}
	return nil, fmt.Errorf("%w: unknown query %q", biz.ErrOptionsInvalid, q.Query)
}
