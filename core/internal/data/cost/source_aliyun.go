package data

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cost"
	"github.com/lanyulei/reborn/backend/kit/cloudsign"
	"github.com/lanyulei/reborn/backend/kit/idgen"
)

// 阿里云费用中心（BSS OpenAPI，RPC 风格，版本 2017-12-14）。国内站的接入点；国际站账号不在支持范围内。
const (
	aliyunBillingEndpoint = "https://business.aliyuncs.com/"
	aliyunBillingVersion  = "2017-12-14"
	// aliyunPageSize DescribeInstanceBill 的 MaxResults 上限。
	aliyunPageSize = 300
	aliyunName     = "aliyun"
)

// aliyunSource implements biz.BillSource：DescribeInstanceBill 按天、按实例拉取，QueryBillOverview 取整月合计。
// 需要的权限：AliyunBSSReadOnlyAccess。
type aliyunSource struct {
	endpoint string
	client   *http.Client
	now      func() time.Time
}

// Provider implements biz.BillSource.
func (s *aliyunSource) Provider() string { return biz.ProviderAliyun }

// aliyunEnvelope 应答的公共外壳。
type aliyunEnvelope struct {
	Code    string          `json:"Code"`
	Message string          `json:"Message"`
	Success *bool           `json:"Success"`
	Data    json.RawMessage `json:"Data"`
}

// aliyunTransient 报告错误码是否属于暂时性失败（限流、服务端内部错误）。
func aliyunTransient(code string) bool {
	return strings.HasPrefix(code, "Throttling") || strings.HasPrefix(code, "ServiceUnavailable") ||
		strings.HasPrefix(code, "InternalError") || code == "SystemError" || code == "ServiceTimeout"
}

// call 发一次签名请求并返回 Data。
func (s *aliyunSource) call(ctx context.Context, cred biz.Credential, action string, params map[string]string, out any) error {
	return withRetry(ctx, func() error {
		nonce, err := idgen.NewID()
		if err != nil {
			return err
		}
		all := map[string]string{
			"Action": action, "Version": aliyunBillingVersion, "Format": "JSON", "AccessKeyId": cred.AccessKeyID,
			"SignatureMethod": "HMAC-SHA1", "SignatureVersion": "1.0", "SignatureNonce": nonce,
			"Timestamp": s.now().UTC().Format("2006-01-02T15:04:05Z"),
		}
		for k, v := range params {
			all[k] = v
		}
		all["Signature"] = cloudsign.AliyunRPC(http.MethodPost, all, cred.Secret)
		header := http.Header{"Content-Type": {"application/x-www-form-urlencoded"}, "Accept": {"application/json"}}
		status, raw, err := postJSON(ctx, s.client, aliyunName, s.endpoint, header, []byte(cloudsign.AliyunQuery(all)))
		if err != nil {
			return err
		}
		var env aliyunEnvelope
		if err := decodeJSON(aliyunName, status, raw, &env); err != nil {
			return err
		}
		failed := status >= 300 || (env.Success != nil && !*env.Success) || (env.Code != "" && env.Code != "Success" && env.Code != "200")
		if failed {
			if status >= 500 || status == http.StatusTooManyRequests || aliyunTransient(env.Code) {
				return unavailable(aliyunName, fmt.Sprintf("%s: %s (HTTP %d)", env.Code, env.Message, status))
			}
			code := env.Code
			if code == "" {
				code = fmt.Sprintf("HTTP %d", status)
			}
			return rejected(aliyunName, code, env.Message)
		}
		if len(env.Data) == 0 {
			return unavailable(aliyunName, action+" returned no data")
		}
		if err := decodeJSON(aliyunName, status, env.Data, out); err != nil {
			return err
		}
		return nil
	})
}

// aliyunInstanceBill DescribeInstanceBill 的 Data。
type aliyunInstanceBill struct {
	NextToken string `json:"NextToken"`
	Items     []struct {
		InstanceID        string      `json:"InstanceID"`
		NickName          string      `json:"NickName"`
		ProductCode       string      `json:"ProductCode"`
		ProductName       string      `json:"ProductName"`
		Region            string      `json:"Region"`
		ResourceGroup     string      `json:"ResourceGroup"`
		Tag               string      `json:"Tag"`
		OwnerID           string      `json:"OwnerID"`
		SubscriptionType  string      `json:"SubscriptionType"`
		Item              string      `json:"Item"`
		Currency          string      `json:"Currency"`
		PretaxGrossAmount json.Number `json:"PretaxGrossAmount"`
		PretaxAmount      json.Number `json:"PretaxAmount"`
	} `json:"Items"`
}

// FetchDay implements biz.BillSource.
func (s *aliyunSource) FetchDay(ctx context.Context, cred biz.Credential, day time.Time, emit func([]biz.RawLine) error) error {
	params := map[string]string{
		"BillingCycle": day.Format("2006-01"), "Granularity": "DAILY", "BillingDate": day.Format("2006-01-02"),
		"MaxResults": fmt.Sprint(aliyunPageSize),
	}
	for range maxSourcePages {
		var page aliyunInstanceBill
		if err := s.call(ctx, cred, "DescribeInstanceBill", params, &page); err != nil {
			return err
		}
		lines := make([]biz.RawLine, 0, len(page.Items))
		for _, it := range page.Items {
			billed, err := amountOf(aliyunName, "PretaxAmount", it.PretaxAmount.String())
			if err != nil {
				return err
			}
			list, err := amountOf(aliyunName, "PretaxGrossAmount", it.PretaxGrossAmount.String())
			if err != nil {
				return err
			}
			lines = append(lines, biz.RawLine{
				Day: day, SubAccount: it.OwnerID, ServiceCode: it.ProductCode, ServiceName: it.ProductName, Region: it.Region,
				ResourceID: it.InstanceID, ResourceName: it.NickName, Project: it.ResourceGroup, Tags: aliyunTags(it.Tag),
				Charge: aliyunCharge(it.Item), Pricing: aliyunPricing(it.SubscriptionType),
				Billed: billed, List: list, Currency: it.Currency,
			})
		}
		if err := emit(lines); err != nil {
			return err
		}
		if page.NextToken == "" || len(page.Items) == 0 {
			return nil
		}
		params["NextToken"] = page.NextToken
	}
	return unavailable(aliyunName, "too many pages for one billing day")
}

// aliyunTags 解析账单里的标签文本："key:env value:prod; key:team value:pay"。
func aliyunTags(s string) map[string]string {
	if strings.TrimSpace(s) == "" {
		return nil
	}
	out := map[string]string{}
	for _, part := range strings.Split(s, ";") {
		part = strings.TrimSpace(part)
		rest, ok := strings.CutPrefix(part, "key:")
		if !ok {
			continue
		}
		k, v, _ := strings.Cut(rest, " value:")
		if k = strings.TrimSpace(k); k != "" {
			out[k] = strings.TrimSpace(v)
		}
	}
	return out
}

// aliyunCharge 账单类型（Item）→ 费用类别。
func aliyunCharge(item string) int16 {
	switch item {
	case "PayAsYouGoBill":
		return biz.ChargeUsage
	case "SubscriptionOrder":
		return biz.ChargePurchase
	case "Refund":
		return biz.ChargeRefund
	case "Adjustment":
		return biz.ChargeAdjustment
	}
	return biz.ChargeOther
}

// aliyunPricing 订阅类型 → 计费方式。
func aliyunPricing(subscription string) int16 {
	switch subscription {
	case "PayAsYouGo":
		return biz.PricingOnDemand
	case "Subscription":
		return biz.PricingSubscription
	}
	return biz.PricingOther
}

// aliyunOverview QueryBillOverview 的 Data。
type aliyunOverview struct {
	Items struct {
		Item []struct {
			PretaxAmount json.Number `json:"PretaxAmount"`
		} `json:"Item"`
	} `json:"Items"`
}

// MonthTotal implements biz.BillSource：账单总览各行应付金额之和。
func (s *aliyunSource) MonthTotal(ctx context.Context, cred biz.Credential, month time.Time) (biz.Amount, error) {
	var ov aliyunOverview
	if err := s.call(ctx, cred, "QueryBillOverview", map[string]string{"BillingCycle": month.Format("2006-01")}, &ov); err != nil {
		return 0, err
	}
	var total biz.Amount
	for _, it := range ov.Items.Item {
		a, err := amountOf(aliyunName, "PretaxAmount", it.PretaxAmount.String())
		if err != nil {
			return 0, err
		}
		total += a
	}
	return total, nil
}
