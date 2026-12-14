package data

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cost"
	"github.com/lanyulei/reborn/backend/kit/cloudsign"
)

// 腾讯云费用中心（API 3.0，版本 2018-07-09）。国内站的接入点；国际站账号不在支持范围内。
const (
	tencentBillingHost     = "billing.tencentcloudapi.com"
	tencentBillingEndpoint = "https://" + tencentBillingHost + "/"
	tencentBillingVersion  = "2018-07-09"
	tencentContentType     = "application/json; charset=utf-8"
	// tencentPageSize DescribeBillDetail 一页的条数（接口上限之内的保守值）。
	tencentPageSize = 100
	tencentName     = "tencent"
)

// tencentSource implements biz.BillSource：DescribeBillDetail 按天拉取明细，DescribeBillSummaryByProduct 取整月合计。
// 需要的权限：QCloudFinanceBillReadOnlyAccess。
type tencentSource struct {
	endpoint string
	host     string
	client   *http.Client
	now      func() time.Time
}

// Provider implements biz.BillSource.
func (s *tencentSource) Provider() string { return biz.ProviderTencent }

// tencentTransient 报告错误码是否属于暂时性失败。
func tencentTransient(code string) bool {
	for _, p := range []string{"RequestLimitExceeded", "InternalError", "ResourceUnavailable", "ServiceUnavailable", "FailedOperation.GatewayError", "LimitExceeded"} {
		if strings.HasPrefix(code, p) {
			return true
		}
	}
	return false
}

// call 发一次签名请求，把 Response 解码进 out。
func (s *tencentSource) call(ctx context.Context, cred biz.Credential, action string, payload any, out any) error {
	body, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("encode tencent billing request: %w", err)
	}
	return withRetry(ctx, func() error {
		now := s.now()
		sign := cloudsign.TC3{
			SecretID: cred.AccessKeyID, SecretKey: cred.Secret, Service: "billing", Host: s.host,
			ContentType: tencentContentType, Action: action,
		}
		header := http.Header{
			"Content-Type":   {tencentContentType},
			"X-TC-Action":    {action},
			"X-TC-Version":   {tencentBillingVersion},
			"X-TC-Timestamp": {strconv.FormatInt(now.Unix(), 10)},
			"Authorization":  {sign.Authorization(body, now)},
		}
		status, raw, err := postJSON(ctx, s.client, tencentName, s.endpoint, header, body)
		if err != nil {
			return err
		}
		var env struct {
			Response json.RawMessage `json:"Response"`
		}
		if err := decodeJSON(tencentName, status, raw, &env); err != nil {
			return err
		}
		var fail struct {
			Error *struct {
				Code    string `json:"Code"`
				Message string `json:"Message"`
			} `json:"Error"`
		}
		if len(env.Response) == 0 {
			return unavailable(tencentName, fmt.Sprintf("HTTP %d without a Response", status))
		}
		if err := decodeJSON(tencentName, status, env.Response, &fail); err != nil {
			return err
		}
		if fail.Error != nil {
			if status >= 500 || status == http.StatusTooManyRequests || tencentTransient(fail.Error.Code) {
				return unavailable(tencentName, fail.Error.Code+": "+fail.Error.Message)
			}
			return rejected(tencentName, fail.Error.Code, fail.Error.Message)
		}
		if status >= 300 {
			return unavailable(tencentName, fmt.Sprintf("HTTP %d", status))
		}
		return decodeJSON(tencentName, status, env.Response, out)
	})
}

// tencentBillDetail DescribeBillDetail 的 Response。金额是字符串。
type tencentBillDetail struct {
	DetailSet []struct {
		BusinessCode     string `json:"BusinessCode"`
		BusinessCodeName string `json:"BusinessCodeName"`
		PayModeName      string `json:"PayModeName"`
		ProjectName      string `json:"ProjectName"`
		RegionName       string `json:"RegionName"`
		ResourceID       string `json:"ResourceId"`
		ResourceName     string `json:"ResourceName"`
		ActionType       string `json:"ActionType"`
		ActionTypeName   string `json:"ActionTypeName"`
		OwnerUin         string `json:"OwnerUin"`
		ComponentSet     []struct {
			Cost     json.Number `json:"Cost"`
			RealCost json.Number `json:"RealCost"`
		} `json:"ComponentSet"`
		Tags []struct {
			TagKey   string `json:"TagKey"`
			TagValue string `json:"TagValue"`
		} `json:"Tags"`
	} `json:"DetailSet"`
}

// FetchDay implements biz.BillSource.
func (s *tencentSource) FetchDay(ctx context.Context, cred biz.Credential, day time.Time, emit func([]biz.RawLine) error) error {
	date := day.Format("2006-01-02")
	for page := range maxSourcePages {
		var resp tencentBillDetail
		err := s.call(ctx, cred, "DescribeBillDetail", map[string]any{
			"Offset": page * tencentPageSize, "Limit": tencentPageSize, "Month": day.Format("2006-01"),
			"BeginTime": date + " 00:00:00", "EndTime": date + " 23:59:59", "NeedRecordNum": 0,
		}, &resp)
		if err != nil {
			return err
		}
		lines := make([]biz.RawLine, 0, len(resp.DetailSet))
		for _, d := range resp.DetailSet {
			line := biz.RawLine{
				Day: day, SubAccount: d.OwnerUin, ServiceCode: d.BusinessCode, ServiceName: d.BusinessCodeName, Region: d.RegionName,
				ResourceID: d.ResourceID, ResourceName: d.ResourceName, Project: d.ProjectName,
			}
			line.Charge, line.Pricing = tencentCategories(d.PayModeName, d.ActionType, d.ActionTypeName)
			for _, c := range d.ComponentSet {
				billed, err := amountOf(tencentName, "RealCost", c.RealCost.String())
				if err != nil {
					return err
				}
				list, err := amountOf(tencentName, "Cost", c.Cost.String())
				if err != nil {
					return err
				}
				line.Billed += billed
				line.List += list
			}
			if len(d.Tags) > 0 {
				line.Tags = make(map[string]string, len(d.Tags))
				for _, t := range d.Tags {
					line.Tags[t.TagKey] = t.TagValue
				}
			}
			lines = append(lines, line)
		}
		if err := emit(lines); err != nil {
			return err
		}
		if len(resp.DetailSet) < tencentPageSize {
			return nil
		}
	}
	return unavailable(tencentName, "too many pages for one billing day")
}

// tencentCategories 计费模式与交易类型 → 费用类别、计费方式。交易类型没有稳定的枚举文档，按名称里的关键字判断：
// 退款优先，其次按计费模式区分购买（包年包月）与用量（按量计费）。
func tencentCategories(payMode, actionType, actionName string) (charge, pricing int16) {
	pricing = biz.PricingOther
	switch {
	case strings.Contains(payMode, "包年包月"), strings.EqualFold(payMode, "prePay"):
		pricing = biz.PricingSubscription
	case strings.Contains(payMode, "按量"), strings.EqualFold(payMode, "postPay"):
		pricing = biz.PricingOnDemand
	}
	action := strings.ToLower(actionType)
	switch {
	case strings.Contains(actionName, "退"), strings.Contains(action, "refund"), strings.Contains(action, "return"):
		charge = biz.ChargeRefund
	case strings.Contains(actionName, "调账"), strings.Contains(actionName, "补"), strings.Contains(action, "adjust"):
		charge = biz.ChargeAdjustment
	case pricing == biz.PricingSubscription:
		charge = biz.ChargePurchase
	case pricing == biz.PricingOnDemand:
		charge = biz.ChargeUsage
	default:
		charge = biz.ChargeOther
	}
	return charge, pricing
}

// MonthTotal implements biz.BillSource：按产品汇总账单的合计（优惠后总价）。
func (s *tencentSource) MonthTotal(ctx context.Context, cred biz.Credential, month time.Time) (biz.Amount, error) {
	var resp struct {
		Ready        *int `json:"Ready"`
		SummaryTotal *struct {
			RealTotalCost json.Number `json:"RealTotalCost"`
		} `json:"SummaryTotal"`
	}
	m := month.Format("2006-01")
	if err := s.call(ctx, cred, "DescribeBillSummaryByProduct", map[string]any{"BeginTime": m, "EndTime": m}, &resp); err != nil {
		return 0, err
	}
	if (resp.Ready != nil && *resp.Ready == 0) || resp.SummaryTotal == nil {
		return 0, unavailable(tencentName, "the monthly summary is not ready yet")
	}
	return amountOf(tencentName, "RealTotalCost", resp.SummaryTotal.RealTotalCost.String())
}
