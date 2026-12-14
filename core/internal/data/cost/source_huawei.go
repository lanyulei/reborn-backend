package data

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cost"
	"github.com/lanyulei/reborn/backend/kit/cloudsign"
)

// 华为云费用中心（客户运营能力 API，AK/SK 签名 SDK-HMAC-SHA256）。国内站的接入点；国际站账号不在支持范围内。
//
// 明细：查询资源消费记录（GET /v2/bills/customer-bills/res-fee-records），按账期 + 日期取一天的记录，每条带产品、
// 地域、资源标识、企业项目、标签、计费模式、账单类型，金额取「消费金额」（折扣后，含优惠券抵扣）作应付、官网价作目录价。
// 整月：查询月度消费汇总（GET /v2/bills/customer-bills/monthly-sum）的消费金额。
const (
	huaweiBillingHost     = "bss.myhuaweicloud.com"
	huaweiBillingEndpoint = "https://" + huaweiBillingHost
	huaweiFeeRecordsPath  = "/v2/bills/customer-bills/res-fee-records"
	huaweiMonthlySumPath  = "/v2/bills/customer-bills/monthly-sum"
	// huaweiPageSize 一页的条数（接口上限 1000 之内）。
	huaweiPageSize = 500
	huaweiName     = "huawei"
)

// huaweiSource implements biz.BillSource。需要的权限：BSS Finance ReadOnlyAccess（费用中心只读）。
type huaweiSource struct {
	endpoint string
	client   *http.Client
	now      func() time.Time
}

// Provider implements biz.BillSource.
func (s *huaweiSource) Provider() string { return biz.ProviderHuawei }

// call 发一次签名的 GET，把应答解码进 out。
func (s *huaweiSource) call(ctx context.Context, cred biz.Credential, path string, query url.Values, out any) error {
	base, err := url.Parse(s.endpoint)
	if err != nil {
		return fmt.Errorf("huawei billing endpoint: %w", err)
	}
	// 接入点自带路径前缀（测试）时按实际发出的路径签名。
	fullPath := strings.TrimSuffix(base.Path, "/") + path
	target := s.endpoint + path + "?" + query.Encode()
	return withRetry(ctx, func() error {
		signed := map[string]string{cloudsign.HuaweiDateHeader: s.now().UTC().Format(cloudsign.HuaweiDateFormat)}
		header := http.Header{
			cloudsign.HuaweiDateHeader: {signed[cloudsign.HuaweiDateHeader]},
			"Accept":                   {"application/json"},
			"Authorization":            {cloudsign.HuaweiSign(http.MethodGet, fullPath, query, signed, nil, cred.AccessKeyID, cred.Secret)},
		}
		status, raw, err := doRequest(ctx, s.client, huaweiName, http.MethodGet, target, header, nil)
		if err != nil {
			return err
		}
		if status >= 300 {
			var fail struct {
				Code    string `json:"error_code"`
				Message string `json:"error_msg"`
			}
			_ = json.Unmarshal(raw, &fail)
			if fail.Code == "" {
				fail.Code = fmt.Sprintf("HTTP %d", status)
			}
			if status >= 500 || status == http.StatusTooManyRequests {
				return unavailable(huaweiName, fail.Code+": "+fail.Message)
			}
			return rejected(huaweiName, fail.Code, fail.Message)
		}
		return decodeJSON(huaweiName, status, raw, out)
	})
}

// huaweiFeeRecords 查询资源消费记录的应答。金额是数字。
type huaweiFeeRecords struct {
	TotalCount int    `json:"total_count"`
	Currency   string `json:"currency"`
	FeeRecords []struct {
		CustomerID            string      `json:"customer_id"`
		ServiceType           string      `json:"cloud_service_type"`
		ServiceTypeName       string      `json:"cloud_service_type_name"`
		ProductName           string      `json:"product_name"`
		Region                string      `json:"region"`
		ResourceID            string      `json:"resource_id"`
		ResourceName          string      `json:"resource_name"`
		ResourceTag           string      `json:"resource_tag"`
		EnterpriseProjectName string      `json:"enterprise_project_name"`
		ChargeMode            string      `json:"charge_mode"`
		BillType              json.Number `json:"bill_type"`
		Amount                json.Number `json:"amount"`
		OfficialAmount        json.Number `json:"official_amount"`
	} `json:"fee_records"`
}

// FetchDay implements biz.BillSource.
func (s *huaweiSource) FetchDay(ctx context.Context, cred biz.Credential, day time.Time, emit func([]biz.RawLine) error) error {
	date := day.Format("2006-01-02")
	for page := range maxSourcePages {
		query := url.Values{
			"cycle": {day.Format("2006-01")}, "bill_date_begin": {date}, "bill_date_end": {date}, "include_zero_record": {"false"},
			"offset": {strconv.Itoa(page * huaweiPageSize)}, "limit": {strconv.Itoa(huaweiPageSize)},
		}
		var resp huaweiFeeRecords
		if err := s.call(ctx, cred, huaweiFeeRecordsPath, query, &resp); err != nil {
			return err
		}
		lines := make([]biz.RawLine, 0, len(resp.FeeRecords))
		for _, r := range resp.FeeRecords {
			billed, err := amountOf(huaweiName, "amount", r.Amount.String())
			if err != nil {
				return err
			}
			list, err := amountOf(huaweiName, "official_amount", r.OfficialAmount.String())
			if err != nil {
				return err
			}
			name := r.ServiceTypeName
			if name == "" {
				name = r.ProductName
			}
			line := biz.RawLine{
				Day: day, SubAccount: r.CustomerID, ServiceCode: r.ServiceType, ServiceName: name, Region: r.Region,
				ResourceID: r.ResourceID, ResourceName: r.ResourceName, Project: r.EnterpriseProjectName,
				Tags: huaweiTags(r.ResourceTag), Billed: billed, List: list, Currency: resp.Currency,
			}
			line.Charge, line.Pricing = huaweiCategories(r.ChargeMode, r.BillType.String())
			lines = append(lines, line)
		}
		if err := emit(lines); err != nil {
			return err
		}
		if len(resp.FeeRecords) < huaweiPageSize {
			return nil
		}
	}
	return unavailable(huaweiName, "too many pages for one billing day")
}

// huaweiTags 资源标签原文 → 键值：形如 "key1:value1,key2:value2"（值可能为空）。
func huaweiTags(raw string) map[string]string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil
	}
	out := map[string]string{}
	for _, kv := range strings.Split(raw, ",") {
		k, v, _ := strings.Cut(kv, ":")
		if k = strings.TrimSpace(k); k != "" {
			out[k] = strings.TrimSpace(v)
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// huaweiCategories 计费模式与账单类型 → 费用类别、计费方式。
//
// 计费模式：1 包年/包月、3 按需、10 预留实例、11 节省计划。账单类型：1 新购、2 续订、3 变更、5 使用、8 自动续订、
// 14 服务支持计划月末扣费、17 保底差额 属于消费；4 退订、20 变更退款、100 退订税金 属于退款；9 / 16 / 101 / 102 属于
// 调账；15 税金。
func huaweiCategories(chargeMode, billType string) (charge, pricing int16) {
	switch chargeMode {
	case "1", "10", "11":
		pricing = biz.PricingSubscription
	case "3":
		pricing = biz.PricingOnDemand
	default:
		pricing = biz.PricingOther
	}
	switch billType {
	case "4", "20", "100":
		charge = biz.ChargeRefund
	case "9", "16", "101", "102":
		charge = biz.ChargeAdjustment
	case "15":
		charge = biz.ChargeTax
	case "1", "2", "3", "8", "14", "17":
		charge = biz.ChargePurchase
	case "5":
		charge = biz.ChargeUsage
	default:
		charge = biz.ChargeOther
	}
	if charge == biz.ChargePurchase && pricing == biz.PricingOnDemand {
		charge = biz.ChargeUsage
	}
	return charge, pricing
}

// MonthTotal implements biz.BillSource：月度消费汇总里的消费金额。
func (s *huaweiSource) MonthTotal(ctx context.Context, cred biz.Credential, month time.Time) (biz.Amount, error) {
	var resp struct {
		ConsumeAmount *json.Number `json:"consume_amount"`
		TotalAmount   *json.Number `json:"total_amount"`
	}
	if err := s.call(ctx, cred, huaweiMonthlySumPath, url.Values{"bill_cycle": {month.Format("2006-01")}}, &resp); err != nil {
		return 0, err
	}
	switch {
	case resp.ConsumeAmount != nil:
		return amountOf(huaweiName, "consume_amount", resp.ConsumeAmount.String())
	case resp.TotalAmount != nil:
		return amountOf(huaweiName, "total_amount", resp.TotalAmount.String())
	}
	return 0, unavailable(huaweiName, "the monthly summary has no amount")
}
