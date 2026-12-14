package data

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cost"
	"github.com/lanyulei/reborn/backend/kit/sigv4"
)

// AWS Cost Explorer（GetCostAndUsage，JSON 1.1 协议，SigV4 签名；接入点在 us-east-1，对全部地域生效）。只支持国际站；
// 中国区（amazonaws.com.cn）的账号不在支持范围内。
//
// 口径：按天粒度、UnblendedCost 指标，按「服务 × 关联账号」分组——Cost Explorer 一次请求至多两个分组维度，而且
// 资源级数据要另外开通且只保留 14 天，所以 AWS 的明细没有资源标识、地域与标签，分摊只能按账号、子账号、产品代码
// 来定。费用类别一律记为「用量」（退款、抵扣以负数体现）。注意：Cost Explorer 接口按调用次数收费（每次 0.01 美元），
// 一个计费日通常一次调用，整月对账再一次。
const (
	awsCostExplorerHost     = "ce.us-east-1.amazonaws.com"
	awsCostExplorerEndpoint = "https://" + awsCostExplorerHost + "/"
	awsCostExplorerRegion   = "us-east-1"
	awsCostExplorerService  = "ce"
	awsContentType          = "application/x-amz-json-1.1"
	awsTargetPrefix         = "AWSInsightsIndexService."
	awsName                 = "aws"
	awsMetric               = "UnblendedCost"
)

// awsSource implements biz.BillSource。需要的权限：ce:GetCostAndUsage。
type awsSource struct {
	endpoint string
	host     string
	client   *http.Client
	now      func() time.Time
}

// Provider implements biz.BillSource.
func (s *awsSource) Provider() string { return biz.ProviderAWS }

// awsTransient 报告错误类型是否属于暂时性失败。
func awsTransient(code string) bool {
	for _, p := range []string{"Throttling", "LimitExceeded", "RequestLimitExceeded", "ServiceUnavailable", "InternalFailure", "InternalError", "RequestTimeout"} {
		if strings.Contains(code, p) {
			return true
		}
	}
	return false
}

// call 发一次签名请求，把应答解码进 out。
func (s *awsSource) call(ctx context.Context, cred biz.Credential, action string, payload any, out any) error {
	body, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("encode aws billing request: %w", err)
	}
	return withRetry(ctx, func() error {
		now := s.now().UTC()
		signed := map[string]string{
			"host": s.host, "x-amz-date": now.Format(sigv4.DateFormat), "x-amz-target": awsTargetPrefix + action, "content-type": awsContentType,
		}
		header := http.Header{
			"Content-Type":  {awsContentType},
			"X-Amz-Target":  {awsTargetPrefix + action},
			"X-Amz-Date":    {now.Format(sigv4.DateFormat)},
			"Authorization": {sigv4.Authorization(http.MethodPost, "/", "", signed, sigv4.HashHex(body), now, awsCostExplorerRegion, awsCostExplorerService, cred.AccessKeyID, cred.Secret)},
		}
		status, raw, err := postJSON(ctx, s.client, awsName, s.endpoint, header, body)
		if err != nil {
			return err
		}
		if status >= 300 {
			var fail struct {
				Type     string `json:"__type"`
				Message  string `json:"message"`
				Message2 string `json:"Message"`
			}
			_ = json.Unmarshal(raw, &fail)
			code := strings.TrimPrefix(fail.Type[strings.LastIndex(fail.Type, "#")+1:], "")
			if code == "" {
				code = fmt.Sprintf("HTTP %d", status)
			}
			msg := fail.Message
			if msg == "" {
				msg = fail.Message2
			}
			if status >= 500 || status == http.StatusTooManyRequests || awsTransient(code) {
				return unavailable(awsName, code+": "+msg)
			}
			return rejected(awsName, code, msg)
		}
		return decodeJSON(awsName, status, raw, out)
	})
}

// awsCostAndUsage GetCostAndUsage 的应答。金额是十进制字符串。
type awsCostAndUsage struct {
	NextPageToken string `json:"NextPageToken"`
	ResultsByTime []struct {
		Groups []struct {
			Keys    []string              `json:"Keys"`
			Metrics map[string]awsMetricV `json:"Metrics"`
		} `json:"Groups"`
		Total map[string]awsMetricV `json:"Total"`
	} `json:"ResultsByTime"`
}

type awsMetricV struct {
	Amount json.Number `json:"Amount"`
	Unit   string      `json:"Unit"`
}

// FetchDay implements biz.BillSource.
func (s *awsSource) FetchDay(ctx context.Context, cred biz.Credential, day time.Time, emit func([]biz.RawLine) error) error {
	start, end := day.Format("2006-01-02"), day.AddDate(0, 0, 1).Format("2006-01-02")
	token := ""
	for range maxSourcePages {
		req := map[string]any{
			"TimePeriod":  map[string]string{"Start": start, "End": end},
			"Granularity": "DAILY",
			"Metrics":     []string{awsMetric},
			"GroupBy":     []map[string]string{{"Type": "DIMENSION", "Key": "SERVICE"}, {"Type": "DIMENSION", "Key": "LINKED_ACCOUNT"}},
		}
		if token != "" {
			req["NextPageToken"] = token
		}
		var resp awsCostAndUsage
		if err := s.call(ctx, cred, "GetCostAndUsage", req, &resp); err != nil {
			return err
		}
		var lines []biz.RawLine
		for _, r := range resp.ResultsByTime {
			for _, g := range r.Groups {
				m, ok := g.Metrics[awsMetric]
				if !ok || len(g.Keys) < 2 {
					continue
				}
				billed, err := amountOf(awsName, awsMetric, m.Amount.String())
				if err != nil {
					return err
				}
				if billed == 0 {
					continue
				}
				service := strings.TrimSpace(g.Keys[0])
				lines = append(lines, biz.RawLine{
					Day: day, SubAccount: strings.TrimSpace(g.Keys[1]), ServiceCode: awsServiceCode(service), ServiceName: service,
					Charge: biz.ChargeUsage, Pricing: biz.PricingOther, Billed: billed, List: billed, Currency: m.Unit,
				})
			}
		}
		if err := emit(lines); err != nil {
			return err
		}
		if resp.NextPageToken == "" {
			return nil
		}
		token = resp.NextPageToken
	}
	return unavailable(awsName, "too many pages for one billing day")
}

// awsServiceCode 把服务名称压成产品代码（分摊条件与筛选用）：小写，空白与标点换成下划线，去掉前面的 Amazon / AWS。
func awsServiceCode(name string) string {
	name = strings.TrimSpace(name)
	for _, prefix := range []string{"Amazon ", "AWS "} {
		name = strings.TrimPrefix(name, prefix)
	}
	var b strings.Builder
	last := '_'
	for _, r := range strings.ToLower(name) {
		switch {
		case r >= 'a' && r <= 'z', r >= '0' && r <= '9':
			b.WriteRune(r)
			last = r
		default:
			if last != '_' {
				b.WriteRune('_')
				last = '_'
			}
		}
	}
	return strings.Trim(b.String(), "_")
}

// MonthTotal implements biz.BillSource：整月、不分组的 UnblendedCost 合计。
func (s *awsSource) MonthTotal(ctx context.Context, cred biz.Credential, month time.Time) (biz.Amount, error) {
	month = biz.MonthStart(month)
	var resp awsCostAndUsage
	if err := s.call(ctx, cred, "GetCostAndUsage", map[string]any{
		"TimePeriod":  map[string]string{"Start": month.Format("2006-01-02"), "End": month.AddDate(0, 1, 0).Format("2006-01-02")},
		"Granularity": "MONTHLY",
		"Metrics":     []string{awsMetric},
	}, &resp); err != nil {
		return 0, err
	}
	var total biz.Amount
	for _, r := range resp.ResultsByTime {
		m, ok := r.Total[awsMetric]
		if !ok {
			continue
		}
		a, err := amountOf(awsName, awsMetric, m.Amount.String())
		if err != nil {
			return 0, err
		}
		total += a
	}
	return total, nil
}
