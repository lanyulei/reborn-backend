package data

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cost"
	"github.com/lanyulei/reborn/backend/kit/cloudsign"
)

func TestAWSSource_FetchDay(t *testing.T) {
	t.Parallel()
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		body, _ := io.ReadAll(r.Body)
		if r.Header.Get("X-Amz-Target") != "AWSInsightsIndexService.GetCostAndUsage" || r.Header.Get("Content-Type") != awsContentType {
			t.Errorf("unexpected headers: %v", r.Header)
		}
		auth := r.Header.Get("Authorization")
		if !strings.HasPrefix(auth, "AWS4-HMAC-SHA256 Credential="+testCred.AccessKeyID+"/") || !strings.Contains(auth, "/us-east-1/ce/aws4_request") ||
			!strings.Contains(auth, "SignedHeaders=content-type;host;x-amz-date;x-amz-target,") {
			t.Errorf("authorization = %q", auth)
		}
		if !strings.Contains(string(body), `"Start":"2026-11-03"`) || !strings.Contains(string(body), `"End":"2026-11-04"`) || !strings.Contains(string(body), `"DAILY"`) {
			t.Errorf("unexpected request: %s", body)
		}
		if strings.Contains(string(body), "NextPageToken") {
			_, _ = io.WriteString(w, `{"ResultsByTime":[{"Groups":[{"Keys":["AWS Support (Developer)","111122223333"],"Metrics":{"UnblendedCost":{"Amount":"-2.5","Unit":"USD"}}}]}]}`)
			return
		}
		_, _ = io.WriteString(w, `{"NextPageToken":"p2","ResultsByTime":[{"TimePeriod":{"Start":"2026-11-03","End":"2026-11-04"},"Groups":[
		  {"Keys":["Amazon Elastic Compute Cloud - Compute","111122223333"],"Metrics":{"UnblendedCost":{"Amount":"12.3456789","Unit":"USD"}}},
		  {"Keys":["Amazon Simple Storage Service","444455556666"],"Metrics":{"UnblendedCost":{"Amount":"0","Unit":"USD"}}}]}]}`)
	}))
	defer srv.Close()
	src := &awsSource{endpoint: srv.URL, host: "ce.test.invalid", client: srv.Client(), now: time.Now}

	var lines []biz.RawLine
	if err := src.FetchDay(context.Background(), testCred, testDay(t, "2026-11-03"), collect(&lines)); err != nil {
		t.Fatalf("FetchDay() error = %v", err)
	}
	if calls.Load() != 2 || len(lines) != 2 {
		t.Fatalf("calls = %d lines = %d, want 2 / 2 (zero-amount groups are skipped)", calls.Load(), len(lines))
	}
	first, last := lines[0], lines[1]
	if first.ServiceCode != "elastic_compute_cloud_compute" || first.ServiceName != "Amazon Elastic Compute Cloud - Compute" || first.SubAccount != "111122223333" ||
		first.Currency != "USD" || first.Billed != mustAmount(t, "12.345679") || first.List != first.Billed || first.Charge != biz.ChargeUsage {
		t.Errorf("first line = %+v", first)
	}
	if last.ServiceCode != "support_developer" || last.Billed != mustAmount(t, "-2.5") {
		t.Errorf("last line = %+v", last)
	}
}

func TestAWSSource_Errors(t *testing.T) {
	t.Parallel()
	var calls atomic.Int32
	status, reply := http.StatusBadRequest, `{"__type":"com.amazonaws.ce#AccessDeniedException","message":"User is not authorized"}`
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		w.WriteHeader(status)
		_, _ = io.WriteString(w, reply)
	}))
	defer srv.Close()
	src := &awsSource{endpoint: srv.URL, host: "ce.test.invalid", client: srv.Client(), now: time.Now}
	ctx := context.Background()

	if _, err := src.MonthTotal(ctx, testCred, testDay(t, "2026-11-01")); !errors.Is(err, biz.ErrProviderRejected) || calls.Load() != 1 ||
		!strings.Contains(err.Error(), "AccessDeniedException") {
		t.Errorf("rejected: error = %v after %d calls", err, calls.Load())
	}
	status, reply = http.StatusOK, `{"ResultsByTime":[{"Total":{"UnblendedCost":{"Amount":"1234.56","Unit":"USD"}}}]}`
	if total, err := src.MonthTotal(ctx, testCred, testDay(t, "2026-11-01")); err != nil || total != mustAmount(t, "1234.56") {
		t.Errorf("MonthTotal() = %s, %v; want 1234.56", total, err)
	}
	// 限流：按暂时不可用处理（重试几次后放弃）。
	calls.Store(0)
	status, reply = http.StatusBadRequest, `{"__type":"ThrottlingException","message":"Rate exceeded"}`
	ctx2, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
	defer cancel()
	if _, err := src.MonthTotal(ctx2, testCred, testDay(t, "2026-11-01")); !errors.Is(err, biz.ErrProviderUnavailable) && !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("throttled: error = %v, want unavailable", err)
	}
}

func TestAWSServiceCode(t *testing.T) {
	t.Parallel()
	for in, want := range map[string]string{
		"Amazon Elastic Compute Cloud - Compute": "elastic_compute_cloud_compute",
		"AWS Lambda":                             "lambda",
		"Amazon Simple Storage Service":          "simple_storage_service",
		"EC2 - Other":                            "ec2_other",
		"  ":                                     "",
	} {
		if got := awsServiceCode(in); got != want {
			t.Errorf("awsServiceCode(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestHuaweiSource_FetchDay(t *testing.T) {
	t.Parallel()
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.Method != http.MethodGet || r.URL.Path != huaweiFeeRecordsPath {
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
		}
		q := r.URL.Query()
		if q.Get("cycle") != "2026-11" || q.Get("bill_date_begin") != "2026-11-03" || q.Get("bill_date_end") != "2026-11-03" || q.Get("limit") != "500" {
			t.Errorf("unexpected query: %v", q)
		}
		date := r.Header.Get(cloudsign.HuaweiDateHeader)
		want := cloudsign.HuaweiSign(http.MethodGet, r.URL.Path, q, map[string]string{cloudsign.HuaweiDateHeader: date}, nil, testCred.AccessKeyID, testCred.Secret)
		if got := r.Header.Get("Authorization"); got != want {
			t.Errorf("authorization = %q, want %q", got, want)
		}
		item := `{"customer_id":"c1","cloud_service_type":"hws.service.type.ecs","cloud_service_type_name":"弹性云服务器","region":"cn-north-4",
		  "resource_id":"ecs-1","resource_name":"web","resource_tag":"env:prod,team:","enterprise_project_name":"默认","charge_mode":"3","bill_type":5,
		  "amount":1.25,"official_amount":1.5}`
		n := huaweiPageSize
		if q.Get("offset") != "0" {
			n = 1
			item = `{"cloud_service_type":"hws.service.type.ebs","region":"cn-north-4","resource_id":"evs-2","charge_mode":"1","bill_type":4,"amount":-80,"official_amount":-100}`
		}
		_, _ = io.WriteString(w, `{"currency":"CNY","total_count":501,"fee_records":[`+strings.TrimSuffix(strings.Repeat(item+",", n), ",")+`]}`)
	}))
	defer srv.Close()
	src := &huaweiSource{endpoint: srv.URL, client: srv.Client(), now: time.Now}

	var lines []biz.RawLine
	if err := src.FetchDay(context.Background(), testCred, testDay(t, "2026-11-03"), collect(&lines)); err != nil {
		t.Fatalf("FetchDay() error = %v", err)
	}
	if calls.Load() != 2 || len(lines) != huaweiPageSize+1 {
		t.Fatalf("calls = %d lines = %d, want 2 / %d", calls.Load(), len(lines), huaweiPageSize+1)
	}
	first, last := lines[0], lines[len(lines)-1]
	if first.ServiceCode != "hws.service.type.ecs" || first.ServiceName != "弹性云服务器" || first.ResourceID != "ecs-1" || first.Project != "默认" ||
		first.Tags["env"] != "prod" || first.Tags["team"] != "" || first.Charge != biz.ChargeUsage || first.Pricing != biz.PricingOnDemand ||
		first.Billed != mustAmount(t, "1.25") || first.List != mustAmount(t, "1.5") || first.Currency != "CNY" || first.SubAccount != "c1" {
		t.Errorf("first line = %+v", first)
	}
	if last.Charge != biz.ChargeRefund || last.Pricing != biz.PricingSubscription || last.Billed != mustAmount(t, "-80") || last.Tags != nil {
		t.Errorf("last line = %+v", last)
	}
}

func TestHuaweiSource_Errors(t *testing.T) {
	t.Parallel()
	var calls atomic.Int32
	status, reply := http.StatusForbidden, `{"error_code":"CBC.0150","error_msg":"Access denied."}`
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.URL.Path == huaweiMonthlySumPath && r.URL.Query().Get("bill_cycle") != "2026-11" {
			t.Errorf("unexpected query: %v", r.URL.Query())
		}
		w.WriteHeader(status)
		_, _ = io.WriteString(w, reply)
	}))
	defer srv.Close()
	src := &huaweiSource{endpoint: srv.URL, client: srv.Client(), now: time.Now}
	ctx := context.Background()

	if _, err := src.MonthTotal(ctx, testCred, testDay(t, "2026-11-01")); !errors.Is(err, biz.ErrProviderRejected) || calls.Load() != 1 || !strings.Contains(err.Error(), "CBC.0150") {
		t.Errorf("rejected: error = %v after %d calls", err, calls.Load())
	}
	status, reply = http.StatusOK, `{"currency":"CNY","consume_amount":1234.56,"total_amount":1300}`
	if total, err := src.MonthTotal(ctx, testCred, testDay(t, "2026-11-01")); err != nil || total != mustAmount(t, "1234.56") {
		t.Errorf("MonthTotal() = %s, %v; want 1234.56", total, err)
	}
	calls.Store(0)
	status, reply = http.StatusInternalServerError, `{"error_code":"CBC.9999","error_msg":"boom"}`
	ctx2, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
	defer cancel()
	if _, err := src.MonthTotal(ctx2, testCred, testDay(t, "2026-11-01")); !errors.Is(err, biz.ErrProviderUnavailable) && !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("5xx: error = %v, want unavailable", err)
	}
}

func TestHuaweiCategories(t *testing.T) {
	t.Parallel()
	cases := []struct {
		mode, bill    string
		charge, price int16
	}{
		{"3", "5", biz.ChargeUsage, biz.PricingOnDemand},
		{"1", "1", biz.ChargePurchase, biz.PricingSubscription},
		{"1", "4", biz.ChargeRefund, biz.PricingSubscription},
		{"3", "16", biz.ChargeAdjustment, biz.PricingOnDemand},
		{"1", "15", biz.ChargeTax, biz.PricingSubscription},
		{"10", "2", biz.ChargePurchase, biz.PricingSubscription},
		{"", "", biz.ChargeOther, biz.PricingOther},
	}
	for _, c := range cases {
		if charge, price := huaweiCategories(c.mode, c.bill); charge != c.charge || price != c.price {
			t.Errorf("huaweiCategories(%q, %q) = %d, %d; want %d, %d", c.mode, c.bill, charge, price, c.charge, c.price)
		}
	}
	if got := huaweiTags(" "); got != nil {
		t.Errorf("huaweiTags(blank) = %v", got)
	}
}
