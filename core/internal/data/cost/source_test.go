package data

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cost"
	"github.com/lanyulei/reborn/backend/kit/cloudsign"
)

var testCred = biz.Credential{AccessKeyID: "test-key-id", Secret: "test-key-secret"}

func testDay(t *testing.T, s string) time.Time {
	t.Helper()
	d, err := biz.ParseDay(s)
	if err != nil {
		t.Fatal(err)
	}
	return d
}

func collect(dst *[]biz.RawLine) func([]biz.RawLine) error {
	return func(lines []biz.RawLine) error {
		*dst = append(*dst, lines...)
		return nil
	}
}

func mustAmount(t *testing.T, s string) biz.Amount {
	t.Helper()
	a, err := biz.ParseAmount(s)
	if err != nil {
		t.Fatal(err)
	}
	return a
}

// 阿里云：请求按 RPC 风格签名（服务端用同一把密钥重算核对）、按 NextToken 翻页、金额按原文精确解析、
// 账单类型与标签归一。
func TestAliyunSource_FetchDay(t *testing.T) {
	t.Parallel()
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		body, _ := io.ReadAll(r.Body)
		form, err := url.ParseQuery(string(body))
		if err != nil {
			t.Errorf("request body is not a form: %v", err)
		}
		params := map[string]string{}
		for k := range form {
			params[k] = form.Get(k)
		}
		if got, want := params["Signature"], cloudsign.AliyunRPC(http.MethodPost, params, testCred.Secret); got != want {
			t.Errorf("signature = %q, want %q", got, want)
		}
		if params["Action"] != "DescribeInstanceBill" || params["BillingCycle"] != "2026-11" || params["BillingDate"] != "2026-11-03" ||
			params["Granularity"] != "DAILY" || params["AccessKeyId"] != testCred.AccessKeyID {
			t.Errorf("unexpected params: %v", params)
		}
		w.Header().Set("Content-Type", "application/json")
		if params["NextToken"] == "" {
			_, _ = io.WriteString(w, `{"Code":"Success","Success":true,"Data":{"NextToken":"p2","Items":[
			 {"InstanceID":"i-1","NickName":"web-1","ProductCode":"ecs","ProductName":"云服务器 ECS","Region":"华东1（杭州）","ResourceGroup":"shop",
			  "Tag":"key:env value:prod; key:team value:pay","OwnerID":"1001","SubscriptionType":"PayAsYouGo","Item":"PayAsYouGoBill",
			  "Currency":"CNY","PretaxGrossAmount":0.3,"PretaxAmount":0.1},
			 {"InstanceID":"i-1","ProductCode":"ecs","SubscriptionType":"Subscription","Item":"SubscriptionOrder","Currency":"CNY",
			  "PretaxGrossAmount":1200,"PretaxAmount":999.990001}]}}`)
			return
		}
		_, _ = io.WriteString(w, `{"Code":"Success","Success":true,"Data":{"NextToken":"","Items":[
		 {"InstanceID":"","ProductCode":"oss","Item":"Refund","SubscriptionType":"PayAsYouGo","Currency":"CNY","PretaxGrossAmount":-2,"PretaxAmount":-2}]}}`)
	}))
	defer srv.Close()
	src := &aliyunSource{endpoint: srv.URL, client: srv.Client(), now: time.Now}

	var lines []biz.RawLine
	if err := src.FetchDay(context.Background(), testCred, testDay(t, "2026-11-03"), collect(&lines)); err != nil {
		t.Fatalf("FetchDay() error = %v", err)
	}
	if calls.Load() != 2 || len(lines) != 3 {
		t.Fatalf("calls = %d lines = %d, want 2 / 3", calls.Load(), len(lines))
	}
	first := lines[0]
	if first.ResourceID != "i-1" || first.ResourceName != "web-1" || first.ServiceCode != "ecs" || first.Project != "shop" ||
		first.SubAccount != "1001" || first.Tags["env"] != "prod" || first.Tags["team"] != "pay" ||
		first.Charge != biz.ChargeUsage || first.Pricing != biz.PricingOnDemand ||
		first.Billed != mustAmount(t, "0.1") || first.List != mustAmount(t, "0.3") {
		t.Errorf("first line = %+v", first)
	}
	if lines[1].Charge != biz.ChargePurchase || lines[1].Pricing != biz.PricingSubscription || lines[1].Billed != mustAmount(t, "999.990001") {
		t.Errorf("second line = %+v", lines[1])
	}
	if lines[2].Charge != biz.ChargeRefund || lines[2].Billed != mustAmount(t, "-2") {
		t.Errorf("third line = %+v", lines[2])
	}
}

// 失败分类：凭据 / 权限被拒不重试（ErrProviderRejected）；限流与 5xx 重试几次后报暂时不可用。说明里不带密钥。
func TestAliyunSource_Errors(t *testing.T) {
	t.Parallel()
	var calls atomic.Int32
	mode := "reject"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		n := calls.Add(1)
		switch mode {
		case "reject":
			w.WriteHeader(http.StatusNotFound)
			_, _ = io.WriteString(w, `{"Code":"InvalidAccessKeyId.NotFound","Message":"Specified access key is not found."}`)
		case "throttle":
			if n < 3 {
				w.WriteHeader(http.StatusBadRequest)
				_, _ = io.WriteString(w, `{"Code":"Throttling.User","Message":"Request was denied due to user flow control."}`)
				return
			}
			_, _ = io.WriteString(w, `{"Code":"Success","Success":true,"Data":{"Items":{"Item":[{"PretaxAmount":10.5},{"PretaxAmount":"0.25"}]}}}`)
		case "down":
			w.WriteHeader(http.StatusBadGateway)
			_, _ = io.WriteString(w, `<html>bad gateway</html>`)
		}
	}))
	defer srv.Close()
	src := &aliyunSource{endpoint: srv.URL, client: srv.Client(), now: time.Now}
	ctx := context.Background()

	err := src.FetchDay(ctx, testCred, testDay(t, "2026-11-03"), func([]biz.RawLine) error { return nil })
	if !errors.Is(err, biz.ErrProviderRejected) || calls.Load() != 1 {
		t.Errorf("rejected: error = %v after %d calls, want ErrProviderRejected after 1", err, calls.Load())
	}
	if err != nil && (strings.Contains(err.Error(), testCred.Secret) || !strings.Contains(err.Error(), "InvalidAccessKeyId.NotFound")) {
		t.Errorf("rejected error text = %q", err.Error())
	}

	mode = "throttle"
	calls.Store(0)
	total, err := src.MonthTotal(ctx, testCred, testDay(t, "2026-11-01"))
	if err != nil || total != mustAmount(t, "10.75") || calls.Load() != 3 {
		t.Errorf("throttled then ok: total = %s error = %v calls = %d, want 10.75 / nil / 3", total, err, calls.Load())
	}

	mode = "down"
	calls.Store(0)
	if _, err = src.MonthTotal(ctx, testCred, testDay(t, "2026-11-01")); !errors.Is(err, biz.ErrProviderUnavailable) || calls.Load() != sourceAttempts {
		t.Errorf("down: error = %v after %d calls, want ErrProviderUnavailable after %d", err, calls.Load(), sourceAttempts)
	}
}

// 腾讯云：TC3 签名（服务端重算核对）、按 Offset 翻页直到不满一页、多个组件的金额相加。
func TestTencentSource_FetchDay(t *testing.T) {
	t.Parallel()
	const host = "billing.test.invalid"
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		body, _ := io.ReadAll(r.Body)
		ts := r.Header.Get("X-TC-Timestamp")
		var sec int64
		_ = json.Unmarshal([]byte(ts), &sec)
		sign := cloudsign.TC3{
			SecretID: testCred.AccessKeyID, SecretKey: testCred.Secret, Service: "billing", Host: host,
			ContentType: tencentContentType, Action: "DescribeBillDetail",
		}
		if got, want := r.Header.Get("Authorization"), sign.Authorization(body, time.Unix(sec, 0)); got != want {
			t.Errorf("authorization = %q, want %q", got, want)
		}
		if r.Header.Get("X-TC-Action") != "DescribeBillDetail" || r.Header.Get("X-TC-Version") != tencentBillingVersion {
			t.Errorf("unexpected headers: %v", r.Header)
		}
		var req struct {
			Offset, Limit      int
			Month              string
			BeginTime, EndTime string
		}
		if err := json.Unmarshal(body, &req); err != nil {
			t.Errorf("request body: %v", err)
		}
		if req.Month != "2026-11" || req.BeginTime != "2026-11-03 00:00:00" || req.EndTime != "2026-11-03 23:59:59" || req.Limit != tencentPageSize {
			t.Errorf("unexpected request: %+v", req)
		}
		item := `{"BusinessCode":"p_cvm","BusinessCodeName":"云服务器CVM","PayModeName":"按量计费","ProjectName":"默认项目","RegionName":"广州",
		  "ResourceId":"ins-1","ResourceName":"web","ActionTypeName":"按量计费小时结","OwnerUin":"2002",
		  "ComponentSet":[{"Cost":"1.20000000","RealCost":"1.00000000"},{"Cost":"0.30","RealCost":"0.25"}],"Tags":[{"TagKey":"env","TagValue":"prod"}]}`
		n := tencentPageSize
		if req.Offset > 0 {
			n = 1
			item = `{"BusinessCode":"p_cvm","PayModeName":"包年包月","ActionTypeName":"包年包月退款","ResourceId":"ins-2","ComponentSet":[{"Cost":"-100","RealCost":"-80"}]}`
		}
		_, _ = io.WriteString(w, `{"Response":{"RequestId":"x","DetailSet":[`+strings.TrimSuffix(strings.Repeat(item+",", n), ",")+`]}}`)
	}))
	defer srv.Close()
	src := &tencentSource{endpoint: srv.URL, host: host, client: srv.Client(), now: time.Now}

	var lines []biz.RawLine
	if err := src.FetchDay(context.Background(), testCred, testDay(t, "2026-11-03"), collect(&lines)); err != nil {
		t.Fatalf("FetchDay() error = %v", err)
	}
	if calls.Load() != 2 || len(lines) != tencentPageSize+1 {
		t.Fatalf("calls = %d lines = %d, want 2 / %d", calls.Load(), len(lines), tencentPageSize+1)
	}
	first, last := lines[0], lines[len(lines)-1]
	if first.ServiceCode != "p_cvm" || first.ResourceID != "ins-1" || first.Project != "默认项目" || first.Tags["env"] != "prod" ||
		first.Charge != biz.ChargeUsage || first.Pricing != biz.PricingOnDemand ||
		first.Billed != mustAmount(t, "1.25") || first.List != mustAmount(t, "1.5") {
		t.Errorf("first line = %+v", first)
	}
	if last.Charge != biz.ChargeRefund || last.Pricing != biz.PricingSubscription || last.Billed != mustAmount(t, "-80") {
		t.Errorf("last line = %+v", last)
	}
}

func TestTencentSource_Errors(t *testing.T) {
	t.Parallel()
	var calls atomic.Int32
	reply := `{"Response":{"Error":{"Code":"AuthFailure.SecretIdNotFound","Message":"The SecretId is not found."},"RequestId":"x"}}`
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		_, _ = io.WriteString(w, reply)
	}))
	defer srv.Close()
	src := &tencentSource{endpoint: srv.URL, host: "billing.test.invalid", client: srv.Client(), now: time.Now}
	ctx := context.Background()

	if _, err := src.MonthTotal(ctx, testCred, testDay(t, "2026-11-01")); !errors.Is(err, biz.ErrProviderRejected) || calls.Load() != 1 {
		t.Errorf("rejected: error = %v after %d calls", err, calls.Load())
	}
	reply = `{"Response":{"Ready":1,"SummaryTotal":{"RealTotalCost":"1234.56"},"RequestId":"x"}}`
	if total, err := src.MonthTotal(ctx, testCred, testDay(t, "2026-11-01")); err != nil || total != mustAmount(t, "1234.56") {
		t.Errorf("MonthTotal() = %s, %v; want 1234.56", total, err)
	}
	// 月度汇总还没出：按暂时不可用处理（对账记为「无法核对」，以后再试）。
	reply = `{"Response":{"Ready":0,"RequestId":"x"}}`
	ctx2, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
	defer cancel()
	if _, err := src.MonthTotal(ctx2, testCred, testDay(t, "2026-11-01")); !errors.Is(err, biz.ErrProviderUnavailable) && !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("not ready: error = %v, want unavailable", err)
	}
}

func TestAliyunTags(t *testing.T) {
	t.Parallel()
	got := aliyunTags("key:env value:prod; key:owner value:; garbage; key:a:b value:c:d")
	if len(got) != 3 || got["env"] != "prod" || got["owner"] != "" || got["a:b"] != "c:d" {
		t.Errorf("aliyunTags() = %v", got)
	}
	if aliyunTags("  ") != nil {
		t.Error("aliyunTags(blank) should be nil")
	}
}
