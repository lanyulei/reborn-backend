package aws

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/lanyulei/reborn/backend/cmdb/internal/biz"
	"github.com/lanyulei/reborn/backend/kit/cmdbcontract"
	"github.com/lanyulei/reborn/backend/kit/netguard"
)

// scopeSink 记下资源与采集器报告的空范围（biz.ScopeSink）。
type scopeSink struct {
	memSink
	empty []string
}

func (s *scopeSink) EmptyScope(model, attr, value string) {
	s.empty = append(s.empty, model+":"+attr+"="+value)
}

// regionServer 模拟 DescribeInstances：地域取自 SigV4 凭据范围，并按该地域重算签名校验（签名里的地域必须是
// 正在拉取的那个）；fail 里的地域返回 403。
func regionServer(t *testing.T, secret string, instances map[string][]string, fail string, seen *[]string) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		now, err := time.Parse("20060102T150405Z", r.Header.Get("X-Amz-Date"))
		if err != nil {
			http.Error(w, "bad date", http.StatusBadRequest)
			return
		}
		// Credential=AKID/<date>/<region>/ec2/aws4_request
		scope := strings.Split(r.Header.Get("Authorization"), "/")
		if len(scope) < 4 {
			http.Error(w, "bad authorization", http.StatusBadRequest)
			return
		}
		region := scope[2]
		headers := map[string]string{"content-type": r.Header.Get("Content-Type"), "host": r.Host, "x-amz-date": r.Header.Get("X-Amz-Date")}
		if r.Header.Get("Authorization") != Authorization(http.MethodPost, "/", "", headers, sha256Hex(body), now, region, "ec2", "AKID", secret) {
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte(`<Response><Errors><Error><Code>AuthFailure</Code><Message>bad sig</Message></Error></Errors></Response>`))
			return
		}
		*seen = append(*seen, region)
		if region == fail {
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte(`<Response><Errors><Error><Code>UnauthorizedOperation</Code><Message>not authorized</Message></Error></Errors></Response>`))
			return
		}
		var items strings.Builder
		for _, id := range instances[region] {
			items.WriteString("<item><instanceId>" + id + "</instanceId></item>")
		}
		_, _ = fmt.Fprintf(w, `<DescribeInstancesResponse xmlns="http://ec2.amazonaws.com/doc/2016-11-15/"><reservationSet><item><instancesSet>%s</instancesSet></item></reservationSet></DescribeInstancesResponse>`, items.String())
	}))
}

// 多地域：按配置顺序逐个地域拉取并用该地域签名，每条资源带上自己的地域；一台都没采到的地域报给 sink。
func TestCollector_DiscoverMultiRegion(t *testing.T) {
	t.Parallel()
	const secret = "sk"
	var seen []string
	srv := regionServer(t, secret, map[string][]string{"us-east-1": {"i-e1", "i-e2"}, "ap-southeast-1": {"i-a1"}}, "", &seen)
	defer srv.Close()
	c := New(2*time.Second, netguard.Policy{})
	src := &biz.Source{Provider: cmdbcontract.ProviderAWS, Config: []byte(fmt.Sprintf(
		`{"regions":["us-east-1","eu-west-1","ap-southeast-1"],"access_key_id":"AKID","endpoint":%q}`, srv.URL))}
	sink := &scopeSink{}
	if err := c.Discover(context.Background(), src, secret, sink); err != nil {
		t.Fatalf("Discover() error = %v", err)
	}
	if !slices.Equal(seen, []string{"us-east-1", "eu-west-1", "ap-southeast-1"}) {
		t.Fatalf("regions requested = %v", seen)
	}
	got := map[string]any{}
	for _, r := range sink.items {
		got[r.ExternalID] = r.Attrs["region"]
	}
	if len(got) != 3 || got["i-e1"] != "us-east-1" || got["i-e2"] != "us-east-1" || got["i-a1"] != "ap-southeast-1" {
		t.Fatalf("resources = %v", got)
	}
	if !slices.Equal(sink.empty, []string{"cloud_host:region=eu-west-1"}) {
		t.Fatalf("empty scopes = %v", sink.empty)
	}
}

// 任何一个地域失败整次即失败（错误里带地域）；单地域一台都没采到时不报空范围。
func TestCollector_DiscoverMultiRegionFailsAsAWhole(t *testing.T) {
	t.Parallel()
	const secret = "sk"
	var seen []string
	srv := regionServer(t, secret, map[string][]string{"us-east-1": {"i-e1"}}, "eu-west-1", &seen)
	defer srv.Close()
	c := New(2*time.Second, netguard.Policy{})
	src := &biz.Source{Provider: cmdbcontract.ProviderAWS, Config: []byte(fmt.Sprintf(
		`{"regions":["us-east-1","eu-west-1","ap-southeast-1"],"access_key_id":"AKID","endpoint":%q}`, srv.URL))}
	sink := &scopeSink{}
	err := c.Discover(context.Background(), src, secret, sink)
	if err == nil || !strings.Contains(err.Error(), "region eu-west-1") || !strings.Contains(err.Error(), "UnauthorizedOperation") {
		t.Fatalf("Discover() error = %v", err)
	}
	if !slices.Equal(seen, []string{"us-east-1", "eu-west-1"}) || len(sink.empty) != 0 {
		t.Fatalf("regions requested = %v, empty scopes = %v", seen, sink.empty)
	}
	single := &scopeSink{}
	src = &biz.Source{Provider: cmdbcontract.ProviderAWS, Config: []byte(fmt.Sprintf(`{"region":"ap-southeast-1","access_key_id":"AKID","endpoint":%q}`, srv.URL))}
	if err := c.Discover(context.Background(), src, secret, single); err != nil || len(single.items) != 0 || len(single.empty) != 0 {
		t.Fatalf("single empty region: err = %v, items = %d, empty scopes = %v", err, len(single.items), single.empty)
	}
}

// 缺省接入地址按产品与地域拼；中国区的域名是 amazonaws.com.cn；配置了 endpoint 都发到它。
func TestEndpointFor(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		cfg     cmdbcontract.AWSConfig
		product product
		region  string
		want    string
	}{
		{cmdbcontract.AWSConfig{Region: "us-east-1"}, ec2, "us-east-1", "https://ec2.us-east-1.amazonaws.com"},
		{cmdbcontract.AWSConfig{Regions: []string{"us-east-1", "cn-north-1"}}, ec2, "cn-north-1", "https://ec2.cn-north-1.amazonaws.com.cn"},
		{cmdbcontract.AWSConfig{Region: "cn-northwest-1"}, ec2, "cn-northwest-1", "https://ec2.cn-northwest-1.amazonaws.com.cn"},
		{cmdbcontract.AWSConfig{Region: "us-east-1"}, rds, "us-east-1", "https://rds.us-east-1.amazonaws.com"},
		{cmdbcontract.AWSConfig{Region: "cn-north-1"}, rds, "cn-north-1", "https://rds.cn-north-1.amazonaws.com.cn"},
		{cmdbcontract.AWSConfig{Regions: []string{"us-east-1", "eu-west-1"}, Endpoint: "http://localstack:4566"}, rds, "eu-west-1", "http://localstack:4566"},
	} {
		if got := endpointFor(&tc.cfg, tc.product, tc.region); got != tc.want {
			t.Errorf("endpointFor(%+v, %s, %s) = %s, want %s", tc.cfg, tc.product.service, tc.region, got, tc.want)
		}
	}
}
