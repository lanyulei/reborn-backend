package aliyun

import (
	"context"
	"encoding/json"
	"fmt"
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

// regionServer 模拟 DescribeInstances：按 RegionId 返回各地域的实例；fail 里的地域返回 403。校验签名。
func regionServer(t *testing.T, secret string, instances map[string][]string, fail string, seen *[]string) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		params := map[string]string{}
		for k := range r.URL.Query() {
			params[k] = r.URL.Query().Get(k)
		}
		if Sign(http.MethodGet, params, secret) != params["Signature"] {
			http.Error(w, `{"Code":"SignatureDoesNotMatch","Message":"bad sig"}`, http.StatusBadRequest)
			return
		}
		region := params["RegionId"]
		*seen = append(*seen, region)
		if region == fail {
			http.Error(w, `{"Code":"Forbidden.RAM","Message":"not authorized"}`, http.StatusForbidden)
			return
		}
		list := []map[string]any{}
		if params["PageNumber"] == "1" {
			for _, id := range instances[region] {
				list = append(list, map[string]any{"InstanceId": id})
			}
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"TotalCount": len(instances[region]), "Instances": map[string]any{"Instance": list}})
	}))
}

// 多地域：按配置顺序逐个地域拉取，每条资源带上自己的地域；一台都没采到的地域报给 sink。
func TestCollector_DiscoverMultiRegion(t *testing.T) {
	t.Parallel()
	const secret = "sk"
	var seen []string
	srv := regionServer(t, secret, map[string][]string{"cn-hangzhou": {"i-h1", "i-h2"}, "cn-shenzhen": {"i-s1"}}, "", &seen)
	defer srv.Close()
	c := New(2*time.Second, netguard.Policy{})
	src := &biz.Source{Provider: cmdbcontract.ProviderAliyun, Config: []byte(fmt.Sprintf(
		`{"regions":["cn-hangzhou","cn-beijing","cn-shenzhen"],"access_key_id":"ak","endpoint":%q}`, srv.URL))}
	sink := &scopeSink{}
	if err := c.Discover(context.Background(), src, secret, sink); err != nil {
		t.Fatalf("Discover() error = %v", err)
	}
	if !slices.Equal(seen, []string{"cn-hangzhou", "cn-beijing", "cn-shenzhen"}) {
		t.Fatalf("regions requested = %v", seen)
	}
	got := map[string]any{}
	for _, r := range sink.items {
		got[r.ExternalID] = r.Attrs["region"]
	}
	if len(got) != 3 || got["i-h1"] != "cn-hangzhou" || got["i-h2"] != "cn-hangzhou" || got["i-s1"] != "cn-shenzhen" {
		t.Fatalf("resources = %v", got)
	}
	if !slices.Equal(sink.empty, []string{"cloud_host:region=cn-beijing"}) {
		t.Fatalf("empty scopes = %v", sink.empty)
	}
}

// 任何一个地域失败整次即失败（错误里带地域）：不能把失败的地域当成「没有实例」继续对账。
func TestCollector_DiscoverMultiRegionFailsAsAWhole(t *testing.T) {
	t.Parallel()
	const secret = "sk"
	var seen []string
	srv := regionServer(t, secret, map[string][]string{"cn-hangzhou": {"i-h1"}, "cn-shenzhen": {"i-s1"}}, "cn-beijing", &seen)
	defer srv.Close()
	c := New(2*time.Second, netguard.Policy{})
	src := &biz.Source{Provider: cmdbcontract.ProviderAliyun, Config: []byte(fmt.Sprintf(
		`{"regions":["cn-hangzhou","cn-beijing","cn-shenzhen"],"access_key_id":"ak","endpoint":%q}`, srv.URL))}
	sink := &scopeSink{}
	err := c.Discover(context.Background(), src, secret, sink)
	if err == nil || !strings.Contains(err.Error(), "region cn-beijing") || !strings.Contains(err.Error(), "Forbidden.RAM") {
		t.Fatalf("Discover() error = %v", err)
	}
	// 失败后不再拉后面的地域，也不报空范围。
	if !slices.Equal(seen, []string{"cn-hangzhou", "cn-beijing"}) || len(sink.empty) != 0 {
		t.Fatalf("regions requested = %v, empty scopes = %v", seen, sink.empty)
	}
}

// 单地域（沿用至今的 region_id 写法）一台都没采到时不报空范围：由执行器「整次为空不做消失判定」覆盖；
// 只有一个地域的 regions 同理。
func TestCollector_SingleRegionDoesNotReportEmptyScope(t *testing.T) {
	t.Parallel()
	const secret = "sk"
	var seen []string
	srv := regionServer(t, secret, nil, "", &seen)
	defer srv.Close()
	c := New(2*time.Second, netguard.Policy{})
	for _, cfg := range []string{`{"region_id":"cn-hangzhou","access_key_id":"ak","endpoint":%q}`, `{"regions":["cn-hangzhou"],"access_key_id":"ak","endpoint":%q}`} {
		sink := &scopeSink{}
		src := &biz.Source{Provider: cmdbcontract.ProviderAliyun, Config: []byte(fmt.Sprintf(cfg, srv.URL))}
		if err := c.Discover(context.Background(), src, secret, sink); err != nil {
			t.Fatalf("Discover() error = %v", err)
		}
		if len(sink.items) != 0 || len(sink.empty) != 0 {
			t.Fatalf("items = %d, empty scopes = %v", len(sink.items), sink.empty)
		}
	}
}

// 接入地址：配置了 endpoint 都发到它；ECS 接口在单地域配置下沿用中心地址（行为不变），多地域配置用各地域
// 自己的地址；其它产品一律用各地域自己的地址。
func TestEndpointFor(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		cfg     cmdbcontract.AliyunConfig
		product product
		want    string
	}{
		{cmdbcontract.AliyunConfig{RegionID: "cn-hangzhou"}, ecs, "https://ecs.aliyuncs.com"},
		{cmdbcontract.AliyunConfig{Regions: []string{"cn-zhangjiakou"}}, ecs, "https://ecs.cn-zhangjiakou.aliyuncs.com"},
		{cmdbcontract.AliyunConfig{RegionID: "cn-hangzhou"}, rds, "https://rds.cn-hangzhou.aliyuncs.com"},
		{cmdbcontract.AliyunConfig{Regions: []string{"cn-zhangjiakou"}}, rds, "https://rds.cn-zhangjiakou.aliyuncs.com"},
		{cmdbcontract.AliyunConfig{RegionID: "cn-hangzhou"}, vpc, "https://vpc.cn-hangzhou.aliyuncs.com"},
		{cmdbcontract.AliyunConfig{Regions: []string{"cn-zhangjiakou"}, Endpoint: "https://ecs.internal.example"}, ecs, "https://ecs.internal.example"},
		{cmdbcontract.AliyunConfig{RegionID: "cn-hangzhou", Endpoint: "https://api.internal.example"}, rds, "https://api.internal.example"},
	} {
		if got := endpointFor(&tc.cfg, tc.product, tc.cfg.RegionList()[0]); got != tc.want {
			t.Errorf("endpointFor(%+v, %s) = %s, want %s", tc.cfg, tc.product.name, got, tc.want)
		}
	}
}
