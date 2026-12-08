package volcengine

import (
	"slices"
	"strings"
	"testing"

	"github.com/lanyulei/reborn/backend/kit/cmdbcontract"
)

// 多地域：按配置顺序逐个地域拉取（地域只体现在签名里，接入地址是同一个），每条资源带上自己的地域；
// 一台都没采到的地域报给 sink。
func TestCollector_DiscoverMultiRegion(t *testing.T) {
	t.Parallel()
	a := &apiServer{secret: "sk", pages: map[string][]string{
		"DescribeInstances|cn-beijing":   {`{"Instances":[{"InstanceId":"i-b1"},{"InstanceId":"i-b2"}]}`},
		"DescribeInstances|cn-guangzhou": {`{"Instances":[{"InstanceId":"i-g1"}]}`},
		"DescribeVpcs|cn-shanghai":       {`{"Vpcs":[{"VpcId":"vpc-s1"}]}`},
	}}
	sink, err := discover(t, a, `{"regions":["cn-beijing","cn-shanghai","cn-guangzhou"],"resources":["cloud_host","cloud_vpc"],"access_key_id":"ak","endpoint":%q}`)
	if err != nil {
		t.Fatalf("Discover() error = %v", err)
	}
	if !slices.Equal(a.calls, []string{
		"DescribeInstances|cn-beijing|token=,max=100", "DescribeVpcs|cn-beijing|token=,max=100",
		"DescribeInstances|cn-shanghai|token=,max=100", "DescribeVpcs|cn-shanghai|token=,max=100",
		"DescribeInstances|cn-guangzhou|token=,max=100", "DescribeVpcs|cn-guangzhou|token=,max=100",
	}) {
		t.Fatalf("calls = %v", a.calls)
	}
	got := map[string]any{}
	for _, r := range sink.items {
		got[r.ExternalID] = r.Attrs["region"]
	}
	if len(got) != 4 || got["i-b1"] != "cn-beijing" || got["i-b2"] != "cn-beijing" || got["i-g1"] != "cn-guangzhou" || got["vpc-s1"] != "cn-shanghai" {
		t.Fatalf("resources = %v", got)
	}
	if !slices.Equal(sink.empty, []string{
		"cloud_vpc:region=cn-beijing", "cloud_host:region=cn-shanghai", "cloud_vpc:region=cn-guangzhou",
	}) {
		t.Fatalf("empty scopes = %v", sink.empty)
	}
}

// 任何一个地域失败整次即失败（错误里带地域与类型）：不能把失败的地域当成「没有实例」继续对账。
func TestCollector_DiscoverMultiRegionFailsAsAWhole(t *testing.T) {
	t.Parallel()
	a := &apiServer{secret: "sk", fail: "DescribeInstances|cn-shanghai", pages: map[string][]string{
		"DescribeInstances|cn-beijing":   {`{"Instances":[{"InstanceId":"i-b1"}]}`},
		"DescribeInstances|cn-guangzhou": {`{"Instances":[{"InstanceId":"i-g1"}]}`},
	}}
	sink, err := discover(t, a, `{"regions":["cn-beijing","cn-shanghai","cn-guangzhou"],"access_key_id":"ak","endpoint":%q}`)
	if err == nil || !strings.Contains(err.Error(), "region cn-shanghai: cloud_host:") || !strings.Contains(err.Error(), "AccessDenied") {
		t.Fatalf("Discover() error = %v", err)
	}
	// 失败后不再拉后面的地域，也不报空范围。
	if !slices.Equal(a.calls, []string{"DescribeInstances|cn-beijing|token=,max=100", "DescribeInstances|cn-shanghai|token=,max=100"}) || len(sink.empty) != 0 {
		t.Fatalf("calls = %v, empty scopes = %v", a.calls, sink.empty)
	}
}

// 只有一个地域时一台都没采到不报空范围：由执行器「整次为空不做消失判定」覆盖。
func TestCollector_SingleRegionDoesNotReportEmptyScope(t *testing.T) {
	t.Parallel()
	sink, err := discover(t, &apiServer{secret: "sk"}, `{"regions":["cn-beijing"],"access_key_id":"ak","endpoint":%q}`)
	if err != nil {
		t.Fatalf("Discover() error = %v", err)
	}
	if len(sink.items) != 0 || len(sink.empty) != 0 {
		t.Fatalf("items = %d, empty scopes = %v", len(sink.items), sink.empty)
	}
}

// 接入地址：配置了 endpoint 都发到它；否则用统一接入地址，只有它不服务的地域用「产品.地域」的地址
// （服务名里的下划线换成连字符）。
func TestEndpointFor(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		endpoint string
		product  product
		region   string
		want     string
	}{
		{"", ecs, "cn-beijing", "https://open.volcengineapi.com"},
		{"", ebs, "cn-shanghai", "https://open.volcengineapi.com"},
		{"", vpc, "cn-guangzhou", "https://open.volcengineapi.com"},
		{"", rds, "ap-southeast-1", "https://open.volcengineapi.com"},
		{"", ecs, "ap-southeast-3", "https://ecs.ap-southeast-3.volcengineapi.com"},
		{"", ebs, "ap-southeast-3", "https://storage-ebs.ap-southeast-3.volcengineapi.com"},
		{"", vpc, "ap-southeast-2", "https://vpc.ap-southeast-2.volcengineapi.com"},
		{"", rds, "cn-beijing-autodriving", "https://rds-mysql.cn-beijing-autodriving.volcengineapi.com"},
		{"https://api.internal.example", ecs, "cn-beijing", "https://api.internal.example"},
		{"https://api.internal.example", rds, "ap-southeast-3", "https://api.internal.example"},
	} {
		cfg := &cmdbcontract.CloudConfig{Regions: []string{tc.region}, Endpoint: tc.endpoint}
		if got := endpointFor(cfg, tc.product, tc.region); got != tc.want {
			t.Errorf("endpointFor(%q, %s, %s) = %s, want %s", tc.endpoint, tc.product.service, tc.region, got, tc.want)
		}
	}
}
