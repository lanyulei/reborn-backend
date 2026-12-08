package huawei

import (
	"slices"
	"strings"
	"testing"
)

// 多地域：按配置顺序逐个地域、逐类资源拉取，每个地域各查一次项目 ID，每条资源带上自己的地域；
// 某类资源一条都没采到的地域报给 sink。
func TestDiscover_MultiRegion(t *testing.T) {
	t.Parallel()
	a := &apiServer{secret: "sk", pages: map[string][]string{
		"v1/cloudservers/detail|cn-north-4": {`{"count":2,"servers":[{"id":"s-n1"},{"id":"s-n2"}]}`},
		"v1/cloudservers/detail|cn-south-1": {`{"count":1,"servers":[{"id":"s-s1"}]}`},
		"v2/cloudvolumes/detail|cn-east-3":  {`{"count":1,"volumes":[{"id":"vol-e1"}]}`},
	}}
	sink, err := discover(t, a, `{"regions":["cn-north-4","cn-east-3","cn-south-1"],"resources":["cloud_host","cloud_disk"],"access_key_id":"ak","endpoint":%q}`)
	if err != nil {
		t.Fatalf("Discover() error = %v", err)
	}
	wantCalls := []string{
		"projects|cn-north-4||", "v1/cloudservers/detail|cn-north-4||100", "v1/cloudservers/detail|cn-north-4|marker=s-n2|100", "v2/cloudvolumes/detail|cn-north-4||100",
		"projects|cn-east-3||", "v1/cloudservers/detail|cn-east-3||100", "v2/cloudvolumes/detail|cn-east-3||100", "v2/cloudvolumes/detail|cn-east-3|marker=vol-e1|100",
		"projects|cn-south-1||", "v1/cloudservers/detail|cn-south-1||100", "v1/cloudservers/detail|cn-south-1|marker=s-s1|100", "v2/cloudvolumes/detail|cn-south-1||100",
	}
	if !slices.Equal(a.calls, wantCalls) {
		t.Fatalf("calls = %v", a.calls)
	}
	got := map[string]any{}
	for _, r := range sink.items {
		got[r.ModelCode+"/"+r.ExternalID] = r.Attrs["region"]
	}
	if len(got) != 4 || got["cloud_host/s-n1"] != "cn-north-4" || got["cloud_host/s-n2"] != "cn-north-4" ||
		got["cloud_host/s-s1"] != "cn-south-1" || got["cloud_disk/vol-e1"] != "cn-east-3" {
		t.Fatalf("resources = %v", got)
	}
	wantEmpty := []string{"cloud_disk:region=cn-north-4", "cloud_host:region=cn-east-3", "cloud_disk:region=cn-south-1"}
	if !slices.Equal(sink.empty, wantEmpty) {
		t.Fatalf("empty scopes = %v", sink.empty)
	}
}

// 任何一个地域的任何一类资源失败整次即失败（错误里带地域与资源类型）：不能把失败的当成「没有」继续对账。
func TestDiscover_MultiRegionFailsAsAWhole(t *testing.T) {
	t.Parallel()
	a := &apiServer{secret: "sk", fail: "v2/cloudvolumes/detail|cn-east-3", pages: map[string][]string{
		"v1/cloudservers/detail|cn-north-4": {`{"count":1,"servers":[{"id":"s-n1"}]}`},
		"v1/cloudservers/detail|cn-south-1": {`{"count":1,"servers":[{"id":"s-s1"}]}`},
	}}
	sink, err := discover(t, a, `{"regions":["cn-north-4","cn-east-3","cn-south-1"],"resources":["cloud_host","cloud_disk"],"access_key_id":"ak","endpoint":%q}`)
	if err == nil || !strings.HasPrefix(err.Error(), "region cn-east-3: cloud_disk: huawei: APIG.1005 (You do not have permission) status 403") {
		t.Fatalf("Discover() error = %v", err)
	}
	// 失败后不再拉后面的地域，失败的范围不报空；403 不重试。
	if last := a.calls[len(a.calls)-1]; last != "v2/cloudvolumes/detail|cn-east-3||100" || len(a.calls) != 7 {
		t.Fatalf("calls = %v", a.calls)
	}
	if !slices.Equal(sink.empty, []string{"cloud_disk:region=cn-north-4", "cloud_host:region=cn-east-3"}) {
		t.Fatalf("empty scopes = %v", sink.empty)
	}
}

// 地域查不到项目（地域写错 / 账号没开通）：该地域失败，不当成「没有资源」。
func TestDiscover_RegionWithoutProjectFails(t *testing.T) {
	t.Parallel()
	a := &apiServer{secret: "sk", noProject: "cn-nowhere-1", pages: map[string][]string{
		"v1/cloudservers/detail|cn-north-4": {`{"count":1,"servers":[{"id":"s-n1"}]}`},
	}}
	sink, err := discover(t, a, `{"regions":["cn-north-4","cn-nowhere-1"],"access_key_id":"ak","endpoint":%q}`)
	if err == nil || !strings.HasPrefix(err.Error(), `region cn-nowhere-1: cloud_host: huawei: no project named "cn-nowhere-1"`) {
		t.Fatalf("Discover() error = %v", err)
	}
	if len(sink.empty) != 0 || !slices.Equal(a.calls, []string{"projects|cn-north-4||", "v1/cloudservers/detail|cn-north-4||100", "v1/cloudservers/detail|cn-north-4|marker=s-n1|100", "projects|cn-nowhere-1||"}) {
		t.Fatalf("empty scopes = %v, calls = %v", sink.empty, a.calls)
	}
}

// 只有一个地域时一条都没采到不报空范围：由执行器「整次为空不做消失判定」覆盖。
func TestDiscover_SingleRegionDoesNotReportEmptyScope(t *testing.T) {
	t.Parallel()
	a := &apiServer{secret: "sk"}
	sink, err := discover(t, a, `{"regions":["cn-north-4"],"resources":["cloud_host","cloud_vpc"],"access_key_id":"ak","endpoint":%q}`)
	if err != nil {
		t.Fatalf("Discover() error = %v", err)
	}
	if len(sink.items) != 0 || len(sink.empty) != 0 {
		t.Fatalf("items = %d, empty scopes = %v", len(sink.items), sink.empty)
	}
}
