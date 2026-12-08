package ecloud

import (
	"context"
	"net/http"
	"slices"
	"testing"
	"time"

	"github.com/lanyulei/reborn/backend/cmdb/internal/biz"
	"github.com/lanyulei/reborn/backend/kit/cmdbcontract"
	"github.com/lanyulei/reborn/backend/kit/netguard"
)

// poolServer 模拟云主机与专有网络列表：按 Pool-Id 返回各资源池的条目；fail 指定的「资源池 路径」返回 403。
func poolServer(t *testing.T, hosts, vpcs map[string][]string, fail string, seen *[]string) string {
	t.Helper()
	srv := gateway(t, func(c call) (int, string) {
		*seen = append(*seen, c.pool+" "+c.path)
		if c.pool+" "+c.path == fail {
			return http.StatusForbidden, `{"state":"FORBIDDEN","errorCode":"GLOBAL_REST_BIZ_FORBIDDEN","errorMessage":"not authorized"}`
		}
		ids, key := hosts[c.pool], "instanceId"
		if c.path == vpcPath {
			ids, key = vpcs[c.pool], "id"
		}
		items := make([]map[string]any, 0, len(ids))
		for _, id := range ids {
			items = append(items, map[string]any{key: id})
		}
		return http.StatusOK, okPage(len(ids), items...)
	})
	return srv.URL
}

// 多资源池：按配置顺序逐个资源池、逐类资源拉取，每条资源的 region 就是配置里的资源池编号；
// 一条都没采到的（资源池，类型）报给 sink。
func TestCollector_DiscoverMultiRegion(t *testing.T) {
	t.Parallel()
	var seen []string
	url := poolServer(t,
		map[string][]string{"CIDC-RP-25": {"i-a1", "i-a2"}, "CIDC-RP-33": {"i-c1"}},
		map[string][]string{"CIDC-RP-29": {"vpc-b1"}}, "", &seen)
	c := New(2*time.Second, netguard.Policy{})
	sink := &scopeSink{}
	src := source(url, []string{"CIDC-RP-25", "CIDC-RP-29", "CIDC-RP-33"}, cmdbcontract.ModelCloudHost, cmdbcontract.ModelCloudVPC)
	if err := c.Discover(context.Background(), src, testSecret, sink); err != nil {
		t.Fatalf("Discover() error = %v", err)
	}
	if !slices.Equal(seen, []string{
		"CIDC-RP-25 " + hostPath, "CIDC-RP-25 " + vpcPath,
		"CIDC-RP-29 " + hostPath, "CIDC-RP-29 " + vpcPath,
		"CIDC-RP-33 " + hostPath, "CIDC-RP-33 " + vpcPath,
	}) {
		t.Fatalf("requests = %v", seen)
	}
	got := map[string]any{}
	for _, r := range sink.items {
		got[r.ModelCode+"/"+r.ExternalID] = r.Attrs["region"]
	}
	if len(got) != 4 || got["cloud_host/i-a1"] != "CIDC-RP-25" || got["cloud_host/i-a2"] != "CIDC-RP-25" ||
		got["cloud_host/i-c1"] != "CIDC-RP-33" || got["cloud_vpc/vpc-b1"] != "CIDC-RP-29" {
		t.Fatalf("resources = %v", got)
	}
	if !slices.Equal(sink.empty, []string{
		"cloud_vpc:region=CIDC-RP-25", "cloud_host:region=CIDC-RP-29", "cloud_vpc:region=CIDC-RP-33",
	}) {
		t.Fatalf("empty scopes = %v", sink.empty)
	}
}

// 只配置一个资源池时空结果不报空范围（没有别的资源池可比，走执行器的整体空集保护）。
func TestCollector_SingleRegionEmptyNotReported(t *testing.T) {
	t.Parallel()
	var seen []string
	url := poolServer(t, nil, nil, "", &seen)
	c := New(2*time.Second, netguard.Policy{})
	sink := &scopeSink{}
	if err := c.Discover(context.Background(), source(url, []string{"CIDC-RP-25"}), testSecret, sink); err != nil {
		t.Fatalf("Discover() error = %v", err)
	}
	if len(sink.items) != 0 || len(sink.empty) != 0 || len(seen) != 1 {
		t.Fatalf("items = %d, empty = %v, requests = %v", len(sink.items), sink.empty, seen)
	}
}

// 任何一个资源池失败整次失败，错误里带资源池与资源类型，后面的资源池不再请求。
func TestCollector_DiscoverMultiRegionFailure(t *testing.T) {
	t.Parallel()
	var seen []string
	url := poolServer(t, map[string][]string{"CIDC-RP-25": {"i-a1"}}, nil, "CIDC-RP-29 "+vpcPath, &seen)
	c := New(2*time.Second, netguard.Policy{})
	src := source(url, []string{"CIDC-RP-25", "CIDC-RP-29", "CIDC-RP-33"}, cmdbcontract.ModelCloudHost, cmdbcontract.ModelCloudVPC)
	err := c.Discover(context.Background(), src, testSecret, &scopeSink{})
	const want = "region CIDC-RP-29: cloud_vpc: ecloud: FORBIDDEN GLOBAL_REST_BIZ_FORBIDDEN (not authorized) status 403"
	if err == nil || err.Error() != want {
		t.Fatalf("Discover() error = %v, want %s", err, want)
	}
	if len(seen) != 4 || seen[3] != "CIDC-RP-29 "+vpcPath {
		t.Fatalf("requests = %v", seen)
	}
}

// 配置不合法、资源类型不认识时直接报错，不发请求。
func TestCollector_BadConfig(t *testing.T) {
	t.Parallel()
	c := New(time.Second, netguard.Policy{})
	src := &biz.Source{Provider: cmdbcontract.ProviderEcloud, Config: []byte(`{"regions":[]}`)}
	if err := c.Discover(context.Background(), src, testSecret, &memSink{}); err == nil {
		t.Fatal("empty config must fail")
	}
}
