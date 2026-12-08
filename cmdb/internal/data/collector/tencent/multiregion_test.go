package tencent

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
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

// regionServer 模拟 DescribeInstances：按请求头 X-TC-Region 返回各地域的实例；fail 里的地域返回鉴权错误。校验签名。
func regionServer(t *testing.T, secret string, instances map[string][]string, fail string, seen *[]string) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		ts, _ := strconv.ParseInt(r.Header.Get("X-TC-Timestamp"), 10, 64)
		if r.Header.Get("Authorization") != Authorization("sid", secret, r.Host, body, time.Unix(ts, 0)) {
			_ = json.NewEncoder(w).Encode(map[string]any{"Response": map[string]any{"Error": map[string]string{"Code": "AuthFailure.SignatureFailure", "Message": "bad"}}})
			return
		}
		region := r.Header.Get("X-TC-Region")
		*seen = append(*seen, region)
		if region == fail {
			_ = json.NewEncoder(w).Encode(map[string]any{"Response": map[string]any{"Error": map[string]string{"Code": "UnauthorizedOperation", "Message": "not authorized"}}})
			return
		}
		var req struct{ Offset, Limit int }
		_ = json.Unmarshal(body, &req)
		set := []map[string]any{}
		if req.Offset == 0 {
			for _, id := range instances[region] {
				set = append(set, map[string]any{"InstanceId": id})
			}
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"Response": map[string]any{"TotalCount": len(instances[region]), "InstanceSet": set}})
	}))
}

// 多地域：按配置顺序逐个地域拉取，每条资源带上自己的地域；一台都没采到的地域报给 sink。
func TestCollector_DiscoverMultiRegion(t *testing.T) {
	t.Parallel()
	const secret = "sk"
	var seen []string
	srv := regionServer(t, secret, map[string][]string{"ap-guangzhou": {"ins-g1", "ins-g2"}, "ap-beijing": {"ins-b1"}}, "", &seen)
	defer srv.Close()
	c := New(2*time.Second, netguard.Policy{})
	src := &biz.Source{Provider: cmdbcontract.ProviderTencent, Config: []byte(fmt.Sprintf(
		`{"regions":["ap-guangzhou","ap-shanghai","ap-beijing"],"secret_id":"sid","endpoint":%q}`, srv.URL))}
	sink := &scopeSink{}
	if err := c.Discover(context.Background(), src, secret, sink); err != nil {
		t.Fatalf("Discover() error = %v", err)
	}
	if !slices.Equal(seen, []string{"ap-guangzhou", "ap-shanghai", "ap-beijing"}) {
		t.Fatalf("regions requested = %v", seen)
	}
	got := map[string]any{}
	for _, r := range sink.items {
		got[r.ExternalID] = r.Attrs["region"]
	}
	if len(got) != 3 || got["ins-g1"] != "ap-guangzhou" || got["ins-g2"] != "ap-guangzhou" || got["ins-b1"] != "ap-beijing" {
		t.Fatalf("resources = %v", got)
	}
	if !slices.Equal(sink.empty, []string{"cloud_host:region=ap-shanghai"}) {
		t.Fatalf("empty scopes = %v", sink.empty)
	}
}

// 任何一个地域失败整次即失败（错误里带地域）；单地域一台都没采到时不报空范围。
func TestCollector_DiscoverMultiRegionFailsAsAWhole(t *testing.T) {
	t.Parallel()
	const secret = "sk"
	var seen []string
	srv := regionServer(t, secret, map[string][]string{"ap-guangzhou": {"ins-g1"}}, "ap-shanghai", &seen)
	defer srv.Close()
	c := New(2*time.Second, netguard.Policy{})
	src := &biz.Source{Provider: cmdbcontract.ProviderTencent, Config: []byte(fmt.Sprintf(
		`{"regions":["ap-guangzhou","ap-shanghai","ap-beijing"],"secret_id":"sid","endpoint":%q}`, srv.URL))}
	sink := &scopeSink{}
	err := c.Discover(context.Background(), src, secret, sink)
	if err == nil || !strings.Contains(err.Error(), "region ap-shanghai") || !strings.Contains(err.Error(), "UnauthorizedOperation") {
		t.Fatalf("Discover() error = %v", err)
	}
	if !slices.Equal(seen, []string{"ap-guangzhou", "ap-shanghai"}) || len(sink.empty) != 0 {
		t.Fatalf("regions requested = %v, empty scopes = %v", seen, sink.empty)
	}
	single := &scopeSink{}
	src = &biz.Source{Provider: cmdbcontract.ProviderTencent, Config: []byte(fmt.Sprintf(`{"region":"ap-beijing","secret_id":"sid","endpoint":%q}`, srv.URL))}
	if err := c.Discover(context.Background(), src, secret, single); err != nil || len(single.items) != 0 || len(single.empty) != 0 {
		t.Fatalf("single empty region: err = %v, items = %d, empty scopes = %v", err, len(single.items), single.empty)
	}
}
