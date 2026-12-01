package plugincollector

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/lanyulei/reborn/backend/cmdb/internal/biz"
	"github.com/lanyulei/reborn/backend/kit/cmdbcontract"
	"github.com/lanyulei/reborn/backend/kit/plugin"
)

type memSink struct {
	got []*biz.Resource
	err error
}

func (s *memSink) Put(_ context.Context, r *biz.Resource) error {
	if s.err != nil {
		return s.err
	}
	s.got = append(s.got, r)
	return nil
}

// fakePlugin 按游标分页返回 pages；记录收到的请求。
type fakePlugin struct {
	pages   map[string]cmdbcontract.PluginDiscoverResponse // 游标 → 响应
	reqs    []cmdbcontract.PluginDiscoverRequest
	err     error
	missing int // 前 N 次调用返回「插件不存在」
	raw     []byte
	synced  int
	syncErr error
	secrets [][]string // 每次调用时 ctx 里声明的敏感值
}

func (f *fakePlugin) call(ctx context.Context, name, method string, body []byte) ([]byte, error) {
	f.secrets = append(f.secrets, plugin.Secrets(ctx))
	if name != "huawei_ecs" || method != cmdbcontract.PluginMethodDiscover {
		return nil, fmt.Errorf("unexpected call %s.%s", name, method)
	}
	if f.missing > 0 {
		f.missing--
		return nil, fmt.Errorf("%w: %s", plugin.ErrNotFound, name)
	}
	if f.err != nil {
		return nil, f.err
	}
	var req cmdbcontract.PluginDiscoverRequest
	if err := json.Unmarshal(body, &req); err != nil {
		return nil, err
	}
	f.reqs = append(f.reqs, req)
	if f.raw != nil {
		return f.raw, nil
	}
	return json.Marshal(f.pages[req.Cursor])
}

func (f *fakePlugin) sync(context.Context) (int, error) {
	f.synced++
	return 0, f.syncErr
}

func newProvider(f *fakePlugin, models ...string) *Provider {
	return &Provider{
		call: f.call, sync: f.sync, loaded: func() []string { return nil },
		models: func(context.Context, string) ([]string, error) { return models, nil },
	}
}

func source() *biz.Source {
	return &biz.Source{ID: "src-1", Name: "华为云", Provider: "huawei_ecs", Env: "prod", Config: []byte(`{"region":"cn-north-4"}`)}
}

func host(id string) cmdbcontract.PluginResource {
	return cmdbcontract.PluginResource{ModelCode: "cloud_host", ExternalID: id, Name: id, Attrs: map[string]any{"instance_id": id}}
}

func TestDiscoverFollowsCursorAndForwardsEverything(t *testing.T) {
	f := &fakePlugin{pages: map[string]cmdbcontract.PluginDiscoverResponse{
		"": {Resources: []cmdbcontract.PluginResource{host("i-1"), host("i-2")}, NextCursor: "p2"},
		"p2": {Resources: []cmdbcontract.PluginResource{{
			ModelCode: "cloud_host", ExternalID: "i-3", Name: "web",
			Relations: []cmdbcontract.StagingRelation{{Type: "runs_on", Direction: cmdbcontract.DirectionOutgoing, PeerModel: "cloud_host", PeerExternalID: "i-1"}},
		}}},
	}}
	sink := &memSink{}
	if err := newProvider(f, "cloud_host").Discover(context.Background(), source(), "secret", sink); err != nil {
		t.Fatal(err)
	}
	if len(sink.got) != 3 || sink.got[2].ExternalID != "i-3" || sink.got[2].Name != "web" || len(sink.got[2].Relations) != 1 || sink.got[0].Attrs["instance_id"] != "i-1" {
		t.Fatalf("sink = %+v", sink.got)
	}
	if len(f.reqs) != 2 || f.reqs[0].Cursor != "" || f.reqs[1].Cursor != "p2" {
		t.Fatalf("requests = %+v", f.reqs)
	}
	r := f.reqs[0]
	if r.SourceID != "src-1" || r.SourceName != "华为云" || r.Env != "prod" || r.Credential != "secret" || string(r.Config) != `{"region":"cn-north-4"}` {
		t.Fatalf("request = %+v", r)
	}
	if f.synced != 0 {
		t.Fatalf("unexpected registry sync: %d", f.synced)
	}
	// 每一页的调用都把凭据声明为敏感值。
	if len(f.secrets) != 2 || len(f.secrets[0]) != 1 || f.secrets[0][0] != "secret" || len(f.secrets[1]) != 1 {
		t.Fatalf("secrets declared per call = %v", f.secrets)
	}
}

func TestDiscoverRejectsMisbehavingPlugins(t *testing.T) {
	big := make([]cmdbcontract.PluginResource, cmdbcontract.PluginPageMaxResources+1)
	for i := range big {
		big[i] = host(fmt.Sprintf("i-%d", i))
	}
	cases := map[string]struct {
		plugin *fakePlugin
		want   string
	}{
		"model outside the registered set": {
			&fakePlugin{pages: map[string]cmdbcontract.PluginDiscoverResponse{"": {Resources: []cmdbcontract.PluginResource{{ModelCode: "physical_server", ExternalID: "x"}}}}},
			"not registered for",
		},
		"cursor that does not advance": {
			&fakePlugin{pages: map[string]cmdbcontract.PluginDiscoverResponse{
				"":  {Resources: []cmdbcontract.PluginResource{host("i-1")}, NextCursor: "a"},
				"a": {NextCursor: "a"},
			}},
			"no progress",
		},
		"resource without an id": {
			&fakePlugin{pages: map[string]cmdbcontract.PluginDiscoverResponse{"": {Resources: []cmdbcontract.PluginResource{{ModelCode: "cloud_host"}}}}},
			"invalid resource",
		},
		"malformed relation": {
			&fakePlugin{pages: map[string]cmdbcontract.PluginDiscoverResponse{"": {Resources: []cmdbcontract.PluginResource{{
				ModelCode: "cloud_host", ExternalID: "i-1", Relations: []cmdbcontract.StagingRelation{{Type: "runs_on"}},
			}}}}},
			"malformed relation",
		},
		"oversized page":     {&fakePlugin{pages: map[string]cmdbcontract.PluginDiscoverResponse{"": {Resources: big}}}, "in one page"},
		"malformed response": {&fakePlugin{raw: []byte(`{"resources": 5}`)}, "malformed response"},
		"plugin error":       {&fakePlugin{err: &plugin.Error{Code: "auth", Message: "invalid access key"}}, "invalid access key"},
		"crashed process":    {&fakePlugin{err: fmt.Errorf("%w: connection reset", plugin.ErrUnavailable)}, "unavailable"},
	}
	for name, tc := range cases {
		sink := &memSink{}
		err := newProvider(tc.plugin, "cloud_host").Discover(context.Background(), source(), "secret", sink)
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: err = %v, want it to mention %q", name, err, tc.want)
		}
	}
}

func TestDiscoverEndlessCursorIsBounded(t *testing.T) {
	n := 0
	p := &Provider{
		sync:   func(context.Context) (int, error) { return 0, nil },
		loaded: func() []string { return nil },
		models: func(context.Context, string) ([]string, error) { return []string{"cloud_host"}, nil },
		call: func(context.Context, string, string, []byte) ([]byte, error) {
			n++
			return json.Marshal(cmdbcontract.PluginDiscoverResponse{NextCursor: fmt.Sprintf("c%d", n)})
		},
	}
	err := p.Discover(context.Background(), source(), "secret", &memSink{})
	if err == nil || !strings.Contains(err.Error(), "did not finish") || n != maxPages {
		t.Fatalf("err = %v after %d calls", err, n)
	}
}

func TestDiscoverUnknownAndUnloadedPlugins(t *testing.T) {
	// 登记表里没有：不调用插件。
	f := &fakePlugin{}
	err := newProvider(f).Discover(context.Background(), source(), "secret", &memSink{})
	if !errors.Is(err, biz.ErrProviderUnknown) || len(f.reqs) != 0 {
		t.Fatalf("unregistered plugin: %v (calls %d)", err, len(f.reqs))
	}

	// 登记了但本实例还没加载：比对一次后重试成功。
	f = &fakePlugin{missing: 1, pages: map[string]cmdbcontract.PluginDiscoverResponse{"": {Resources: []cmdbcontract.PluginResource{host("i-1")}}}}
	sink := &memSink{}
	if err := newProvider(f, "cloud_host").Discover(context.Background(), source(), "secret", sink); err != nil {
		t.Fatal(err)
	}
	if f.synced != 1 || len(sink.got) != 1 {
		t.Fatalf("synced %d times, sink %d", f.synced, len(sink.got))
	}

	// 比对之后仍然没有（文件不在这台机器上）：报提供方未知，只比对一次。
	f = &fakePlugin{missing: 5}
	err = newProvider(f, "cloud_host").Discover(context.Background(), source(), "secret", &memSink{})
	if !errors.Is(err, biz.ErrProviderUnknown) || f.synced != 1 {
		t.Fatalf("unloaded plugin: %v (synced %d)", err, f.synced)
	}

	// 登记表读不到：不重试调用。
	f = &fakePlugin{missing: 5, syncErr: errors.New("db down")}
	err = newProvider(f, "cloud_host").Discover(context.Background(), source(), "secret", &memSink{})
	if !errors.Is(err, biz.ErrProviderUnknown) || f.missing != 4 {
		t.Fatalf("registry outage: %v (remaining %d)", err, f.missing)
	}
}

func TestDiscoverStopsOnSinkError(t *testing.T) {
	f := &fakePlugin{pages: map[string]cmdbcontract.PluginDiscoverResponse{"": {Resources: []cmdbcontract.PluginResource{host("i-1")}, NextCursor: "p2"}}}
	want := errors.New("staging down")
	if err := newProvider(f, "cloud_host").Discover(context.Background(), source(), "secret", &memSink{err: want}); !errors.Is(err, want) || len(f.reqs) != 1 {
		t.Fatalf("err = %v, calls = %d", err, len(f.reqs))
	}
}
