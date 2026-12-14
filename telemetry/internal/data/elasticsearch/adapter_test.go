package elasticsearch

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"

	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
)

// 分片失败的归类：全部分片都因查询不合法而失败才是 400；部分失败、断路器、分片不可用这类集群问题是 502
// （不计入熔断），说明里都带 ES 给的原因。
func TestShardFailureClassification(t *testing.T) {
	t.Parallel()
	resp := func(s string) *searchResponse {
		var r searchResponse
		if err := json.Unmarshal([]byte(s), &r); err != nil {
			t.Fatal(err)
		}
		return &r
	}
	cases := []struct {
		name   string
		body   string
		reason string
		text   string
	}{
		{
			"all shards rejected the query", `{"_shards":{"total":3,"failed":3,"failures":[
				{"reason":{"type":"query_shard_exception","reason":"failed to create query: Can only use regexp queries on keyword fields"}}]}}`,
			tc.ReasonQueryInvalid, "regexp",
		},
		{
			"all shards, two invalid reasons", `{"_shards":{"total":2,"failed":2,"failures":[
				{"reason":{"type":"illegal_argument_exception","reason":"bad arg"}},
				{"reason":{"type":"query_shard_exception","reason":"failed to create query"}}]}}`,
			tc.ReasonQueryInvalid, "bad arg",
		},
		{
			"partial shard failure", `{"_shards":{"total":5,"failed":2,"failures":[
				{"reason":{"type":"query_shard_exception","reason":"failed to create query"}}]}}`,
			tc.ReasonDatasourceUnreachable, "2 of 5 shards",
		},
		{
			"node not available", `{"_shards":{"total":2,"failed":2,"failures":[
				{"reason":{"type":"node_not_connected_exception","reason":"[node-2] Node not connected"}}]}}`,
			tc.ReasonDatasourceUnreachable, "Node not connected",
		},
		{
			"circuit breaking", `{"_shards":{"total":2,"failed":2,"failures":[
				{"reason":{"type":"circuit_breaking_exception","reason":"[parent] Data too large"}}]}}`,
			tc.ReasonDatasourceUnreachable, "Data too large",
		},
		{
			"mixed reasons", `{"_shards":{"total":2,"failed":2,"failures":[
				{"reason":{"type":"query_shard_exception","reason":"failed to create query"}},
				{"reason":{"type":"no_shard_available_action_exception","reason":"no shard"}}]}}`,
			tc.ReasonDatasourceUnreachable, "failed to create query",
		},
		{"no detail", `{"_shards":{"total":2,"failed":1}}`, tc.ReasonDatasourceUnreachable, "1 of 2 shards"},
	}
	for _, c := range cases {
		err := shardFailure(resp(c.body))
		if tc.ReasonOf(err) != c.reason || !strings.Contains(err.Error(), c.text) {
			t.Errorf("%s: err = %v, want %s mentioning %q", c.name, err, c.reason, c.text)
		}
		var te *tc.Error
		if errors.As(err, &te) && te.Connectivity {
			t.Errorf("%s: a shard failure is not a connectivity failure", c.name)
		}
	}
}

// 上下文的请求体：时间范围与数据范围固定在 filter 的前两项，定位键里的来源与续取位置（客户端可改写）只能追加在
// 后面——伪造一个范围外的来源或别的排序键，查到的仍只是范围内的行。时间范围按锚点 ± 窗口。
func TestContextBodyKeepsScopeUnderForgedKey(t *testing.T) {
	t.Parallel()
	p := &plan{index: "logs-*", timeField: "@timestamp", b: testBuilder}
	forged := &contextKey{V: contextKeyVersion, sortKey: sortKey{T: "1700000000500", I: "logs-9", Q: 3},
		Source: map[string]string{tc.StdPod: "evil-0", tc.StdNamespace: "kube-system", tc.StdCluster: "other"}}
	source := p.contextSource(testMapping, forged)
	const windowMs = 7_200_000
	for _, tt := range []struct {
		name  string
		asc   bool
		r     *resume
		extra []any
	}{
		{"before", false, &resume{after: forged.values(0)}, nil},
		{"anchor", true, nil, []any{obj{"term": obj{"_index": "logs-9"}}, obj{"ids": obj{"values": []string{"doc"}}}}},
		{"after", true, &resume{after: forged.values(0)}, nil},
	} {
		body, err := p.contextBody(oneGrant, 1700000000500, windowMs, source, 5, tt.asc, tt.r, tt.extra...)
		if err != nil {
			t.Fatal(err)
		}
		b := norm(t, body).(map[string]any)
		filter := b["query"].(map[string]any)["bool"].(map[string]any)["filter"].([]any)
		wantJSON(t, tt.name+" range + scope", filter[:2], `[{"range":{"@timestamp":{"gte":1699992800500,"lt":1700007200501,"format":"epoch_millis"}}},`+oneGrantJSON+`]`)
		wantJSON(t, tt.name+" source", filter[2:5], `[
			{"terms":{"pod":["evil-0"]}},
			{"terms":{"kubernetes.namespace.keyword":["kube-system"]}},
			{"terms":{"cluster":["other"]}}]`)
		if len(filter) != 5+len(tt.extra) {
			t.Fatalf("%s: filter has %d clauses", tt.name, len(filter))
		}
		if tt.r != nil {
			wantJSON(t, tt.name+" search_after", b["search_after"], `[1700000000500,"logs-9",3]`)
		} else if _, has := b["search_after"]; has {
			t.Fatalf("%s: anchor fetch must not resume", tt.name)
		}
	}
	// 定位键里来源字段不合法 / 值为空：拒绝。
	for _, k := range []contextKey{
		{V: contextKeyVersion, sortKey: sortKey{T: "1", I: "i", Q: 0}, Source: map[string]string{"level": "x"}},
		{V: contextKeyVersion, sortKey: sortKey{T: "1", I: "i", Q: 0}, Source: map[string]string{tc.StdPod: ""}},
	} {
		if _, err := decodeContextKey(encodeOpaque(k)); tc.ReasonOf(err) != tc.ReasonQueryInvalid {
			t.Errorf("forged key %+v accepted: %v", k.Source, err)
		}
	}
}
