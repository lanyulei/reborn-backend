package data

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/lanyulei/reborn/backend/core/internal/conf"
	"github.com/lanyulei/reborn/backend/kit/netguard"
)

// 重排客户端：按 Jina / Cohere 同形的协议请求与解析（得分按 index 对回原顺序，没返回的记最低）；带鉴权头；
// 未配置即停用；非 2xx 报错。
func TestRerankClient(t *testing.T) {
	t.Parallel()
	var status atomic.Int32
	var got struct {
		Model     string   `json:"model"`
		Query     string   `json:"query"`
		Documents []string `json:"documents"`
		TopN      int      `json:"top_n"`
	}
	var auth atomic.Value
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/rerank" || r.Method != http.MethodPost {
			http.NotFound(w, r)
			return
		}
		auth.Store(r.Header.Get("Authorization"))
		body, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(body, &got)
		if code := int(status.Load()); code != 0 {
			w.WriteHeader(code)
			return
		}
		_, _ = io.WriteString(w, `{"results":[{"index":2,"relevance_score":0.9},{"index":0,"relevance_score":0.2}]}`)
	}))
	t.Cleanup(ts.Close)
	c := NewReranker(&conf.Knowledge{Rerank: &conf.Knowledge_Rerank{BaseUrl: ts.URL + "/v1/", ApiKey: "k", Model: "rr"}}, netguard.Policy{})
	if !c.Enabled() {
		t.Fatal("configured client must be enabled")
	}
	scores, err := c.Rerank(context.Background(), "q", []string{"a", "b", "c"})
	if err != nil || len(scores) != 3 || scores[0] != 0.2 || scores[1] != -1 || scores[2] != 0.9 {
		t.Fatalf("Rerank = %v, %v", scores, err)
	}
	if got.Model != "rr" || got.Query != "q" || len(got.Documents) != 3 || got.TopN != 3 || auth.Load() != "Bearer k" {
		t.Fatalf("request = %+v auth %v", got, auth.Load())
	}
	status.Store(http.StatusInternalServerError)
	if _, err := c.Rerank(context.Background(), "q", []string{"a"}); err == nil {
		t.Fatal("non-2xx must be an error")
	}
	off := NewReranker(&conf.Knowledge{Rerank: &conf.Knowledge_Rerank{BaseUrl: ts.URL, Model: "rr"}}, netguard.Policy{})
	if off.Enabled() {
		t.Fatal("no api key = disabled")
	}
	if NewReranker(&conf.Knowledge{}, netguard.Policy{}).Enabled() {
		t.Fatal("no config = disabled")
	}
}
