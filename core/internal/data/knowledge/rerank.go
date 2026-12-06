package data

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/knowledge"
	"github.com/lanyulei/reborn/backend/core/internal/conf"
	"github.com/lanyulei/reborn/backend/kit/breaker"
	"github.com/lanyulei/reborn/backend/kit/netguard"
)

// 重排客户端参数。
const (
	defaultRerankTimeout = 3 * time.Second
	rerankConnectTimeout = 2 * time.Second
	// rerankMaxResponse 响应体上限（候选至多 20 个，响应很小；防异常端点灌大包）。
	rerankMaxResponse = 1 << 20
)

// 编译期断言锁住 biz 契约。
var _ biz.Reranker = (*RerankClient)(nil)

// RerankClient 重排服务客户端：POST {base_url}/rerank，请求 {model, query, documents, top_n, return_documents:false}，
// 响应 {results:[{index, relevance_score}]}（Jina / Cohere / SiliconFlow 同形）。带熔断：服务持续不可用时直接跳过重排，
// 不让每次检索都白等一个超时。
type RerankClient struct {
	http    *http.Client
	url     string
	apiKey  string
	model   string
	enabled bool
	timeout time.Duration
	breaker *breaker.Breaker
}

// NewReranker new a RerankClient；api_key 或 model 为空时构造停用客户端。policy 是 base_url 的出站策略（配置 outbound）。
func NewReranker(c *conf.Knowledge, policy netguard.Policy) *RerankClient {
	r := c.GetRerank()
	timeout := defaultRerankTimeout
	if d := r.GetTimeout(); d != nil && d.AsDuration() > 0 {
		timeout = d.AsDuration()
	}
	base := strings.TrimRight(strings.TrimSpace(r.GetBaseUrl()), "/")
	return &RerankClient{
		http: &http.Client{Transport: netguard.NewDialer(policy, rerankConnectTimeout).Transport(&http.Transport{
			Proxy:        http.ProxyFromEnvironment,
			MaxIdleConns: 8, MaxIdleConnsPerHost: 4, IdleConnTimeout: 90 * time.Second,
			TLSHandshakeTimeout:   rerankConnectTimeout,
			ResponseHeaderTimeout: timeout,
		})},
		url: base + "/rerank", apiKey: r.GetApiKey(), model: r.GetModel(),
		enabled: r.GetApiKey() != "" && r.GetModel() != "" && base != "",
		timeout: timeout, breaker: breaker.New(breaker.Default()),
	}
}

// Enabled implements biz.Reranker.
func (c *RerankClient) Enabled() bool { return c.enabled }

// Rerank implements biz.Reranker.
func (c *RerankClient) Rerank(ctx context.Context, query string, documents []string) ([]float64, error) {
	if !c.enabled {
		return nil, errors.New("knowledge: rerank not configured")
	}
	if len(documents) == 0 {
		return nil, nil
	}
	var out []float64
	err := c.breaker.Do(ctx, c.model, func(ctx context.Context) error {
		var err error
		out, err = c.call(ctx, query, documents)
		return err
	})
	return out, err
}

func (c *RerankClient) call(ctx context.Context, query string, documents []string) ([]float64, error) {
	body, err := json.Marshal(map[string]any{
		"model": c.model, "query": query, "documents": documents, "top_n": len(documents), "return_documents": false,
	})
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.url, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+c.apiKey)
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, fmt.Errorf("knowledge: rerank request: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, rerankMaxResponse))
	if err != nil {
		return nil, fmt.Errorf("knowledge: read rerank response: %w", err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("knowledge: rerank returned HTTP %d", resp.StatusCode)
	}
	var parsed struct {
		Results []struct {
			Index int      `json:"index"`
			Score *float64 `json:"relevance_score"`
		} `json:"results"`
	}
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return nil, fmt.Errorf("knowledge: decode rerank response: %w", err)
	}
	// 没被返回的候选（服务端自行截断）得分记为最低，排到后面。
	out := make([]float64, len(documents))
	for i := range out {
		out[i] = -1
	}
	for _, r := range parsed.Results {
		if r.Index < 0 || r.Index >= len(documents) || r.Score == nil {
			return nil, fmt.Errorf("knowledge: rerank result index %d out of range or missing score", r.Index)
		}
		out[r.Index] = *r.Score
	}
	return out, nil
}
