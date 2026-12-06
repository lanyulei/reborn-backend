package data

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"github.com/lanyulei/reborn/backend/ai/internal/conf"
	"github.com/lanyulei/reborn/backend/kit/netguard"

	"github.com/openai/openai-go/v3"
	"github.com/openai/openai-go/v3/option"
	"github.com/openai/openai-go/v3/packages/param"
)

// 记忆语义检索的向量化客户端（OpenAI 兼容 /v1/embeddings）。与 core 知识库的客户端同口径：维度固定 1024、
// 端点不认 dimensions 参数时去掉重试并记住。未配置即停用，记忆按时间召回。
const (
	// EmbeddingDimensions 向量维度（与迁移里的 halfvec(1024) 一致）。
	EmbeddingDimensions = 1024
	embedDefaultTimeout = 10 * time.Second
	embedConnectTimeout = 3 * time.Second
	embedMaxInputChars  = 2000
	embedHeaderTimeout  = 30 * time.Second
)

// Embedder 文本向量化（memoryStore 用；测试注入桩）。
type Embedder interface {
	Enabled() bool
	Embed(ctx context.Context, texts []string) ([][]float32, error)
}

// EmbeddingClient Embedder 的 OpenAI 兼容实现。
type EmbeddingClient struct {
	client  openai.Client
	model   string
	enabled bool
	timeout time.Duration
	noDims  atomic.Bool
}

// NewEmbedder new an EmbeddingClient；api_key 或 model 为空时构造停用客户端。
func NewEmbedder(c *conf.Embedding, policy netguard.Policy) *EmbeddingClient {
	timeout := embedDefaultTimeout
	if d := c.GetTimeout(); d != nil && d.AsDuration() > 0 {
		timeout = d.AsDuration()
	}
	httpClient := &http.Client{Transport: netguard.NewDialer(policy, embedConnectTimeout).Transport(&http.Transport{
		Proxy:        http.ProxyFromEnvironment,
		MaxIdleConns: 4, MaxIdleConnsPerHost: 2, IdleConnTimeout: 90 * time.Second,
		TLSHandshakeTimeout:   embedConnectTimeout,
		ResponseHeaderTimeout: embedHeaderTimeout,
	})}
	opts := []option.RequestOption{option.WithAPIKey(c.GetApiKey()), option.WithHTTPClient(httpClient), option.WithMaxRetries(1)}
	if base := strings.TrimSpace(c.GetBaseUrl()); base != "" {
		opts = append(opts, option.WithBaseURL(base))
	}
	return &EmbeddingClient{
		client: openai.NewClient(opts...), model: c.GetModel(),
		enabled: c.GetApiKey() != "" && c.GetModel() != "", timeout: timeout,
	}
}

// Enabled implements Embedder.
func (c *EmbeddingClient) Enabled() bool { return c != nil && c.enabled }

// Embed implements Embedder。
func (c *EmbeddingClient) Embed(ctx context.Context, texts []string) ([][]float32, error) {
	if !c.Enabled() {
		return nil, errors.New("embedding not configured")
	}
	if len(texts) == 0 {
		return nil, nil
	}
	inputs := make([]string, len(texts))
	for i, t := range texts {
		if rs := []rune(t); len(rs) > embedMaxInputChars {
			t = string(rs[:embedMaxInputChars])
		}
		if strings.TrimSpace(t) == "" {
			t = " "
		}
		inputs[i] = t
	}
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	withDims := !c.noDims.Load()
	out, err := c.call(ctx, inputs, withDims)
	var apiErr *openai.Error
	if err != nil && withDims && errors.As(err, &apiErr) && apiErr.StatusCode >= 400 && apiErr.StatusCode < 500 {
		if out, err = c.call(ctx, inputs, false); err == nil {
			c.noDims.Store(true)
		}
	}
	return out, err
}

func (c *EmbeddingClient) call(ctx context.Context, inputs []string, withDims bool) ([][]float32, error) {
	params := openai.EmbeddingNewParams{
		Input:          openai.EmbeddingNewParamsInputUnion{OfArrayOfStrings: inputs},
		Model:          openai.EmbeddingModel(c.model),
		EncodingFormat: openai.EmbeddingNewParamsEncodingFormatFloat,
	}
	if withDims {
		params.Dimensions = param.NewOpt(int64(EmbeddingDimensions))
	}
	resp, err := c.client.Embeddings.New(ctx, params)
	if err != nil {
		return nil, err
	}
	if len(resp.Data) != len(inputs) {
		return nil, fmt.Errorf("embedding returned %d vectors for %d inputs", len(resp.Data), len(inputs))
	}
	out := make([][]float32, len(inputs))
	for _, d := range resp.Data {
		if d.Index < 0 || int(d.Index) >= len(inputs) {
			return nil, fmt.Errorf("embedding index %d out of range", d.Index)
		}
		if len(d.Embedding) != EmbeddingDimensions {
			return nil, fmt.Errorf("embedding has %d dimensions, want %d", len(d.Embedding), EmbeddingDimensions)
		}
		vec := make([]float32, len(d.Embedding))
		for i, f := range d.Embedding {
			vec[i] = float32(f)
		}
		out[d.Index] = vec
	}
	return out, nil
}

// vectorLiteral 把向量编码为 pgvector 文本字面量（[v1,v2,…]）。
func vectorLiteral(v []float32) string {
	var b strings.Builder
	b.Grow(len(v)*8 + 2)
	b.WriteByte('[')
	for i, f := range v {
		if i > 0 {
			b.WriteByte(',')
		}
		fmt.Fprintf(&b, "%g", f)
	}
	b.WriteByte(']')
	return b.String()
}
