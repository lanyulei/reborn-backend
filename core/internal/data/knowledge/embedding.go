package data

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/knowledge"
	"github.com/lanyulei/reborn/backend/core/internal/conf"
	"github.com/lanyulei/reborn/backend/kit/netguard"

	"github.com/openai/openai-go/v3"
	"github.com/openai/openai-go/v3/option"
	"github.com/openai/openai-go/v3/packages/param"
)

// embedding 客户端参数。
const (
	defaultEmbedTimeout   = 30 * time.Second
	embedConnectTimeout   = 3 * time.Second
	embedMaxInputChars    = 8000
	embedResponseHeaderTO = 60 * time.Second
)

// 编译期断言锁住 biz 契约。
var _ biz.Embedder = (*EmbeddingClient)(nil)

// EmbeddingClient OpenAI 兼容 /v1/embeddings 客户端。
type EmbeddingClient struct {
	client  openai.Client
	model   string
	enabled bool
	timeout time.Duration
	// noDims 端点不接受 dimensions 参数时置位，此后不再携带（结果维度仍须为 1024，由 biz 校验）。
	noDims atomic.Bool
}

// NewEmbedder new an EmbeddingClient；api_key 为空时构造停用客户端。policy 是 base_url 的出站策略（配置 outbound，
// kit/netguard）：每次建连对解析出的地址判定；经 HTTPS_PROXY 出站时判定的是代理的地址。
func NewEmbedder(c *conf.Knowledge, policy netguard.Policy) *EmbeddingClient {
	e := c.GetEmbedding()
	timeout := defaultEmbedTimeout
	if d := e.GetTimeout(); d != nil && d.AsDuration() > 0 {
		timeout = d.AsDuration()
	}
	httpClient := &http.Client{Transport: netguard.NewDialer(policy, embedConnectTimeout).Transport(&http.Transport{
		Proxy:        http.ProxyFromEnvironment,
		MaxIdleConns: 8, MaxIdleConnsPerHost: 4, IdleConnTimeout: 90 * time.Second,
		TLSHandshakeTimeout:   embedConnectTimeout,
		ResponseHeaderTimeout: embedResponseHeaderTO,
	})}
	opts := []option.RequestOption{option.WithAPIKey(e.GetApiKey()), option.WithHTTPClient(httpClient), option.WithMaxRetries(1)}
	if base := strings.TrimSpace(e.GetBaseUrl()); base != "" {
		opts = append(opts, option.WithBaseURL(base))
	}
	return &EmbeddingClient{client: openai.NewClient(opts...), model: e.GetModel(), enabled: e.GetApiKey() != "" && e.GetModel() != "", timeout: timeout}
}

// Enabled implements biz.Embedder.
func (c *EmbeddingClient) Enabled() bool { return c.enabled }

// Model implements biz.Embedder.
func (c *EmbeddingClient) Model() string { return c.model }

// Embed implements biz.Embedder：先带 dimensions=1024 请求；端点以 400 / 422 拒绝时去掉该参数重试，重试得到期望维度才记住。
func (c *EmbeddingClient) Embed(ctx context.Context, texts []string) ([][]float32, error) {
	if !c.enabled {
		return nil, errors.New("knowledge: embedding not configured")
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
	if err != nil && withDims && errors.As(err, &apiErr) && rejectsDimensions(apiErr.StatusCode) {
		// 只有去掉参数后确实拿到了期望维度的向量，才认定端点不支持 dimensions 并记住；否则下次仍带参数请求。
		if out, err = c.call(ctx, inputs, false); err == nil && hasDimensions(out, biz.EmbeddingDimensions) {
			c.noDims.Store(true)
		}
	}
	return out, err
}

// rejectsDimensions 报告状态码是否表示「请求参数不被接受」（400 / 422）。限流（429）、超时（408）、鉴权（401 / 403）
// 等与 dimensions 参数无关，不触发去参重试，更不能据此永久停用该参数。
func rejectsDimensions(status int) bool {
	return status == http.StatusBadRequest || status == http.StatusUnprocessableEntity
}

// hasDimensions 报告返回的向量是否全部为期望维度。
func hasDimensions(vecs [][]float32, dims int) bool {
	for _, v := range vecs {
		if len(v) != dims {
			return false
		}
	}
	return len(vecs) > 0
}

func (c *EmbeddingClient) call(ctx context.Context, inputs []string, withDims bool) ([][]float32, error) {
	params := openai.EmbeddingNewParams{
		Input:          openai.EmbeddingNewParamsInputUnion{OfArrayOfStrings: inputs},
		Model:          openai.EmbeddingModel(c.model),
		EncodingFormat: openai.EmbeddingNewParamsEncodingFormatFloat,
	}
	if withDims {
		params.Dimensions = param.NewOpt(int64(biz.EmbeddingDimensions))
	}
	resp, err := c.client.Embeddings.New(ctx, params)
	if err != nil {
		return nil, err
	}
	if len(resp.Data) != len(inputs) {
		return nil, fmt.Errorf("knowledge: embedding returned %d vectors for %d inputs", len(resp.Data), len(inputs))
	}
	out := make([][]float32, len(inputs))
	for _, d := range resp.Data {
		if d.Index < 0 || int(d.Index) >= len(inputs) {
			return nil, fmt.Errorf("knowledge: embedding index %d out of range", d.Index)
		}
		vec := make([]float32, len(d.Embedding))
		for i, f := range d.Embedding {
			vec[i] = float32(f)
		}
		out[d.Index] = vec
	}
	return out, nil
}
