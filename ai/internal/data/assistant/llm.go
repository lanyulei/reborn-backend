package data

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	biz "github.com/lanyulei/reborn/backend/ai/internal/biz/assistant"
	"github.com/lanyulei/reborn/backend/ai/internal/conf"
	"github.com/lanyulei/reborn/backend/kit/breaker"
	"github.com/lanyulei/reborn/backend/kit/netguard"

	"github.com/openai/openai-go/v3"
	"github.com/openai/openai-go/v3/option"
	"github.com/openai/openai-go/v3/packages/param"
	"github.com/openai/openai-go/v3/shared"
)

var _ biz.ChatModel = (*ChatModelClient)(nil)

// 模型客户端缺省参数。
const (
	defaultLLMConnectTimeout = 3 * time.Second
	// llmResponseHeaderTimeout 请求发出后等待响应头的上限：上游接受了连接却迟迟不应答时尽早失败，
	// 而不是占着并发名额与会话租约等到单轮超时。
	llmResponseHeaderTimeout = 2 * time.Minute
	// llmStreamIdleTimeout 流式读取中相邻两个分片之间的最长间隔，超过即视为上游卡死并中止。
	llmStreamIdleTimeout = 2 * time.Minute
	// reasoningField OpenAI 兼容端点（GLM/DeepSeek 等）流式增量里的思考字段。
	reasoningField = "reasoning_content"
)

// modelEndpoint 一个模型接入点：自己的客户端（地址 + 密钥）与模型名。熔断按「接入点名:模型名」计。
type modelEndpoint struct {
	// name 接入点名（default / fast / strong / fallback）：日志与熔断键用。
	name   string
	client openai.Client
	model  string
	// noUsage 端点不接受 stream_options（请求用量统计）时置位，此后不再携带。
	noUsage atomic.Bool
}

// breakerKey 熔断键：同一个模型配在两个接入点上各算各的。
func (e *modelEndpoint) breakerKey() string { return e.name + ":" + e.model }

// ChatModelClient 是 biz.ChatModel 的 OpenAI 兼容协议实现（openai-go），带按档位的接入点路由与备用模型：
//   - 档位（ChatRequest.Tier）→ 接入点：缺省档用 llm.model；快速档用 llm.fast（或同端点的 llm.fast_model）；强档用 llm.strong。
//     各档可以配在不同的供应商上；没配的档位回落缺省接入点。
//   - 备用（llm.fallback）：所选接入点不可用——熔断已打开，或请求在产生任何输出之前失败于网络 / 5xx / 限流——时改走备用
//     接入点重试一次，而不是让整轮失败。已经有输出推给调用方之后的失败不重试（重试会让用户看到两段开头）；请求本身被
//     拒绝（4xx）也不重试（换个模型多半一样被拒，且可能是内容问题）。
//
// 出站超时：连接建立 ≤ llm_connect_timeout；整体受调用方 ctx（单轮 timeout）约束——流式生成本身耗时以分钟计，
// AGENTS §7 的 3s 口径在此仅适用于连接阶段。
type ChatModelClient struct {
	// endpoints 档位 → 接入点（"" 为缺省档，恒存在）；fallback 备用接入点（nil = 没有）。
	endpoints map[string]*modelEndpoint
	fallback  *modelEndpoint
	enabled   bool
	schemas   sync.Map // tool name -> cachedSchema（按原文核对，结构变了重新解析）
	// idleTimeout 流式读取的空闲上限（缺省 llmStreamIdleTimeout）。
	idleTimeout time.Duration
	// breaker 按接入点 + 模型的熔断（kit/breaker 缺省：连续 5 次不可用打开 30s，半开放一个探测）。只有 ErrLLMUnavailable 一类
	// （网络、5xx、限流、空闲超时）计失败；模型拒绝请求（4xx，ErrLLMRejected）是这条请求的问题，调用方取消不计。
	// 打开期间直接走备用或返回 ErrLLMUnavailable，不占并发名额与会话租约去等上游。进程内状态，只是优化。
	breaker *breaker.Breaker
	// fallbacks 改走备用接入点的次数（测试与日志用）。
	fallbacks atomic.Int64
}

// errStreamIdle 流式读取空闲超时（内部控制流，经 context cause 传递）。
var errStreamIdle = errors.New("assistant: model stream idle timeout")

// NewChatModel new a ChatModelClient；api_key 为空时构造停用客户端（Stream 报错）。policy 是全部接入点地址的出站策略
// （配置 outbound，kit/netguard）：每次建连对解析出的地址判定；经 HTTPS_PROXY 出站时判定的是代理的地址。
func NewChatModel(c *conf.LLM, policy netguard.Policy) *ChatModelClient {
	connect := defaultLLMConnectTimeout
	if d := c.GetLlmConnectTimeout(); d != nil && d.AsDuration() > 0 {
		connect = d.AsDuration()
	}
	// 各接入点共用一个传输层：连接池按主机分，出站策略只有一份。
	httpClient := &http.Client{Transport: netguard.NewDialer(policy, connect).Transport(&http.Transport{
		// 遵循 HTTPS_PROXY / NO_PROXY：模型接口多在公网，出网要走代理的环境靠它才连得上。
		Proxy:        http.ProxyFromEnvironment,
		MaxIdleConns: 32, MaxIdleConnsPerHost: 8, IdleConnTimeout: 90 * time.Second,
		TLSHandshakeTimeout:   connect,
		ResponseHeaderTimeout: llmResponseHeaderTimeout,
	})}
	build := func(name, baseURL, apiKey, model string) *modelEndpoint {
		opts := []option.RequestOption{option.WithAPIKey(apiKey), option.WithHTTPClient(httpClient), option.WithMaxRetries(1)}
		if base := strings.TrimSpace(baseURL); base != "" {
			opts = append(opts, option.WithBaseURL(base))
		}
		return &modelEndpoint{name: name, client: openai.NewClient(opts...), model: model}
	}
	// derive 由可选的独立接入配置得到接入点：没写 model = 没配；base_url / api_key 留空沿用缺省。
	derive := func(name string, e *conf.ModelEndpoint) *modelEndpoint {
		model := strings.TrimSpace(e.GetModel())
		if model == "" {
			return nil
		}
		baseURL, apiKey := strings.TrimSpace(e.GetBaseUrl()), e.GetApiKey()
		if baseURL == "" {
			baseURL = c.GetBaseUrl()
		}
		if apiKey == "" {
			apiKey = c.GetApiKey()
		}
		return build(name, baseURL, apiKey, model)
	}
	m := &ChatModelClient{
		endpoints:   map[string]*modelEndpoint{"": build("default", c.GetBaseUrl(), c.GetApiKey(), c.GetModel())},
		enabled:     c.GetApiKey() != "",
		idleTimeout: llmStreamIdleTimeout,
		breaker:     breaker.New(modelBreakerConfig()),
	}
	if fast := derive("fast", c.GetFast()); fast != nil {
		m.endpoints[biz.TierFast] = fast
	} else if name := strings.TrimSpace(c.GetFastModel()); name != "" && name != c.GetModel() {
		m.endpoints[biz.TierFast] = build("fast", c.GetBaseUrl(), c.GetApiKey(), name)
	}
	if strong := derive("strong", c.GetStrong()); strong != nil {
		m.endpoints[biz.TierStrong] = strong
	}
	m.fallback = derive("fallback", c.GetFallback())
	return m
}

// endpointFor 按档位选接入点：没配的档位回落缺省。
func (m *ChatModelClient) endpointFor(tier string) *modelEndpoint {
	if e, ok := m.endpoints[tier]; ok {
		return e
	}
	return m.endpoints[""]
}

// ModelFor 某档位实际使用的模型名（启动日志与测试用）。
func (m *ChatModelClient) ModelFor(tier string) string { return m.endpointFor(tier).model }

// modelBreakerConfig 模型熔断参数：kit/breaker 缺省 + 只把「模型不可用」计为失败。
func modelBreakerConfig() breaker.Config {
	cfg := breaker.Default()
	cfg.IsFailure = func(err error) bool {
		var rejected *rejectedError
		return breaker.DefaultIsFailure(err) && !errors.As(err, &rejected)
	}
	return cfg
}

// Stream implements biz.ChatModel：流式读取，content/reasoning 增量经 onDelta
// 推送；工具调用由 SDK 累加器聚合后在结束时一次返回。
func (m *ChatModelClient) Stream(ctx context.Context, req biz.ChatRequest, onDelta func(biz.Delta) error) (*biz.Completion, error) {
	if !m.enabled {
		return nil, biz.ErrDisabled
	}
	primary := m.endpointFor(req.Tier)
	// emitted 是否已有输出推给调用方：有了就不能换接入点重来。
	emitted := false
	forward := func(d biz.Delta) error {
		emitted = true
		return onDelta(d)
	}
	out, err := m.streamVia(ctx, primary, req, forward)
	if err == nil || m.fallback == nil || m.fallback == primary || emitted || !m.shouldFallback(ctx, err) {
		return out, err
	}
	m.fallbacks.Add(1)
	slog.WarnContext(ctx, "assistant: model endpoint unavailable; using the fallback endpoint",
		"endpoint", primary.name, "model", primary.model, "fallback_model", m.fallback.model, "error", err)
	fout, ferr := m.streamVia(ctx, m.fallback, req, forward)
	if ferr != nil {
		// 两边都不行：报原始错误（备用的失败只进日志），调用方看到的仍是「模型不可用」。
		slog.WarnContext(ctx, "assistant: fallback model endpoint failed too", "model", m.fallback.model, "error", ferr)
		return nil, err
	}
	fout.Fallback = true
	return fout, nil
}

// shouldFallback 这次失败是否值得换备用接入点：只有「模型不可用」一类（含熔断已打开）；调用方取消、请求被拒绝不换。
func (m *ChatModelClient) shouldFallback(ctx context.Context, err error) bool {
	if ctx.Err() != nil {
		return false
	}
	var rejected *rejectedError
	if errors.As(err, &rejected) {
		return false
	}
	return errors.Is(err, biz.ErrLLMUnavailable)
}

// streamVia 经一个接入点完成一次请求（过它的熔断）。
func (m *ChatModelClient) streamVia(ctx context.Context, e *modelEndpoint, req biz.ChatRequest, onDelta func(biz.Delta) error) (*biz.Completion, error) {
	if m.breaker == nil {
		return m.streamOnce(ctx, e, req, onDelta)
	}
	var out *biz.Completion
	err := m.breaker.Do(ctx, e.breakerKey(), func(ctx context.Context) error {
		var err error
		out, err = m.streamOnce(ctx, e, req, onDelta)
		return err
	})
	if errors.Is(err, breaker.ErrOpen) {
		return nil, fmt.Errorf("%w: model %s is paused after repeated failures", biz.ErrLLMUnavailable, e.model)
	}
	return out, err
}

// streamOnce 一次完整的流式请求（含去掉 stream_options 的重试）。
func (m *ChatModelClient) streamOnce(ctx context.Context, e *modelEndpoint, req biz.ChatRequest, onDelta func(biz.Delta) error) (*biz.Completion, error) {
	withUsage := !e.noUsage.Load()
	out, started, err := m.stream(ctx, e, req, onDelta, withUsage)
	var rejected *rejectedError
	if err != nil && withUsage && !started && errors.As(err, &rejected) {
		// 请求在产生任何输出前被拒绝：可能是端点不认识 stream_options，去掉它再试一次；
		// 成功则记住，此后不再携带（用量统计只是可观测性，不能因此影响对话）。
		retried, _, rerr := m.stream(ctx, e, req, onDelta, false)
		if rerr != nil {
			return nil, rerr
		}
		e.noUsage.Store(true)
		return retried, nil
	}
	return out, err
}

// stream 发起一次流式请求；started 报告是否已收到过分片（已有输出推给调用方，不可重试）。
func (m *ChatModelClient) stream(ctx context.Context, e *modelEndpoint, req biz.ChatRequest, onDelta func(biz.Delta) error, withUsage bool) (out *biz.Completion, started bool, err error) {
	model := e.model
	params := openai.ChatCompletionNewParams{
		Model:    shared.ChatModel(model),
		Messages: m.messages(req),
		Tools:    m.tools(req.Tools),
	}
	if withUsage {
		params.StreamOptions = openai.ChatCompletionStreamOptionsParam{IncludeUsage: param.NewOpt(true)}
	}
	// 空闲看门狗：相邻分片间隔超过上限即取消本次请求（调用方 ctx 只约束整轮时长）。
	sctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	idle := time.AfterFunc(m.idleTimeout, func() { cancel(errStreamIdle) })
	defer idle.Stop()

	stream := e.client.Chat.Completions.NewStreaming(sctx, params)
	defer func() { _ = stream.Close() }()
	var acc openai.ChatCompletionAccumulator
	var reasoning strings.Builder
	for stream.Next() {
		started = true
		idle.Reset(m.idleTimeout)
		chunk := stream.Current()
		acc.AddChunk(chunk)
		if len(chunk.Choices) == 0 {
			continue
		}
		d := chunk.Choices[0].Delta
		delta := biz.Delta{Text: d.Content}
		if f, ok := d.JSON.ExtraFields[reasoningField]; ok {
			var s string
			if err := json.Unmarshal([]byte(f.Raw()), &s); err == nil && s != "" {
				delta.Reasoning = s
				reasoning.WriteString(s)
			}
		}
		if delta.Text == "" && delta.Reasoning == "" {
			continue
		}
		if err := onDelta(delta); err != nil {
			return nil, started, err
		}
	}
	if err := stream.Err(); err != nil {
		return nil, started, classifyStreamError(ctx, sctx, err)
	}
	if len(acc.Choices) == 0 {
		return nil, started, fmt.Errorf("%w: empty completion", biz.ErrLLMUnavailable)
	}
	choice := acc.Choices[0]
	out = &biz.Completion{
		Content: choice.Message.Content, Reasoning: reasoning.String(), FinishReason: choice.FinishReason,
		PromptTokens: acc.Usage.PromptTokens, CompletionTokens: acc.Usage.CompletionTokens, Model: model,
	}
	for _, tc := range choice.Message.ToolCalls {
		if tc.Type != "" && tc.Type != "function" {
			continue
		}
		out.ToolCalls = append(out.ToolCalls, biz.ToolCallRef{ID: tc.ID, Name: tc.Function.Name, Arguments: tc.Function.Arguments})
	}
	return out, started, nil
}

// classifyStreamError 把流式请求的失败归类：调用方取消原样返回；请求本身被拒绝（4xx，鉴权 /
// 限流 / 超时除外）为 ErrLLMRejected；其余（网络、5xx、限流、空闲超时）为 ErrLLMUnavailable。
// 上游错误细节只随 error 链进日志，不下发客户端。
func classifyStreamError(ctx, sctx context.Context, err error) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if errors.Is(context.Cause(sctx), errStreamIdle) {
		return fmt.Errorf("%w: %v", biz.ErrLLMUnavailable, errStreamIdle)
	}
	var apiErr *openai.Error
	if errors.As(err, &apiErr) && apiErr.StatusCode >= 400 && apiErr.StatusCode < 500 {
		switch apiErr.StatusCode {
		case http.StatusUnauthorized, http.StatusForbidden, http.StatusRequestTimeout, http.StatusTooManyRequests:
		default:
			return &rejectedError{cause: err}
		}
	}
	return fmt.Errorf("%w: %v", biz.ErrLLMUnavailable, err)
}

// rejectedError 模型接口拒绝了请求本身。对外等同 biz.ErrLLMRejected（errors.As 取到的
// kratos 错误即它）；单独成类型是因为 kratos 错误按 code+reason 判等，与 ErrLLMUnavailable
// 无法用 errors.Is 区分。
type rejectedError struct{ cause error }

func (e *rejectedError) Error() string { return biz.ErrLLMRejected.Error() + ": " + e.cause.Error() }
func (e *rejectedError) Unwrap() error { return biz.ErrLLMRejected }

// messages 把领域消息转换为模型协议消息。
func (m *ChatModelClient) messages(req biz.ChatRequest) []openai.ChatCompletionMessageParamUnion {
	out := make([]openai.ChatCompletionMessageParamUnion, 0, len(req.Messages)+1)
	if req.System != "" {
		out = append(out, openai.SystemMessage(req.System))
	}
	for _, msg := range req.Messages {
		switch msg.Role {
		case biz.RoleUser:
			out = append(out, openai.UserMessage(msg.Content))
		case biz.RoleAssistant:
			a := &openai.ChatCompletionAssistantMessageParam{}
			if msg.Content != "" || len(msg.ToolCalls) == 0 {
				a.Content.OfString = param.NewOpt(msg.Content)
			}
			for _, ref := range msg.ToolCalls {
				a.ToolCalls = append(a.ToolCalls, openai.ChatCompletionMessageToolCallUnionParam{
					OfFunction: &openai.ChatCompletionMessageFunctionToolCallParam{
						ID:       ref.ID,
						Function: openai.ChatCompletionMessageFunctionToolCallFunctionParam{Name: ref.Name, Arguments: ref.Arguments},
					},
				})
			}
			out = append(out, openai.ChatCompletionMessageParamUnion{OfAssistant: a})
		case biz.RoleTool:
			out = append(out, openai.ToolMessage(msg.Content, msg.ToolCallID))
		}
	}
	return out
}

// tools 把工具目录转换为模型函数定义；JSON Schema 解析结果按工具名缓存。
func (m *ChatModelClient) tools(specs []biz.ToolSpec) []openai.ChatCompletionToolUnionParam {
	if len(specs) == 0 {
		return nil
	}
	out := make([]openai.ChatCompletionToolUnionParam, 0, len(specs))
	for _, spec := range specs {
		params := m.schema(spec)
		out = append(out, openai.ChatCompletionFunctionTool(shared.FunctionDefinitionParam{
			Name:        spec.Name,
			Description: param.NewOpt(spec.Description),
			Parameters:  params,
		}))
	}
	return out
}

// cachedSchema 一个工具解析好的入参结构，连同它的原文（判断缓存是否还对得上）。
type cachedSchema struct {
	raw    string
	params shared.FunctionParameters
}

// schema 工具入参结构的解析结果，按工具名缓存。缓存要核对原文：工具目录会刷新（core 升级后接口变了）、MCP 工具的结构会随
// 同步变化，只按名字缓存的话模型看到的一直是旧结构，而内核的参数前置校验用的是新结构——两边对不上，模型怎么填都被拦。
func (m *ChatModelClient) schema(spec biz.ToolSpec) shared.FunctionParameters {
	raw := string(spec.InputSchema)
	if v, ok := m.schemas.Load(spec.Name); ok {
		if c := v.(cachedSchema); c.raw == raw {
			return c.params
		}
	}
	var parsed map[string]any
	if err := json.Unmarshal(spec.InputSchema, &parsed); err != nil || parsed == nil {
		parsed = map[string]any{"type": "object", "properties": map[string]any{}}
	}
	params := shared.FunctionParameters(parsed)
	m.schemas.Store(spec.Name, cachedSchema{raw: raw, params: params})
	return params
}
