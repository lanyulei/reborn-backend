// Package aiplane 是 core 访问 AI 数据面（backend/ai）内部接口的客户端，实现 biz/aiplane.Plane：给每个请求签身份头、
// 一元转发与 SSE 流的建立、一次性补全、把数据面的错误体还原为业务错误。协议见 kit/aicontract。
//
// 安全：目标地址只来自配置 ai.addr（不读任何表、没有实例注册表：数据面无状态，多副本经负载均衡任一都对）；
// 不跟随重定向；响应体有上限；身份头每次请求现签（60 秒有效）。
package aiplane

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/aiplane"
	"github.com/lanyulei/reborn/backend/core/internal/conf"
	"github.com/lanyulei/reborn/backend/kit/aicontract"
	"github.com/lanyulei/reborn/backend/kit/planeid"

	"github.com/google/wire"
)

// ProviderSet is aiplane client providers.
var ProviderSet = wire.NewSet(New, wire.Bind(new(biz.Plane), new(*Client)))

const (
	defaultCallTimeout = 30 * time.Second
	// streamHeaderTimeout 流式请求等待数据面响应头的上限（轮次开始前的预检都在这之内）。
	streamHeaderTimeout = 30 * time.Second
	// completeTimeout 一次性补全的上限（数据面另有硬上限）。
	completeTimeout = aicontract.CompleteMaxTimeout + 5*time.Second
	dialTimeout     = 3 * time.Second
	// mcpDiscoverTimeout MCP 工具发现的上限（数据面连外部服务并列工具）。
	mcpDiscoverTimeout = 30 * time.Second
	// maxResponseBytes 一元响应体上限（分页列表与运行详情都远小于它）。
	maxResponseBytes = 16 << 20
	maxErrorBytes    = 64 << 10
)

// Client implements biz.Plane.
type Client struct {
	base   *url.URL
	signer *planeid.Signer
	call   *http.Client
	stream *http.Client
	log    *slog.Logger
}

var _ biz.Plane = (*Client)(nil)

// New 构造客户端。ai.addr 为空 = 未部署；密钥不足 32 字节同样视为未配置（每次调用返回 503 AI_PLANE_UNAVAILABLE，
// 不阻断 core 启动：其余功能照常）。地址形态不合法即装配失败。
func New(c *conf.AI, logger *slog.Logger) (*Client, error) {
	cl := &Client{log: logger}
	raw := strings.TrimSpace(c.GetAddr())
	if raw == "" {
		logger.Info("ai.addr is empty: AI features are disabled until the AI data plane is deployed")
		return cl, nil
	}
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") || u.User != nil {
		return nil, fmt.Errorf("ai.addr %q is not a valid http(s) address", raw)
	}
	keys, err := planeid.ParseKeyring(c.GetInternalKey())
	if err != nil || keys.Empty() {
		logger.Error("ai.internal_key is missing or shorter than 32 bytes: AI data plane calls are disabled")
		return cl, nil
	}
	timeout := defaultCallTimeout
	if d := c.GetTimeout().AsDuration(); d > 0 {
		timeout = d
	}
	transport := func(headerTimeout time.Duration) *http.Transport {
		return &http.Transport{
			Proxy:                 nil,
			DialContext:           (&net.Dialer{Timeout: dialTimeout, KeepAlive: 30 * time.Second}).DialContext,
			MaxIdleConnsPerHost:   32,
			IdleConnTimeout:       90 * time.Second,
			ResponseHeaderTimeout: headerTimeout,
			DisableCompression:    true, // 流式响应不得被压缩缓冲
		}
	}
	noRedirect := func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	cl.base = &url.URL{Scheme: u.Scheme, Host: u.Host}
	cl.signer = planeid.NewSigner(keys)
	cl.call = &http.Client{Transport: transport(timeout), Timeout: timeout, CheckRedirect: noRedirect}
	cl.stream = &http.Client{Transport: transport(streamHeaderTimeout), CheckRedirect: noRedirect}
	return cl, nil
}

// Configured implements biz.Plane.
func (c *Client) Configured() bool { return c.base != nil && c.signer != nil }

// post 发起一次请求；返回未读的响应。连接失败视为数据面不可用。
func (c *Client) post(ctx context.Context, hc *http.Client, id planeid.Identity, path string, body []byte) (*http.Response, error) {
	if !c.Configured() {
		return nil, biz.ErrPlaneUnavailable
	}
	u := *c.base
	u.Path = path
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u.String(), bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	if err := c.signer.SignRequest(req, id, body); err != nil {
		return nil, biz.PlaneUnavailable("sign identity: " + err.Error())
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := hc.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		c.log.WarnContext(ctx, "ai data plane request failed", "path", path, "error", err)
		return nil, biz.PlaneUnavailable("AI service is unreachable")
	}
	return resp, nil
}

// planeError 读取错误响应体并还原为业务错误（reason 是数据面原样透传的错误码，前端契约不变）。
func planeError(resp *http.Response) error {
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, maxErrorBytes))
	var body aicontract.ErrorBody
	if err := json.Unmarshal(raw, &body); err != nil || body.Reason == "" {
		return biz.PlaneError(http.StatusBadGateway, aicontract.ReasonUpstream, fmt.Sprintf("AI service returned HTTP %d", resp.StatusCode), nil)
	}
	if body.Code == 0 {
		body.Code = resp.StatusCode
	}
	return biz.PlaneError(body.Code, body.Reason, body.Message, body.Metadata)
}

func opPath(prefix, operation string) string { return prefix + strings.TrimPrefix(operation, "/") }

// Call implements biz.Plane.
func (c *Client) Call(ctx context.Context, id planeid.Identity, operation string, env *aicontract.Envelope) (json.RawMessage, error) {
	body, err := json.Marshal(env)
	if err != nil {
		return nil, err
	}
	resp, err := c.post(ctx, c.call, id, opPath(aicontract.InternalOpPath, operation), body)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return nil, planeError(resp)
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
	if err != nil {
		return nil, biz.PlaneError(http.StatusBadGateway, aicontract.ReasonUpstream, "read AI service response: "+err.Error(), nil)
	}
	if len(raw) > maxResponseBytes {
		return nil, biz.PlaneError(http.StatusBadGateway, aicontract.ReasonUpstream, "AI service response too large", nil)
	}
	return raw, nil
}

// Stream implements biz.Plane：返回 SSE 响应体；数据面在流建立前拒绝（非 200）即还原为业务错误。
func (c *Client) Stream(ctx context.Context, id planeid.Identity, operation string, env *aicontract.Envelope) (io.ReadCloser, error) {
	body, err := json.Marshal(env)
	if err != nil {
		return nil, err
	}
	resp, err := c.post(ctx, c.stream, id, opPath(aicontract.InternalStreamPath, operation), body)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		defer func() { _ = resp.Body.Close() }()
		return nil, planeError(resp)
	}
	if ct := resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/event-stream") {
		_ = resp.Body.Close()
		return nil, biz.PlaneError(http.StatusBadGateway, aicontract.ReasonUpstream, "AI service did not open an event stream", nil)
	}
	return resp.Body, nil
}

// Complete implements biz.Plane。
func (c *Client) Complete(ctx context.Context, id planeid.Identity, req aicontract.CompleteRequest) (*aicontract.CompleteResponse, error) {
	body, err := json.Marshal(req)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, completeTimeout)
	defer cancel()
	resp, err := c.post(ctx, c.stream, id, aicontract.InternalCompletePath, body)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return nil, planeError(resp)
	}
	var out aicontract.CompleteResponse
	if err := json.NewDecoder(io.LimitReader(resp.Body, maxResponseBytes)).Decode(&out); err != nil {
		return nil, biz.PlaneError(http.StatusBadGateway, aicontract.ReasonUpstream, "read AI service response: "+err.Error(), nil)
	}
	return &out, nil
}

// Status implements biz.Plane：GET 能力状态。
func (c *Client) Status(ctx context.Context, id planeid.Identity) (*aicontract.PlaneStatus, error) {
	if !c.Configured() {
		return nil, biz.ErrPlaneUnavailable
	}
	u := *c.base
	u.Path = aicontract.InternalStatusPath
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return nil, err
	}
	if err := c.signer.SignRequest(req, id, []byte{}); err != nil {
		return nil, biz.PlaneUnavailable("sign identity: " + err.Error())
	}
	resp, err := c.call.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, biz.PlaneUnavailable("AI service is unreachable")
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return nil, planeError(resp)
	}
	var st aicontract.PlaneStatus
	if err := json.NewDecoder(io.LimitReader(resp.Body, maxErrorBytes)).Decode(&st); err != nil {
		return nil, biz.PlaneError(http.StatusBadGateway, aicontract.ReasonUpstream, "read AI service status: "+err.Error(), nil)
	}
	return &st, nil
}

// MCPDiscover implements bizagent.McpDiscoverer：让数据面连上登记的 MCP 服务并返回其工具清单。以 core 服务身份调用；
// 数据面连接失败以 502 AI_MCP_ERROR 返回，这里原样还原给用例层记录。
func (c *Client) MCPDiscover(ctx context.Context, serverID string) (*aicontract.MCPDiscoverResponse, error) {
	body, err := json.Marshal(aicontract.MCPDiscoverRequest{ServerID: serverID})
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, mcpDiscoverTimeout)
	defer cancel()
	id := planeid.Identity{Service: aicontract.ServiceCore, IssuedAt: time.Now().Unix()}
	resp, err := c.post(ctx, c.call, id, aicontract.InternalMCPDiscoverPath, body)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return nil, planeError(resp)
	}
	var out aicontract.MCPDiscoverResponse
	if err := json.NewDecoder(io.LimitReader(resp.Body, maxResponseBytes)).Decode(&out); err != nil {
		return nil, biz.PlaneError(http.StatusBadGateway, aicontract.ReasonUpstream, "read AI service response: "+err.Error(), nil)
	}
	return &out, nil
}
