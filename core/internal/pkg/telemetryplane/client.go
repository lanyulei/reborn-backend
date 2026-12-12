// Package telemetryplane 是 core 访问日志链路数据面（backend/telemetry）内部接口的客户端，实现 biz/telemetry.Plane：
// 给每个请求签身份头、一元转发、把数据面的错误体还原为业务错误。协议见 kit/telemetrycontract。
//
// 安全：目标地址只来自配置 telemetry.addr（不读任何表、没有实例注册表：数据面无状态，多副本经负载均衡任一都对）；
// 不跟随重定向；响应体有上限；身份头每次请求现签（60 秒有效），只带服务身份——用户是谁、能看什么由 core 判定后
// 以数据范围的形式放进信封，数据面不再认用户。
package telemetryplane

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/telemetry"
	"github.com/lanyulei/reborn/backend/core/internal/conf"
	"github.com/lanyulei/reborn/backend/kit/planeid"
	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"

	"github.com/google/wire"
)

// ProviderSet is telemetryplane client providers.
var ProviderSet = wire.NewSet(New, wire.Bind(new(biz.Plane), new(*Client)))

const (
	// defaultCallTimeout 单次调用的上限：数据面的查询硬上限是 30 秒，这里留出往返的余量。
	defaultCallTimeout = 35 * time.Second
	dialTimeout        = 3 * time.Second
	// maxResponseBytes 响应体上限（数据面自己把结果截到 tc.MaxResponseBytes 以内，这里再留一点信封的余量）。
	maxResponseBytes = tc.MaxResponseBytes + 1<<20
	maxErrorBytes    = 64 << 10
)

// Client implements biz.Plane.
type Client struct {
	base   *url.URL
	signer *planeid.Signer
	http   *http.Client
	log    *slog.Logger
}

var _ biz.Plane = (*Client)(nil)

// New 构造客户端。telemetry.addr 为空 = 未部署；密钥不足 32 字节同样视为未配置（每次调用返回 503
// TELEMETRY_PLANE_UNAVAILABLE，不阻断 core 启动：其余功能照常）。地址形态不合法即装配失败。
func New(c *conf.Telemetry, logger *slog.Logger) (*Client, error) {
	cl := &Client{log: logger}
	raw := strings.TrimSpace(c.GetAddr())
	if raw == "" {
		logger.Info("telemetry.addr is empty: log and trace queries are disabled until the telemetry data plane is deployed")
		return cl, nil
	}
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") || u.User != nil {
		return nil, fmt.Errorf("telemetry.addr %q is not a valid http(s) address", raw)
	}
	keys, err := planeid.ParseKeyring(c.GetInternalKey())
	if err != nil || keys.Empty() {
		logger.Error("telemetry.internal_key is missing or shorter than 32 bytes: telemetry data plane calls are disabled")
		return cl, nil
	}
	timeout := defaultCallTimeout
	if d := c.GetTimeout().AsDuration(); d > 0 {
		timeout = d
	}
	cl.base = &url.URL{Scheme: u.Scheme, Host: u.Host}
	cl.signer = planeid.NewSigner(keys)
	cl.http = &http.Client{
		Transport: &http.Transport{
			Proxy:                 nil,
			DialContext:           (&net.Dialer{Timeout: dialTimeout, KeepAlive: 30 * time.Second}).DialContext,
			MaxIdleConnsPerHost:   32,
			IdleConnTimeout:       90 * time.Second,
			ResponseHeaderTimeout: timeout,
		},
		Timeout:       timeout,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	return cl, nil
}

// Configured implements biz.Plane.
func (c *Client) Configured() bool { return c.base != nil && c.signer != nil }

// do 签名并发起一次请求，返回成功响应的正文。连接失败视为数据面不可用；ctx 已取消 / 超时原样返回 ctx.Err()。
func (c *Client) do(ctx context.Context, method, path string, body []byte) ([]byte, error) {
	if !c.Configured() {
		return nil, biz.ErrPlaneUnavailable
	}
	u := *c.base
	u.Path = path
	var reader io.Reader
	if method != http.MethodGet {
		reader = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, u.String(), reader)
	if err != nil {
		return nil, err
	}
	id := planeid.Identity{Service: tc.ServiceCore, IssuedAt: time.Now().Unix()}
	if err := c.signer.SignRequest(req, id, body); err != nil {
		return nil, biz.PlaneUnavailable("sign identity: " + err.Error())
	}
	if method != http.MethodGet {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.http.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		// 客户端自己的超时（telemetry.timeout 配得比查询超时短）先于 ctx 到点：这是查询超时，不是数据面不可用。
		// 连接阶段的超时不算：那是数据面连不上。
		var ne net.Error
		var oe *net.OpError
		if errors.As(err, &ne) && ne.Timeout() && (!errors.As(err, &oe) || oe.Op != "dial") {
			return nil, biz.ErrQueryTimeout
		}
		c.log.WarnContext(ctx, "telemetry data plane request failed", "path", path, "error", err)
		return nil, biz.PlaneUnavailable("the telemetry data plane is unreachable")
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return nil, planeError(resp)
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, biz.PlaneUnavailable("read telemetry data plane response: " + err.Error())
	}
	if len(raw) > maxResponseBytes {
		return nil, biz.PlaneUnavailable("telemetry data plane response is too large")
	}
	return raw, nil
}

// planeError 读取错误响应体并还原为业务错误：reason 是数据面原样透传的错误码，状态码取契约里该 reason 对应的值
// （契约不认识的 reason 用响应的状态码）。读不出合法错误体（网关的错误页等）一律按数据面不可用处理。
func planeError(resp *http.Response) error {
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, maxErrorBytes))
	var body tc.ErrorBody
	if err := json.Unmarshal(raw, &body); err != nil || body.Reason == "" {
		return biz.PlaneUnavailable(fmt.Sprintf("the telemetry data plane returned HTTP %d", resp.StatusCode))
	}
	// 身份头被拒（密钥不一致、时钟偏差）是部署问题，不是调用者的 401：对外仍是数据面不可用。
	if body.Reason == tc.ReasonIdentityInvalid {
		return biz.PlaneUnavailable("the telemetry data plane rejected the internal identity; check telemetry.internal_key and clock skew")
	}
	code, ok := tc.ReasonStatus(body.Reason)
	if !ok {
		code = resp.StatusCode
	}
	return biz.PlaneError(code, body.Reason, body.Message)
}

// Call implements biz.Plane.
func (c *Client) Call(ctx context.Context, op string, env *tc.Envelope) (json.RawMessage, error) {
	body, err := json.Marshal(env)
	if err != nil {
		return nil, err
	}
	return c.do(ctx, http.MethodPost, tc.OpPath(op), body)
}

// Status implements biz.Plane：GET 能力状态。
func (c *Client) Status(ctx context.Context) (*tc.PlaneStatus, error) {
	raw, err := c.do(ctx, http.MethodGet, tc.OpPath(tc.OpStatus), []byte{})
	if err != nil {
		return nil, err
	}
	var st tc.PlaneStatus
	if err := json.Unmarshal(raw, &st); err != nil {
		return nil, biz.PlaneUnavailable("read telemetry data plane status: " + err.Error())
	}
	return &st, nil
}
