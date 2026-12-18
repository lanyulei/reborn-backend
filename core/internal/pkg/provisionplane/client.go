// Package provisionplane core 访问资源编排执行引擎（backend/provision）内部接口的客户端：实时候选项查询、云账号
// 连通性检查、栈状态的导出 / 预检 / 迁入（kit/provisioncontract 的 Internal* 路径）。请求带 kit/planeid 签名身份头，密钥与引擎的
// server.internal_key 相同（REBORN_PROVISION_INTERNAL_KEY）。这三件事只有持有主密钥的引擎做得了，其余协作仍走数据库。
package provisionplane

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

	"github.com/google/wire"

	kerrors "github.com/go-kratos/kratos/v3/errors"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/provision"
	"github.com/lanyulei/reborn/backend/core/internal/conf"
	"github.com/lanyulei/reborn/backend/kit/planeid"
	pc "github.com/lanyulei/reborn/backend/kit/provisioncontract"
)

// ProviderSet is provisionplane providers.
var ProviderSet = wire.NewSet(New, wire.Bind(new(biz.PlaneGateway), new(*Client)), wire.Bind(new(biz.AccountVerifier), new(*Client)))

const (
	dialTimeout = 5 * time.Second
	// optionsTimeout 候选项查询的整体时限：引擎查云一次至多 3 秒。
	optionsTimeout = 8 * time.Second
	// stateTimeout 导出 / 迁入的整体时限：引擎要解压 / 加密状态文件、迁入时还要核对资源归属。
	stateTimeout = 30 * time.Second
	// exportHeaderTimeout 等响应头的时限（响应体可能较大，另计）。
	exportHeaderTimeout = stateTimeout
	// maxOptionsBytes / maxStateBytes / maxErrorBytes 应答体上限。
	maxOptionsBytes = 4 << 20
	maxStateBytes   = pc.MaxExportBytes + (1 << 20)
	maxErrorBytes   = 4 << 10
)

// Client 引擎内部接口客户端。未配置（地址或密钥为空）时 Configured 为假：候选项、状态导出 / 迁入不可用。
type Client struct {
	base    *url.URL
	signer  *planeid.Signer
	options *http.Client
	state   *http.Client
	log     *slog.Logger
	now     func() time.Time
}

// New 构造客户端。provision.engine_addr 为空或 internal_key 不足 32 字节 = 未配置（只影响这几项功能，不阻断 core
// 启动）。地址形态不合法即装配失败。
func New(c *conf.Provision, logger *slog.Logger) (*Client, error) {
	cl := &Client{log: logger, now: time.Now}
	raw := strings.TrimSpace(c.GetEngineAddr())
	if raw == "" {
		logger.Info("provision.engine_addr is empty: live options and state export/import are disabled until the engine address is configured")
		return cl, nil
	}
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") || u.User != nil {
		return nil, fmt.Errorf("provision.engine_addr %q is not a valid http(s) address", raw)
	}
	keys, err := planeid.ParseKeyring(c.GetInternalKey())
	if err != nil || keys.Empty() {
		logger.Error("provision.internal_key is missing or shorter than 32 bytes: live options and state export/import are disabled")
		return cl, nil
	}
	cl.base = &url.URL{Scheme: u.Scheme, Host: u.Host}
	cl.signer = planeid.NewSigner(keys)
	transport := &http.Transport{
		Proxy:                 nil,
		DialContext:           (&net.Dialer{Timeout: dialTimeout, KeepAlive: 30 * time.Second}).DialContext,
		ResponseHeaderTimeout: exportHeaderTimeout,
		DisableCompression:    true,
	}
	cl.options = &http.Client{Transport: transport, Timeout: optionsTimeout, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	cl.state = &http.Client{Transport: transport, Timeout: stateTimeout, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	return cl, nil
}

// Configured implements biz.PlaneGateway：是否配置了引擎地址与密钥。
func (c *Client) Configured() bool { return c.base != nil && c.signer != nil }

// Options implements biz.PlaneGateway.
func (c *Client) Options(ctx context.Context, req pc.OptionsRequest) (*pc.OptionsResponse, error) {
	resp, err := c.call(ctx, c.options, http.MethodPost, pc.InternalOptionsPath, "", req, "")
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	var out pc.OptionsResponse
	if err := json.NewDecoder(io.LimitReader(resp.Body, maxOptionsBytes)).Decode(&out); err != nil {
		return nil, planeError(http.StatusBadGateway, pc.InternalReasonUnavailable, "the engine returned an unreadable response")
	}
	return &out, nil
}

// VerifyAccount implements biz.AccountVerifier：云账号凭据的连通性检查。引擎要调两次云接口（各至多 3 秒），
// 与候选项查询用同一个时限。
func (c *Client) VerifyAccount(ctx context.Context, accountID string) (*pc.AccountVerifyResponse, error) {
	resp, err := c.call(ctx, c.options, http.MethodPost, pc.InternalAccountVerifyPath, accountID, nil, "")
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	var out pc.AccountVerifyResponse
	if err := json.NewDecoder(io.LimitReader(resp.Body, maxErrorBytes)).Decode(&out); err != nil {
		return nil, planeError(http.StatusBadGateway, pc.InternalReasonUnavailable, "the engine returned an unreadable response")
	}
	return &out, nil
}

// ExportState implements biz.PlaneGateway。返回导出的 tar.gz（含敏感值：调用方不得把它写进日志）。
func (c *Client) ExportState(ctx context.Context, stackID, userID string) ([]byte, error) {
	req, err := c.request(ctx, http.MethodGet, pc.InternalStatePath, stackID, nil, userID)
	if err != nil {
		return nil, err
	}
	resp, err := c.state.Do(req)
	if err != nil {
		return nil, c.unreachable(ctx, "export", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return nil, c.statusError(resp, "export")
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxStateBytes+1))
	if err != nil {
		return nil, planeError(0, pc.InternalReasonUnavailable, "reading the exported archive failed")
	}
	if len(data) > maxStateBytes {
		return nil, planeError(http.StatusBadGateway, pc.InternalReasonTooLarge, "the exported archive is too large")
	}
	return data, nil
}

// InspectState implements biz.PlaneGateway.
func (c *Client) InspectState(ctx context.Context, stackID string, raw []byte) (*pc.StateInspectResponse, error) {
	resp, err := c.call(ctx, c.state, http.MethodPost, pc.InternalStateInspectPath, stackID, raw, "")
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	var out pc.StateInspectResponse
	if err := json.NewDecoder(io.LimitReader(resp.Body, maxOptionsBytes)).Decode(&out); err != nil {
		return nil, planeError(http.StatusBadGateway, pc.InternalReasonUnavailable, "the engine returned an unreadable response")
	}
	return &out, nil
}

// ImportState implements biz.PlaneGateway.
func (c *Client) ImportState(ctx context.Context, stackID, userID string, raw []byte) (*pc.StateImportResponse, error) {
	resp, err := c.call(ctx, c.state, http.MethodPost, pc.InternalStatePath, stackID, raw, userID)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	var out pc.StateImportResponse
	if err := json.NewDecoder(io.LimitReader(resp.Body, maxOptionsBytes)).Decode(&out); err != nil {
		return nil, planeError(http.StatusBadGateway, pc.InternalReasonUnavailable, "the engine returned an unreadable response")
	}
	return &out, nil
}

// call 发一个请求并要求 200：body 是 JSON 对象（带 Content-Type）或原始字节（状态文件）；stackID 拼进 {id}
// （连通性检查的 {id} 是云账号的标识）。
func (c *Client) call(ctx context.Context, hc *http.Client, method, path, stackID string, body any, userID string) (*http.Response, error) {
	if !c.Configured() {
		return nil, biz.ErrPlaneUnavailable
	}
	var payload []byte
	switch b := body.(type) {
	case nil:
	case []byte:
		payload = b
	default:
		var err error
		if payload, err = json.Marshal(b); err != nil {
			return nil, err
		}
	}
	req, err := c.request(ctx, method, path, stackID, payload, userID)
	if err != nil {
		return nil, err
	}
	if _, raw := body.([]byte); !raw && body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := hc.Do(req)
	if err != nil {
		return nil, c.unreachable(ctx, "call", err)
	}
	if resp.StatusCode != http.StatusOK {
		return nil, c.statusError(resp, "call")
	}
	return resp, nil
}

// request 构造带签名身份头的请求：签名绑定方法 + URI + 请求体摘要。导出不带请求体。
func (c *Client) request(ctx context.Context, method, path, stackID string, body []byte, userID string) (*http.Request, error) {
	target := *c.base
	target.Path = strings.ReplaceAll(path, "{id}", url.PathEscape(stackID))
	req, err := http.NewRequestWithContext(ctx, method, target.String(), bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	if err := c.signer.SignRequest(req, planeid.Identity{UserID: userID, Service: pc.InternalService, IssuedAt: c.now().Unix()}, body); err != nil {
		return nil, err
	}
	return req, nil
}

// unreachable 网络层失败：按引擎不可用返回，细节只进日志（不打印地址里的用户信息——构造时已拒绝）。
func (c *Client) unreachable(ctx context.Context, what string, err error) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	c.log.WarnContext(ctx, "provision engine internal request failed", "what", what, "error", err)
	return planeError(0, pc.InternalReasonUnavailable, "the provisioning engine is unreachable")
}

// statusError 把引擎的错误体映射成资源编排域的业务错误。
func (c *Client) statusError(resp *http.Response, what string) error {
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, maxErrorBytes))
	var body pc.InternalError
	if err := json.Unmarshal(raw, &body); err != nil || body.Reason == "" {
		return planeError(http.StatusBadGateway, pc.InternalReasonUnavailable, fmt.Sprintf("the engine returned HTTP %d", resp.StatusCode))
	}
	c.log.InfoContext(resp.Request.Context(), "provision engine refused a request", "what", what, "reason", body.Reason, "status", resp.StatusCode)
	return planeError(resp.StatusCode, body.Reason, body.Message)
}

// planeError 引擎错误 → 业务错误：原因码决定错误码，说明原样带给用户（引擎保证不含凭据与状态内容）。
func planeError(status int, reason, message string) error {
	base := biz.ErrPlaneUnavailable
	switch reason {
	case pc.InternalReasonNotFound:
		base = biz.ErrNotFound
	case pc.InternalReasonDenied:
		base = biz.ErrForbidden
	case pc.InternalReasonInvalid:
		base = biz.ErrInvalid
	case pc.InternalReasonConflict:
		base = biz.ErrStackBusy
	case pc.InternalReasonUnavailable, pc.InternalReasonTooLarge:
		base = biz.ErrPlaneUnavailable
	default:
		if status == http.StatusUnauthorized || status == http.StatusForbidden {
			base = biz.ErrPlaneUnavailable // core 与引擎的密钥不一致：是部署问题
			message = "the engine rejected core's internal identity; check that provision.internal_key matches the engine's server.internal_key"
		}
	}
	return kerrors.New(int(base.Code), base.Reason, message)
}
