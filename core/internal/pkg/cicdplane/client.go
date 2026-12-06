// Package cicdplane core 访问持续交付引擎（backend/cicd）内部接口的客户端。目前只有一个用途：调试终端——把浏览器的
// WebSocket 中继到执行节点接入的那个引擎实例（InternalDebugPath）。请求带 kit/planeid 签名身份头，密钥与引擎的
// server.internal_key 相同（REBORN_CICD_INTERNAL_KEY）。
package cicdplane

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cicd"
	"github.com/lanyulei/reborn/backend/core/internal/conf"
	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
	"github.com/lanyulei/reborn/backend/kit/planeid"

	"github.com/coder/websocket"
	kerrors "github.com/go-kratos/kratos/v3/errors"
	"github.com/google/wire"
)

// ProviderSet is cicdplane providers.
var ProviderSet = wire.NewSet(New, wire.Bind(new(biz.DebugPlane), new(*Client)))

const (
	dialTimeout = 5 * time.Second
	// handshakeTimeout WebSocket 建连（含引擎侧查会话）的时限。
	handshakeTimeout = 15 * time.Second
)

// Client 引擎内部接口客户端。未配置（地址或密钥为空）时 Configured 为假，调试终端返回 409。
type Client struct {
	base   *url.URL
	signer *planeid.Signer
	http   *http.Client
	log    *slog.Logger
	now    func() time.Time
}

// New 构造客户端。cicd.engine_addr 为空或 internal_key 不足 32 字节 = 未配置（只影响调试终端，不阻断 core 启动）。
// 地址形态不合法即装配失败。
func New(c *conf.Cicd, logger *slog.Logger) (*Client, error) {
	cl := &Client{log: logger, now: time.Now}
	raw := strings.TrimSpace(c.GetEngineAddr())
	if raw == "" {
		logger.Info("cicd.engine_addr is empty: the debug terminal is disabled until the engine address is configured")
		return cl, nil
	}
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") || u.User != nil {
		return nil, fmt.Errorf("cicd.engine_addr %q is not a valid http(s) address", raw)
	}
	keys, err := planeid.ParseKeyring(c.GetInternalKey())
	if err != nil || keys.Empty() {
		logger.Error("cicd.internal_key is missing or shorter than 32 bytes: the debug terminal is disabled")
		return cl, nil
	}
	cl.base = &url.URL{Scheme: u.Scheme, Host: u.Host}
	cl.signer = planeid.NewSigner(keys)
	cl.http = &http.Client{
		Transport: &http.Transport{
			Proxy:                 nil,
			DialContext:           (&net.Dialer{Timeout: dialTimeout, KeepAlive: 30 * time.Second}).DialContext,
			ResponseHeaderTimeout: handshakeTimeout,
			DisableCompression:    true,
		},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	return cl, nil
}

// Configured implements biz.DebugPlane.
func (c *Client) Configured() bool { return c.base != nil && c.signer != nil }

// Dial implements biz.DebugPlane：engineAddr 是执行节点接入时登记的实例地址（http(s)://host:port），为空用配置的兜底。
// 只接受 http(s) 形态且不带用户信息 / 路径的地址——它来自数据库，不是用户输入，但仍不允许它把请求导向任意位置。
func (c *Client) Dial(ctx context.Context, engineAddr, sessionID string, id biz.DebugIdentity) (biz.DebugConn, error) {
	if !c.Configured() {
		return nil, biz.ErrDebugUnavailable
	}
	target := *c.base
	if engineAddr != "" {
		u, err := url.Parse(engineAddr)
		if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") || u.User != nil || (u.Path != "" && u.Path != "/") {
			return nil, fmt.Errorf("cicd debug session %s has an invalid engine address", sessionID)
		}
		target = url.URL{Scheme: u.Scheme, Host: u.Host}
	}
	target.Path = cc.InternalDebugPath
	target.RawQuery = url.Values{"session": {sessionID}}.Encode()
	h := http.Header{}
	// WebSocket 升级请求：签名绑定 GET 与含 session 的请求 URI，不绑定请求体。
	err := c.signer.Sign(h, planeid.Identity{UserID: id.UserID, Username: id.Username, Service: "core", ClientIP: id.ClientIP, IssuedAt: c.now().Unix()},
		http.MethodGet, target.RequestURI(), planeid.NoBody)
	if err != nil {
		return nil, err
	}
	dialCtx, cancel := context.WithTimeout(ctx, handshakeTimeout)
	defer cancel()
	conn, resp, err := websocket.Dial(dialCtx, target.String(), &websocket.DialOptions{HTTPClient: c.http, HTTPHeader: h})
	if err != nil {
		if resp != nil && resp.Body != nil {
			_ = resp.Body.Close()
			switch resp.StatusCode {
			case http.StatusNotFound, http.StatusGone:
				return nil, detailUnavailable("the debug session is no longer open on the engine")
			case http.StatusUnauthorized, http.StatusForbidden:
				c.log.ErrorContext(ctx, "cicd engine rejected the internal identity: check that cicd.internal_key matches the engine's server.internal_key")
				return nil, detailUnavailable("the engine rejected core's internal credentials")
			}
			return nil, detailUnavailable(fmt.Sprintf("engine answered %d", resp.StatusCode))
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		c.log.WarnContext(ctx, "cicd engine debug dial failed", "error", err)
		return nil, detailUnavailable("the engine is unreachable")
	}
	conn.SetReadLimit(cc.DebugMaxFrameSize + 16)
	return &debugConn{conn: conn}, nil
}

// detailUnavailable 带说明的 ErrDebugUnavailable（说明里没有地址与密钥）。
func detailUnavailable(msg string) error {
	return kerrors.New(int(biz.ErrDebugUnavailable.Code), biz.ErrDebugUnavailable.Reason, msg)
}

// debugConn 把 WebSocket 适配为 biz.DebugConn；只收发二进制帧。
type debugConn struct {
	conn *websocket.Conn
}

// Read implements biz.DebugConn.
func (d *debugConn) Read(ctx context.Context) ([]byte, error) {
	for {
		typ, data, err := d.conn.Read(ctx)
		if err != nil {
			return nil, err
		}
		if typ == websocket.MessageBinary {
			return data, nil
		}
	}
}

// Write implements biz.DebugConn.
func (d *debugConn) Write(ctx context.Context, frame []byte) error {
	return d.conn.Write(ctx, websocket.MessageBinary, frame)
}

// Close implements biz.DebugConn.
func (d *debugConn) Close() error { return d.conn.CloseNow() }
