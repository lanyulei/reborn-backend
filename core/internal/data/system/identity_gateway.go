package data

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/system"
	"github.com/lanyulei/reborn/backend/kit/netguard"
)

// 编译期断言锁住 biz 契约。
var _ biz.IdentityGateway = (*identityGateway)(nil)

const (
	// identityHTTPTimeout 向身份源发一次请求的整体超时。
	identityHTTPTimeout = 10 * time.Second
	// identityMaxBody 身份源响应体的读取上限（令牌与用户信息都很小，超出即视为异常）。
	identityMaxBody = 1 << 20
)

// identityEndpoints 三家平台的固定入口。做成字段是为了测试里指向本地假服务；生产恒为缺省值，不接受配置覆盖
// （密钥只发往平台官方域名）。
type identityEndpoints struct {
	FeishuAccounts string // 授权页与令牌端点
	FeishuOpen     string // 开放接口（用户信息）
	DingtalkLogin  string // 授权页
	DingtalkAPI    string // 开放接口
	WecomLogin     string // 网页登录（扫码 / 桌面端一键授权）
	WecomOAuth     string // 企业微信客户端内的网页授权
	WecomAPI       string // 开放接口
}

func defaultIdentityEndpoints() identityEndpoints {
	return identityEndpoints{
		FeishuAccounts: "https://accounts.feishu.cn",
		FeishuOpen:     "https://open.feishu.cn",
		DingtalkLogin:  "https://login.dingtalk.com",
		DingtalkAPI:    "https://api.dingtalk.com",
		WecomLogin:     "https://login.work.weixin.qq.com",
		WecomOAuth:     "https://open.weixin.qq.com",
		WecomAPI:       "https://qyapi.weixin.qq.com",
	}
}

// identityGateway 与身份源交互的出站网关：HTTP 与 LDAP 连接都经出站地址策略（kit/netguard）。
type identityGateway struct {
	client    *http.Client
	dialer    *netguard.Dialer
	endpoints identityEndpoints

	mu sync.Mutex
	// oidcProviders 按签发方缓存的发现文档与签名公钥集（见 identity_oidc.go）。
	oidcProviders map[string]*oidcEntry
	// wecomTokens 企业微信应用凭证缓存（见 identity_vendor.go）。
	wecomTokens map[string]wecomToken
}

// NewIdentityGateway new an identityGateway.
func NewIdentityGateway(outbound netguard.Policy) *identityGateway {
	return &identityGateway{
		client:        netguard.NewClient(outbound, identityHTTPTimeout),
		dialer:        netguard.NewDialer(outbound, netguard.DefaultDialTimeout),
		endpoints:     defaultIdentityEndpoints(),
		oidcProviders: map[string]*oidcEntry{},
		wecomTokens:   map[string]wecomToken{},
	}
}

// AuthURL implements biz.IdentityGateway.
func (g *identityGateway) AuthURL(ctx context.Context, p *biz.IdentityProvider, secret string, in biz.AuthURLInput) (string, error) {
	switch p.Type {
	case biz.IdentityTypeOIDC:
		return g.oidcAuthURL(ctx, p, secret, in)
	case biz.IdentityTypeFeishu:
		return g.feishuAuthURL(p, in), nil
	case biz.IdentityTypeDingtalk:
		return g.dingtalkAuthURL(p, in), nil
	case biz.IdentityTypeWecom:
		return g.wecomAuthURL(p, in), nil
	default:
		return "", fmt.Errorf("identity provider type %q has no authorize url", p.Type)
	}
}

// Exchange implements biz.IdentityGateway.
func (g *identityGateway) Exchange(ctx context.Context, p *biz.IdentityProvider, secret string, in biz.ExchangeInput) (*biz.ExternalProfile, error) {
	switch p.Type {
	case biz.IdentityTypeOIDC:
		return g.oidcExchange(ctx, p, secret, in)
	case biz.IdentityTypeFeishu:
		return g.feishuExchange(ctx, p, secret, in)
	case biz.IdentityTypeDingtalk:
		return g.dingtalkExchange(ctx, p, secret, in)
	case biz.IdentityTypeWecom:
		return g.wecomExchange(ctx, p, secret, in)
	default:
		return nil, fmt.Errorf("identity provider type %q has no code exchange", p.Type)
	}
}

// PasswordAuth implements biz.IdentityGateway.
func (g *identityGateway) PasswordAuth(ctx context.Context, p *biz.IdentityProvider, secret, username, password string) (*biz.ExternalProfile, error) {
	if p.Type != biz.IdentityTypeLDAP {
		return nil, fmt.Errorf("identity provider type %q has no password authentication", p.Type)
	}
	return g.ldapAuth(ctx, p, secret, username, password)
}

// withQuery 给 base 拼上查询串（按键排序编码）。
func withQuery(base string, q url.Values) string {
	return base + "?" + q.Encode()
}

// doJSON 发一次 JSON 请求并把响应体解码进 out。失败时返回的错误不含请求地址：企业微信把应用 Secret 与
// 凭证放在查询串里，net/http 的错误会带上完整 URL，原样上抛会落进日志。
func (g *identityGateway) doJSON(ctx context.Context, op, method, endpoint string, headers map[string]string, body, out any) error {
	var reader io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			return fmt.Errorf("%s: encode request: %w", op, err)
		}
		reader = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, endpoint, reader)
	if err != nil {
		return fmt.Errorf("%s: build request failed", op)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json; charset=utf-8")
	}
	req.Header.Set("Accept", "application/json")
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := g.client.Do(req)
	if err != nil {
		return fmt.Errorf("%s: %w", op, stripURL(err))
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, identityMaxBody+1))
	if err != nil {
		return fmt.Errorf("%s: read response: %w", op, stripURL(err))
	}
	if len(raw) > identityMaxBody {
		return fmt.Errorf("%s: response is too large", op)
	}
	// 三家平台在业务失败时也常返回 200，错误码在响应体里：先解码，由调用方按各自的字段判定；
	// 解码不了再按 HTTP 状态报错（响应体可能回显请求参数，不带进错误）。
	if derr := json.Unmarshal(raw, out); derr != nil {
		return fmt.Errorf("%s: unexpected response (http %d)", op, resp.StatusCode)
	}
	return nil
}

// stripURL 去掉 *url.Error 里的请求地址，只留底层原因。
func stripURL(err error) error {
	var ue *url.Error
	if errors.As(err, &ue) {
		return ue.Err
	}
	return err
}

// firstNonEmpty 返回第一个非空白的值（去首尾空白）。
func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if v = strings.TrimSpace(v); v != "" {
			return v
		}
	}
	return ""
}
