// Package core 是 AI 数据面访问 core 内部接口（/internal/v1/plane/*，协议见 kit/aicontract）的客户端：工具目录
// （带版本缓存）、机器令牌、账号描述与可用工具、显示名、故障快照与成员身份。它实现 assistant 域的
// PermissionSource / ActorDescriber / ContextProvider / CatalogSource 与 agent 域的 Accounts / Incidents：
// 用户请求带来的信息（信封里的可用工具、操作者、页内上下文）优先从 ctx 取，没有（无人值守的运行器）再问 core。
//
// 安全：目标地址只来自配置 plane.core_addr；每个请求现签服务身份头（Service=ai）；不跟随重定向；响应体有上限。
package core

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
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	bizagent "github.com/lanyulei/reborn/backend/ai/internal/biz/agent"
	bizassistant "github.com/lanyulei/reborn/backend/ai/internal/biz/assistant"
	"github.com/lanyulei/reborn/backend/ai/internal/conf"
	"github.com/lanyulei/reborn/backend/ai/internal/service/identity"
	incidentv1 "github.com/lanyulei/reborn/backend/core/api/incident/v1"
	systemv1 "github.com/lanyulei/reborn/backend/core/api/system/v1"
	"github.com/lanyulei/reborn/backend/kit/aicontract"
	"github.com/lanyulei/reborn/backend/kit/idgen"
	"github.com/lanyulei/reborn/backend/kit/planeid"

	kerrors "github.com/go-kratos/kratos/v3/errors"
	"github.com/google/wire"
)

// ProviderSet is core-client providers：一个客户端实现两域的全部跨服务窄接口。
var ProviderSet = wire.NewSet(
	NewClient,
	wire.Bind(new(bizassistant.PermissionSource), new(*Client)),
	wire.Bind(new(bizassistant.ActorDescriber), new(*Client)),
	wire.Bind(new(bizassistant.ContextProvider), new(*Client)),
	wire.Bind(new(bizassistant.CatalogSource), new(*Client)),
	wire.Bind(new(bizagent.Accounts), new(*Client)),
	wire.Bind(new(bizagent.Incidents), new(*Client)),
)

const (
	callTimeout     = 10 * time.Second
	dialTimeout     = 3 * time.Second
	maxBodyBytes    = 16 << 20
	maxErrorBytes   = 64 << 10
	namesChunk      = 500
	versionSyncWait = 3 * time.Second
	defaultRefresh  = time.Minute
	// lookupTTL 账号 / 故障查询的缓存时长；lookupCacheMax 条目上限。
	lookupTTL      = 15 * time.Second
	lookupCacheMax = 4096
)

// ErrUnavailable core 不可达或内部接口未配置密钥（调用方按暂时性失败处理）。
var ErrUnavailable = kerrors.ServiceUnavailable(aicontract.ReasonPlaneUnavailable, "core is unreachable")

// Client core 内部接口客户端。
type Client struct {
	base    *url.URL
	key     []byte
	http    *http.Client
	log     *slog.Logger
	now     func() time.Time
	refresh time.Duration

	catalog   atomic.Pointer[catalogSnapshot]
	refreshMu sync.Mutex
	// actors / incidents 只读查询的短时缓存（键：userID|menu、incidentID|userID）。
	actors    *ttlCache[*aicontract.ActorResponse]
	incidents *ttlCache[*aicontract.IncidentResponse]
}

type catalogSnapshot struct {
	version string
	tools   bizassistant.ToolCatalog
	byName  map[string]int
	codes   map[string]string // name → code
	fetched time.Time
}

var (
	_ bizassistant.PermissionSource = (*Client)(nil)
	_ bizassistant.ActorDescriber   = (*Client)(nil)
	_ bizassistant.ContextProvider  = (*Client)(nil)
	_ bizassistant.CatalogSource    = (*Client)(nil)
	_ bizagent.Accounts             = (*Client)(nil)
	_ bizagent.Incidents            = (*Client)(nil)
)

// NewClient 构造客户端。core_addr 形态不合法即装配失败；密钥不足 32 字节时可启动，但每次调用都返回 ErrUnavailable
// （与 core 侧的做法一致：不阻断进程，探活与指标可用）。
func NewClient(p *conf.Plane, logger *slog.Logger) (*Client, error) {
	raw := strings.TrimSpace(p.GetCoreAddr())
	if raw == "" {
		raw = "http://127.0.0.1:8010"
	}
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") || u.User != nil {
		return nil, fmt.Errorf("plane.core_addr %q is not a valid http(s) address", raw)
	}
	key := []byte(p.GetInternalKey())
	if len(key) < planeid.MinInternalKeyBytes {
		if len(key) > 0 {
			logger.Error("plane.internal_key is shorter than 32 bytes: every call to core will fail")
		}
		key = nil
	}
	refresh := defaultRefresh
	if d := p.GetCatalogRefresh().AsDuration(); d > 0 {
		refresh = d
	}
	return &Client{
		base: &url.URL{Scheme: u.Scheme, Host: u.Host}, key: key, log: logger, now: time.Now, refresh: refresh,
		actors:    newTTLCache[*aicontract.ActorResponse](lookupTTL, lookupCacheMax, time.Now),
		incidents: newTTLCache[*aicontract.IncidentResponse](lookupTTL, lookupCacheMax, time.Now),
		http: &http.Client{
			Timeout: callTimeout,
			Transport: &http.Transport{
				Proxy: nil, DialContext: (&net.Dialer{Timeout: dialTimeout, KeepAlive: 30 * time.Second}).DialContext,
				MaxIdleConnsPerHost: 16, IdleConnTimeout: 90 * time.Second,
			},
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
	}, nil
}

// RefreshInterval 工具目录的刷新周期（worker 循环用）。
func (c *Client) RefreshInterval() time.Duration { return c.refresh }

// do 发一次请求：签服务身份头，解析 2xx 的 JSON 响应到 out（可为 nil）；非 2xx 按错误体还原为业务错误。
// 返回响应头（ETag 用）。
func (c *Client) do(ctx context.Context, method, path string, in, out any, header http.Header) (http.Header, int, error) {
	if c.key == nil {
		return nil, 0, ErrUnavailable
	}
	var body io.Reader
	if in != nil {
		raw, err := json.Marshal(in)
		if err != nil {
			return nil, 0, err
		}
		body = bytes.NewReader(raw)
	}
	u := *c.base
	u.Path = path
	req, err := http.NewRequestWithContext(ctx, method, u.String(), body)
	if err != nil {
		return nil, 0, err
	}
	for k, v := range header {
		req.Header[k] = v
	}
	if in != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	// RequestID 每次请求唯一：core 的机器令牌接口据此防重放，日志据此关联。
	rid, err := idgen.NewID()
	if err != nil {
		return nil, 0, err
	}
	id := planeid.Identity{Service: aicontract.ServiceAI, RequestID: rid, IssuedAt: c.now().Unix()}
	if err := planeid.Sign(req.Header, c.key, id); err != nil {
		return nil, 0, err
	}
	resp, err := c.http.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return nil, 0, ctx.Err()
		}
		c.log.WarnContext(ctx, "core request failed", "path", path, "error", err)
		return nil, 0, ErrUnavailable
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode == http.StatusNotModified {
		return resp.Header, resp.StatusCode, nil
	}
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return resp.Header, resp.StatusCode, planeError(resp)
	}
	if out != nil {
		if err := json.NewDecoder(io.LimitReader(resp.Body, maxBodyBytes)).Decode(out); err != nil {
			return resp.Header, resp.StatusCode, kerrors.New(502, aicontract.ReasonUpstream, "core returned an unreadable response: "+err.Error())
		}
	}
	return resp.Header, resp.StatusCode, nil
}

func planeError(resp *http.Response) error {
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, maxErrorBytes))
	var body aicontract.ErrorBody
	if err := json.Unmarshal(raw, &body); err != nil || body.Reason == "" {
		return kerrors.New(502, aicontract.ReasonUpstream, fmt.Sprintf("core returned HTTP %d", resp.StatusCode))
	}
	if body.Code == 0 {
		body.Code = resp.StatusCode
	}
	return kerrors.New(body.Code, body.Reason, body.Message).WithMetadata(body.Metadata)
}

// ---------------------------------------------------------------------------
// 工具目录
// ---------------------------------------------------------------------------

// Catalog implements bizassistant.CatalogSource：当前缓存（还没拉到过为空目录）。
func (c *Client) Catalog() bizassistant.ToolCatalog {
	if s := c.catalog.Load(); s != nil {
		return s.tools
	}
	return nil
}

// Version 当前缓存的目录版本（空 = 未加载）。
func (c *Client) Version() string {
	if s := c.catalog.Load(); s != nil {
		return s.version
	}
	return ""
}

// Refresh 按版本条件拉取工具目录；返回是否有变化。worker 循环定期调用，请求发现版本不一致时也调用。
func (c *Client) Refresh(ctx context.Context) (bool, error) {
	c.refreshMu.Lock()
	defer c.refreshMu.Unlock()
	header := http.Header{}
	if s := c.catalog.Load(); s != nil && s.version != "" {
		header.Set("If-None-Match", `"`+s.version+`"`)
	}
	var cat aicontract.ToolCatalog
	_, status, err := c.do(ctx, http.MethodGet, aicontract.PlaneToolCatalogPath, nil, &cat, header)
	if err != nil {
		return false, err
	}
	if status == http.StatusNotModified {
		return false, nil
	}
	snap := &catalogSnapshot{version: cat.Version, tools: cat.Tools, byName: make(map[string]int, len(cat.Tools)), codes: make(map[string]string, len(cat.Tools)), fetched: c.now()}
	for i, t := range cat.Tools {
		snap.byName[t.Name] = i
		snap.codes[t.Name] = t.Code
	}
	c.catalog.Store(snap)
	c.log.InfoContext(ctx, "tool catalog refreshed", "version", cat.Version, "tools", len(cat.Tools))
	return true, nil
}

// ensureVersion 请求带来的目录版本与缓存不一致时同步刷新一次（限时，失败只记日志：用旧目录继续）。
func (c *Client) ensureVersion(ctx context.Context, version string) {
	if version == "" || version == c.Version() {
		return
	}
	rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), versionSyncWait)
	defer cancel()
	if _, err := c.Refresh(rctx); err != nil {
		c.log.WarnContext(ctx, "tool catalog version mismatch and refresh failed", "want", version, "have", c.Version(), "error", err)
	}
}

// codesOf 工具名 → 授权 code（目录里没有的名字忽略）。
func (c *Client) codesOf(names []string) []string {
	s := c.catalog.Load()
	out := make([]string, 0, len(names))
	if s == nil {
		return out
	}
	for _, n := range names {
		if code, ok := s.codes[n]; ok {
			out = append(out, code)
		}
	}
	return out
}

// ---------------------------------------------------------------------------
// assistant：PermissionSource / ActorDescriber / ContextProvider
// ---------------------------------------------------------------------------

// EffectiveOperations implements bizassistant.PermissionSource：请求信封里的可用工具优先；无人值守时问 core。
func (c *Client) EffectiveOperations(ctx context.Context, userID string) ([]string, error) {
	if r := identity.FromContext(ctx); r != nil && r.Identity.UserID == userID && r.HasAllowed {
		c.ensureVersion(ctx, r.CatalogVersion)
		return c.codesOf(r.AllowedTools), nil
	}
	a, err := c.actor(ctx, userID, "")
	if err != nil {
		return nil, err
	}
	if !a.Exists {
		return []string{}, nil
	}
	return c.codesOf(a.AllowedTools), nil
}

// DescribeActor implements bizassistant.ActorDescriber。
func (c *Client) DescribeActor(ctx context.Context, userID string) (username, nickname string, isAdmin bool, err error) {
	if r := identity.FromContext(ctx); r != nil && r.Identity.UserID == userID && r.Actor != nil {
		return r.Actor.Username, r.Actor.Nickname, r.Actor.IsAdmin, nil
	}
	a, err := c.actor(ctx, userID, "")
	if err != nil {
		return "", "", false, err
	}
	if !a.Exists {
		return "", "", false, errUserNotFound
	}
	return a.Username, a.Nickname, a.IsAdmin, nil
}

// DescribeContext implements bizassistant.ContextProvider：页内上下文的描述文本由 core 在转发前生成、随信封带来；
// 信封里没有（core 没生成或无人值守）即不支持。
func (c *Client) DescribeContext(ctx context.Context, userID, _, _ string) (module, text string, err error) {
	if r := identity.FromContext(ctx); r != nil && r.Identity.UserID == userID && r.Context != nil {
		return r.Context.Module, r.Context.Text, nil
	}
	return "", "", bizassistant.ErrContextUnsupported
}

var errUserNotFound = kerrors.NotFound(systemv1.ErrorReason_USER_NOT_FOUND.String(), "user not found")

func (c *Client) actor(ctx context.Context, userID, menu string) (*aicontract.ActorResponse, error) {
	key := userID + "|" + menu
	if v, ok := c.actors.get(key); ok {
		return v, nil
	}
	var out aicontract.ActorResponse
	if _, _, err := c.do(ctx, http.MethodPost, aicontract.PlaneActorPath, aicontract.ActorRequest{UserID: userID, Menu: menu}, &out, nil); err != nil {
		return nil, err
	}
	c.actors.put(key, &out)
	return &out, nil
}

// ---------------------------------------------------------------------------
// agent：Accounts
// ---------------------------------------------------------------------------

// IssueToken implements bizagent.Accounts：经 core 的 machine-token 内部接口签发（签发条件由 core 判定）。
func (c *Client) IssueToken(ctx context.Context, userID string, ttl time.Duration) (string, time.Time, error) {
	var out aicontract.MachineTokenResponse
	if _, _, err := c.do(ctx, http.MethodPost, aicontract.PlaneMachineTokenPath, aicontract.MachineTokenRequest{UserID: userID, TTLSeconds: int64(ttl / time.Second)}, &out, nil); err != nil {
		c.actors.invalidate(userID + "|")
		return "", time.Time{}, err
	}
	if out.Token == "" {
		return "", time.Time{}, kerrors.New(502, aicontract.ReasonUpstream, "core returned an empty machine token")
	}
	return out.Token, out.Expires, nil
}

// IsMachine implements bizagent.Accounts：不存在 / 不是机器 / 已停用 → false。
func (c *Client) IsMachine(ctx context.Context, userID string) (bool, error) {
	a, err := c.actor(ctx, userID, "")
	if err != nil {
		return false, err
	}
	return a.Exists && a.Machine && a.Enabled, nil
}

// Names implements bizagent.Accounts。
func (c *Client) Names(ctx context.Context, ids []string) (map[string]string, error) {
	out := make(map[string]string, len(ids))
	for chunk := range slices.Chunk(ids, namesChunk) {
		var resp aicontract.NamesResponse
		if _, _, err := c.do(ctx, http.MethodPost, aicontract.PlaneNamesPath, aicontract.NamesRequest{IDs: chunk}, &resp, nil); err != nil {
			return nil, err
		}
		for k, v := range resp.Names {
			out[k] = v
		}
	}
	return out, nil
}

// HasMenu implements bizagent.Accounts（超管恒 true，由 core 判定）。
func (c *Client) HasMenu(ctx context.Context, userID, menu string) (bool, error) {
	a, err := c.actor(ctx, userID, menu)
	if err != nil {
		return false, err
	}
	return a.Exists && a.HasMenu, nil
}

// IsAdmin implements bizagent.Accounts。
func (c *Client) IsAdmin(ctx context.Context, userID string) (bool, error) {
	if r := identity.FromContext(ctx); r != nil && r.Identity.UserID == userID && r.Actor != nil {
		return r.Actor.IsAdmin, nil
	}
	a, err := c.actor(ctx, userID, "")
	if err != nil {
		return false, err
	}
	return a.Exists && a.IsAdmin, nil
}

// ---------------------------------------------------------------------------
// agent：Incidents
// ---------------------------------------------------------------------------

var errIncidentNotFound = kerrors.NotFound(incidentv1.ErrorReason_INCIDENT_NOT_FOUND.String(), "incident not found")

func (c *Client) incident(ctx context.Context, id, userID string) (*aicontract.IncidentResponse, error) {
	key := id + "|" + userID
	out, ok := c.incidents.get(key)
	if !ok {
		var resp aicontract.IncidentResponse
		if _, _, err := c.do(ctx, http.MethodPost, aicontract.PlaneIncidentPath, aicontract.IncidentRequest{ID: id, UserID: userID}, &resp, nil); err != nil {
			return nil, err
		}
		out = &resp
		c.incidents.put(key, out)
	}
	if id != "" && (!out.Found || out.Snapshot == nil) {
		return nil, errIncidentNotFound
	}
	return out, nil
}

// Snapshot implements bizagent.Incidents。
func (c *Client) Snapshot(ctx context.Context, id string) (*bizagent.IncidentSnapshot, error) {
	r, err := c.incident(ctx, id, "")
	if err != nil {
		return nil, err
	}
	s := r.Snapshot
	return &bizagent.IncidentSnapshot{
		ID: s.ID, Number: s.Number, Title: s.Title, Severity: s.Severity, Status: s.Status, Active: s.Active,
		BusinessID: s.BusinessID, CommanderID: s.CommanderID, RespondTime: s.RespondTime, OccurTime: s.OccurTime, ResolveTime: s.ResolveTime,
		AgentOwner: s.AgentOwner, LeaseValid: s.LeaseValid, IsDrill: s.IsDrill,
	}, nil
}

// MemberAccess implements bizagent.Incidents。
func (c *Client) MemberAccess(ctx context.Context, userID, incidentID string) (admin, commander, responder bool, err error) {
	r, err := c.incident(ctx, incidentID, userID)
	if err != nil {
		return false, false, false, err
	}
	return r.Admin, r.Commander, r.Responder, nil
}

// CanRead implements bizagent.Incidents：是否持有「查询故障详情」接口权限（不指定故障）。
func (c *Client) CanRead(ctx context.Context, userID string) (bool, error) {
	r, err := c.incident(ctx, "", userID)
	if err != nil {
		return false, err
	}
	return r.CanRead, nil
}

// IsUnavailable 报告错误是否「core 不可达」（运行器据此按暂时性失败重试）。
func IsUnavailable(err error) bool { return errors.Is(err, ErrUnavailable) }
