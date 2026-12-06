package data

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"time"

	biz "github.com/lanyulei/reborn/backend/ai/internal/biz/assistant"
	basedata "github.com/lanyulei/reborn/backend/ai/internal/data"
	"github.com/lanyulei/reborn/backend/kit/aicontract"
	"github.com/lanyulei/reborn/backend/kit/breaker"
	"github.com/lanyulei/reborn/backend/kit/netguard"
	"github.com/lanyulei/reborn/backend/kit/secretbox"

	"github.com/jackc/pgx/v5"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

var _ biz.MCPTools = (*MCPClient)(nil)

// MCP 客户端参数。
const (
	// mcpToolsTTL 工具定义（agent_mcp_server / agent_mcp_tool 只读快照）的缓存时长；管理员复核后最多晚这么久生效。
	mcpToolsTTL = 30 * time.Second
	// mcpConnectTimeout 建连与 initialize 握手的上限。
	mcpConnectTimeout = 10 * time.Second
	// mcpCallTimeout 单次工具调用的上限（外部系统的工具可能慢于平台接口）。
	mcpCallTimeout = 30 * time.Second
	// mcpDiscoverTimeout 发现（initialize + tools/list）的上限。
	mcpDiscoverTimeout = 20 * time.Second
	// mcpSessionIdle 会话空闲多久后关闭（下次调用重新握手）。
	mcpSessionIdle = 5 * time.Minute
	// mcpMaxResultBytes 工具结果的上限（超出按失败处理：外部数据不该撑爆上下文与审计表）。
	mcpMaxResultBytes = 1 << 20
	// mcpMaxResponseBytes 单个 HTTP 响应流在传输层的上限（按流计：一次调用的 SSE 响应流里可能夹带进度通知，比结果大；
	// 超出即断流，SDK 侧表现为该次调用失败），失控的服务不能把进程内存撑爆。结果本身另受 mcpMaxResultBytes 约束。
	mcpMaxResponseBytes = 8 << 20
	// mcpSessionCloseDelay 被替换 / 被丢弃的会话延迟多久再关闭：另一个协程可能正用它执行调用（最长 mcpCallTimeout），
	// 立刻关会让那次写操作以「结果未知」收场。
	mcpSessionCloseDelay = mcpCallTimeout + 5*time.Second
	// mcpSessionSweep 会话缓存的清理周期：淘汰空闲过久的会话（服务被删除 / 停用后也不会留到进程退出）。
	mcpSessionSweep = time.Minute
	// mcpClientName 握手时自报的实现名。
	mcpClientName = "reborn-ai"
	// mcpReasonError 工具结果 IsError 时回给运行器的 reason。
	mcpReasonError = "MCP_TOOL_ERROR"
)

// mcpServerRow agent_mcp_server 的只读视图（含凭据密文）。
type mcpServerRow struct {
	ID         string
	Name       string
	Title      string
	URL        string
	AuthType   string
	AuthHeader string
	Secret     []byte
	Enabled    bool
	// Tools 已批准的工具（Tools() 用；serverByID 不带）。
	Tools []mcpToolRow
}

// mcpToolRow agent_mcp_tool 里已批准的一行。
type mcpToolRow struct {
	Name        string
	ToolName    string
	Title       string
	Description string
	InputSchema json.RawMessage
	ReadOnly    bool
}

// mcpStore MCP 登记表的只读访问（pg 实现；测试注入桩）。
type mcpStore interface {
	// enabledServers 启用的服务及其已批准工具，按服务名升序。
	enabledServers(ctx context.Context) ([]*mcpServerRow, error)
	// serverByID 按 ID 取服务（未删除即可，停用的也返回：发现在启用前进行）；不存在返回 errMCPServerNotFound。
	serverByID(ctx context.Context, id string) (*mcpServerRow, error)
}

// errMCPServerNotFound 别名：对外以 biz.ErrMCPServerNotFound 判定。
var errMCPServerNotFound = biz.ErrMCPServerNotFound

// pgMCPStore mcpStore 的 PostgreSQL 实现。
type pgMCPStore struct {
	data *basedata.Data
}

func (s pgMCPStore) enabledServers(ctx context.Context) ([]*mcpServerRow, error) {
	rows, err := s.data.Pool.Query(ctx,
		`SELECT s.id::text, s.name, s.title, s.url, s.auth_type, s.auth_header, s.secret,
		        t.name, t.tool_name, t.title, t.description, t.input_schema, t.read_only
		 FROM agent_mcp_server s
		 JOIN agent_mcp_tool t ON t.server_id = s.id AND t.approved
		 WHERE s.delete_time IS NULL AND s.enabled
		 ORDER BY s.name, t.name`)
	if err != nil {
		return nil, fmt.Errorf("list enabled mcp servers: %w", err)
	}
	defer rows.Close()
	var out []*mcpServerRow
	for rows.Next() {
		var (
			srv    mcpServerRow
			tool   mcpToolRow
			schema []byte
		)
		if err := rows.Scan(&srv.ID, &srv.Name, &srv.Title, &srv.URL, &srv.AuthType, &srv.AuthHeader, &srv.Secret,
			&tool.Name, &tool.ToolName, &tool.Title, &tool.Description, &schema, &tool.ReadOnly); err != nil {
			return nil, fmt.Errorf("scan mcp server: %w", err)
		}
		tool.InputSchema = json.RawMessage(schema)
		if n := len(out); n > 0 && out[n-1].ID == srv.ID {
			out[n-1].Tools = append(out[n-1].Tools, tool)
			continue
		}
		srv.Enabled = true
		srv.Tools = []mcpToolRow{tool}
		out = append(out, &srv)
	}
	return out, rows.Err()
}

func (s pgMCPStore) serverByID(ctx context.Context, id string) (*mcpServerRow, error) {
	var srv mcpServerRow
	err := s.data.Pool.QueryRow(ctx,
		"SELECT id::text, name, title, url, auth_type, auth_header, secret, enabled FROM agent_mcp_server WHERE id = $1::uuid AND delete_time IS NULL", id).
		Scan(&srv.ID, &srv.Name, &srv.Title, &srv.URL, &srv.AuthType, &srv.AuthHeader, &srv.Secret, &srv.Enabled)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, errMCPServerNotFound
		}
		return nil, fmt.Errorf("get mcp server: %w", err)
	}
	return &srv, nil
}

// MCPClient 远程 MCP 服务的客户端：实现 biz.MCPTools（工具定义 + 调用）与 service.MCPDiscoverer（发现）。
//
// 安全：地址只来自 core 登记的表；出站经 kit/netguard 策略；凭据用主密钥解密后只放进请求头；不跟随跨源跳转
// （SDK 缺省）；结果有上限。稳定：每个服务一个 kit/breaker 键，连续失败后一段时间内直接失败；会话按服务缓存、
// 空闲关闭、出错即弃。
type MCPClient struct {
	store  mcpStore
	opener secretbox.Opener
	http   *http.Client
	brk    *breaker.Breaker
	log    *slog.Logger
	now    func() time.Time

	toolsMu   sync.Mutex
	tools     []*mcpServerRow
	fetchedAt time.Time

	sessMu   sync.Mutex
	sessions map[string]*mcpSession // 键：服务 ID
	// connecting 正在建连的服务（同一服务并发首次调用只建一条会话，其余等它）。
	connecting map[string]chan struct{}
	lastSweep  time.Time
}

// mcpSession 一个服务的已握手会话。
type mcpSession struct {
	session *mcp.ClientSession
	// fingerprint 建会话时的连接参数（地址 / 认证）：登记变了就换会话。
	fingerprint string
	lastUsed    time.Time
}

// NewMCPClient new an MCPClient：出站客户端按 outbound 策略构造，响应体在传输层限长（结果上限在解析之后还会再查）。
func NewMCPClient(data *basedata.Data, opener secretbox.Opener, policy netguard.Policy, logger *slog.Logger) *MCPClient {
	hc := netguard.NewClient(policy, 0)
	hc.Transport = &limitedBodyTransport{base: hc.Transport, limit: mcpMaxResponseBytes}
	return newMCPClient(pgMCPStore{data: data}, opener, hc, logger)
}

// newMCPClient 以注入的存储与 HTTP 客户端构造（测试用）。
func newMCPClient(store mcpStore, opener secretbox.Opener, hc *http.Client, logger *slog.Logger) *MCPClient {
	return &MCPClient{
		store: store, opener: opener, http: hc, log: logger, now: time.Now,
		brk:        breaker.New(breaker.Default()),
		sessions:   map[string]*mcpSession{},
		connecting: map[string]chan struct{}{},
	}
}

// limitedBodyTransport 把每个响应体包成限长读取器：超过上限读到 EOF（SDK 侧表现为 JSON 解码失败），而不是把整段读进内存。
type limitedBodyTransport struct {
	base  http.RoundTripper
	limit int64
}

func (t *limitedBodyTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	base := t.base
	if base == nil {
		base = http.DefaultTransport
	}
	resp, err := base.RoundTrip(req)
	if err != nil || resp == nil || resp.Body == nil {
		return resp, err
	}
	resp.Body = &limitedBody{ReadCloser: resp.Body, remaining: t.limit}
	return resp, nil
}

// limitedBody 读到上限后返回错误（不是静默 EOF：静默会让截断的 JSON 看起来像服务返回了残缺内容）。
type limitedBody struct {
	io.ReadCloser
	remaining int64
}

var errMCPResponseTooLarge = errors.New("mcp response exceeds size limit")

func (b *limitedBody) Read(p []byte) (int, error) {
	if b.remaining <= 0 {
		return 0, errMCPResponseTooLarge
	}
	if int64(len(p)) > b.remaining {
		p = p[:b.remaining]
	}
	n, err := b.ReadCloser.Read(p)
	b.remaining -= int64(n)
	if b.remaining <= 0 && err == nil {
		// 恰好读满：下一次 Read 报错；这里不能提前报错，否则正好等于上限的合法响应会失败。
		b.remaining = 0
	}
	return n, err
}

// Tools implements biz.MCPTools：运行规格放行的服务的已批准工具定义（Source=mcp、External），带短时缓存。
func (c *MCPClient) Tools(ctx context.Context, servers []string) ([]biz.ToolSpec, error) {
	if len(servers) == 0 {
		return nil, nil
	}
	rows, err := c.enabled(ctx)
	if err != nil {
		return nil, err
	}
	allowed := make(map[string]struct{}, len(servers))
	for _, s := range servers {
		allowed[s] = struct{}{}
	}
	var out []biz.ToolSpec
	for _, srv := range rows {
		if _, ok := allowed[srv.Name]; !ok {
			continue
		}
		for _, t := range srv.Tools {
			desc := t.Description
			if desc == "" {
				desc = t.Title
			}
			desc = "[外部 MCP 服务 " + srv.Title + "] " + desc
			if !t.ReadOnly {
				desc += "；写操作，执行前需用户确认"
			}
			out = append(out, biz.ToolSpec{
				Name: t.ToolName, Module: "mcp", Operation: mcpOperation(srv.Name, t.Name), Code: aicontract.ToolSourceMCP,
				Title: firstNonEmpty(t.Title, t.Name), Description: desc, Write: !t.ReadOnly,
				Source: aicontract.ToolSourceMCP, External: true, InputSchema: t.InputSchema,
			})
		}
	}
	return out, nil
}

// mcpOperation 审计记录里的 operation：mcp/<服务名>/<工具名>。
func mcpOperation(server, tool string) string { return "mcp/" + server + "/" + tool }

func firstNonEmpty(a, b string) string {
	if a != "" {
		return a
	}
	return b
}

// enabled 启用服务与已批准工具的快照（TTL 缓存；锁只护缓存，不在持锁状态下查库）。
func (c *MCPClient) enabled(ctx context.Context) ([]*mcpServerRow, error) {
	c.toolsMu.Lock()
	if c.tools != nil && c.now().Sub(c.fetchedAt) < mcpToolsTTL {
		rows := c.tools
		c.toolsMu.Unlock()
		return rows, nil
	}
	c.toolsMu.Unlock()
	rows, err := c.store.enabledServers(ctx)
	if err != nil {
		return nil, err
	}
	if rows == nil {
		rows = []*mcpServerRow{}
	}
	c.toolsMu.Lock()
	c.tools, c.fetchedAt = rows, c.now()
	c.toolsMu.Unlock()
	return rows, nil
}

// Invoke implements biz.MCPTools：按工具名找到服务与原始工具名，经会话调用；结果转成 JSON。
func (c *MCPClient) Invoke(ctx context.Context, spec biz.ToolSpec, input json.RawMessage, _ string) (*biz.InvokeResult, error) {
	rows, err := c.enabled(ctx)
	if err != nil {
		return nil, err
	}
	var (
		srv  *mcpServerRow
		tool *mcpToolRow
	)
	for _, s := range rows {
		for i := range s.Tools {
			if s.Tools[i].ToolName == spec.Name {
				srv, tool = s, &s.Tools[i]
				break
			}
		}
		if srv != nil {
			break
		}
	}
	if srv == nil {
		return &biz.InvokeResult{StatusCode: http.StatusNotFound, Reason: "MCP_TOOL_UNAVAILABLE", Message: "该 MCP 工具已停用或被撤销批准"}, nil
	}
	var args map[string]any
	if len(input) > 0 {
		if err := json.Unmarshal(input, &args); err != nil {
			return &biz.InvokeResult{StatusCode: http.StatusBadRequest, Reason: "INVALID_ARGUMENT", Message: "工具参数不是合法的 JSON 对象"}, nil
		}
	}
	if args == nil {
		args = map[string]any{}
	}
	ctx, cancel := context.WithTimeout(ctx, mcpCallTimeout)
	defer cancel()
	var result *mcp.CallToolResult
	err = c.brk.Do(ctx, srv.ID, func(ctx context.Context) error {
		sess, err := c.session(ctx, srv)
		if err != nil {
			return err
		}
		res, err := sess.CallTool(ctx, &mcp.CallToolParams{Name: tool.Name, Arguments: args})
		if err != nil {
			// 协议层错误：会话可能已坏，丢弃让下次重新握手。
			c.dropSession(srv.ID, sess)
			return err
		}
		result = res
		return nil
	})
	if err != nil {
		if errors.Is(err, breaker.ErrOpen) {
			return &biz.InvokeResult{StatusCode: http.StatusServiceUnavailable, Reason: "MCP_SERVER_PAUSED", Message: "该 MCP 服务连续失败，暂时停止调用"}, nil
		}
		return nil, fmt.Errorf("mcp %s/%s: %w", srv.Name, tool.Name, err)
	}
	body, err := mcpResultJSON(result)
	if err != nil {
		return &biz.InvokeResult{StatusCode: http.StatusBadGateway, Reason: "MCP_RESULT_INVALID", Message: err.Error()}, nil
	}
	if result.IsError {
		return &biz.InvokeResult{StatusCode: http.StatusBadGateway, Body: body, Reason: mcpReasonError, Message: mcpErrorText(result)}, nil
	}
	return &biz.InvokeResult{StatusCode: http.StatusOK, Body: body}, nil
}

// Discover implements service.MCPDiscoverer：连上服务（不要求已启用）列出工具。每次新建会话、用完关闭。
func (c *MCPClient) Discover(ctx context.Context, serverID string) (*aicontract.MCPDiscoverResponse, error) {
	srv, err := c.store.serverByID(ctx, serverID)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, mcpDiscoverTimeout)
	defer cancel()
	sess, err := c.connect(ctx, srv)
	if err != nil {
		return nil, err
	}
	defer func() { _ = sess.Close() }()
	out := &aicontract.MCPDiscoverResponse{Tools: []aicontract.MCPToolInfo{}}
	if init := sess.InitializeResult(); init != nil {
		out.Protocol = init.ProtocolVersion
		if init.ServerInfo != nil {
			out.ServerName, out.ServerVersion = init.ServerInfo.Name, init.ServerInfo.Version
		}
	}
	for t, err := range sess.Tools(ctx, nil) {
		if err != nil {
			return nil, fmt.Errorf("list tools: %w", err)
		}
		info := aicontract.MCPToolInfo{Name: t.Name, Title: t.Title, Description: t.Description}
		if t.InputSchema != nil {
			if raw, err := json.Marshal(t.InputSchema); err == nil {
				info.InputSchema = raw
			}
		}
		if t.Annotations != nil {
			info.ReadOnlyHint = t.Annotations.ReadOnlyHint
			info.DestructiveHint = t.Annotations.DestructiveHint == nil || *t.Annotations.DestructiveHint
			if info.Title == "" {
				info.Title = t.Annotations.Title
			}
		}
		out.Tools = append(out.Tools, info)
		if len(out.Tools) >= aicontract.MaxMCPTools {
			break
		}
	}
	return out, nil
}

// session 取服务的缓存会话（连接参数变了或空闲过久就换新的）。同一服务的并发首次调用只建一条会话：建连期间其它调用等待，
// 建成后共用；顺手淘汰空闲过久的会话。
func (c *MCPClient) session(ctx context.Context, srv *mcpServerRow) (*mcp.ClientSession, error) {
	fp := srv.URL + "|" + srv.AuthType + "|" + srv.AuthHeader + "|" + string(srv.Secret)
	for {
		c.sessMu.Lock()
		c.sweepLocked()
		cur := c.sessions[srv.ID]
		if cur != nil && cur.fingerprint == fp && c.now().Sub(cur.lastUsed) < mcpSessionIdle {
			cur.lastUsed = c.now()
			c.sessMu.Unlock()
			return cur.session, nil
		}
		if wait, busy := c.connecting[srv.ID]; busy {
			c.sessMu.Unlock()
			select {
			case <-wait:
				continue // 别人建好了（或失败了）：重新检查缓存
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		done := make(chan struct{})
		c.connecting[srv.ID] = done
		c.sessMu.Unlock()

		sess, err := c.connect(ctx, srv)
		c.sessMu.Lock()
		delete(c.connecting, srv.ID)
		close(done)
		if err != nil {
			c.sessMu.Unlock()
			return nil, err
		}
		if old := c.sessions[srv.ID]; old != nil {
			closeLater(old.session, mcpSessionCloseDelay)
		}
		c.sessions[srv.ID] = &mcpSession{session: sess, fingerprint: fp, lastUsed: c.now()}
		c.sessMu.Unlock()
		return sess, nil
	}
}

// sweepLocked 淘汰空闲过久的会话（持 sessMu 调用；每 mcpSessionSweep 最多扫一遍）。关闭放到锁外异步做：SDK 的 Close
// 会向服务端发 DELETE（最多等 5 秒），不能让所有服务的调用都卡在这把锁上。空闲 ≥ mcpSessionIdle 的会话不会有进行中的调用
// （单次调用上限 mcpCallTimeout），立刻关即可。
func (c *MCPClient) sweepLocked() {
	now := c.now()
	if now.Sub(c.lastSweep) < mcpSessionSweep {
		return
	}
	c.lastSweep = now
	for id, s := range c.sessions {
		if now.Sub(s.lastUsed) >= mcpSessionIdle {
			closeLater(s.session, 0)
			delete(c.sessions, id)
		}
	}
}

// closeLater 在 delay 之后异步关闭会话（Close 含网络请求，不在锁内、不在调用方的关键路径上做）。
func closeLater(sess *mcp.ClientSession, delay time.Duration) {
	time.AfterFunc(delay, func() { _ = sess.Close() })
}

// dropSession 丢弃出错的会话（只丢弃仍是当前这个的）；关闭在锁外延迟进行——出错时服务端多半不可达，Close 的 DELETE 会等满超时。
func (c *MCPClient) dropSession(serverID string, sess *mcp.ClientSession) {
	c.sessMu.Lock()
	dropped := false
	if cur := c.sessions[serverID]; cur != nil && cur.session == sess {
		delete(c.sessions, serverID)
		dropped = true
	}
	c.sessMu.Unlock()
	if dropped {
		closeLater(sess, mcpSessionCloseDelay)
	}
}

// connect 建连并握手：Streamable HTTP、不建独立 SSE 流（只要请求-响应）、凭据放请求头。
func (c *MCPClient) connect(ctx context.Context, srv *mcpServerRow) (*mcp.ClientSession, error) {
	hc := c.http
	if srv.AuthType != "" && srv.AuthType != "none" {
		if c.opener == nil {
			return nil, errors.New("credential master key is not configured")
		}
		plain, err := c.opener.Open(srv.Secret)
		if err != nil {
			return nil, fmt.Errorf("open mcp credential: %w", err)
		}
		header, value := "Authorization", "Bearer "+plain
		if srv.AuthType == "header" {
			header, value = srv.AuthHeader, plain
		}
		hc = &http.Client{Transport: &headerTransport{base: c.http.Transport, header: header, value: value}, CheckRedirect: c.http.CheckRedirect, Timeout: c.http.Timeout}
	}
	cctx, cancel := context.WithTimeout(ctx, mcpConnectTimeout)
	defer cancel()
	client := mcp.NewClient(&mcp.Implementation{Name: mcpClientName, Version: "1"}, nil)
	sess, err := client.Connect(cctx, &mcp.StreamableClientTransport{Endpoint: srv.URL, HTTPClient: hc, DisableStandaloneSSE: true, MaxRetries: 1}, nil)
	if err != nil {
		return nil, fmt.Errorf("connect mcp server %s: %w", srv.Name, err)
	}
	return sess, nil
}

// headerTransport 给每个请求加一个固定请求头（凭据）。
type headerTransport struct {
	base   http.RoundTripper
	header string
	value  string
}

func (t *headerTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	clone := req.Clone(req.Context())
	clone.Header.Set(t.header, t.value)
	base := t.base
	if base == nil {
		base = http.DefaultTransport
	}
	return base.RoundTrip(clone)
}

// mcpResultJSON 把工具结果转成 JSON：有结构化结果用它；否则文本内容拼成 {"text": …}（多段换行相接）；别的内容类型
// 原样序列化进 content。超出上限报错。
func mcpResultJSON(res *mcp.CallToolResult) (json.RawMessage, error) {
	if res == nil {
		return json.RawMessage("{}"), nil
	}
	if res.StructuredContent != nil {
		raw, err := json.Marshal(res.StructuredContent)
		if err != nil {
			return nil, fmt.Errorf("encode structured content: %w", err)
		}
		if len(raw) > mcpMaxResultBytes {
			return nil, errors.New("MCP 工具返回内容过大")
		}
		if len(raw) > 0 && raw[0] == '{' {
			return raw, nil
		}
		return json.Marshal(map[string]json.RawMessage{"result": raw})
	}
	var texts []string
	var others []json.RawMessage
	size := 0
	for _, item := range res.Content {
		if tc, ok := item.(*mcp.TextContent); ok {
			texts = append(texts, tc.Text)
			size += len(tc.Text)
			continue
		}
		raw, err := json.Marshal(item)
		if err != nil {
			continue
		}
		size += len(raw)
		others = append(others, raw)
	}
	if size > mcpMaxResultBytes {
		return nil, errors.New("MCP 工具返回内容过大")
	}
	out := map[string]any{}
	if len(texts) > 0 {
		out["text"] = strings.Join(texts, "\n")
	}
	if len(others) > 0 {
		out["content"] = others
	}
	return json.Marshal(out)
}

// mcpErrorText 工具报错时的说明（取文本内容）。
func mcpErrorText(res *mcp.CallToolResult) string {
	for _, item := range res.Content {
		if tc, ok := item.(*mcp.TextContent); ok && tc.Text != "" {
			if len(tc.Text) > 500 {
				return tc.Text[:500]
			}
			return tc.Text
		}
	}
	return "MCP 工具执行失败"
}
