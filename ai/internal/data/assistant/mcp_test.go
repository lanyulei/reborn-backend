package data

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	biz "github.com/lanyulei/reborn/backend/ai/internal/biz/assistant"
	"github.com/lanyulei/reborn/backend/kit/aicontract"
	"github.com/lanyulei/reborn/backend/kit/secretbox"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// fakeMCPStore 内存的 mcpStore。
type fakeMCPStore struct {
	servers []*mcpServerRow
}

func (f *fakeMCPStore) enabledServers(context.Context) ([]*mcpServerRow, error) {
	var out []*mcpServerRow
	for _, s := range f.servers {
		if s.Enabled {
			out = append(out, s)
		}
	}
	return out, nil
}

func (f *fakeMCPStore) serverByID(_ context.Context, id string) (*mcpServerRow, error) {
	for _, s := range f.servers {
		if s.ID == id {
			return s, nil
		}
	}
	return nil, errMCPServerNotFound
}

// newTestMCPServer 起一个进程内 MCP 服务（Streamable HTTP）：两个工具，一个回显（带结构化结果）、一个报错；记录收到的
// Authorization 头。
func newTestMCPServer(t *testing.T) (*httptest.Server, *atomic.Value) {
	t.Helper()
	server := mcp.NewServer(&mcp.Implementation{Name: "test-mcp", Version: "0.1"}, nil)
	readOnly := true
	server.AddTool(&mcp.Tool{
		Name: "echo", Title: "回显", Description: "原样返回输入",
		InputSchema: json.RawMessage(`{"type":"object","properties":{"msg":{"type":"string"}},"required":["msg"]}`),
		Annotations: &mcp.ToolAnnotations{ReadOnlyHint: readOnly},
	}, func(_ context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		var args struct {
			Msg string `json:"msg"`
		}
		_ = json.Unmarshal(req.Params.Arguments, &args)
		return &mcp.CallToolResult{
			Content:           []mcp.Content{&mcp.TextContent{Text: "echo: " + args.Msg}},
			StructuredContent: map[string]any{"msg": args.Msg, "token": "should-be-masked-by-biz"},
		}, nil
	})
	server.AddTool(&mcp.Tool{Name: "fail", Description: "always fails", InputSchema: json.RawMessage(`{"type":"object"}`)},
		func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			return &mcp.CallToolResult{IsError: true, Content: []mcp.Content{&mcp.TextContent{Text: "boom"}}}, nil
		})
	var auth atomic.Value
	auth.Store("")
	handler := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return server }, &mcp.StreamableHTTPOptions{Stateless: true})
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if v := r.Header.Get("Authorization"); v != "" {
			auth.Store(v)
		}
		handler.ServeHTTP(w, r)
	}))
	t.Cleanup(ts.Close)
	return ts, &auth
}

const (
	testServerID = "018f3e1a-0000-7000-8000-00000000c0de"
	testMaster   = "0123456789abcdef0123456789abcdef"
)

// 发现：连上服务、列出工具（含 readOnlyHint 与入参结构），凭据以 Bearer 头送出。
func TestMCPClient_Discover(t *testing.T) {
	t.Parallel()
	ts, auth := newTestMCPServer(t)
	box, err := secretbox.New(testMaster)
	if err != nil {
		t.Fatal(err)
	}
	sealed, err := box.Seal("tok-123")
	if err != nil {
		t.Fatal(err)
	}
	store := &fakeMCPStore{servers: []*mcpServerRow{{ID: testServerID, Name: "demo", Title: "演示", URL: ts.URL, AuthType: "bearer", Secret: sealed}}}
	c := newMCPClient(store, box, ts.Client(), slog.New(slog.DiscardHandler))
	out, err := c.Discover(context.Background(), testServerID)
	if err != nil {
		t.Fatal(err)
	}
	if out.ServerName != "test-mcp" || len(out.Tools) != 2 {
		t.Fatalf("Discover = %+v", out)
	}
	var echo *aicontract.MCPToolInfo
	for i := range out.Tools {
		if out.Tools[i].Name == "echo" {
			echo = &out.Tools[i]
		}
	}
	if echo == nil || !echo.ReadOnlyHint || !strings.Contains(string(echo.InputSchema), `"msg"`) || echo.Title != "回显" {
		t.Fatalf("echo tool = %+v", echo)
	}
	if got := auth.Load().(string); got != "Bearer tok-123" {
		t.Fatalf("Authorization = %q", got)
	}
	if _, err := c.Discover(context.Background(), "018f3e1a-0000-7000-8000-00000000dead"); !errors.Is(err, errMCPServerNotFound) {
		t.Fatalf("missing server error = %v", err)
	}
}

// 工具定义：只给运行规格放行的服务；写工具带确认说明；调用走会话并把结果转成 JSON；IsError → 502 MCP_TOOL_ERROR；
// 自定义请求头认证。
func TestMCPClient_ToolsAndInvoke(t *testing.T) {
	t.Parallel()
	ts, _ := newTestMCPServer(t)
	box, err := secretbox.New(testMaster)
	if err != nil {
		t.Fatal(err)
	}
	sealed, _ := box.Seal("k-1")
	var seenHeader atomic.Value
	seenHeader.Store("")
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if v := r.Header.Get("X-Api-Key"); v != "" {
			seenHeader.Store(v)
		}
		req := r.Clone(r.Context())
		req.RequestURI = ""
		req.URL.Scheme, req.URL.Host = "http", strings.TrimPrefix(ts.URL, "http://")
		resp, err := http.DefaultTransport.RoundTrip(req)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		defer func() { _ = resp.Body.Close() }()
		for k, v := range resp.Header {
			w.Header()[k] = v
		}
		w.WriteHeader(resp.StatusCode)
		buf := make([]byte, 32<<10)
		for {
			n, rerr := resp.Body.Read(buf)
			if n > 0 {
				_, _ = w.Write(buf[:n])
				if f, ok := w.(http.Flusher); ok {
					f.Flush()
				}
			}
			if rerr != nil {
				return
			}
		}
	}))
	t.Cleanup(proxy.Close)
	tools := []mcpToolRow{
		{Name: "echo", ToolName: aicontract.MCPToolName("demo", "echo"), Title: "回显", Description: "原样返回", InputSchema: json.RawMessage(`{"type":"object"}`), ReadOnly: true},
		{Name: "fail", ToolName: aicontract.MCPToolName("demo", "fail"), Description: "always fails", InputSchema: json.RawMessage(`{"type":"object"}`)},
	}
	store := &fakeMCPStore{servers: []*mcpServerRow{
		{ID: testServerID, Name: "demo", Title: "演示", URL: proxy.URL, AuthType: "header", AuthHeader: "X-Api-Key", Secret: sealed, Enabled: true, Tools: tools},
		{ID: "018f3e1a-0000-7000-8000-00000000beef", Name: "other", Title: "其它", URL: proxy.URL, Enabled: true, Tools: tools[:1]},
	}}
	c := newMCPClient(store, box, proxy.Client(), slog.New(slog.DiscardHandler))
	ctx := context.Background()

	specs, err := c.Tools(ctx, []string{"demo"})
	if err != nil || len(specs) != 2 {
		t.Fatalf("Tools = %+v, %v", specs, err)
	}
	for _, s := range specs {
		if s.Source != aicontract.ToolSourceMCP || !s.External || !strings.HasPrefix(s.Name, "mcp__demo__") {
			t.Fatalf("spec = %+v", s)
		}
		if s.Name == aicontract.MCPToolName("demo", "fail") && (!s.Write || !strings.Contains(s.Description, "确认")) {
			t.Fatalf("write tool must be marked: %+v", s)
		}
	}
	if none, _ := c.Tools(ctx, nil); none != nil {
		t.Fatal("no servers → no tools")
	}

	res, err := c.Invoke(ctx, specs[0], json.RawMessage(`{"msg":"hi"}`), "")
	if err != nil {
		t.Fatal(err)
	}
	if res.StatusCode != http.StatusOK || !strings.Contains(string(res.Body), `"msg":"hi"`) {
		t.Fatalf("Invoke echo = %+v", res)
	}
	if got := seenHeader.Load().(string); got != "k-1" {
		t.Fatalf("X-Api-Key = %q", got)
	}
	res, err = c.Invoke(ctx, specs[1], json.RawMessage(`{}`), "")
	if err != nil || res.StatusCode != http.StatusBadGateway || res.Reason != mcpReasonError || res.Message != "boom" {
		t.Fatalf("Invoke fail = %+v, %v", res, err)
	}
	res, err = c.Invoke(ctx, biz.ToolSpec{Name: "mcp__demo__missing"}, json.RawMessage(`{}`), "")
	if err != nil || res.StatusCode != http.StatusNotFound {
		t.Fatalf("Invoke missing = %+v, %v", res, err)
	}
	res, err = c.Invoke(ctx, specs[0], json.RawMessage(`[1]`), "")
	if err != nil || res.StatusCode != http.StatusBadRequest {
		t.Fatalf("Invoke bad args = %+v, %v", res, err)
	}
	// 会话复用：同一服务第二次调用不再握手（会话表里只有一条）。
	if n := len(c.sessions); n != 1 {
		t.Fatalf("sessions = %d, want 1", n)
	}
}

// 结果转换：结构化非对象包成 result；纯文本拼成 text；过大报错。
func TestMCPResultJSON(t *testing.T) {
	t.Parallel()
	raw, err := mcpResultJSON(&mcp.CallToolResult{StructuredContent: []int{1, 2}})
	if err != nil || string(raw) != `{"result":[1,2]}` {
		t.Fatalf("array structured = %s, %v", raw, err)
	}
	raw, err = mcpResultJSON(&mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "a"}, &mcp.TextContent{Text: "b"}}})
	if err != nil || string(raw) != `{"text":"a\nb"}` {
		t.Fatalf("text = %s, %v", raw, err)
	}
	if _, err := mcpResultJSON(&mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: strings.Repeat("x", mcpMaxResultBytes+1)}}}); err == nil {
		t.Fatal("oversized result must fail")
	}
	if raw, _ := mcpResultJSON(nil); string(raw) != "{}" {
		t.Fatalf("nil result = %s", raw)
	}
}
