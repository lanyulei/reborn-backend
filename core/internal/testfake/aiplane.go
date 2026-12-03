package testfake

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/aiplane"
	"github.com/lanyulei/reborn/backend/kit/aicontract"
	"github.com/lanyulei/reborn/backend/kit/planeid"
)

// AIPlane 是 AI 数据面的内存桩：实现 biz/aiplane 的 Plane（转发目标）与 ProfileAccounts（机器令牌的登记判定）。
// 缺省「未配置」（Configured=false）：助手 / 智能体接口返回 503 AI_PLANE_UNAVAILABLE。测试可以 Serve 一个
// http.Handler 充当数据面：Call / Stream / Complete 会把信封按 kit/aicontract 的路由发给它（经 httptest），
// 于是能断言 core 发出的请求（身份头、委托令牌、可用工具）与 SSE 中继。
type AIPlane struct {
	mu         sync.Mutex
	configured bool
	registered map[string]bool
	server     *httptest.Server
	key        []byte
	status     aicontract.PlaneStatus
	// Requests 记录经桩转发的每个请求（路径、信封）。
	Requests []AIPlaneRequest
}

// AIPlaneRequest 一次经桩的请求。
type AIPlaneRequest struct {
	Path     string
	Identity planeid.Identity
	Envelope *aicontract.Envelope
}

// NewAIPlane new an AIPlane（未配置）。
func NewAIPlane() *AIPlane { return &AIPlane{registered: map[string]bool{}} }

// Serve 用 handler 充当数据面并标记为已配置；返回的 close 函数由 t.Cleanup 调用。
func (p *AIPlane) Serve(handler http.Handler) func() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.server = httptest.NewServer(handler)
	p.configured = true
	p.key = []byte(strings.Repeat("k", planeid.MinInternalKeyBytes))
	p.status = aicontract.PlaneStatus{ModelEnabled: true, AgentEnabled: true}
	return p.server.Close
}

// SetStatus 改写桩报告的能力状态。
func (p *AIPlane) SetStatus(st aicontract.PlaneStatus) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.status = st
}

// Status implements biz.Plane：不经 HTTP，直接返回桩的状态；未配置时报不可用。
func (p *AIPlane) Status(context.Context, planeid.Identity) (*aicontract.PlaneStatus, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.configured {
		return nil, biz.ErrPlaneUnavailable
	}
	st := p.status
	return &st, nil
}

// Register 把账号登记为某个启用 Profile 的代理账号（IsRegistered 返回 true）。
func (p *AIPlane) Register(userID string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.registered[userID] = true
}

// Configured implements biz.Plane.
func (p *AIPlane) Configured() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.configured
}

// IsRegistered implements biz.ProfileAccounts.
func (p *AIPlane) IsRegistered(_ context.Context, userID string) (bool, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.registered[userID], nil
}

func (p *AIPlane) post(ctx context.Context, id planeid.Identity, path string, body any) (*http.Response, error) {
	p.mu.Lock()
	srv, key := p.server, p.key
	p.mu.Unlock()
	if srv == nil {
		return nil, biz.ErrPlaneUnavailable
	}
	raw, err := json.Marshal(body)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, srv.URL+path, strings.NewReader(string(raw)))
	if err != nil {
		return nil, err
	}
	if err := planeid.Sign(req.Header, key, id); err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	return srv.Client().Do(req)
}

func (p *AIPlane) record(path string, id planeid.Identity, env *aicontract.Envelope) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.Requests = append(p.Requests, AIPlaneRequest{Path: path, Identity: id, Envelope: env})
}

func planeError(resp *http.Response) error {
	raw, _ := io.ReadAll(resp.Body)
	var body aicontract.ErrorBody
	if err := json.Unmarshal(raw, &body); err != nil || body.Reason == "" {
		return biz.PlaneError(http.StatusBadGateway, aicontract.ReasonUpstream, "stub returned HTTP "+resp.Status, nil)
	}
	if body.Code == 0 {
		body.Code = resp.StatusCode
	}
	return biz.PlaneError(body.Code, body.Reason, body.Message, body.Metadata)
}

// Call implements biz.Plane.
func (p *AIPlane) Call(ctx context.Context, id planeid.Identity, operation string, env *aicontract.Envelope) (json.RawMessage, error) {
	path := aicontract.InternalOpPath + strings.TrimPrefix(operation, "/")
	p.record(path, id, env)
	resp, err := p.post(ctx, id, path, env)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return nil, planeError(resp)
	}
	return io.ReadAll(resp.Body)
}

// Stream implements biz.Plane.
func (p *AIPlane) Stream(ctx context.Context, id planeid.Identity, operation string, env *aicontract.Envelope) (io.ReadCloser, error) {
	path := aicontract.InternalStreamPath + strings.TrimPrefix(operation, "/")
	p.record(path, id, env)
	resp, err := p.post(ctx, id, path, env)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		defer func() { _ = resp.Body.Close() }()
		return nil, planeError(resp)
	}
	return resp.Body, nil
}

// Complete implements biz.Plane.
func (p *AIPlane) Complete(ctx context.Context, id planeid.Identity, req aicontract.CompleteRequest) (*aicontract.CompleteResponse, error) {
	p.record(aicontract.InternalCompletePath, id, nil)
	resp, err := p.post(ctx, id, aicontract.InternalCompletePath, req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return nil, planeError(resp)
	}
	var out aicontract.CompleteResponse
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, err
	}
	return &out, nil
}

var (
	_ biz.Plane           = (*AIPlane)(nil)
	_ biz.ProfileAccounts = (*AIPlane)(nil)
)
