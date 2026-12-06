// Package service 是 AI 数据面的接口层：core → ai 的内部接口（kit/aicontract）。只做身份校验、信封解码、
// 操作分发与 SSE 编码；业务在 biz，助手各接口的实现在 assistant 子包（与 core 原来的 service 层同源）。
package service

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

	bizassistant "github.com/lanyulei/reborn/backend/ai/internal/biz/assistant"
	bizcomplete "github.com/lanyulei/reborn/backend/ai/internal/biz/complete"
	"github.com/lanyulei/reborn/backend/ai/internal/conf"
	assistantservice "github.com/lanyulei/reborn/backend/ai/internal/service/assistant"
	"github.com/lanyulei/reborn/backend/ai/internal/service/identity"
	assistantv1 "github.com/lanyulei/reborn/backend/core/api/assistant/v1"
	"github.com/lanyulei/reborn/backend/kit/aicontract"
	"github.com/lanyulei/reborn/backend/kit/idgen"
	"github.com/lanyulei/reborn/backend/kit/planeid"

	kerrors "github.com/go-kratos/kratos/v3/errors"
	"github.com/google/wire"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

// ProviderSet is service providers.
var ProviderSet = wire.NewSet(assistantservice.ProviderSet, NewInternalKey, wire.Struct(new(InternalDeps), "*"), NewInternalService)

// InternalKey core 与 AI 数据面之间的身份头签名密钥环（plane.internal_key：逗号分隔多把，全部用于校验）。
type InternalKey struct {
	Keys planeid.Keyring
}

// NewInternalKey 取配置里的密钥环；任一把不足 32 字节按未配置处理（每个内部请求都会被拒绝），不阻断启动。
func NewInternalKey(p *conf.Plane, log *slog.Logger) InternalKey {
	keys, err := planeid.ParseKeyring(p.GetInternalKey())
	if err != nil {
		log.Error("plane.internal_key has a key shorter than 32 bytes: every internal request will be rejected")
		keys = planeid.Keyring{}
	}
	return InternalKey{Keys: keys}
}

// SSE 流参数（与 core 原来的 server/assistant.go 一致）。
const (
	ssePingInterval = 15 * time.Second
	sseMaxDuration  = 15 * time.Minute
	sseWriteTimeout = 30 * time.Second
)

// unaryHandler 一元操作：信封里的请求 protojson → 响应消息。
type unaryHandler func(ctx context.Context, raw json.RawMessage) (proto.Message, error)

// streamHandler 流式操作：事件经 emit 写出。
type streamHandler func(ctx context.Context, raw json.RawMessage, emit func(bizassistant.Event) error) error

// InternalService 内部接口。
type InternalService struct {
	verifier *planeid.Verifier
	complete *bizcomplete.CompleteUsecase
	status   StatusSource
	mcp      MCPDiscoverer
	unary    map[string]unaryHandler
	streams  map[string]streamHandler
	log      *slog.Logger
}

// StatusSource 能力状态的来源（data / biz 层实现）：core 据此决定是否发起 AI 摘要。
type StatusSource interface {
	Status(ctx context.Context) aicontract.PlaneStatus
}

// MCPDiscoverer MCP 工具发现（data 层的 MCP 客户端实现）：连上登记的服务列出工具；服务不存在返回带 "not found" 的错误。
type MCPDiscoverer interface {
	Discover(ctx context.Context, serverID string) (*aicontract.MCPDiscoverResponse, error)
}

// InternalDeps InternalService 的依赖（wire.Struct 装配）。MCP 为 nil 时发现接口返回 503。
type InternalDeps struct {
	Key       InternalKey
	Assistant *assistantservice.AssistantService
	Chat      *assistantservice.AssistantChatService
	Complete  *bizcomplete.CompleteUsecase
	Status    StatusSource
	MCP       MCPDiscoverer
	Log       *slog.Logger
}

// NewInternalService new an InternalService：登记全部操作（proto full method → 实现）。密钥不足 32 字节时仍可启动，
// 但所有请求都会被拒绝（401）。
func NewInternalService(d InternalDeps) *InternalService {
	if d.Key.Keys.Empty() {
		d.Log.Error("plane.internal_key is missing or shorter than 32 bytes: every internal request will be rejected")
	}
	verifier := planeid.NewVerifier(d.Key.Keys)
	verifier.MaxBody = aicontract.MaxEnvelopeBytes
	s := &InternalService{verifier: verifier, complete: d.Complete, status: d.Status, mcp: d.MCP, unary: map[string]unaryHandler{}, streams: map[string]streamHandler{}, log: d.Log}
	assistant, chat := d.Assistant, d.Chat
	register(s, assistantv1.OperationAssistantServiceListConversations, assistant.ListConversations)
	register(s, assistantv1.OperationAssistantServiceListMessages, assistant.ListMessages)
	register(s, assistantv1.OperationAssistantServiceDeleteConversation, assistant.DeleteConversation)
	register(s, assistantv1.OperationAssistantServiceFeedback, assistant.Feedback)
	registerStream(s, assistantv1.OperationAssistantChatServiceChat, chat.StreamChat)
	registerStream(s, assistantv1.OperationAssistantChatServiceConfirm, chat.StreamConfirm)
	return s
}

// register 登记一元操作：请求类型由泛型参数给出，protojson 解码后调用实现。
func register[Req, Resp proto.Message](s *InternalService, operation string, fn func(context.Context, Req) (Resp, error)) {
	s.unary[operation] = func(ctx context.Context, raw json.RawMessage) (proto.Message, error) {
		req, err := decode[Req](raw)
		if err != nil {
			return nil, err
		}
		return fn(ctx, req)
	}
}

func registerStream[Req proto.Message](s *InternalService, operation string, fn func(context.Context, Req, func(bizassistant.Event) error) error) {
	s.streams[operation] = func(ctx context.Context, raw json.RawMessage, emit func(bizassistant.Event) error) error {
		req, err := decode[Req](raw)
		if err != nil {
			return err
		}
		return fn(ctx, req, emit)
	}
}

// decode protojson → 请求消息（T 是指针类型：按其元素类型 new 一个）。
func decode[T proto.Message](raw json.RawMessage) (T, error) {
	var zero T
	msg, ok := zero.ProtoReflect().New().Interface().(T)
	if !ok {
		return zero, kerrors.InternalServer(aicontract.ReasonUnspecified, "request type mismatch")
	}
	if len(raw) == 0 {
		raw = []byte("{}")
	}
	if err := protojson.Unmarshal(raw, msg); err != nil {
		return zero, kerrors.BadRequest(aicontract.ReasonInvalidArgument, "malformed request: "+err.Error())
	}
	return msg, nil
}

// Operations 已登记的操作（测试与文档用）。
func (s *InternalService) Operations() []string {
	out := make([]string, 0, len(s.unary)+len(s.streams))
	for op := range s.unary {
		out = append(out, op)
	}
	for op := range s.streams {
		out = append(out, op)
	}
	return out
}

// Register 把内部接口挂到路由上。
func (s *InternalService) Register(handlePrefix func(prefix string, h http.Handler), handle func(path string, h http.Handler)) {
	handlePrefix(aicontract.InternalOpPath, http.HandlerFunc(s.serveOp))
	handlePrefix(aicontract.InternalStreamPath, http.HandlerFunc(s.serveStream))
	handle(aicontract.InternalCompletePath, http.HandlerFunc(s.serveComplete))
	handle(aicontract.InternalStatusPath, http.HandlerFunc(s.serveStatus))
	handle(aicontract.InternalMCPDiscoverPath, http.HandlerFunc(s.serveMCPDiscover))
}

// serveMCPDiscover POST MCP 工具发现：只接受 core 的服务身份；连不上服务按 502 AI_MCP_ERROR 返回（原因给管理员看）。
func (s *InternalService) serveMCPDiscover(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		s.writeError(w, r, kerrors.New(http.StatusMethodNotAllowed, aicontract.ReasonInvalidArgument, "POST required"))
		return
	}
	id, err := s.identify(r)
	if err != nil {
		s.writeError(w, r, err)
		return
	}
	if !id.IsService() || id.Service != aicontract.ServiceCore {
		s.writeError(w, r, kerrors.Unauthorized(aicontract.ReasonIdentity, "mcp discovery is only for the core service"))
		return
	}
	if s.mcp == nil {
		s.writeError(w, r, kerrors.ServiceUnavailable(aicontract.ReasonMCP, "mcp client is not configured"))
		return
	}
	raw, err := io.ReadAll(io.LimitReader(r.Body, 4<<10))
	if err != nil {
		s.writeError(w, r, kerrors.BadRequest(aicontract.ReasonInvalidArgument, "cannot read request body"))
		return
	}
	var req aicontract.MCPDiscoverRequest
	if err := json.Unmarshal(raw, &req); err != nil || !idgen.IsUUIDFold(req.ServerID) {
		s.writeError(w, r, kerrors.BadRequest(aicontract.ReasonInvalidArgument, "serverId must be a uuid"))
		return
	}
	out, err := s.mcp.Discover(r.Context(), req.ServerID)
	if err != nil {
		if errors.Is(err, bizassistant.ErrMCPServerNotFound) {
			s.writeError(w, r, kerrors.NotFound(aicontract.ReasonNotFound, "mcp server not found"))
			return
		}
		s.log.WarnContext(r.Context(), "mcp discovery failed", "server", req.ServerID, "error", err)
		s.writeError(w, r, kerrors.New(http.StatusBadGateway, aicontract.ReasonMCP, err.Error()))
		return
	}
	writeJSON(w, http.StatusOK, out)
}

// serveStatus GET 能力状态（带身份头）。
func (s *InternalService) serveStatus(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		s.writeError(w, r, kerrors.New(http.StatusMethodNotAllowed, aicontract.ReasonInvalidArgument, "GET required"))
		return
	}
	if _, err := s.identify(r); err != nil {
		s.writeError(w, r, err)
		return
	}
	var st aicontract.PlaneStatus
	if s.status != nil {
		st = s.status.Status(r.Context())
	}
	w.Header().Set("Cache-Control", "no-cache")
	writeJSON(w, http.StatusOK, st)
}

// ---------------------------------------------------------------------------
// 公共：身份、信封、错误
// ---------------------------------------------------------------------------

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

// writeError 以 kratos 错误的形态写出（code / reason / message / metadata）：core 原样还原后交给浏览器，前端看到的
// 错误契约与拆分前一致。非业务错误（没有 reason 的普通 error）按 500 AI_UNSPECIFIED 处理，细节只进日志。
func (s *InternalService) writeError(w http.ResponseWriter, r *http.Request, err error) {
	body := toErrorBody(err)
	if body.Code >= 500 {
		s.log.ErrorContext(r.Context(), "internal request failed", "path", r.URL.Path, "error", err)
	}
	writeJSON(w, body.Code, body)
}

func toErrorBody(err error) aicontract.ErrorBody {
	var ke *kerrors.Error
	if errors.As(err, &ke) {
		code := int(ke.Code)
		if code < 400 || code > 599 {
			code = http.StatusInternalServerError
		}
		return aicontract.ErrorBody{Code: code, Reason: ke.Reason, Message: ke.Message, Metadata: ke.Metadata}
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return aicontract.ErrorBody{Code: http.StatusGatewayTimeout, Reason: aicontract.ReasonUnspecified, Message: "request timed out"}
	}
	return aicontract.ErrorBody{Code: http.StatusInternalServerError, Reason: aicontract.ReasonUnspecified, Message: "internal error"}
}

// identify 校验身份头。任何失败都以同一个 401 应答，细节只进日志。
func (s *InternalService) identify(r *http.Request) (planeid.Identity, error) {
	var id planeid.Identity
	if err := s.verifier.Verify(r, &id); err != nil {
		s.log.Warn("internal identity rejected", "error", err, "remote", r.RemoteAddr)
		return id, kerrors.Unauthorized(aicontract.ReasonIdentity, "internal identity is missing, invalid or expired")
	}
	return id, nil
}

// readEnvelope 读信封并把身份与随请求信息放进 ctx。
func (s *InternalService) readEnvelope(r *http.Request, id planeid.Identity) (context.Context, *aicontract.Envelope, error) {
	raw, err := io.ReadAll(io.LimitReader(r.Body, aicontract.MaxEnvelopeBytes+1))
	if err != nil {
		return nil, nil, kerrors.BadRequest(aicontract.ReasonInvalidArgument, "cannot read request body")
	}
	if len(raw) > aicontract.MaxEnvelopeBytes {
		return nil, nil, kerrors.New(http.StatusRequestEntityTooLarge, aicontract.ReasonInvalidArgument, "request body too large")
	}
	var env aicontract.Envelope
	if err := json.Unmarshal(raw, &env); err != nil {
		return nil, nil, kerrors.BadRequest(aicontract.ReasonInvalidArgument, "malformed envelope")
	}
	if len(env.AllowedTools) > aicontract.MaxAllowedTools {
		return nil, nil, kerrors.BadRequest(aicontract.ReasonInvalidArgument, "too many allowed tools")
	}
	req := &identity.Request{
		Identity: id, Delegated: env.Delegated, AllowedTools: env.AllowedTools, HasAllowed: env.AllowedTools != nil || (env.Actor != nil && env.Actor.IsAdmin),
		CatalogVersion: env.CatalogVersion, Actor: env.Actor, Context: env.Context, Spec: env.Spec,
	}
	return identity.WithRequest(r.Context(), req), &env, nil
}

// operation 路径后缀 → proto full method（带首个 /）。
func operation(path, prefix string) string {
	op := strings.TrimPrefix(path, prefix)
	if op == "" || strings.Contains(op, "..") {
		return ""
	}
	return "/" + op
}

// ---------------------------------------------------------------------------
// 一元
// ---------------------------------------------------------------------------

func (s *InternalService) serveOp(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		s.writeError(w, r, kerrors.New(http.StatusMethodNotAllowed, aicontract.ReasonInvalidArgument, "POST required"))
		return
	}
	id, err := s.identify(r)
	if err != nil {
		s.writeError(w, r, err)
		return
	}
	h, ok := s.unary[operation(r.URL.Path, aicontract.InternalOpPath)]
	if !ok {
		s.writeError(w, r, kerrors.NotFound(aicontract.ReasonNotFound, "unknown operation"))
		return
	}
	ctx, env, err := s.readEnvelope(r, id)
	if err != nil {
		s.writeError(w, r, err)
		return
	}
	resp, err := h(ctx, env.Request)
	if err != nil {
		s.writeError(w, r, err)
		return
	}
	raw, err := protojson.MarshalOptions{EmitUnpopulated: false}.Marshal(resp)
	if err != nil {
		s.writeError(w, r, fmt.Errorf("encode response: %w", err))
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(raw)
}

// ---------------------------------------------------------------------------
// 流式（SSE）
// ---------------------------------------------------------------------------

// serveStream Chat / Confirm：响应头延迟到首个事件才写出——轮次开始前的失败（停用 / 会话不存在 / 忙）仍以普通错误
// 响应返回；流式开始后的失败以 error 事件下发。流脱离服务器的请求超时，只受硬上限与 core 断开（连接 ctx）约束。
func (s *InternalService) serveStream(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		s.writeError(w, r, kerrors.New(http.StatusMethodNotAllowed, aicontract.ReasonInvalidArgument, "POST required"))
		return
	}
	id, err := s.identify(r)
	if err != nil {
		s.writeError(w, r, err)
		return
	}
	h, ok := s.streams[operation(r.URL.Path, aicontract.InternalStreamPath)]
	if !ok {
		s.writeError(w, r, kerrors.NotFound(aicontract.ReasonNotFound, "unknown operation"))
		return
	}
	ctx, env, err := s.readEnvelope(r, id)
	if err != nil {
		s.writeError(w, r, err)
		return
	}
	sw := newSSEWriter(w)
	if sw == nil {
		s.writeError(w, r, kerrors.InternalServer(aicontract.ReasonUnspecified, "streaming not supported by response writer"))
		return
	}
	// 请求体已读完：清除连接读截止时间，否则它在流式期间到点会让 net/http 取消请求 ctx。
	_ = http.NewResponseController(w).SetReadDeadline(time.Time{})
	runCtx, cancel := detach(ctx, r)
	defer cancel()
	runCtx, cancelTimeout := context.WithTimeout(runCtx, sseMaxDuration)
	defer cancelTimeout()
	emit := func(ev bizassistant.Event) error {
		data, err := json.Marshal(ev.Payload)
		if err != nil {
			return err
		}
		if err := sw.event(ev.Type, data); err != nil {
			cancel()
			return err
		}
		return nil
	}
	sw.startPing(runCtx, cancel)
	err = h(runCtx, env.Request, emit)
	sw.stopPing()
	sw.clearDeadline()
	if err != nil && !sw.started() {
		s.writeError(w, r, err)
	}
}

// detach 让流脱离服务器的请求超时（khttp.Timeout 作用于全部路由），只在 core 断开连接时取消。
func detach(ctx context.Context, r *http.Request) (context.Context, context.CancelFunc) {
	out, cancel := context.WithCancel(context.WithoutCancel(ctx))
	if base, ok := r.Context().Value(connCtxKey{}).(context.Context); ok {
		stop := context.AfterFunc(base, cancel)
		return out, func() { stop(); cancel() }
	}
	return out, cancel
}

type connCtxKey struct{}

// KeepConnContext 是服务器级过滤器：把连接级 ctx（不带 khttp.Timeout）存进请求 ctx，供流式接口在超时之外继续。
func KeepConnContext(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), connCtxKey{}, r.Context())))
	})
}

// sseWriter 串行化 SSE 写出（事件与心跳来自不同 goroutine）。与 core 拆分前的实现一致。
type sseWriter struct {
	w       http.ResponseWriter
	rc      *http.ResponseController
	flusher http.Flusher
	mu      sync.Mutex
	headers bool
	stop    chan struct{}
	done    chan struct{}
}

func newSSEWriter(w http.ResponseWriter) *sseWriter {
	flusher, ok := w.(http.Flusher)
	if !ok {
		return nil
	}
	return &sseWriter{w: w, rc: http.NewResponseController(w), flusher: flusher}
}

func (s *sseWriter) arm() { _ = s.rc.SetWriteDeadline(time.Now().Add(sseWriteTimeout)) }

func (s *sseWriter) clearDeadline() {
	s.mu.Lock()
	defer s.mu.Unlock()
	_ = s.rc.SetWriteDeadline(time.Time{})
}

func (s *sseWriter) writeHeaders() {
	if s.headers {
		return
	}
	s.headers = true
	h := s.w.Header()
	h.Set("Content-Type", "text/event-stream; charset=utf-8")
	h.Set("Cache-Control", "no-cache, no-transform")
	h.Set("Connection", "keep-alive")
	h.Set("X-Accel-Buffering", "no")
	s.w.WriteHeader(http.StatusOK)
}

func (s *sseWriter) started() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.headers
}

func (s *sseWriter) event(name string, data []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.arm()
	s.writeHeaders()
	if _, err := s.w.Write([]byte("event: " + name + "\ndata: ")); err != nil {
		return err
	}
	if _, err := s.w.Write(data); err != nil {
		return err
	}
	if _, err := s.w.Write([]byte("\n\n")); err != nil {
		return err
	}
	s.flusher.Flush()
	return nil
}

func (s *sseWriter) ping() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.headers {
		return nil
	}
	s.arm()
	if _, err := s.w.Write([]byte(": ping\n\n")); err != nil {
		return err
	}
	s.flusher.Flush()
	return nil
}

func (s *sseWriter) startPing(ctx context.Context, cancel context.CancelFunc) {
	s.stop = make(chan struct{})
	s.done = make(chan struct{})
	go func() {
		defer close(s.done)
		ticker := time.NewTicker(ssePingInterval)
		defer ticker.Stop()
		for {
			select {
			case <-s.stop:
				return
			case <-ctx.Done():
				return
			case <-ticker.C:
				if err := s.ping(); err != nil {
					cancel()
					return
				}
			}
		}
	}()
}

func (s *sseWriter) stopPing() {
	if s.stop == nil {
		return
	}
	close(s.stop)
	<-s.done
}

// ---------------------------------------------------------------------------
// 一次性补全
// ---------------------------------------------------------------------------

func (s *InternalService) serveComplete(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		s.writeError(w, r, kerrors.New(http.StatusMethodNotAllowed, aicontract.ReasonInvalidArgument, "POST required"))
		return
	}
	id, err := s.identify(r)
	if err != nil {
		s.writeError(w, r, err)
		return
	}
	raw, err := io.ReadAll(io.LimitReader(r.Body, aicontract.CompleteMaxPromptBytes*2))
	if err != nil {
		s.writeError(w, r, kerrors.BadRequest(aicontract.ReasonInvalidArgument, "cannot read request body"))
		return
	}
	var req aicontract.CompleteRequest
	if err := json.Unmarshal(raw, &req); err != nil {
		s.writeError(w, r, kerrors.BadRequest(aicontract.ReasonInvalidArgument, "malformed request"))
		return
	}
	caller := id.Service
	if caller == "" {
		caller = "user:" + id.UserID
	}
	ctx, cancel := detach(r.Context(), r)
	defer cancel()
	resp, err := s.complete.Complete(ctx, caller, req)
	if err != nil {
		s.writeError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, resp)
}
