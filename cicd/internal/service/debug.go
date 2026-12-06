package service

import (
	"context"
	"errors"
	"log/slog"
	"net/http"

	"github.com/lanyulei/reborn/backend/cicd/internal/biz"
	"github.com/lanyulei/reborn/backend/cicd/internal/conf"
	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
	"github.com/lanyulei/reborn/backend/kit/idgen"
	"github.com/lanyulei/reborn/backend/kit/planeid"

	"github.com/coder/websocket"
)

// 调试终端的两条 WebSocket 腿。两个监听都是 kratos http server：单请求超时（khttp.Timeout）写在 req.Context() 里、
// 连接级读写超时在 Hijack 时由 net/http 清掉（hijackLocked 置零 deadline），所以桥接用去掉取消的 ctx 跑，
// 连接的存活只看 WebSocket 本身。帧长上限由 SetReadLimit 兜住（契约 DebugMaxFrameSize + 类型字节与余量）。

// debugReadLimit WebSocket 单帧读上限。
const debugReadLimit = cc.DebugMaxFrameSize + 16

// wsConn 把 *websocket.Conn 适配成 biz.DebugConn（二进制帧）。
type wsConn struct{ c *websocket.Conn }

var _ biz.DebugConn = wsConn{}

func (w wsConn) Read(ctx context.Context) ([]byte, error) {
	_, data, err := w.c.Read(ctx)
	return data, err
}

func (w wsConn) Write(ctx context.Context, frame []byte) error {
	return w.c.Write(ctx, websocket.MessageBinary, frame)
}

func (w wsConn) Close(code int, reason string) error {
	return w.c.Close(websocket.StatusCode(code), reason) //nolint:gosec // 状态码来自 biz 的常量
}

// debugAttach 执行节点接入一条调试会话（GET → WebSocket，?session=<id>，Bearer 接入令牌）。接入落账在升级之前：
// 会话不存在 / 不属于该节点 / 不在待接入态时节点得到的是 404 而不是一条马上被关掉的连接。
func (s *RunnerService) debugAttach(w http.ResponseWriter, req *http.Request) {
	if req.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	runner, err := s.uc.Authenticate(req.Context(), bearerToken(req))
	if err != nil {
		s.fail(w, req, "", err)
		return
	}
	id := req.URL.Query().Get("session")
	if !idgen.IsUUID(id) {
		writeError(w, http.StatusBadRequest, "session must be a uuid")
		return
	}
	b, err := s.debug.AttachRunner(req.Context(), runner, id)
	if err != nil {
		s.fail(w, req, runner.ID, err)
		return
	}
	// 对端是节点进程而不是浏览器：不做 Origin 校验；终端流量小且已在 TLS 之下，不压缩。
	ws, err := websocket.Accept(w, req, &websocket.AcceptOptions{InsecureSkipVerify: true, CompressionMode: websocket.CompressionDisabled})
	if err != nil {
		s.log.WarnContext(req.Context(), "debug attach upgrade failed", "runner_id", runner.ID, "session_id", id, "error", err)
		s.debug.AbortRunner(b)
		return
	}
	ws.SetReadLimit(debugReadLimit)
	defer func() { _ = ws.CloseNow() }()
	s.debug.ServeRunner(context.WithoutCancel(req.Context()), b, wsConn{ws})
}

// DebugService core 接入调试会话的内部接口（挂在健康检查 / 指标监听上，kit/planeid 签名身份头）。
type DebugService struct {
	verifier *planeid.Verifier
	debug    *biz.DebugUsecase
	log      *slog.Logger
}

// NewDebugService new a DebugService。server.internal_key 为空时接口停用（503），配置了但不足 32 字节则装配失败。
func NewDebugService(c *conf.Server, debug *biz.DebugUsecase, logger *slog.Logger) (*DebugService, error) {
	keys, err := planeid.ParseKeyring(c.GetInternalKey())
	if err != nil {
		return nil, errors.New("server.internal_key must be at least 32 bytes (export REBORN_SERVER_INTERNAL_KEY)")
	}
	s := &DebugService{debug: debug, log: logger}
	if keys.Empty() {
		logger.Warn("server.internal_key is not configured: the debug terminal internal endpoint is disabled")
		return s, nil
	}
	s.verifier = planeid.NewVerifier(keys)
	return s, nil
}

// ServeHTTP core 接入一条调试会话（GET cc.InternalDebugPath?session=<id>）。签名绑定方法与含查询串的 URI，先校验再看参数；
// 校验失败一律 401、细节只进日志。
func (s *DebugService) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	if s.verifier == nil {
		writeError(w, http.StatusServiceUnavailable, "debug terminal is disabled on this engine (server.internal_key is not configured)")
		return
	}
	if req.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	var id planeid.Identity
	if err := s.verifier.Verify(req, &id); err != nil {
		s.log.WarnContext(req.Context(), "debug internal identity rejected", "error", err, "remote", req.RemoteAddr)
		writeError(w, http.StatusUnauthorized, "internal identity is missing, invalid or expired")
		return
	}
	session := req.URL.Query().Get("session")
	if !idgen.IsUUID(session) {
		writeError(w, http.StatusBadRequest, "session must be a uuid")
		return
	}
	b, err := s.debug.LookupCore(session)
	switch {
	case errors.Is(err, biz.ErrNotFound):
		writeError(w, http.StatusNotFound, "debug session is not attached on this engine")
		return
	case errors.Is(err, biz.ErrInvalidRequest):
		writeError(w, http.StatusConflict, "debug session already has a client")
		return
	case err != nil:
		s.log.ErrorContext(req.Context(), "lookup debug session failed", "session_id", session, "error", err)
		writeError(w, http.StatusInternalServerError, "internal error")
		return
	}
	// 对端是 core（身份头已校验）而不是浏览器：不做 Origin 校验。
	ws, err := websocket.Accept(w, req, &websocket.AcceptOptions{InsecureSkipVerify: true, CompressionMode: websocket.CompressionDisabled})
	if err != nil {
		return
	}
	ws.SetReadLimit(debugReadLimit)
	defer func() { _ = ws.CloseNow() }()
	if err := s.debug.ServeCore(context.WithoutCancel(req.Context()), b, wsConn{ws}); err != nil {
		s.log.WarnContext(req.Context(), "debug core leg rejected", "session_id", session, "user_id", id.UserID, "error", err)
		_ = ws.Close(websocket.StatusPolicyViolation, "session already has a client")
	}
}
