package service

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/gorilla/mux"

	"github.com/lanyulei/reborn/backend/kit/idgen"
	"github.com/lanyulei/reborn/backend/kit/planeid"
	"github.com/lanyulei/reborn/backend/kit/provisioncontract"
	"github.com/lanyulei/reborn/backend/provision/internal/biz"
	"github.com/lanyulei/reborn/backend/provision/internal/conf"
)

// InternalService core 访问引擎内部接口的处理器（挂在健康检查 / 指标监听上，kit/provisioncontract 的
// Internal* 路径）：候选项查询、栈状态导出、预检与迁入、云账号连通性检查。每个请求带 kit/planeid 的签名身份头。
// 这里的用户是谁由 core 判定后放在身份头里：引擎只认「这是 core 代这个用户来的」。
type InternalService struct {
	verifier *planeid.Verifier
	options  *biz.OptionsUsecase
	states   *biz.StateIOUsecase
	verify   *biz.VerifyUsecase
	log      *slog.Logger
}

// NewInternalService new an InternalService。server.internal_key 为空时接口停用（503），配置了但不足 32 字节
// 则装配失败（与持续交付引擎的调试终端同一口径）。
func NewInternalService(c *conf.Server, options *biz.OptionsUsecase, states *biz.StateIOUsecase, verify *biz.VerifyUsecase, logger *slog.Logger) (*InternalService, error) {
	keys, err := planeid.ParseKeyring(c.GetInternalKey())
	if err != nil {
		return nil, errors.New("server.internal_key must be at least 32 bytes (export REBORN_PROVISION_INTERNAL_KEY)")
	}
	s := &InternalService{options: options, states: states, verify: verify, log: logger}
	if keys.Empty() {
		logger.Warn("server.internal_key is not configured: live options, account connectivity checks and state export/import are disabled")
		return s, nil
	}
	s.verifier = planeid.NewVerifier(keys)
	// 校验器为核对请求体摘要要把请求体读进内存，缺省上限 8 MiB；状态迁入 / 预检的请求体是整份状态文件
	// （至多 MaxStateBytes），不放宽的话超过 8 MiB 的状态一律被当成验签失败（401）。候选项查询的请求体仍由
	// 监听层按通用上限拦住（server.NewHTTPServer 按路径限体）。
	s.verifier.MaxBody = InternalStateBodyLimit
	return s, nil
}

// InternalStateBodyLimit 内部状态接口（迁入、预检）的请求体上限：一份状态文件（MaxStateBytes）加余量。
// 监听层的限体、验签时读入的上限、处理器读请求体的上限都用它，三处不一致时大状态会在其中一处被拒。
const InternalStateBodyLimit = provisioncontract.MaxStateBytes + (8 << 20)

// Enabled 内部接口是否启用（配置了 server.internal_key）。
func (s *InternalService) Enabled() bool { return s.verifier != nil }

// Routes 内部接口的路径到处理器（server 层据此注册；仅 engine 角色）。
func (s *InternalService) Routes() map[string]http.HandlerFunc {
	return map[string]http.HandlerFunc{
		provisioncontract.InternalOptionsPath:       s.serve(s.optionsEndpoint, http.MethodPost),
		provisioncontract.InternalStatePath:         s.serve(s.stateEndpoint, http.MethodGet, http.MethodPost),
		provisioncontract.InternalStateInspectPath:  s.serve(s.inspectEndpoint, http.MethodPost),
		provisioncontract.InternalAccountVerifyPath: s.serve(s.verifyEndpoint, http.MethodPost),
	}
}

// internalCall 一次内部接口调用：Method 是请求方法（已在该接口允许的方法之内）；UserID 来自身份头；PathID 是
// 路径里的栈标识；Body 是请求体原文。
type internalCall struct {
	Method, UserID, PathID string
	Body                   []byte
}

// internalEndpoint 一个内部接口。
type internalEndpoint func(ctx context.Context, call internalCall) (status int, resp any, err error)

// serve 包装公共流程：校验签名身份头 → 只接受该接口声明的方法 → 限体 → 调用接口 → 编码应答或错误。签名绑定方法与
// 含查询串的 URI，先校验再看内容；校验失败一律 401、细节只进日志。
func (s *InternalService) serve(ep internalEndpoint, methods ...string) http.HandlerFunc {
	return func(w http.ResponseWriter, req *http.Request) {
		if s.verifier == nil {
			writeInternalError(w, http.StatusServiceUnavailable, provisioncontract.InternalReasonUnavailable, "internal endpoint disabled (server.internal_key is not configured)")
			return
		}
		var id planeid.Identity
		if err := s.verifier.Verify(req, &id); err != nil {
			s.log.WarnContext(req.Context(), "internal identity rejected", "path", req.URL.Path, "remote", req.RemoteAddr, "error", err)
			writeInternalError(w, http.StatusUnauthorized, "unauthorized", "internal identity is missing, invalid or expired")
			return
		}
		// 调用方必须是 core。不要求「纯服务身份」：导出 / 迁入是 core 代某个用户来的，身份头里同时带着用户 ID
		// （kit/planeid.Identity：用户请求由 core 转发时 Service 也填 core），要求 UserID 为空会把它们一律拒掉。
		if id.Service != provisioncontract.InternalService {
			writeInternalError(w, http.StatusForbidden, provisioncontract.InternalReasonDenied, "only core may call the internal endpoint")
			return
		}
		if !slices.Contains(methods, req.Method) {
			w.Header().Set("Allow", strings.Join(methods, ", "))
			writeInternalError(w, http.StatusMethodNotAllowed, provisioncontract.InternalReasonInvalid, "method not allowed")
			return
		}
		body, err := readBody(w, req, InternalStateBodyLimit)
		if err != nil {
			if errors.Is(err, errBodyTooLarge) {
				writeInternalError(w, http.StatusRequestEntityTooLarge, provisioncontract.InternalReasonTooLarge, "request body too large")
			}
			return
		}
		// {id} 取自路由：这里的监听经 kit/httpx.NewPlaneServer 装在 Kratos 的 http.Server 上，路由是
		// gorilla/mux（Kratos v3 的底层路由器），路径参数只放在请求上下文里——标准库的 req.PathValue 只有
		// http.ServeMux 才会填，在这恒为空。与 Kratos 自己的 Context.Vars() 同一取法。
		pathID := mux.Vars(req)["id"]
		status, resp, err := ep(req.Context(), internalCall{Method: req.Method, UserID: id.UserID, PathID: pathID, Body: body})
		if err != nil {
			s.fail(w, req, err)
			return
		}
		if resp == nil {
			w.WriteHeader(status)
			return
		}
		if body, ok := resp.([]byte); ok {
			// 导出的压缩包。
			w.Header().Set("Content-Type", "application/gzip")
			w.Header().Set("Content-Disposition", `attachment; filename="stack-`+pathID+`.tar.gz"`)
			w.Header().Set("Content-Length", itoa(len(body)))
			w.Header().Set("Cache-Control", "no-store")
			w.Header().Set("X-Content-Type-Options", "nosniff")
			w.WriteHeader(status)
			_, _ = w.Write(body)
			return
		}
		w.Header().Set("Cache-Control", "no-store")
		writeJSON(w, status, resp)
	}
}

// optionsEndpoint 候选项查询（POST {prefix}/options）。
func (s *InternalService) optionsEndpoint(ctx context.Context, call internalCall) (int, any, error) {
	var req provisioncontract.OptionsRequest
	if err := decode(bytes.NewReader(call.Body), &req); err != nil {
		return 0, nil, biz.ErrInvalidRequest
	}
	resp, err := s.options.Query(ctx, req)
	if err != nil {
		return 0, nil, err
	}
	return http.StatusOK, resp, nil
}

// stateEndpoint 栈状态：GET 导出（返回 tar.gz），POST 迁入（请求体是状态文件原文）。严格按方法分发，不看
// 「有没有请求体」：导出带请求体、迁入不带请求体都是不合法的请求（400）——一个丢了请求体的迁入不会被当成导出，
// 把含敏感值的状态包应答回去。方法与 core 的客户端一致（core/internal/pkg/provisionplane）。
func (s *InternalService) stateEndpoint(ctx context.Context, call internalCall) (int, any, error) {
	if !idgen.IsUUID(call.PathID) {
		return 0, nil, biz.ErrNotFound
	}
	if call.Method == http.MethodGet {
		if len(call.Body) != 0 {
			return 0, nil, fmt.Errorf("%w: state export takes no request body", biz.ErrInvalidRequest)
		}
		data, err := s.states.Export(ctx, call.PathID, call.UserID)
		if err != nil {
			return 0, nil, err
		}
		return http.StatusOK, data, nil
	}
	if len(call.Body) == 0 {
		return 0, nil, fmt.Errorf("%w: state import requires the state file as the request body", biz.ErrInvalidRequest)
	}
	resp, err := s.states.Import(ctx, call.PathID, call.UserID, call.Body)
	if err != nil {
		return 0, nil, err
	}
	return http.StatusOK, resp, nil
}

// inspectEndpoint 预检状态文件（POST {prefix}/stacks/{id}/state/inspect）。
func (s *InternalService) inspectEndpoint(ctx context.Context, call internalCall) (int, any, error) {
	if !idgen.IsUUID(call.PathID) {
		return 0, nil, biz.ErrNotFound
	}
	resp, err := s.states.Inspect(ctx, call.PathID, call.Body)
	if err != nil {
		return 0, nil, err
	}
	return http.StatusOK, resp, nil
}

// verifyEndpoint 云账号连通性检查（POST {prefix}/accounts/{id}/verify，无请求体）。
func (s *InternalService) verifyEndpoint(ctx context.Context, call internalCall) (int, any, error) {
	if !idgen.IsUUID(call.PathID) {
		return 0, nil, biz.ErrNotFound
	}
	if len(call.Body) != 0 {
		return 0, nil, fmt.Errorf("%w: account verification takes no request body", biz.ErrInvalidRequest)
	}
	resp, err := s.verify.Verify(ctx, call.PathID)
	if err != nil {
		return 0, nil, err
	}
	return http.StatusOK, resp, nil
}

// fail 把用例错误映射成内部接口的错误体（core 据此映射成对用户的错误）。
func (s *InternalService) fail(w http.ResponseWriter, req *http.Request, err error) {
	var status int
	var reason, message string
	switch {
	case errors.Is(err, biz.ErrPlaneDenied), errors.Is(err, biz.ErrNotFound):
		status, reason, message = http.StatusNotFound, provisioncontract.InternalReasonNotFound, "the stack or cloud account does not exist"
	case errors.Is(err, biz.ErrOptionsInvalid):
		status, reason, message = http.StatusBadRequest, provisioncontract.InternalReasonInvalid, err.Error()
	case errors.Is(err, biz.ErrStateConflict):
		status, reason, message = http.StatusConflict, provisioncontract.InternalReasonConflict, err.Error()
	case errors.Is(err, biz.ErrStateImport), errors.Is(err, biz.ErrStateRejected):
		status, reason, message = http.StatusUnprocessableEntity, provisioncontract.InternalReasonInvalid, err.Error()
	case errors.Is(err, biz.ErrInvalidRequest):
		status, reason, message = http.StatusBadRequest, provisioncontract.InternalReasonInvalid, err.Error()
	default:
		s.log.ErrorContext(req.Context(), "internal api request failed", "path", req.URL.Path, "method", req.Method, "error", err)
		status, reason, message = http.StatusInternalServerError, provisioncontract.InternalReasonUnavailable, "internal error"
	}
	writeInternalError(w, status, reason, message)
}

// writeInternalError 写内部接口的错误体（kit/provisioncontract.InternalError）。
func writeInternalError(w http.ResponseWriter, status int, reason, message string) {
	w.Header().Set("Cache-Control", "no-store")
	writeJSON(w, status, provisioncontract.InternalError{Reason: reason, Message: truncateText(message, 512)})
}

// itoa 整数转十进制。
func itoa(n int) string { return strconv.Itoa(n) }

// truncateText 文字按字符截断并收成一行（错误说明里不带控制字符）。
func truncateText(s string, max int) string {
	s = strings.Map(func(r rune) rune {
		if r < 0x20 || r == 0x7f {
			return ' '
		}
		return r
	}, s)
	if utf8.RuneCountInString(s) <= max {
		return s
	}
	return string([]rune(s)[:max])
}
