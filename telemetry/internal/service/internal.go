// Package service 是日志链路数据面的接口层：core → telemetry 的内部接口（kit/telemetrycontract）。
// 只做身份校验、信封解码与操作分发；业务在 biz。
package service

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"slices"
	"strings"

	"github.com/lanyulei/reborn/backend/kit/planeid"
	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
	"github.com/lanyulei/reborn/backend/telemetry/internal/conf"

	kerrors "github.com/go-kratos/kratos/v3/errors"
	"github.com/google/wire"
)

// ProviderSet is service providers.
var ProviderSet = wire.NewSet(NewInternalKey, NewInternalService)

// InternalKey core 与本数据面之间的身份头签名密钥环（server.internal_key：逗号分隔多把，全部用于校验）。
type InternalKey struct {
	Keys planeid.Keyring
}

// NewInternalKey 取配置里的密钥环；任一把不足 32 字节按未配置处理（每个内部请求都会被拒绝），不阻断启动。
func NewInternalKey(c *conf.Server, log *slog.Logger) InternalKey {
	keys, err := planeid.ParseKeyring(c.GetInternalKey())
	if err != nil {
		keys = planeid.Keyring{}
	}
	if keys.Empty() {
		log.Error("server.internal_key is missing or shorter than 32 bytes: every internal request will be rejected")
	}
	return InternalKey{Keys: keys}
}

// Queries 查询用例（biz.QueryUsecase 实现）。Do 的错误是带 TELEMETRY_* reason 的 kratos 错误。
type Queries interface {
	Do(ctx context.Context, op string, env *tc.Envelope) (any, error)
	Status() tc.PlaneStatus
}

// InternalService 内部接口：POST /internal/telemetry/v1/<op>（请求体 tc.Envelope）与 GET …/status。
type InternalService struct {
	verifier *planeid.Verifier
	queries  Queries
	log      *slog.Logger
}

// NewInternalService new an InternalService。
func NewInternalService(key InternalKey, queries Queries, logger *slog.Logger) *InternalService {
	verifier := planeid.NewVerifier(key.Keys)
	verifier.MaxBody = tc.MaxEnvelopeBytes
	return &InternalService{verifier: verifier, queries: queries, log: logger}
}

// Register 把内部接口挂到路由上。
func (s *InternalService) Register(handlePrefix func(prefix string, h http.Handler)) {
	handlePrefix(tc.InternalPrefix, http.HandlerFunc(s.serve))
}

func (s *InternalService) serve(w http.ResponseWriter, r *http.Request) {
	op := strings.TrimPrefix(r.URL.Path, tc.InternalPrefix)
	// 先验身份再说别的：未通过校验的请求不该探出有哪些操作。
	if err := s.identify(r); err != nil {
		s.writeError(w, r, err)
		return
	}
	switch {
	case op == tc.OpStatus:
		if r.Method != http.MethodGet {
			s.writeError(w, r, kerrors.New(http.StatusMethodNotAllowed, tc.ReasonQueryInvalid, "GET required"))
			return
		}
		w.Header().Set("Cache-Control", "no-cache")
		writeJSON(w, http.StatusOK, s.queries.Status())
	case !slices.Contains(tc.Ops(), op):
		s.writeError(w, r, kerrors.NotFound(tc.ReasonUnsupported, "unknown operation"))
	case r.Method != http.MethodPost:
		s.writeError(w, r, kerrors.New(http.StatusMethodNotAllowed, tc.ReasonQueryInvalid, "POST required"))
	default:
		env, err := readEnvelope(r)
		if err != nil {
			s.writeError(w, r, err)
			return
		}
		out, err := s.queries.Do(r.Context(), op, env)
		if err != nil {
			s.writeError(w, r, err)
			return
		}
		writeJSON(w, http.StatusOK, out)
	}
}

// identify 校验身份头：签名、有效期、重放，且发起方必须是 core（数据范围与脱敏豁免都是 core 算好放在信封里的，
// 别的服务拿同一把密钥也不该直接调）。任何失败都以同一个 401 应答，细节只进日志。
func (s *InternalService) identify(r *http.Request) error {
	var id planeid.Identity
	err := s.verifier.Verify(r, &id)
	if err == nil && id.Service != tc.ServiceCore {
		err = errors.New("caller is not the core service")
	}
	if err != nil {
		s.log.Warn("internal identity rejected", "error", err, "remote", r.RemoteAddr)
		return kerrors.Unauthorized(tc.ReasonIdentityInvalid, "internal identity is missing, invalid or expired")
	}
	return nil
}

// readEnvelope 读信封（身份校验已把不超过上限的请求体放回 r.Body）。
func readEnvelope(r *http.Request) (*tc.Envelope, error) {
	raw, err := io.ReadAll(io.LimitReader(r.Body, tc.MaxEnvelopeBytes+1))
	if err != nil {
		return nil, kerrors.BadRequest(tc.ReasonQueryInvalid, "cannot read request body")
	}
	if len(raw) > tc.MaxEnvelopeBytes {
		return nil, kerrors.New(http.StatusRequestEntityTooLarge, tc.ReasonQueryInvalid, "request body too large")
	}
	var env tc.Envelope
	if err := json.Unmarshal(raw, &env); err != nil {
		return nil, kerrors.BadRequest(tc.ReasonQueryInvalid, "malformed envelope")
	}
	return &env, nil
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

// writeError 以 tc.ErrorBody 写出（状态码 = Code）。没有 reason 的普通 error 按 500 处理，细节只进日志。
func (s *InternalService) writeError(w http.ResponseWriter, r *http.Request, err error) {
	body := tc.ErrorBody{Code: http.StatusInternalServerError, Reason: tc.ReasonUnspecified, Message: "internal error"}
	var ke *kerrors.Error
	if errors.As(err, &ke) && ke.Code >= 400 && ke.Code <= 599 {
		body = tc.ErrorBody{Code: int(ke.Code), Reason: ke.Reason, Message: ke.Message}
	} else {
		s.log.ErrorContext(r.Context(), "internal request failed", "path", r.URL.Path, "error", err)
	}
	writeJSON(w, body.Code, body)
}
