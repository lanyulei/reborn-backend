package service

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/aiplane"
	"github.com/lanyulei/reborn/backend/core/internal/conf"
	"github.com/lanyulei/reborn/backend/kit/aicontract"
	"github.com/lanyulei/reborn/backend/kit/planeid"

	kerrors "github.com/go-kratos/kratos/v3/errors"
	"github.com/google/wire"
)

// ProviderSet is AI 网关 service providers（工具目录在启动期生成一次）。
var ProviderSet = wire.NewSet(NewToolCatalog, NewPlaneService)

// maxPlaneBodyBytes 内部接口请求体上限（最大的是批量显示名：1000 个 ID）。
const maxPlaneBodyBytes = 256 << 10

// PlaneService core 对数据面开放的内部接口（/internal/v1/plane/*）：只做身份校验、编解码；策略在 biz。
// 这些路由不经过 JWT 中间件（数据面没有用户令牌），身份只认 kit/planeid 的签名头。
type PlaneService struct {
	key []byte
	uc  *biz.PlaneUsecase
	log *slog.Logger
	now func() time.Time
}

// NewPlaneService new a PlaneService。密钥不足 32 字节时每个请求都被拒绝（401）：数据面没部署时这些接口本就没人调。
func NewPlaneService(c *conf.AI, uc *biz.PlaneUsecase, logger *slog.Logger) *PlaneService {
	key := []byte(c.GetInternalKey())
	if len(key) < planeid.MinInternalKeyBytes {
		key = nil
	}
	return &PlaneService{key: key, uc: uc, log: logger, now: time.Now}
}

// Register 把内部接口挂到路由上（原生 net/http 处理器：不走生成代码与中间件链）。
func (s *PlaneService) Register(handle func(path string, h http.Handler)) {
	handle(aicontract.PlaneToolCatalogPath, http.HandlerFunc(s.serveCatalog))
	handle(aicontract.PlaneMachineTokenPath, s.jsonHandler(func(ctx context.Context, id planeid.Identity, raw []byte) (any, error) {
		var req aicontract.MachineTokenRequest
		if err := json.Unmarshal(raw, &req); err != nil {
			return nil, biz.ErrInvalidArgument
		}
		return s.uc.MachineToken(ctx, id, req)
	}))
	handle(aicontract.PlaneActorPath, s.jsonHandler(func(ctx context.Context, id planeid.Identity, raw []byte) (any, error) {
		var req aicontract.ActorRequest
		if err := json.Unmarshal(raw, &req); err != nil {
			return nil, biz.ErrInvalidArgument
		}
		return s.uc.Actor(ctx, id, req)
	}))
	handle(aicontract.PlaneNamesPath, s.jsonHandler(func(ctx context.Context, id planeid.Identity, raw []byte) (any, error) {
		var req aicontract.NamesRequest
		if err := json.Unmarshal(raw, &req); err != nil {
			return nil, biz.ErrInvalidArgument
		}
		return s.uc.Names(ctx, id, req)
	}))
	handle(aicontract.PlaneIncidentPath, s.jsonHandler(func(ctx context.Context, id planeid.Identity, raw []byte) (any, error) {
		var req aicontract.IncidentRequest
		if err := json.Unmarshal(raw, &req); err != nil {
			return nil, biz.ErrInvalidArgument
		}
		return s.uc.Incident(ctx, id, req)
	}))
}

// identify 校验身份头。任何失败都以同一个 401 应答，细节只进日志。
func (s *PlaneService) identify(r *http.Request) (planeid.Identity, error) {
	var id planeid.Identity
	if s.key == nil {
		return id, kerrors.Unauthorized(aicontract.ReasonIdentity, "ai.internal_key is not configured")
	}
	if err := planeid.Verify(r.Header, s.key, s.now(), &id); err != nil {
		s.log.Warn("ai plane identity rejected", "error", err, "remote", r.RemoteAddr, "path", r.URL.Path)
		return id, kerrors.Unauthorized(aicontract.ReasonIdentity, "internal identity is missing, invalid or expired")
	}
	return id, nil
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

// writeError 以 aicontract.ErrorBody 写出业务错误；非业务错误按 500，细节只进日志。
func (s *PlaneService) writeError(w http.ResponseWriter, r *http.Request, err error) {
	var ke *kerrors.Error
	body := aicontract.ErrorBody{Code: http.StatusInternalServerError, Reason: aicontract.ReasonUnspecified, Message: "internal error"}
	if errors.As(err, &ke) && ke.Code >= 400 && ke.Code <= 599 {
		body = aicontract.ErrorBody{Code: int(ke.Code), Reason: ke.Reason, Message: ke.Message, Metadata: ke.Metadata}
	}
	if body.Code >= 500 {
		s.log.ErrorContext(r.Context(), "ai plane internal request failed", "path", r.URL.Path, "error", err)
	}
	writeJSON(w, body.Code, body)
}

// jsonHandler POST + 身份头 + JSON 请求体 → JSON 响应。
func (s *PlaneService) jsonHandler(fn func(ctx context.Context, id planeid.Identity, raw []byte) (any, error)) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			s.writeError(w, r, kerrors.New(http.StatusMethodNotAllowed, aicontract.ReasonInvalidArgument, "POST required"))
			return
		}
		id, err := s.identify(r)
		if err != nil {
			s.writeError(w, r, err)
			return
		}
		raw, err := io.ReadAll(io.LimitReader(r.Body, maxPlaneBodyBytes+1))
		if err != nil || len(raw) > maxPlaneBodyBytes {
			s.writeError(w, r, kerrors.New(http.StatusRequestEntityTooLarge, aicontract.ReasonInvalidArgument, "request body too large"))
			return
		}
		out, err := fn(r.Context(), id, raw)
		if err != nil {
			s.writeError(w, r, err)
			return
		}
		writeJSON(w, http.StatusOK, out)
	})
}

// serveCatalog GET 工具目录：ETag = 版本；If-None-Match 命中返回 304。
func (s *PlaneService) serveCatalog(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		s.writeError(w, r, kerrors.New(http.StatusMethodNotAllowed, aicontract.ReasonInvalidArgument, "GET required"))
		return
	}
	id, err := s.identify(r)
	if err != nil {
		s.writeError(w, r, err)
		return
	}
	if !id.IsService() || id.Service != aicontract.ServiceAI {
		s.writeError(w, r, biz.ErrIdentity)
		return
	}
	cat := s.uc.Catalog()
	etag := `"` + cat.Version() + `"`
	w.Header().Set("ETag", etag)
	w.Header().Set("Cache-Control", "no-cache")
	for _, m := range strings.Split(r.Header.Get("If-None-Match"), ",") {
		if strings.TrimSpace(m) == etag {
			w.WriteHeader(http.StatusNotModified)
			return
		}
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(cat.JSON())
}
