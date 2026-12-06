package service

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strings"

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
	verifier *planeid.Verifier
	uc       *biz.PlaneUsecase
	// runs 自主运行的运行规格（智能体域）；nil = 不支持。
	runs biz.RunSpecSource
	log  *slog.Logger
}

// NewPlaneService new a PlaneService。密钥未配置或不足 32 字节时每个请求都被拒绝（401）：数据面没部署时这些接口
// 本就没人调。
func NewPlaneService(c *conf.AI, uc *biz.PlaneUsecase, runs biz.RunSpecSource, logger *slog.Logger) *PlaneService {
	keys, err := planeid.ParseKeyring(c.GetInternalKey())
	if err != nil {
		keys = planeid.Keyring{}
	}
	s := &PlaneService{uc: uc, runs: runs, log: logger}
	if !keys.Empty() {
		s.verifier = planeid.NewVerifier(keys)
		s.verifier.MaxBody = maxPlaneBodyBytes
	}
	return s
}

// Register 把内部接口挂到路由上（原生 net/http 处理器：不走生成代码与中间件链）。
func (s *PlaneService) Register(handle func(path string, h http.Handler)) {
	handle(aicontract.PlaneToolCatalogPath, http.HandlerFunc(s.serveCatalog))
	handle(aicontract.PlaneActorPath, s.jsonHandler(func(ctx context.Context, id planeid.Identity, raw []byte) (any, error) {
		var req aicontract.ActorRequest
		if err := json.Unmarshal(raw, &req); err != nil {
			return nil, biz.ErrInvalidArgument
		}
		return s.uc.Actor(ctx, id, req)
	}))
	handle(aicontract.PlaneAgentRunSpecPath, s.jsonHandler(func(ctx context.Context, id planeid.Identity, raw []byte) (any, error) {
		if err := biz.RequirePlane(id); err != nil {
			return nil, err
		}
		var req aicontract.AgentRunSpecRequest
		if err := json.Unmarshal(raw, &req); err != nil || s.runs == nil {
			return nil, biz.ErrInvalidArgument
		}
		return s.runs.Spec(ctx, req.RunID)
	}))
}

// identify 校验身份头。任何失败都以同一个 401 应答，细节只进日志。
func (s *PlaneService) identify(r *http.Request) (planeid.Identity, error) {
	var id planeid.Identity
	if s.verifier == nil {
		return id, kerrors.Unauthorized(aicontract.ReasonIdentity, "ai.internal_key is not configured")
	}
	if err := s.verifier.Verify(r, &id); err != nil {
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
