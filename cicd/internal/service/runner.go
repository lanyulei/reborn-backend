// Package service 实现引擎面向执行节点的 HTTP 协议（kit/cicdcontract：四个 JSON 的 POST 接口，外加依赖缓存的两个
// 二进制接口，见 cache.go；调试终端的两条 WebSocket 腿见 debug.go）。薄编排层：鉴权、解码、调用 biz 用例、把用例错误映射为
// 协议状态码；不含业务规则，不 import data。
//
// 状态码（契约）：200 成功；400 请求不合法；401 令牌无效；403 节点已停用；409 租约已失效；413 请求体超限；
// 503 制品存储未配置；其余 5xx 由节点按可重试处理。接入令牌与任务内容（含凭据明文）不写日志。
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

	"github.com/lanyulei/reborn/backend/cicd/internal/biz"
	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"

	"github.com/google/wire"
)

// ProviderSet is service providers.
var ProviderSet = wire.NewSet(NewRunnerService, NewDebugService)

// claimPollInterval 长轮询期间重试领取的间隔。
const claimPollInterval = 2 * time.Second

// RunnerService 执行节点协议的 HTTP 处理器。
type RunnerService struct {
	uc        *biz.RunnerUsecase
	cache     *biz.CacheUsecase
	artifacts *biz.ArtifactUsecase
	debug     *biz.DebugUsecase
	log       *slog.Logger
	// stopping 停机开始时关闭：长轮询立即以「没有任务」应答，不再发起新的领取（领到的作业可能来不及应答）。
	stopping chan struct{}
	stopOnce sync.Once
}

// NewRunnerService new a RunnerService.
func NewRunnerService(uc *biz.RunnerUsecase, cache *biz.CacheUsecase, artifacts *biz.ArtifactUsecase, debug *biz.DebugUsecase, logger *slog.Logger) *RunnerService {
	return &RunnerService{uc: uc, cache: cache, artifacts: artifacts, debug: debug, log: logger, stopping: make(chan struct{})}
}

// KnownRunner 节点 ID 是否真实存在（监听层认证失败窗口的分桶依据，见 biz.RunnerUsecase.KnownRunner）。
func (s *RunnerService) KnownRunner(ctx context.Context, id string) bool {
	return s.uc.KnownRunner(ctx, id)
}

// BeginStop 通知在途的长轮询尽快返回、在途的调试会话以 shutdown 结束（server 层停机时调用，幂等）。
func (s *RunnerService) BeginStop() {
	s.stopOnce.Do(func() {
		close(s.stopping)
		s.debug.Shutdown()
	})
}

// Routes 返回协议路径到处理器的映射（server 层据此注册路由）。缓存与制品接口传输二进制归档，不走 handle（JSON）。
func (s *RunnerService) Routes() map[string]http.HandlerFunc {
	return map[string]http.HandlerFunc{
		cc.RunnerPathHeartbeat:   s.handle(s.heartbeat),
		cc.RunnerPathClaim:       s.handle(s.claim),
		cc.RunnerPathReport:      s.handle(s.report),
		cc.RunnerPathFinish:      s.handle(s.finish),
		cc.RunnerPathCacheGet:    s.cacheGet,
		cc.RunnerPathCachePut:    s.cachePut,
		cc.RunnerPathArtifactGet: s.artifactGet,
		cc.RunnerPathArtifactPut: s.artifactPut,
		cc.RunnerPathDebugAttach: s.debugAttach,
	}
}

type endpoint func(ctx context.Context, r *biz.Runner, body io.Reader) (any, error)

// handle 包装公共流程：只接受 POST → Bearer 令牌鉴权 → 调用接口 → 编码应答或错误。
func (s *RunnerService) handle(ep endpoint) http.HandlerFunc {
	return func(w http.ResponseWriter, req *http.Request) {
		if req.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			writeError(w, http.StatusMethodNotAllowed, "method not allowed")
			return
		}
		ctx := req.Context()
		runner, err := s.uc.Authenticate(ctx, bearerToken(req))
		if err != nil {
			s.fail(w, req, "", err)
			return
		}
		out, err := ep(ctx, runner, req.Body)
		if err != nil {
			s.fail(w, req, runner.ID, err)
			return
		}
		claim, _ := out.(*cc.ClaimResponse)
		claimed := claim != nil && claim.Task != nil
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		err = json.NewEncoder(w).Encode(out)
		if err == nil && claimed {
			err = delivered(ctx, w)
		}
		if err != nil {
			s.log.WarnContext(ctx, "write runner api response failed", "path", req.URL.Path, "runner_id", runner.ID, "error", err)
			if claimed {
				s.uc.Unclaim(ctx, claim.Task.JobID, claim.Task.LeaseToken)
			}
		}
	}
}

// delivered 尽力确认带任务的领取应答送到了节点。
func delivered(ctx context.Context, w http.ResponseWriter) error {
	if err := http.NewResponseController(w).Flush(); err != nil && !errors.Is(err, http.ErrNotSupported) {
		return err
	}
	return ctx.Err()
}

func (s *RunnerService) heartbeat(ctx context.Context, r *biz.Runner, body io.Reader) (any, error) {
	var in cc.HeartbeatRequest
	if err := decode(body, &in); err != nil {
		return nil, err
	}
	resp, err := s.uc.Heartbeat(ctx, r, &in)
	if err != nil {
		return nil, err
	}
	// 等本节点接入的调试会话（查询失败只告警，心跳照常应答）。
	resp.DebugSessions = s.debug.Pending(ctx, r.ID)
	return resp, nil
}

// claim 领取：没有任务且节点愿意等时长轮询（至多 MaxClaimWaitSeconds），每 claimPollInterval 再试一次。
func (s *RunnerService) claim(ctx context.Context, r *biz.Runner, body io.Reader) (any, error) {
	var in cc.ClaimRequest
	if err := decodeOptional(body, &in); err != nil {
		return nil, err
	}
	wait := min(max(in.WaitSeconds, 0), cc.MaxClaimWaitSeconds)
	deadline := time.Now().Add(time.Duration(wait) * time.Second)
	timer := time.NewTimer(claimPollInterval)
	defer timer.Stop()
	for {
		select {
		case <-s.stopping:
			return &cc.ClaimResponse{}, nil
		default:
		}
		task, err := s.uc.Claim(ctx, r)
		if err != nil || task != nil || time.Now().After(deadline) {
			if err != nil {
				return nil, err
			}
			return &cc.ClaimResponse{Task: task}, nil
		}
		timer.Reset(claimPollInterval)
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-s.stopping:
			return &cc.ClaimResponse{}, nil
		case <-timer.C:
		}
	}
}

func (s *RunnerService) report(ctx context.Context, r *biz.Runner, body io.Reader) (any, error) {
	var in cc.ReportRequest
	if err := decode(body, &in); err != nil {
		return nil, err
	}
	return s.uc.Report(ctx, r, &in)
}

func (s *RunnerService) finish(ctx context.Context, r *biz.Runner, body io.Reader) (any, error) {
	var in cc.FinishRequest
	if err := decode(body, &in); err != nil {
		return nil, err
	}
	if err := s.uc.Finish(ctx, r, &in); err != nil {
		return nil, err
	}
	return struct{}{}, nil
}

var errBodyTooLarge = errors.New("request body too large")

func decode(body io.Reader, v any) error {
	if err := json.NewDecoder(body).Decode(v); err != nil {
		return bodyError(err)
	}
	return nil
}

// decodeOptional 请求体可为空（领取）；非空时须是合法 JSON，并读尽剩余内容。
func decodeOptional(body io.Reader, v any) error {
	raw, err := io.ReadAll(body)
	if err != nil {
		return bodyError(err)
	}
	if len(strings.TrimSpace(string(raw))) == 0 {
		return nil
	}
	if err := json.Unmarshal(raw, v); err != nil {
		return bodyError(err)
	}
	return nil
}

func bodyError(err error) error {
	var tooLarge *http.MaxBytesError
	if errors.As(err, &tooLarge) {
		return errBodyTooLarge
	}
	return fmt.Errorf("%w: malformed json body", biz.ErrInvalidRequest)
}

func bearerToken(req *http.Request) string {
	const prefix = "bearer "
	h := req.Header.Get("Authorization")
	if len(h) <= len(prefix) || !strings.EqualFold(h[:len(prefix)], prefix) {
		return ""
	}
	return strings.TrimSpace(h[len(prefix):])
}

// fail 把用例错误映射为协议状态码。5xx 记错误日志，应答体只给笼统说明。
func (s *RunnerService) fail(w http.ResponseWriter, req *http.Request, runnerID string, err error) {
	switch {
	case errors.Is(err, biz.ErrUnauthorized):
		writeError(w, http.StatusUnauthorized, "invalid runner token")
	case errors.Is(err, biz.ErrRunnerDisabled):
		writeError(w, http.StatusForbidden, "runner is disabled")
	case errors.Is(err, biz.ErrLeaseLost):
		writeError(w, http.StatusConflict, "job lease lost")
	case errors.Is(err, biz.ErrInvalidRequest):
		writeError(w, http.StatusBadRequest, err.Error())
	case errors.Is(err, biz.ErrNotFound):
		writeError(w, http.StatusNotFound, "not found")
	case errors.Is(err, errBodyTooLarge):
		writeError(w, http.StatusRequestEntityTooLarge, "request body too large")
	case errors.Is(err, biz.ErrCacheQuota):
		writeError(w, http.StatusRequestEntityTooLarge, err.Error())
	case errors.Is(err, biz.ErrCacheDisabled):
		writeError(w, http.StatusRequestEntityTooLarge, "cache is disabled for this project")
	case errors.Is(err, biz.ErrArtifactQuota):
		writeError(w, http.StatusRequestEntityTooLarge, err.Error())
	case errors.Is(err, biz.ErrArtifactUnavailable):
		writeError(w, http.StatusServiceUnavailable, "artifact storage is not configured on the engine (engine.cache.driver)")
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		writeError(w, http.StatusRequestTimeout, "request cancelled")
	default:
		s.log.ErrorContext(req.Context(), "runner api request failed", "path", req.URL.Path, "runner_id", runnerID, "error", err)
		writeError(w, http.StatusInternalServerError, "internal error")
	}
}

func writeError(w http.ResponseWriter, status int, msg string) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]string{"error": msg})
}
