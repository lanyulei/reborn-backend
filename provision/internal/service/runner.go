// Package service 实现引擎面向执行节点的 HTTP 协议（kit/provisioncontract：心跳、领取、上报、结束四个 JSON 接口，
// 状态后端的读写，未采纳状态的上传）。薄编排层：鉴权、限体、解码、调用 biz 用例、把用例错误映射为协议状态码；
// 不含业务规则，不 import data。
//
// 状态码（契约）：200 成功；204 读状态而栈从未写过状态；400 请求不合法；401 令牌无效；403 节点已停用；
// 409 租约或围栏令牌已失效；413 请求体超限；422 状态内容不被接受；429 同一节点的大请求过多，或本实例同时在处理的
// 大请求体请求过多（两种都可重试）；其余 5xx 由节点
// 按可重试处理（读状态除外：读不到就是失败，绝不当作空）。接入令牌、任务内容（含凭据明文）、状态与计划文件不写日志。
package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"

	"github.com/lanyulei/reborn/backend/kit/provisioncontract"
	"github.com/lanyulei/reborn/backend/kit/throttle"
	"github.com/lanyulei/reborn/backend/provision/internal/biz"

	"github.com/google/wire"
)

// ProviderSet is service providers.
var ProviderSet = wire.NewSet(NewRunnerService, NewInternalService)

// 各接口的请求体上限。
const (
	// smallBodyLimit 心跳、领取：只有几个字段。
	smallBodyLimit = 64 << 10
	// reportBodyLimit 上报：至多 MaxLogChunks 个日志块（各至多 MaxLogChunkBytes）加 MaxEvents 条事件，JSON 转义留一倍余量。
	reportBodyLimit = 2*provisioncontract.MaxLogChunks*provisioncontract.MaxLogChunkBytes + 4<<20
	// finishBodyLimit 结束：计划文件（JSON 里是 base64，膨胀到 4/3）加变更集与差异。
	finishBodyLimit = provisioncontract.MaxPlanFileBytes/3*4 + 2*provisioncontract.MaxChangeSetBytes + 4<<20
	// stateBodyLimit 状态写入与未采纳状态：请求体即状态文件原文。
	stateBodyLimit = provisioncontract.MaxStateBytes
)

// 同一节点同时在处理的大请求（结束、状态读写、未采纳状态：每个都可能在内存里放几十 MiB）的上限与排队上限。
const (
	heavyInflight = 4
	heavyQueued   = 8
)

// 整个进程同时在处理的带大请求体的请求（结束上报可带计划文件、状态写入、未采纳状态上传）的上限与排队上限。
// 按节点的闸只限得住单个节点：节点一多，每个节点各占 heavyInflight 份几十 MiB 的请求体，进程照样被撑爆。
// 这一道不分节点，满了应答 429（节点按可重试处理）。读状态不过这一道：它没有请求体，且读不到即失败。
const (
	heavyProcessInflight = 8
	heavyProcessQueued   = 16
	// heavyProcessKey 进程级并发闸唯一的键。
	heavyProcessKey = "process"
)

// RunnerService 执行节点协议的 HTTP 处理器。
type RunnerService struct {
	uc     *biz.RunnerUsecase
	states *biz.StateUsecase
	log    *slog.Logger
	// heavy 按节点的并发闸（kit/throttle）：进程内计数，只是本实例的自我保护，不承担全局口径。
	heavy *throttle.Gate
	// large 进程级的并发闸：所有节点的大请求体请求共用一个键。同样是进程内计数，只保护本实例的内存。
	large *throttle.Gate
}

// NewRunnerService new a RunnerService.
func NewRunnerService(uc *biz.RunnerUsecase, states *biz.StateUsecase, logger *slog.Logger) *RunnerService {
	return &RunnerService{
		uc: uc, states: states, log: logger,
		heavy: throttle.NewGate(throttle.GateOptions{MaxInflight: heavyInflight, MaxQueued: heavyQueued}),
		large: throttle.NewGate(throttle.GateOptions{MaxInflight: heavyProcessInflight, MaxQueued: heavyProcessQueued}),
	}
}

// enterHeavy 过并发闸：先过按节点的闸；upload 为真（请求带大请求体）再过进程级的闸。先节点后进程：一个节点
// 至多占进程级闸的 heavyInflight 个位置，排队也排在自己节点的闸前，挤不掉别的节点。任一道满了返回
// throttle.ErrGateFull（429）。err 为 nil 时调用方须在处理结束后调用 leave。请求体在过闸之后才读。
func (s *RunnerService) enterHeavy(ctx context.Context, runnerID string, upload bool) (leave func(), err error) {
	leaveNode, err := s.heavy.Enter(ctx, runnerID)
	if err != nil {
		return nil, err
	}
	if !upload {
		return leaveNode, nil
	}
	leaveProcess, err := s.large.Enter(ctx, heavyProcessKey)
	if err != nil {
		leaveNode()
		return nil, err
	}
	return func() {
		leaveProcess()
		leaveNode()
	}, nil
}

// KnownRunner 节点 ID 是否真实存在（监听层认证失败窗口的分桶依据，见 biz.RunnerUsecase.KnownRunner）。
func (s *RunnerService) KnownRunner(ctx context.Context, id string) bool {
	return s.uc.KnownRunner(ctx, id)
}

// Routes 返回协议路径到处理器的映射（server 层据此注册路由）。每个处理器自带鉴权与请求体上限。
func (s *RunnerService) Routes() map[string]http.HandlerFunc {
	return map[string]http.HandlerFunc{
		provisioncontract.RunnerPathHeartbeat:    s.handle(smallBodyLimit, false, s.heartbeat),
		provisioncontract.RunnerPathClaim:        s.handle(smallBodyLimit, false, s.claim),
		provisioncontract.RunnerPathReport:       s.handle(reportBodyLimit, false, s.report),
		provisioncontract.RunnerPathFinish:       s.handle(finishBodyLimit, true, s.finish),
		provisioncontract.RunnerPathState:        s.state,
		provisioncontract.RunnerPathPendingState: s.pendingState,
	}
}

// endpoint 一个 JSON 接口：解码请求体、调用用例，返回应答体。
type endpoint func(ctx context.Context, r *biz.Runner, body io.Reader) (any, error)

// handle 包装 JSON 接口的公共流程：只接受 POST → Bearer 令牌鉴权 →（大请求过并发闸，见 enterHeavy）→ 限体 → 调用接口 → 编码应答或错误。
func (s *RunnerService) handle(limit int64, heavy bool, ep endpoint) http.HandlerFunc {
	return func(w http.ResponseWriter, req *http.Request) {
		runner, ok := s.admit(w, req, http.MethodPost)
		if !ok {
			return
		}
		ctx := req.Context()
		if heavy {
			leave, err := s.enterHeavy(ctx, runner.ID, true)
			if err != nil {
				s.fail(w, req, runner.ID, err)
				return
			}
			defer leave()
		}
		out, err := ep(ctx, runner, http.MaxBytesReader(w, req.Body, limit))
		if err != nil {
			s.fail(w, req, runner.ID, err)
			return
		}
		writeJSON(w, http.StatusOK, out)
	}
}

// admit 校验方法并鉴权；不通过时已写好应答。
func (s *RunnerService) admit(w http.ResponseWriter, req *http.Request, methods ...string) (*biz.Runner, bool) {
	allowed := false
	for _, m := range methods {
		allowed = allowed || req.Method == m
	}
	if !allowed {
		w.Header().Set("Allow", strings.Join(methods, ", "))
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return nil, false
	}
	runner, err := s.uc.Authenticate(req.Context(), bearerToken(req))
	if err != nil {
		s.fail(w, req, "", err)
		return nil, false
	}
	return runner, true
}

func (s *RunnerService) heartbeat(ctx context.Context, r *biz.Runner, body io.Reader) (any, error) {
	var in provisioncontract.HeartbeatRequest
	if err := decode(body, &in); err != nil {
		return nil, err
	}
	return s.uc.Heartbeat(ctx, r, &in)
}

// claim 领取没有请求内容（请求体可为空）。
func (s *RunnerService) claim(ctx context.Context, r *biz.Runner, body io.Reader) (any, error) {
	if _, err := io.Copy(io.Discard, body); err != nil {
		return nil, bodyError(err)
	}
	task, err := s.uc.Claim(ctx, r)
	if err != nil {
		return nil, err
	}
	return &provisioncontract.ClaimResponse{Task: task}, nil
}

func (s *RunnerService) report(ctx context.Context, r *biz.Runner, body io.Reader) (any, error) {
	var in provisioncontract.ReportRequest
	if err := decode(body, &in); err != nil {
		return nil, err
	}
	return s.uc.Report(ctx, r, &in)
}

func (s *RunnerService) finish(ctx context.Context, r *biz.Runner, body io.Reader) (any, error) {
	var in provisioncontract.FinishRequest
	if err := decode(body, &in); err != nil {
		return nil, err
	}
	if err := s.uc.Finish(ctx, r, &in); err != nil {
		return nil, err
	}
	return struct{}{}, nil
}

// state 状态后端：GET 读当前状态，POST 写入新状态（请求体即状态文件原文）。不实现执行器的加锁 / 解锁：
// 节点本机的转发口自己应答，互斥靠栈锁与围栏令牌。
func (s *RunnerService) state(w http.ResponseWriter, req *http.Request) {
	runner, ok := s.admit(w, req, http.MethodGet, http.MethodPost)
	if !ok {
		return
	}
	ctx := req.Context()
	ref, err := stateRef(req, true)
	if err != nil {
		s.fail(w, req, runner.ID, err)
		return
	}
	leave, err := s.enterHeavy(ctx, runner.ID, req.Method != http.MethodGet)
	if err != nil {
		s.fail(w, req, runner.ID, err)
		return
	}
	defer leave()
	if req.Method == http.MethodGet {
		raw, empty, err := s.states.Read(ctx, runner, ref)
		switch {
		case err != nil:
			// 读不到绝不当空：除了「从未写过」，任何情形都是错误应答。
			s.fail(w, req, runner.ID, err)
		case empty:
			w.Header().Set("Cache-Control", "no-store")
			w.WriteHeader(provisioncontract.StateStatusEmpty)
		default:
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("Cache-Control", "no-store")
			w.Header().Set("X-Content-Type-Options", "nosniff")
			w.Header().Set("Content-Length", strconv.Itoa(len(raw)))
			//nolint:gosec // G705：应答是 application/json 的状态文件原文，调用方是执行节点（机器），不是浏览器
			if _, err := w.Write(raw); err != nil {
				s.log.WarnContext(ctx, "write state response failed", "runner_id", runner.ID, "run_id", ref.RunID, "error", err)
			}
		}
		return
	}
	raw, err := readBody(w, req, stateBodyLimit)
	if errors.Is(err, errBodyTooLarge) {
		// 契约：状态超过大小上限属于「内容不被接受」，节点改为上传未采纳状态（那里同样会被限体拒绝并留在节点的隔离目录）。
		err = fmt.Errorf("%w: state exceeds the size limit", biz.ErrStateRejected)
	}
	if err == nil {
		err = s.states.Write(ctx, runner, ref, raw)
	}
	if err != nil {
		s.fail(w, req, runner.ID, err)
		return
	}
	writeJSON(w, http.StatusOK, struct{}{})
}

// pendingState 上传未采纳状态（请求体即状态文件原文）。只核对运行与领取令牌，不看围栏令牌与运行状态。
func (s *RunnerService) pendingState(w http.ResponseWriter, req *http.Request) {
	runner, ok := s.admit(w, req, http.MethodPost)
	if !ok {
		return
	}
	ctx := req.Context()
	ref, err := stateRef(req, false)
	if err != nil {
		s.fail(w, req, runner.ID, err)
		return
	}
	leave, err := s.enterHeavy(ctx, runner.ID, true)
	if err != nil {
		s.fail(w, req, runner.ID, err)
		return
	}
	defer leave()
	raw, err := readBody(w, req, stateBodyLimit)
	if err == nil {
		err = s.states.SavePending(ctx, runner, ref, raw)
	}
	if err != nil {
		s.fail(w, req, runner.ID, err)
		return
	}
	writeJSON(w, http.StatusOK, struct{}{})
}

// stateRef 取状态后端请求的三个头；needFence 为假时围栏令牌可缺省（未采纳状态不核对它）。
func stateRef(req *http.Request, needFence bool) (biz.StateRef, error) {
	ref := biz.StateRef{
		RunID:      req.Header.Get(provisioncontract.HeaderRunID),
		LeaseToken: req.Header.Get(provisioncontract.HeaderLeaseToken),
	}
	fence := req.Header.Get(provisioncontract.HeaderFenceToken)
	if fence == "" && !needFence {
		return ref, nil
	}
	n, err := strconv.ParseInt(fence, 10, 64)
	if err != nil {
		if needFence {
			return ref, fmt.Errorf("%w: %s header", biz.ErrInvalidRequest, provisioncontract.HeaderFenceToken)
		}
		return ref, nil
	}
	ref.Fence = n
	return ref, nil
}

// errBodyTooLarge 请求体超过该接口的上限。
var errBodyTooLarge = errors.New("request body too large")

// readBody 读出整个请求体（至多 limit 字节）。
func readBody(w http.ResponseWriter, req *http.Request, limit int64) ([]byte, error) {
	raw, err := io.ReadAll(http.MaxBytesReader(w, req.Body, limit))
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			return nil, errBodyTooLarge
		}
		return nil, fmt.Errorf("%w: unreadable request body", biz.ErrInvalidRequest)
	}
	return raw, nil
}

// decode 解码 JSON 请求体；未知字段忽略（新旧版本节点共存）。
func decode(body io.Reader, v any) error {
	if err := json.NewDecoder(body).Decode(v); err != nil {
		return bodyError(err)
	}
	return nil
}

// bodyError 把读取 / 解码请求体的错误映射为协议错误：超限 413，其余 400。
func bodyError(err error) error {
	var tooLarge *http.MaxBytesError
	if errors.As(err, &tooLarge) {
		return errBodyTooLarge
	}
	return fmt.Errorf("%w: malformed json body", biz.ErrInvalidRequest)
}

// bearerToken 取 Authorization: Bearer <令牌>；没有或格式不对返回空串（随后鉴权失败）。
func bearerToken(req *http.Request) string {
	const prefix = "bearer "
	h := req.Header.Get("Authorization")
	if len(h) <= len(prefix) || !strings.EqualFold(h[:len(prefix)], prefix) {
		return ""
	}
	return strings.TrimSpace(h[len(prefix):])
}

// fail 把用例错误映射为协议状态码。5xx 记错误日志（含原因），应答体只给笼统说明：
// 内部错误可能带表名、语句片段，不外泄。
func (s *RunnerService) fail(w http.ResponseWriter, req *http.Request, runnerID string, err error) {
	switch {
	case errors.Is(err, biz.ErrUnauthorized):
		writeError(w, http.StatusUnauthorized, "invalid runner token")
	case errors.Is(err, biz.ErrRunnerDisabled):
		writeError(w, http.StatusForbidden, "runner is disabled")
	case errors.Is(err, biz.ErrLeaseLost):
		writeError(w, provisioncontract.StateStatusConflict, "run lease lost")
	case errors.Is(err, biz.ErrStateRejected):
		writeError(w, provisioncontract.StateStatusRejected, err.Error())
	case errors.Is(err, biz.ErrInvalidRequest):
		writeError(w, http.StatusBadRequest, err.Error())
	case errors.Is(err, errBodyTooLarge):
		writeError(w, http.StatusRequestEntityTooLarge, "request body too large")
	case errors.Is(err, throttle.ErrGateFull):
		w.Header().Set("Retry-After", "1")
		writeError(w, http.StatusTooManyRequests, "too many concurrent large requests (from this runner or on this engine instance), retry")
	case errors.Is(err, biz.ErrStateConflict):
		// 与另一次状态写入撞上：可重试（重试时会重新核对序号）。
		w.Header().Set("Retry-After", "1")
		writeError(w, http.StatusServiceUnavailable, "state write conflict, retry")
	default:
		s.log.ErrorContext(req.Context(), "runner api request failed", "path", req.URL.Path, "method", req.Method, "runner_id", runnerID, "error", err)
		writeError(w, http.StatusInternalServerError, "internal error")
	}
}

// writeJSON 写 JSON 应答。
func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v) // 写失败无可补救：节点按超时重试，接口都是幂等的
}

// writeError 写 JSON 错误应答 {"error": "..."}。
func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}
