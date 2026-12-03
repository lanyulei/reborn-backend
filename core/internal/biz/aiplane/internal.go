package aiplane

import (
	"context"
	"slices"
	"sync"
	"time"

	incidentv1 "github.com/lanyulei/reborn/backend/core/api/incident/v1"
	bizsystem "github.com/lanyulei/reborn/backend/core/internal/biz/system"
	"github.com/lanyulei/reborn/backend/kit/aicontract"
	"github.com/lanyulei/reborn/backend/kit/idgen"
	"github.com/lanyulei/reborn/backend/kit/planeid"

	kerrors "github.com/go-kratos/kratos/v3/errors"
	"github.com/google/uuid"
)

// core 对数据面开放的内部接口（/internal/v1/plane/*）的策略：调用方须是数据面（身份头 Service=ai）。

// 机器令牌签发限制。
const (
	// minMachineTTL / maxMachineTTL 数据面可申请的有效期范围：单任务时限上限（30m）加令牌宽限。
	minMachineTTL = time.Minute
	maxMachineTTL = 35 * time.Minute
	// machineTokensPerMinute 同一账号一分钟内最多签发次数（每个任务尝试签一枚；多实例并发也远低于此）。
	machineTokensPerMinute = 30
	// replayWindow 同一个 RequestID 在此窗口内再次出现视为重放（进程内兜底；多副本一致的判定在 TokenAudit）。
	replayWindow = planeid.TTL + planeid.MaxClockSkew
	// MachineTokenRetention 签发记录的保留期。
	MachineTokenRetention = 30 * 24 * time.Hour
	// maxNamesPerRequest 批量显示名一次最多多少个 ID。
	maxNamesPerRequest = 1000
)

// tokenGuard 机器令牌的频率限制与请求 ID 防重放（进程内；多副本各自计数，上限按单副本放宽即可）。
type tokenGuard struct {
	mu     sync.Mutex
	counts map[string]*window
	seen   map[string]time.Time
}

type window struct {
	start time.Time
	n     int
}

func newTokenGuard() *tokenGuard {
	return &tokenGuard{counts: map[string]*window{}, seen: map[string]time.Time{}}
}

// allow 报告这次签发是否放行：requestID 非空且重复 → 拒绝；账号一分钟内超限 → 拒绝。
func (g *tokenGuard) allow(now time.Time, userID, requestID string) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	if len(g.seen) > 4096 || len(g.counts) > 4096 {
		g.sweep(now)
	}
	if requestID != "" {
		if at, ok := g.seen[requestID]; ok && now.Sub(at) < replayWindow {
			return false
		}
		g.seen[requestID] = now
	}
	w := g.counts[userID]
	if w == nil || now.Sub(w.start) >= time.Minute {
		w = &window{start: now}
		g.counts[userID] = w
	}
	if w.n >= machineTokensPerMinute {
		return false
	}
	w.n++
	return true
}

func (g *tokenGuard) sweep(now time.Time) {
	for id, at := range g.seen {
		if now.Sub(at) >= replayWindow {
			delete(g.seen, id)
		}
	}
	for id, w := range g.counts {
		if now.Sub(w.start) >= time.Minute {
			delete(g.counts, id)
		}
	}
}

// requirePlane 内部接口的调用方必须是数据面。
func requirePlane(id planeid.Identity) error {
	if !id.IsService() || id.Service != aicontract.ServiceAI {
		return ErrIdentity
	}
	return nil
}

// MachineToken 为智能体的代理机器账号签发短期访问令牌：账号须是可用的机器账号，且被某个启用的 Profile 登记为代理
// 账号；TTL 夹在 [1m, 35m]；按账号限频、按请求 ID 防重放；每次签发写审计日志。
func (uc *PlaneUsecase) MachineToken(ctx context.Context, id planeid.Identity, req aicontract.MachineTokenRequest) (*aicontract.MachineTokenResponse, error) {
	if err := requirePlane(id); err != nil {
		return nil, err
	}
	if !validID(req.UserID) {
		return nil, ErrInvalidArgument
	}
	ttl := time.Duration(req.TTLSeconds) * time.Second
	if ttl < minMachineTTL {
		ttl = minMachineTTL
	}
	if ttl > maxMachineTTL {
		ttl = maxMachineTTL
	}
	acc, err := uc.d.Accounts.Describe(ctx, req.UserID)
	if err != nil {
		return nil, err
	}
	if acc == nil || !acc.Machine || !acc.Enabled {
		return nil, ErrNotMachineAccount
	}
	registered, err := uc.d.Profiles.IsRegistered(ctx, req.UserID)
	if err != nil {
		return nil, err
	}
	if !registered {
		return nil, ErrNotRegistered
	}
	if !uc.tokens.allow(uc.now(), req.UserID, id.RequestID) {
		return nil, ErrTooManyTokens
	}
	if uc.d.Tokens != nil {
		// 落一条签发记录（审计），同时做多副本一致的限频与防重放：记不进去就不签。
		recID, err := idgen.NewID()
		if err != nil {
			return nil, err
		}
		requestID := id.RequestID
		if requestID == "" {
			requestID = recID
		}
		ok, err := uc.d.Tokens.Issue(ctx, MachineTokenRecord{ID: recID, UserID: req.UserID, RequestID: requestID, Caller: id.Service, ProfileID: clip(req.ProfileID, 64), TaskID: clip(req.TaskID, 64), TTL: ttl}, machineTokensPerMinute)
		if err != nil {
			return nil, err
		}
		if !ok {
			return nil, ErrTooManyTokens
		}
	}
	token, expires, err := uc.d.Machine.IssueMachineToken(ctx, req.UserID, ttl)
	if err != nil {
		return nil, err
	}
	uc.d.Logger.InfoContext(ctx, "machine token issued to the AI data plane", "user_id", req.UserID, "username", acc.Username,
		"ttl", ttl.String(), "profile_id", req.ProfileID, "task_id", req.TaskID, "request_id", id.RequestID)
	return &aicontract.MachineTokenResponse{Token: token, Expires: expires}, nil
}

// Actor 账号描述与可用工具（数据面的无人值守运行用：机器账号的工具范围、是否超管、菜单权限）。
func (uc *PlaneUsecase) Actor(ctx context.Context, id planeid.Identity, req aicontract.ActorRequest) (*aicontract.ActorResponse, error) {
	if err := requirePlane(id); err != nil {
		return nil, err
	}
	if !validID(req.UserID) {
		return nil, ErrInvalidArgument
	}
	acc, err := uc.d.Accounts.Describe(ctx, req.UserID)
	if err != nil {
		return nil, err
	}
	if acc == nil {
		return &aicontract.ActorResponse{}, nil
	}
	out := &aicontract.ActorResponse{Exists: true, Username: acc.Username, Nickname: acc.Nickname, IsAdmin: acc.IsAdmin, Machine: acc.Machine, Enabled: acc.Enabled}
	if acc.IsAdmin {
		out.HasMenu = req.Menu != ""
		return out, nil
	}
	codes, err := uc.d.Authz.EffectiveOperations(ctx, req.UserID)
	if err != nil {
		return nil, err
	}
	out.AllowedTools = uc.d.Catalog.NamesForCodes(codes)
	if req.Menu != "" {
		menus, _, err := uc.d.Authz.EffectiveGrants(ctx, req.UserID)
		if err != nil {
			return nil, err
		}
		out.HasMenu = slices.Contains(menus, req.Menu)
	}
	return out, nil
}

// Names 批量显示名。
func (uc *PlaneUsecase) Names(ctx context.Context, id planeid.Identity, req aicontract.NamesRequest) (*aicontract.NamesResponse, error) {
	if err := requirePlane(id); err != nil {
		return nil, err
	}
	if len(req.IDs) > maxNamesPerRequest {
		return nil, ErrInvalidArgument
	}
	req.IDs = slices.DeleteFunc(slices.Clone(req.IDs), func(id string) bool { return !validID(id) })
	if len(req.IDs) == 0 {
		return &aicontract.NamesResponse{Names: map[string]string{}}, nil
	}
	names, err := uc.d.Accounts.Names(ctx, req.IDs)
	if err != nil {
		return nil, err
	}
	if names == nil {
		names = map[string]string{}
	}
	return &aicontract.NamesResponse{Names: names}, nil
}

// canReadCode 「查询故障详情」的授权 code。
var canReadCode = bizsystem.OperationCode(incidentv1.OperationIncidentServiceGetIncident)

// Incident 故障快照与某账号在故障里的身份 / 读权限。ID 为空时只回答读权限（CanRead）。
func (uc *PlaneUsecase) Incident(ctx context.Context, id planeid.Identity, req aicontract.IncidentRequest) (*aicontract.IncidentResponse, error) {
	if err := requirePlane(id); err != nil {
		return nil, err
	}
	if (req.ID == "" && req.UserID == "") || (req.ID != "" && !validID(req.ID)) || (req.UserID != "" && !validID(req.UserID)) {
		return nil, ErrInvalidArgument
	}
	out := &aicontract.IncidentResponse{}
	if req.ID != "" {
		snap, err := uc.d.Incidents.Snapshot(ctx, req.ID)
		if err != nil {
			return nil, err
		}
		if snap == nil {
			return out, nil
		}
		out.Found, out.Snapshot = true, snap
		if req.UserID != "" {
			admin, commander, responder, err := uc.d.Incidents.MemberAccess(ctx, req.UserID, req.ID)
			if err != nil && !isNotFound(err) {
				return nil, err
			}
			out.Admin, out.Commander, out.Responder = admin, commander, responder
		}
	}
	if req.UserID != "" {
		ok, err := uc.d.Authz.Allowed(ctx, req.UserID, canReadCode)
		if err != nil {
			return nil, err
		}
		out.CanRead = ok
	}
	return out, nil
}

// PruneMachineTokens 清理过期的签发记录（worker 的 ai 分组每小时一次）。
func (uc *PlaneUsecase) PruneMachineTokens(ctx context.Context, limit int) (int, error) {
	if uc.d.Tokens == nil {
		return 0, nil
	}
	return uc.d.Tokens.Prune(ctx, MachineTokenRetention, limit)
}

func clip(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n]
}

// validID 内部接口里的对象 ID 必须是 UUID（数据层以 ::uuid 比较，畸形值会变成 500）。
func validID(id string) bool {
	_, err := uuid.Parse(id)
	return err == nil
}

func isNotFound(err error) bool {
	e := kerrors.FromError(err)
	return e != nil && e.Code == 404
}
