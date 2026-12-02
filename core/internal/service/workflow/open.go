package service

import (
	"context"
	"errors"
	"strings"

	v1 "github.com/lanyulei/reborn/backend/core/api/workflow/v1"
	biz "github.com/lanyulei/reborn/backend/core/internal/biz/workflow"
	systemservice "github.com/lanyulei/reborn/backend/core/internal/service/system"
	"github.com/lanyulei/reborn/backend/kit/throttle"

	kerrors "github.com/go-kratos/kratos/v3/errors"

	"github.com/go-kratos/kratos/v3/transport"
)

// OpenService 实现 api/workflow/v1 生成的 WorkflowOpenServiceServer。这组接口免用户登录与
// 接口授权（见 server.authExempt / system.authzExemptOperations），身份由请求头里的接入
// 令牌确定，全部校验在用例层完成。
type OpenService struct {
	uc *biz.OpenUsecase
	// limit 按来源 IP 的失败窗口：一分钟内令牌无效的次数达到上限即拒绝该来源（机器入口不限请求数，
	// 只挡暴力猜令牌；整体过载由全局限流中间件兜）。
	limit *throttle.Window
}

// NewOpenService new an OpenService.
func NewOpenService(uc *biz.OpenUsecase) *OpenService {
	return &OpenService{uc: uc, limit: throttle.NewWindow(throttle.WindowOptions{MaxFailures: openMaxFailuresPerMinute})}
}

// openMaxFailuresPerMinute 一个来源一分钟内允许的认证失败次数。
const openMaxFailuresPerMinute = 20

// ErrOpenThrottled 来源认证失败过多（429）；reason 与全局限流中间件同口径。
var ErrOpenThrottled = kerrors.New(429, "RATELIMIT", "too many failed requests from this source, please try again later")

// guard 入口限量：先过来源窗口，再把用例的「未认证」记为该来源的一次失败。
func (s *OpenService) guard(ctx context.Context, call func() (*biz.Instance, error)) (*v1.OpenInstanceResponse, error) {
	return s.guardFrom(systemservice.ClientIP(ctx), call)
}

func (s *OpenService) guardFrom(ip string, call func() (*biz.Instance, error)) (*v1.OpenInstanceResponse, error) {
	if !s.limit.Allow(ip) {
		return nil, ErrOpenThrottled
	}
	in, err := call()
	if err != nil {
		if errors.Is(err, biz.ErrClientUnauthorized) {
			s.limit.Fail(ip)
		}
		return nil, err
	}
	return openResponse(in), nil
}

// bearer 取请求头 Authorization: Bearer <令牌> 里的令牌；没有返回空串（由用例统一按未认证处理）。
func bearer(ctx context.Context) string {
	tr, ok := transport.FromServerContext(ctx)
	if !ok {
		return ""
	}
	scheme, token, found := strings.Cut(tr.RequestHeader().Get("Authorization"), " ")
	if !found || !strings.EqualFold(scheme, "Bearer") {
		return ""
	}
	return strings.TrimSpace(token)
}

func openResponse(in *biz.Instance) *v1.OpenInstanceResponse {
	return &v1.OpenInstanceResponse{Instance: &v1.OpenInstance{
		Id: in.ID, DefinitionKey: in.DefinitionKey, Title: in.Title, Status: in.Status,
		Variables: structOfMap(in.Variables), StartTime: ts(in.StartTime), EndTime: ts(in.EndTime),
	}}
}

// OpenStartInstance implements proto WorkflowOpenService/OpenStartInstance.
func (s *OpenService) OpenStartInstance(ctx context.Context, req *v1.OpenStartInstanceRequest) (*v1.OpenInstanceResponse, error) {
	return s.guard(ctx, func() (*biz.Instance, error) {
		return s.uc.Start(ctx, bearer(ctx), biz.StartParams{
			DefinitionKey: req.GetDefinitionKey(), Title: req.GetTitle(), Variables: biz.PublicVariables(req.GetVariables().AsMap()), RequestID: req.GetRequestId(),
		})
	})
}

// OpenGetInstance implements proto WorkflowOpenService/OpenGetInstance.
func (s *OpenService) OpenGetInstance(ctx context.Context, req *v1.OpenGetInstanceRequest) (*v1.OpenInstanceResponse, error) {
	return s.guard(ctx, func() (*biz.Instance, error) { return s.uc.Get(ctx, bearer(ctx), req.GetId()) })
}

// OpenSignalInstance implements proto WorkflowOpenService/OpenSignalInstance.
func (s *OpenService) OpenSignalInstance(ctx context.Context, req *v1.OpenSignalInstanceRequest) (*v1.OpenInstanceResponse, error) {
	return s.guard(ctx, func() (*biz.Instance, error) {
		return s.uc.Signal(ctx, bearer(ctx), req.GetId(), req.GetName(), biz.PublicVariables(req.GetVariables().AsMap()))
	})
}

// OpenCancelInstance implements proto WorkflowOpenService/OpenCancelInstance.
func (s *OpenService) OpenCancelInstance(ctx context.Context, req *v1.OpenCancelInstanceRequest) (*v1.OpenInstanceResponse, error) {
	return s.guard(ctx, func() (*biz.Instance, error) { return s.uc.Cancel(ctx, bearer(ctx), req.GetId(), req.GetComment()) })
}
