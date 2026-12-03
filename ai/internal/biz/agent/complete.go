package biz

import (
	"context"
	"errors"
	"strings"
	"sync"
	"time"

	bizassistant "github.com/lanyulei/reborn/backend/ai/internal/biz/assistant"
	"github.com/lanyulei/reborn/backend/ai/internal/conf"
	"github.com/lanyulei/reborn/backend/kit/aicontract"

	kerrors "github.com/go-kratos/kratos/v3/errors"
)

// 一次性补全（供 core 的监控 / 故障 AI 摘要调用）的缺省预算与上限。
const (
	defaultCompletePromptBudget     = 500_000
	defaultCompleteCompletionBudget = 100_000
	defaultCompleteConcurrency      = 2
	defaultCompleteTimeout          = 60 * time.Second
	defaultCompleteMaxBytes         = 16 << 10
	// BudgetScopeComplete agent_usage.scope 的取值：一次性补全按调用方服务名计量。
	BudgetScopeComplete = "complete"
)

// 一次性补全的错误。
var (
	ErrCompleteBudget   = kerrors.New(429, aicontract.ReasonBudgetExceeded, "caller's daily token budget is exhausted")
	ErrCompleteBusy     = kerrors.New(429, aicontract.ReasonBudgetExceeded, "caller has too many completions in progress")
	ErrCompleteArgument = kerrors.BadRequest(aicontract.ReasonInvalidArgument, "prompt is required and must fit the size limit")
	errCompleteFull     = errors.New("complete: output limit reached")
)

// CompleteConfig 一次性补全的调用方预算。
type CompleteConfig struct {
	DailyPromptBudget     int64
	DailyCompletionBudget int64
	MaxConcurrent         int
}

// NewCompleteConfig 从配置规整；nil 取缺省。
func NewCompleteConfig(c *conf.Complete) CompleteConfig {
	cfg := CompleteConfig{DailyPromptBudget: defaultCompletePromptBudget, DailyCompletionBudget: defaultCompleteCompletionBudget, MaxConcurrent: defaultCompleteConcurrency}
	if n := c.GetDailyPromptTokenBudget(); n > 0 {
		cfg.DailyPromptBudget = n
	}
	if n := c.GetDailyCompletionTokenBudget(); n > 0 {
		cfg.DailyCompletionBudget = n
	}
	if n := int(c.GetMaxConcurrent()); n > 0 {
		cfg.MaxConcurrent = n
	}
	return cfg
}

// CompleteUsecase 一次性补全：不带工具、不落会话；按调用方（身份头 Service）计日预算与并发，每次写一条用量审计
// （agent_budget，scope=complete，与智能体任务同一张表同一口径）。
type CompleteUsecase struct {
	model   bizassistant.ChatModel
	budgets BudgetRepo
	metrics Metrics
	cfg     CompleteConfig
	enabled bool
	now     func() time.Time

	mu       sync.Mutex
	inflight map[string]int
}

// NewCompleteUsecase new a CompleteUsecase（模型未配置时每次调用返回 ASSISTANT_DISABLED）。
func NewCompleteUsecase(model bizassistant.ChatModel, budgets BudgetRepo, metrics Metrics, cfg CompleteConfig, llm bizassistant.AgentConfig) *CompleteUsecase {
	if metrics == nil {
		metrics = noopMetrics{}
	}
	return &CompleteUsecase{model: model, budgets: budgets, metrics: metrics, cfg: cfg, enabled: llm.Enabled, now: time.Now, inflight: map[string]int{}}
}

// Complete 执行一次补全。caller 是调用方服务名。
func (uc *CompleteUsecase) Complete(ctx context.Context, caller string, req aicontract.CompleteRequest) (*aicontract.CompleteResponse, error) {
	if !uc.enabled {
		return nil, bizassistant.ErrDisabled
	}
	prompt := strings.TrimSpace(req.Prompt)
	if prompt == "" || len(req.Prompt)+len(req.System) > aicontract.CompleteMaxPromptBytes {
		return nil, ErrCompleteArgument
	}
	if caller == "" {
		caller = "unknown"
	}
	if !uc.acquire(caller) {
		return nil, ErrCompleteBusy
	}
	defer uc.release(caller)
	period := dayKey(uc.now())
	used, err := uc.budgets.GetScoped(ctx, BudgetScopeComplete, caller, period)
	if err != nil {
		return nil, err
	}
	if used.PromptTokens >= uc.cfg.DailyPromptBudget || used.CompletionTokens >= uc.cfg.DailyCompletionBudget {
		return nil, ErrCompleteBudget
	}
	maxBytes := req.MaxBytes
	if maxBytes <= 0 || maxBytes > aicontract.CompleteMaxOutputBytes {
		maxBytes = min(max(maxBytes, defaultCompleteMaxBytes), aicontract.CompleteMaxOutputBytes)
	}
	timeout := time.Duration(req.TimeoutSeconds) * time.Second
	if timeout <= 0 || timeout > aicontract.CompleteMaxTimeout {
		timeout = min(max(timeout, defaultCompleteTimeout), aicontract.CompleteMaxTimeout)
	}
	cctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	var b strings.Builder
	truncated := false
	out, err := uc.model.Stream(cctx, bizassistant.ChatRequest{
		System: req.System, Messages: []*bizassistant.Message{{Role: bizassistant.RoleUser, Content: prompt}},
	}, func(d bizassistant.Delta) error {
		if b.WriteString(d.Text); b.Len() >= maxBytes {
			truncated = true
			return errCompleteFull
		}
		return nil
	})
	if err != nil && !errors.Is(err, errCompleteFull) {
		uc.metrics.ModelFailure(ctx, "complete")
		return nil, err
	}
	resp := &aicontract.CompleteResponse{Text: b.String(), Truncated: truncated}
	if out != nil {
		resp.PromptTokens, resp.CompletionTokens = out.PromptTokens, out.CompletionTokens
		if out.Content != "" && b.Len() == 0 {
			resp.Text = out.Content
		}
	}
	if resp.PromptTokens == 0 && resp.CompletionTokens == 0 {
		// 接口不回报用量时按字节估算（与智能体运行同口径：约 4 字节一个 token），预算才封得住。
		resp.PromptTokens = int64(len(req.System)+len(prompt))/4 + 1
		resp.CompletionTokens = int64(len(resp.Text))/4 + 1
	}
	uc.metrics.Tokens(ctx, resp.PromptTokens, resp.CompletionTokens)
	// 用量落账用不随请求取消的 ctx：补全已经花掉了，账必须记上。
	actx, acancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer acancel()
	if err := uc.budgets.AddScoped(actx, BudgetScopeComplete, caller, period, 1, resp.PromptTokens, resp.CompletionTokens); err != nil {
		return nil, err
	}
	return resp, nil
}

func (uc *CompleteUsecase) acquire(caller string) bool {
	uc.mu.Lock()
	defer uc.mu.Unlock()
	if uc.inflight[caller] >= uc.cfg.MaxConcurrent {
		return false
	}
	uc.inflight[caller]++
	return true
}

func (uc *CompleteUsecase) release(caller string) {
	uc.mu.Lock()
	defer uc.mu.Unlock()
	if uc.inflight[caller] <= 1 {
		delete(uc.inflight, caller)
		return
	}
	uc.inflight[caller]--
}
