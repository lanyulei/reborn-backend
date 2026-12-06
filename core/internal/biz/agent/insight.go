package biz

import (
	"context"
	"time"
)

// 洞察：工具调用与轮次度量的聚合（只读）。用来发现描述不清的工具（失败 / 失败后立即重试多的）、看回答质量（用户反馈）
// 与成本（按模型 / 轮次种类的用量）。数据来自 assistant_tool_call 与 assistant_turn，不另建表。
const (
	insightDefaultDays = 7
	insightMaxDays     = 90
	insightDefaultTop  = 50
	insightMaxTop      = 200
)

// ToolStat 一个工具的统计。
type ToolStat struct {
	ToolName          string
	Write             bool
	Calls             int64
	Succeeded         int64
	Failed            int64
	Denied            int64
	Rejected          int64
	Cancelled         int64
	AvgDurationMS     int64
	RetryAfterFailure int64
}

// TurnKindStat 一类轮次的统计。
type TurnKindStat struct {
	Kind             string
	Turns            int64
	Completed        int64
	Failed           int64
	Cancelled        int64
	Awaiting         int64
	Steps            int64
	PromptTokens     int64
	CompletionTokens int64
	AvgDurationMS    int64
	FeedbackUp       int64
	FeedbackDown     int64
	Compacted        int64
}

// ModelStat 一个模型的效果与用量（按一轮里最后一次调用用的模型归类：升级过的轮次记在强档模型名下）。
// 换模型、调升级策略之前先看它：成功率、平均步数、用户反馈、升级率与备用切换各是多少。
type ModelStat struct {
	Model            string
	Turns            int64
	PromptTokens     int64
	CompletionTokens int64
	Completed        int64
	Failed           int64
	Steps            int64
	AvgDurationMS    int64
	FeedbackUp       int64
	FeedbackDown     int64
	// Escalated 升级到强档的轮次数；Fallback 改走过备用接入点的轮次数。
	Escalated int64
	Fallback  int64
	// GuardBlocks 被参数校验 / 重复调用检测拦下的调用数；ToolCalls / ToolFailures 工具调用与失败数。
	GuardBlocks  int64
	ToolCalls    int64
	ToolFailures int64
	// Verified / Unverified 结论核验通过 / 有对不上的陈述的轮次数。
	Verified   int64
	Unverified int64
}

// 评测候选的入选原因。
const (
	CandidateFeedbackDown  = "feedback_down"
	CandidateWriteRejected = "write_rejected"
	CandidateUnverified    = "unverified"
	CandidateFailed        = "failed"
	// evalCandidateLimit 一次返回的评测候选条数。
	evalCandidateLimit = 50
)

// EvalCandidate 值得补成评测用例的一轮：用户点了「没帮助」、写操作被拒绝、结论核验没过或运行失败。只带元数据——
// 自主运行的到运行详情里导出用例；对话内容属于用户本人，由本人在对话里导出（这里不越过会话的归属去读内容）。
type EvalCandidate struct {
	TurnID       string
	Kind         string
	Model        string
	Reasons      []string
	UserID       string
	UserName     string
	AgentName    string
	RunID        string
	FeedbackNote string
	CreateTime   time.Time
}

// InsightRepo 聚合查询（data 层实现）。
type InsightRepo interface {
	ToolStats(ctx context.Context, since time.Time, limit int) ([]ToolStat, error)
	TurnStats(ctx context.Context, since time.Time) ([]TurnKindStat, []ModelStat, error)
	// EvalCandidates 窗口内值得补成评测用例的轮次，最近的在前，至多 limit 条。
	EvalCandidates(ctx context.Context, since time.Time, limit int) ([]EvalCandidate, error)
}

// InsightUsecase 洞察用例。
type InsightUsecase struct {
	repo InsightRepo
	dir  Directory
	now  func() time.Time
}

// NewInsightUsecase new an InsightUsecase（dir 可为 nil：候选不带用户显示名）。
func NewInsightUsecase(repo InsightRepo, dir Directory) *InsightUsecase {
	return &InsightUsecase{repo: repo, dir: dir, now: time.Now}
}

// EvalCandidates 近 days 天值得补成评测用例的轮次（带用户显示名）。
func (uc *InsightUsecase) EvalCandidates(ctx context.Context, days int32) ([]EvalCandidate, error) {
	items, err := uc.repo.EvalCandidates(ctx, uc.window(days), evalCandidateLimit)
	if err != nil || len(items) == 0 || uc.dir == nil {
		return items, err
	}
	ids := make([]string, 0, len(items))
	for _, it := range items {
		ids = append(ids, it.UserID)
	}
	names, err := uc.dir.UserNames(ctx, dedupe(ids))
	if err != nil {
		return nil, err
	}
	for i := range items {
		items[i].UserName = names[items[i].UserID]
	}
	return items, nil
}

// window 统计窗口的起点（天数夹紧）。
func (uc *InsightUsecase) window(days int32) time.Time {
	d := int(days)
	if d <= 0 {
		d = insightDefaultDays
	}
	if d > insightMaxDays {
		d = insightMaxDays
	}
	return uc.now().Add(-time.Duration(d) * 24 * time.Hour)
}

// ToolStats 近 days 天的工具统计，按调用量倒序，至多 limit 条。
func (uc *InsightUsecase) ToolStats(ctx context.Context, days, limit int32) ([]ToolStat, error) {
	n := int(limit)
	if n <= 0 {
		n = insightDefaultTop
	}
	if n > insightMaxTop {
		n = insightMaxTop
	}
	return uc.repo.ToolStats(ctx, uc.window(days), n)
}

// TurnStats 近 days 天的轮次统计。
func (uc *InsightUsecase) TurnStats(ctx context.Context, days int32) ([]TurnKindStat, []ModelStat, error) {
	return uc.repo.TurnStats(ctx, uc.window(days))
}
