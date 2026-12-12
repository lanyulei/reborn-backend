package biz

import (
	"context"
	"time"
)

// 洞察：工具调用与轮次度量的聚合（只读）。用来发现描述不清的工具（失败 / 失败后立即重试多的）、看回答质量（用户反馈）
// 与成本（按模型 / 轮次种类的用量）。度量属于会话运行时（assistant 域），本域经 Metrics 窄接口读取、不直接查它的表；
// 评测候选里「是哪个 Agent、哪次运行」由本域按轮次的来源标识与会话自己关联。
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

// FlaggedTurn 会话运行时给出的一轮「结果不理想」的轮次（元数据）。OriginID 是发起方标识：本域发起的自主运行填的是
// Agent 定义 ID，交互对话为空。
type FlaggedTurn struct {
	TurnID         string
	ConversationID string
	UserID         string
	OriginID       string
	Kind           string
	Model          string
	FeedbackNote   string
	CreateTime     time.Time
	FeedbackDown   bool
	WriteRejected  bool
	Unverified     bool
	Failed         bool
}

// reasons 入选原因（顺序固定：反馈、被拒、核验、失败）。
func (t *FlaggedTurn) reasons() []string {
	var out []string
	for _, f := range []struct {
		on     bool
		reason string
	}{{t.FeedbackDown, CandidateFeedbackDown}, {t.WriteRejected, CandidateWriteRejected}, {t.Unverified, CandidateUnverified}, {t.Failed, CandidateFailed}} {
		if f.on {
			out = append(out, f.reason)
		}
	}
	return out
}

// Metrics 会话运行时的度量聚合（assistant 域；组合根适配）。
type Metrics interface {
	ToolStats(ctx context.Context, since time.Time, limit int) ([]ToolStat, error)
	TurnStats(ctx context.Context, since time.Time) ([]TurnKindStat, []ModelStat, error)
	// FlaggedTurns 窗口内结果不理想的轮次，最近的在前，至多 limit 条（不含子代理的轮次）。
	FlaggedTurns(ctx context.Context, since time.Time, limit int) ([]FlaggedTurn, error)
}

// CandidateRefs 评测候选在本域的关联（data 层实现）。
type CandidateRefs interface {
	// AgentNames 这些 Agent 定义的标识名（含已删除的：历史轮次仍要显示当时的 Agent）；找不到的不在结果里。
	AgentNames(ctx context.Context, agentIDs []string) (map[string]string, error)
	// RunsByConversation 这些会话各自承载的运行（一次运行一个会话；万一有多条取最近创建的）；没有运行的不在结果里。
	RunsByConversation(ctx context.Context, conversationIDs []string) (map[string]string, error)
}

// InsightUsecase 洞察用例。
type InsightUsecase struct {
	metrics Metrics
	refs    CandidateRefs
	dir     Directory
	now     func() time.Time
}

// NewInsightUsecase new an InsightUsecase（dir 可为 nil：候选不带用户显示名）。
func NewInsightUsecase(metrics Metrics, refs CandidateRefs, dir Directory) *InsightUsecase {
	return &InsightUsecase{metrics: metrics, refs: refs, dir: dir, now: time.Now}
}

// EvalCandidates 近 days 天值得补成评测用例的轮次（带 Agent 名、运行与用户显示名）。
func (uc *InsightUsecase) EvalCandidates(ctx context.Context, days int32) ([]EvalCandidate, error) {
	turns, err := uc.metrics.FlaggedTurns(ctx, uc.window(days), evalCandidateLimit)
	if err != nil {
		return nil, err
	}
	if len(turns) == 0 {
		return []EvalCandidate{}, nil
	}
	// 来源标识非空的轮次是本域发起的自主运行：按它取 Agent 名，按会话取运行。
	var agentIDs, conversationIDs, userIDs []string
	for i := range turns {
		userIDs = append(userIDs, turns[i].UserID)
		if turns[i].OriginID != "" {
			agentIDs = append(agentIDs, turns[i].OriginID)
			conversationIDs = append(conversationIDs, turns[i].ConversationID)
		}
	}
	var agentNames, runs map[string]string
	if len(agentIDs) > 0 {
		if agentNames, err = uc.refs.AgentNames(ctx, dedupe(agentIDs)); err != nil {
			return nil, err
		}
		if runs, err = uc.refs.RunsByConversation(ctx, dedupe(conversationIDs)); err != nil {
			return nil, err
		}
	}
	var userNames map[string]string
	if uc.dir != nil {
		if userNames, err = uc.dir.UserNames(ctx, dedupe(userIDs)); err != nil {
			return nil, err
		}
	}
	items := make([]EvalCandidate, 0, len(turns))
	for i := range turns {
		t := &turns[i]
		c := EvalCandidate{
			TurnID: t.TurnID, Kind: t.Kind, Model: t.Model, Reasons: t.reasons(), UserID: t.UserID, UserName: userNames[t.UserID],
			FeedbackNote: t.FeedbackNote, CreateTime: t.CreateTime,
		}
		if t.OriginID != "" {
			c.AgentName, c.RunID = agentNames[t.OriginID], runs[t.ConversationID]
		}
		items = append(items, c)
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
	return uc.metrics.ToolStats(ctx, uc.window(days), n)
}

// TurnStats 近 days 天的轮次统计。
func (uc *InsightUsecase) TurnStats(ctx context.Context, days int32) ([]TurnKindStat, []ModelStat, error) {
	return uc.metrics.TurnStats(ctx, uc.window(days))
}
