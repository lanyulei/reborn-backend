package biz

import (
	"context"
	"time"
)

// ToolStat 一个工具的调用统计。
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

// ModelStat 一个模型的效果与用量（按一轮里最后一次调用用的模型归类）。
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
	Escalated        int64
	Fallback         int64
	GuardBlocks      int64
	ToolCalls        int64
	ToolFailures     int64
	Verified         int64
	Unverified       int64
}

// FlaggedTurn 一轮「结果不理想」的轮次（只有元数据，不含会话内容）：用户点了没帮助、写操作被拒绝、结论核验没过或失败。
type FlaggedTurn struct {
	TurnID         string
	ConversationID string
	UserID         string
	// OriginID 发起方标识（不带语义；空 = 交互对话）。
	OriginID      string
	Kind          string
	Model         string
	FeedbackNote  string
	CreateTime    time.Time
	FeedbackDown  bool
	WriteRejected bool
	Unverified    bool
	Failed        bool
}

// MetricsRepo 轮次与工具调用的度量聚合（只读；data 层实现）。
type MetricsRepo interface {
	// ToolStats since 之后的工具统计，按调用量倒序，至多 limit 条。
	ToolStats(ctx context.Context, since time.Time, limit int) ([]ToolStat, error)
	// TurnStats since 之后按轮次种类、按模型的统计。
	TurnStats(ctx context.Context, since time.Time) ([]TurnKindStat, []ModelStat, error)
	// FlaggedTurns since 之后结果不理想的轮次，最近的在前，至多 limit 条；子代理的轮次不列（它们是父轮次的一部分）。
	FlaggedTurns(ctx context.Context, since time.Time, limit int) ([]FlaggedTurn, error)
}
