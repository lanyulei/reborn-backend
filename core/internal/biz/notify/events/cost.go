package events

// ---------------------------------------------------------------------------
// cost 域（biz_id=default；金额是十进制文本，月份 YYYY-MM，日期 YYYY-MM-DD）
// ---------------------------------------------------------------------------

const (
	// CostBudgetExceededEvent 预算的实际金额越过一档阈值。
	CostBudgetExceededEvent = "cost.budget.exceeded"
	// CostBudgetForecastEvent 按当前速度预测期末（月末 / 季末 / 年末）超出预算（实际金额还没到预算）。
	CostBudgetForecastEvent = "cost.budget.forecast"
	// CostAdvisorDigestEvent 到期与闲置的每日提醒：有资源新越过到期提醒的一档，或新确认闲置。
	CostAdvisorDigestEvent = "cost.advisor.digest"
	// CostAnomalyDigestEvent 某一天检出了费用异常（一天至多一封）。
	CostAnomalyDigestEvent = "cost.anomaly.digest"
	// CostReportDigestEvent 定期成本报告（一个计划一个周期一封）。
	CostReportDigestEvent = "cost.report.digest"
)

// CostBudget 预算告警的公共内容体。
type CostBudget struct {
	// BudgetID / BudgetName 预算。
	BudgetID   string `json:"budget_id"`
	BudgetName string `json:"budget_name"`
	// ScopeText 预算范围的中文说明（全部成本 / 账单账号 X / 部门 X）。
	ScopeText string `json:"scope_text"`
	// Month 本期的起始月份（YYYY-MM）；Period 预算周期（1 月 / 2 季度 / 3 年）；PeriodText 周期的中文说明
	// （2026-05 / 2026 年第 2 季度 / 2026 年）；PeriodEnd 本期最后一天；DataDay 账单数据截至的计费日。
	Month      string `json:"month"`
	Period     int32  `json:"period"`
	PeriodText string `json:"period_text"`
	PeriodEnd  string `json:"period_end"`
	DataDay    string `json:"data_day"`
	// Amount 本期至今已发生的金额；BudgetAmount 预算额度；Currency 币种。
	Amount       string `json:"amount"`
	BudgetAmount string `json:"budget_amount"`
	Currency     string `json:"currency"`
	// Percent 已发生金额占预算的百分比（取整）。
	Percent int64 `json:"percent"`
}

// CostBudgetExceeded cost.budget.exceeded 的载荷。
type CostBudgetExceeded struct {
	CostBudget
	// Threshold 越过的阈值（百分比）；一次越过多档时是最高的一档。
	Threshold int32 `json:"threshold"`
}

func (CostBudgetExceeded) EventName() string { return CostBudgetExceededEvent }

// CostBudgetForecast cost.budget.forecast 的载荷。
type CostBudgetForecast struct {
	CostBudget
	// Forecast 预测的期末金额。
	Forecast string `json:"forecast"`
}

func (CostBudgetForecast) EventName() string { return CostBudgetForecastEvent }

// CostAdvisorDigest cost.advisor.digest 的载荷：这一天新需要提醒的到期与闲置资源（一天至多一封）。
type CostAdvisorDigest struct {
	// Day 提醒的日期（计费时区）。
	Day string `json:"day"`
	// Title 标题（含数量）。
	Title string `json:"title"`
	// ExpiringCount 新越过一档提前天数、还没到期的资源数；ExpiredCount 新发现已经过期的资源数。
	ExpiringCount int64 `json:"expiring_count"`
	ExpiredCount  int64 `json:"expired_count"`
	// IdleCount 新确认闲置（满观察天数）的资源数。
	IdleCount int64 `json:"idle_count"`
	// Summary 逐条说明（一行一个资源，至多 20 行，其余只给数量）。
	Summary string `json:"summary"`
}

func (CostAdvisorDigest) EventName() string { return CostAdvisorDigestEvent }

// CostAnomalyDigest cost.anomaly.digest 的载荷：某个计费日检出的费用异常。
type CostAnomalyDigest struct {
	// Day 检出异常的计费日。
	Day string `json:"day"`
	// Title 标题（含数量）。
	Title string `json:"title"`
	// Count 异常条数；UpCount / DownCount 其中上升 / 下降的条数。
	Count     int64 `json:"count"`
	UpCount   int64 `json:"up_count"`
	DownCount int64 `json:"down_count"`
	// BaselineDays 基线的天数（与之前多少天的日金额中位数比较）。
	BaselineDays int32 `json:"baseline_days"`
	// Summary 逐条说明（一行一条，至多 20 行，其余只给数量）。
	Summary string `json:"summary"`
}

func (CostAnomalyDigest) EventName() string { return CostAnomalyDigestEvent }

// CostReportDigest cost.report.digest 的载荷：一个计划在一个周期的成本汇总。
type CostReportDigest struct {
	// PlanID / PlanName 报告计划。
	PlanID   string `json:"plan_id"`
	PlanName string `json:"plan_name"`
	// Title 标题。
	Title string `json:"title"`
	// PeriodText 周期的说明（2026-12-01 ~ 2026-12-07 / 2026-11）；ScopeText 范围的说明（全部成本 / 部门 X）。
	PeriodText string `json:"period_text"`
	ScopeText  string `json:"scope_text"`
	// Currency 币种；Total 本期应付金额；BaseTotal 上一个周期的金额；ChangeText 环比的文字（+12.3% / 无上期数据）。
	Currency   string `json:"currency"`
	Total      string `json:"total"`
	BaseTotal  string `json:"base_total"`
	ChangeText string `json:"change_text"`
	// Summary 正文：金额与环比、增长最多的产品、部门构成、未分摊、预算进度、异常数。
	Summary string `json:"summary"`
}

func (CostReportDigest) EventName() string { return CostReportDigestEvent }
