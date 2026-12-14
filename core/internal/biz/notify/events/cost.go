package events

// ---------------------------------------------------------------------------
// cost 域（biz_id=default；金额是十进制文本，月份 YYYY-MM，日期 YYYY-MM-DD）
// ---------------------------------------------------------------------------

const (
	// CostBudgetExceededEvent 预算的实际金额越过一档阈值。
	CostBudgetExceededEvent = "cost.budget.exceeded"
	// CostBudgetForecastEvent 按当前速度预测月末超出预算（实际金额还没到预算）。
	CostBudgetForecastEvent = "cost.budget.forecast"
	// CostAdvisorDigestEvent 到期与闲置的每日提醒：有资源新越过到期提醒的一档，或新确认闲置。
	CostAdvisorDigestEvent = "cost.advisor.digest"
)

// CostBudget 预算告警的公共内容体。
type CostBudget struct {
	// BudgetID / BudgetName 预算。
	BudgetID   string `json:"budget_id"`
	BudgetName string `json:"budget_name"`
	// ScopeText 预算范围的中文说明（全部成本 / 账单账号 X / 部门 X）。
	ScopeText string `json:"scope_text"`
	// Month 预算月份；DataDay 账单数据截至的计费日。
	Month   string `json:"month"`
	DataDay string `json:"data_day"`
	// Amount 月初至今已发生的金额；BudgetAmount 预算额度；Currency 币种。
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
	// Forecast 预测的月末金额。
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
