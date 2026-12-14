// Package data 成本管理域仓储实现（pgx + PostgreSQL，手写参数化 SQL）与云厂商账单来源。
//
// 表（迁移 0163）：cost_account 账单账号、cost_sync_task 拉取任务（租约队列）、cost_resource 资源维表、
// cost_line 明细、cost_daily 按天汇总、cost_month_check 月度对账、cost_alloc_rule / cost_alloc_state 分摊规则
// 与规则集版本、cost_budget / cost_budget_alert 预算与告警门闩；（迁移 0164）cost_finding 到期或闲置的资源、
// cost_advisor_setting 识别与提醒设置；（迁移 0165）cost_day_state 按天入库记录、cost_period_lock / cost_period_alloc
// 账期锁定与锁定时的归属快照；（迁移 0167）cost_anomaly / cost_anomaly_setting 费用异常与检测设置、cost_report_plan
// 定期报告的计划。
//
// 约定：
//   - 金额列是 numeric(20, 6)，进出都按微单位整数换算（写 $n::bigint * 0.000001、读 (列 * 1000000)::bigint），
//     不经浮点。
//   - 账号密钥列 credential 只写不读：只有 AccountRepo.Secret 选出密文。
//   - 时间列一律用数据库 now()；计费日的「今天」按给定时区由数据库换算。
//   - 同一账号的明细替换与汇总重建在事务里先取同一把事务级建议锁（accountLock）。
//   - 改明细或汇总的事务（入库、重建、删除账号）先对 cost_alloc_state 加共享锁再核对月份有没有锁定（shareAllocState）；
//     账期的锁定 / 解锁对它加排他锁。加锁顺序固定为：账号建议锁 → 状态行。
package data

import (
	"errors"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cost"
	"github.com/lanyulei/reborn/backend/kit/secretbox"

	"github.com/google/wire"
)

// ProviderSet is 成本管理域 data providers。
var ProviderSet = wire.NewSet(
	NewAccountRepo, wire.Bind(new(biz.AccountRepo), new(*accountRepo)),
	NewSyncRepo, wire.Bind(new(biz.SyncRepo), new(*syncRepo)),
	NewBillRepo, wire.Bind(new(biz.BillRepo), new(*billRepo)),
	NewAllocRepo, wire.Bind(new(biz.AllocRepo), new(*allocRepo)),
	NewReportRepo, wire.Bind(new(biz.ReportRepo), new(*reportRepo)),
	NewBudgetRepo, wire.Bind(new(biz.BudgetRepo), new(*budgetRepo)),
	NewAdvisorRepo, wire.Bind(new(biz.AdvisorRepo), new(*advisorRepo)),
	NewPeriodRepo, wire.Bind(new(biz.PeriodRepo), new(*periodRepo)),
	NewAnomalyRepo, wire.Bind(new(biz.AnomalyRepo), new(*anomalyRepo)),
	NewDigestRepo, wire.Bind(new(biz.ReportPlanRepo), new(*digestRepo)),
	NewSecretBox, wire.Bind(new(biz.SecretBox), new(*SecretBox)),
	NewBillSources,
)

// SecretBox 账单账号密钥的加解密（kit/secretbox）。core 自己调云厂商接口，所以读写两面都要。
type SecretBox struct {
	box *secretbox.Box
}

// NewSecretBox 由顶层 data 包构造的加密器包装。
func NewSecretBox(box *secretbox.Box) *SecretBox { return &SecretBox{box: box} }

// Seal implements biz.SecretBox.
func (s *SecretBox) Seal(plain string) ([]byte, error) {
	out, err := s.box.Seal(plain)
	if errors.Is(err, secretbox.ErrUnavailable) {
		return nil, biz.ErrSecretUnavailable
	}
	return out, err
}

// Open implements biz.SecretBox.
func (s *SecretBox) Open(sealed []byte) (string, error) {
	out, err := s.box.Open(sealed)
	if errors.Is(err, secretbox.ErrUnavailable) {
		return "", biz.ErrSecretUnavailable
	}
	return out, err
}

// microToNumeric 把微单位整数实参换成 numeric 的表达式片段：$n::bigint * 0.000001（乘法在 numeric 里是精确的）。
const microToNumeric = "::bigint * 0.000001"

// accountLock 同一账号的明细替换、汇总重建、删除共用的事务级建议锁键。
func accountLock(accountID string) string { return "cost:account:" + accountID }
