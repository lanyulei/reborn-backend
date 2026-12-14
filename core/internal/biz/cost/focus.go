package biz

import (
	"bytes"
	"context"
	"encoding/csv"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"time"

	"github.com/lanyulei/reborn/backend/kit/txrun"
)

// 账单文件是 FOCUS（FinOps Open Cost and Usage Specification）列名的 CSV：各家云的导出、第三方工具与手工表格
// 都能整理成这个形态。列名不区分大小写；必需列缺一不可，其余可选。
const (
	focusDay      = "chargeperiodstart"
	focusBilled   = "billedcost"
	focusCurrency = "billingcurrency"
	focusService  = "servicename"

	focusList       = "listcost"
	focusResourceID = "resourceid"
	focusResource   = "resourcename"
	focusRegion     = "regionid"
	focusSubAccount = "subaccountid"
	focusCharge     = "chargecategory"
	focusPricing    = "pricingcategory"
	focusTags       = "tags"
	focusProject    = "x_project"
)

var focusRequired = []string{focusDay, focusBilled, focusCurrency, focusService}

const (
	// maxImportDays 一份文件至多覆盖的计费日数。
	maxImportDays = 366
	// maxImportRows 一份文件至多的数据行数（32 MiB 的文件按最短的行算也到不了，这是内存的保险）。
	maxImportRows = 2_000_000
)

// ImportResult 一次导入（或试导入）的结果。
type ImportResult struct {
	Rows       int64
	Days       int32
	Start, End time.Time
	Lines      int64
	Billed     Amount
}

// focusColumns 表头 → 列下标。
type focusColumns map[string]int

func (c focusColumns) get(rec []string, name string) string {
	i, ok := c[name]
	if !ok || i >= len(rec) {
		return ""
	}
	return strings.TrimSpace(rec[i])
}

// ParseFocus 解析 FOCUS CSV 并归并。任何一行不合法整份拒绝（ErrImportRejected，说明里带行号）：
// 半份账单入库比不入库更糟。计费日取 ChargePeriodStart 的日期部分，原样使用、不做时区换算。
func ParseFocus(content []byte, currency string) (*BillBuilder, int64, error) {
	content = bytes.TrimPrefix(content, []byte("\xef\xbb\xbf"))
	r := csv.NewReader(bytes.NewReader(content))
	r.ReuseRecord = true
	header, err := r.Read()
	if err != nil {
		return nil, 0, Detail(ErrImportRejected, "cannot read the header row: %v", err)
	}
	cols := make(focusColumns, len(header))
	for i, h := range header {
		name := strings.ToLower(strings.TrimSpace(h))
		if _, dup := cols[name]; !dup {
			cols[name] = i
		}
	}
	for _, name := range focusRequired {
		if _, ok := cols[name]; !ok {
			return nil, 0, Detail(ErrImportRejected, "required column %s is missing", name)
		}
	}
	b := NewBillBuilder(currency)
	var rows int64
	for {
		rec, err := r.Read()
		if errors.Is(err, io.EOF) {
			break
		}
		line := rows + 2 // 表头是第 1 行
		if err != nil {
			return nil, 0, Detail(ErrImportRejected, "row %d: %v", line, err)
		}
		if rows >= maxImportRows {
			return nil, 0, Detail(ErrImportRejected, "the file has more than %d rows", maxImportRows)
		}
		raw, err := focusRow(cols, rec)
		if err != nil {
			return nil, 0, Detail(ErrImportRejected, "row %d: %s", line, err.Error())
		}
		if err := b.Add(raw); err != nil {
			return nil, 0, Detail(ErrImportRejected, "row %d: %s", line, messageOf(err))
		}
		rows++
		if len(b.days) > maxImportDays {
			return nil, 0, Detail(ErrImportRejected, "the file covers more than %d days", maxImportDays)
		}
	}
	if rows == 0 {
		return nil, 0, Detail(ErrImportRejected, "the file has no data rows")
	}
	return b, rows, nil
}

// focusRow 一行 → 计费项。
func focusRow(cols focusColumns, rec []string) (RawLine, error) {
	var raw RawLine
	dayText := cols.get(rec, focusDay)
	if len(dayText) < len(dayLayout) {
		return raw, errors.New("ChargePeriodStart is not a date")
	}
	day, err := ParseDay(dayText[:len(dayLayout)])
	if err != nil {
		return raw, errors.New("ChargePeriodStart is not a date")
	}
	raw.Day = day
	billedText := cols.get(rec, focusBilled)
	if billedText == "" {
		return raw, errors.New("BilledCost is empty")
	}
	if raw.Billed, err = ParseAmount(billedText); err != nil {
		return raw, errors.New("BilledCost is not a decimal number")
	}
	// 没有目录价的文件：目录价按应付金额算（折扣为 0）。
	raw.List = raw.Billed
	if v := cols.get(rec, focusList); v != "" {
		if raw.List, err = ParseAmount(v); err != nil {
			return raw, errors.New("ListCost is not a decimal number")
		}
	}
	if raw.Currency = cols.get(rec, focusCurrency); raw.Currency == "" {
		return raw, errors.New("BillingCurrency is empty")
	}
	raw.ServiceName = cols.get(rec, focusService)
	if raw.ServiceName == "" {
		return raw, errors.New("ServiceName is empty")
	}
	// FOCUS 没有产品代码一列：名称就是代码。
	raw.ServiceCode = raw.ServiceName
	raw.ResourceID = cols.get(rec, focusResourceID)
	raw.ResourceName = cols.get(rec, focusResource)
	raw.Region = cols.get(rec, focusRegion)
	raw.SubAccount = cols.get(rec, focusSubAccount)
	raw.Project = cols.get(rec, focusProject)
	raw.Charge = focusChargeCategory(cols.get(rec, focusCharge))
	raw.Pricing = focusPricingCategory(cols.get(rec, focusPricing))
	if v := cols.get(rec, focusTags); v != "" && v != "{}" {
		var tags map[string]any
		if err := json.Unmarshal([]byte(v), &tags); err != nil {
			return raw, errors.New("column Tags is not a JSON object")
		}
		raw.Tags = make(map[string]string, len(tags))
		for k, val := range tags {
			switch t := val.(type) {
			case string:
				raw.Tags[k] = t
			case nil:
				raw.Tags[k] = ""
			default:
				// 非字符串的取值（true、数字）保留其 JSON 文本。
				bs, _ := json.Marshal(t)
				raw.Tags[k] = string(bs)
			}
		}
	}
	return raw, nil
}

// focusChargeCategory FOCUS ChargeCategory → 费用类别；空按用量算，不认识的归「其它」。
func focusChargeCategory(v string) int16 {
	switch strings.ToLower(v) {
	case "", "usage":
		return ChargeUsage
	case "purchase":
		return ChargePurchase
	case "credit", "refund":
		return ChargeRefund
	case "adjustment":
		return ChargeAdjustment
	case "tax":
		return ChargeTax
	}
	return ChargeOther
}

// focusPricingCategory FOCUS PricingCategory → 计费方式。
func focusPricingCategory(v string) int16 {
	switch strings.ToLower(v) {
	case "", "standard", "dynamic":
		return PricingOnDemand
	case "committed":
		return PricingSubscription
	}
	return PricingOther
}

// ImportUsecase 账单文件导入。
type ImportUsecase struct {
	accounts AccountRepo
	periods  PeriodRepo
	ingest   *Ingestor
	txs      txrun.Manager
}

// NewImportUsecase new an ImportUsecase.
func NewImportUsecase(accounts AccountRepo, periods PeriodRepo, ingest *Ingestor, txs txrun.Manager) *ImportUsecase {
	return &ImportUsecase{accounts: accounts, periods: periods, ingest: ingest, txs: txs}
}

// Import 把一份 FOCUS CSV 导入文件账号：文件里出现的每个计费日整天替换（所以一个计费日的账单要放在同一份文件里），
// 全部在一个事务里。dryRun 只校验并返回统计，不入库。文件里有已锁定月份的计费日整份拒绝（ErrPeriodLocked）。
func (uc *ImportUsecase) Import(ctx context.Context, accountID string, content []byte, dryRun bool) (*ImportResult, error) {
	a, err := uc.accounts.Get(ctx, accountID)
	if err != nil {
		return nil, err
	}
	if a.Syncable() {
		return nil, Detail(ErrInvalidArgument, "bills can only be imported into a file account; this account is pulled through the provider API")
	}
	builder, rows, err := ParseFocus(content, a.Currency)
	if err != nil {
		return nil, err
	}
	bills := builder.Days()
	res := &ImportResult{Rows: rows, Days: int32(len(bills)), Start: bills[0].Day, End: bills[len(bills)-1].Day} //nolint:gosec // 至多 maxImportDays
	for _, b := range bills {
		res.Lines += int64(len(b.Lines))
		var ok bool
		if res.Billed, ok = addAmount(res.Billed, b.Billed); !ok {
			return nil, Detail(ErrImportRejected, "bill amounts overflow")
		}
	}
	// 试导入也要报出来：否则校验通过、正式导入却被拒绝。正式导入时仓储在事务里再核对一次。
	if err := ensureUnlocked(ctx, uc.periods, res.Start, res.End); err != nil {
		locked, lerr := uc.periods.LockedMonths(ctx, res.Start, res.End)
		if lerr != nil {
			return nil, lerr
		}
		if hit := lockedDays(bills, locked); len(hit) > 0 {
			return nil, lockedError(hit)
		}
	}
	if dryRun {
		return res, nil
	}
	if err := uc.ingest.Store(ctx, a, bills); err != nil {
		return nil, err
	}
	auditModule.RecordDetached(ctx, uc.txs, auditEntry(auditObjectAccount, a.ID, a.Name, auditImport, map[string]any{
		"start": FormatDay(res.Start), "end": FormatDay(res.End), "rows": res.Rows, "billed_cost": res.Billed.String(),
	}))
	return res, nil
}

// lockedDays 账单实际涉及的月份里已锁定的那些（文件的计费日可能不连续：首末之间锁着的月份未必真有数据）。
func lockedDays(bills []*DayBill, locked []time.Time) []time.Time {
	var out []time.Time
	for _, m := range locked {
		for _, b := range bills {
			if MonthStart(b.Day).Equal(m) {
				out = append(out, m)
				break
			}
		}
	}
	return out
}
