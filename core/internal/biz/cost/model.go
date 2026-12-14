package biz

import (
	"strings"
	"time"
	"unicode/utf8"
)

// 云厂商（cost_account.provider）。
const (
	ProviderAliyun  = "aliyun"
	ProviderTencent = "tencent"
	// ProviderAWS AWS（国际站，Cost Explorer）；ProviderHuawei 华为云（国内站，费用中心）。迁移 0175。
	ProviderAWS    = "aws"
	ProviderHuawei = "huawei"
	// ProviderFile 只接受账单文件导入的账号（其它云、线下合同、自建机房的分摊账单）。
	ProviderFile = "file"
)

// 账号最近一次拉取的结果（cost_account.last_status）。
const (
	SyncNever  int32 = 0
	SyncOK     int32 = 1
	SyncFailed int32 = 2
)

// 拉取任务的状态与来由（cost_sync_task）。
const (
	TaskPending int32 = 1
	TaskDone    int32 = 2
	TaskFailed  int32 = 3

	ReasonRoutine  int32 = 1
	ReasonClose    int32 = 2
	ReasonBackfill int32 = 3
	ReasonManual   int32 = 4
	// ReasonGap 后台自动补拉的缺口（该有而没有入库的计费日）。
	ReasonGap int32 = 5
)

// 费用类别（cost_line.charge_category；与 FOCUS 的 ChargeCategory 对应）。
const (
	ChargeUsage      int16 = 1
	ChargePurchase   int16 = 2
	ChargeRefund     int16 = 3
	ChargeAdjustment int16 = 4
	ChargeTax        int16 = 5
	ChargeOther      int16 = 6
)

// 计费方式（cost_line.pricing_category）。
const (
	PricingOnDemand     int16 = 1
	PricingSubscription int16 = 2
	PricingOther        int16 = 3
)

// 月度对账结果（cost_month_check.status）。
const (
	CheckMatched   int32 = 1
	CheckMismatch  int32 = 2
	CheckUncertain int32 = 3
)

// DefaultCurrency 缺省币种。
const DefaultCurrency = "CNY"

// UnallocatedKey 汇总表里「未分摊」的部门键（主键列不能为 NULL）。
const UnallocatedKey = "00000000-0000-0000-0000-000000000000"

// dayLayout 计费日的文本形态。
const (
	dayLayout   = "2006-01-02"
	monthLayout = "2006-01"
)

// ParseDay 解析 YYYY-MM-DD（UTC 零点表示这一天；计费日是不带时区的自然日）。
func ParseDay(s string) (time.Time, error) {
	return time.Parse(dayLayout, s)
}

// FormatDay 计费日 → YYYY-MM-DD；零值为空串。
func FormatDay(t time.Time) string {
	if t.IsZero() {
		return ""
	}
	return t.Format(dayLayout)
}

// FormatMonth 月份 → YYYY-MM；零值为空串。
func FormatMonth(t time.Time) string {
	if t.IsZero() {
		return ""
	}
	return t.Format(monthLayout)
}

// MonthStart 所在月的 1 日。
func MonthStart(t time.Time) time.Time {
	return time.Date(t.Year(), t.Month(), 1, 0, 0, 0, 0, time.UTC)
}

// Account 账单账号。
type Account struct {
	ID          string
	Name        string
	Provider    string
	AccessKeyID string
	Currency    string
	Enabled     bool
	Description string
	// SyncFrom 最早拉取的计费日。
	SyncFrom time.Time
	// HasSecret 是否已保存密钥（密钥本身不读出）。
	HasSecret    bool
	LastStatus   int32
	LastError    string
	LastSyncTime *time.Time
	NextSyncTime *time.Time
	// LastBillDay 已入库的最新计费日；零值 = 没有数据。
	LastBillDay  time.Time
	PendingTasks int64
	// MissingDays 缺口：从 SyncFrom 到前天还没有成功入库的计费日数（停用的、文件导入的账号恒为 0）；
	// MissingFirst / MissingLast 最早与最晚的缺口日（没有缺口为零值）。
	MissingDays  int32
	MissingFirst time.Time
	MissingLast  time.Time
	Version      int64
	CreateTime   time.Time
	UpdateTime   time.Time
}

// Syncable 报告账号是否按接口拉取。
func (a *Account) Syncable() bool { return a.Provider != ProviderFile }

// AccountFilter 账号列表过滤；nil 字段不过滤。
type AccountFilter struct {
	Keyword  *string
	Provider *string
}

// Task 一个计费日的拉取任务。
type Task struct {
	ID          string
	AccountID   string
	AccountName string
	BillingDay  time.Time
	Reason      int32
	Status      int32
	Attempts    int32
	LastError   string
	LineCount   int32
	BilledCost  Amount
	CreateTime  time.Time
	DoneTime    *time.Time
}

// TaskFilter 任务列表过滤；nil 字段不过滤。
type TaskFilter struct {
	AccountID *string
	Status    *int32
}

// MonthCheck 一个月的对账结果。
type MonthCheck struct {
	AccountID string
	Month     time.Time
	// ProviderTotal 云厂商给出的整月应付金额；nil = 取不到。
	ProviderTotal *Amount
	LineTotal     Amount
	Status        int32
	Message       string
	CheckTime     time.Time
}

// RawLine 云厂商账单里的一条计费项，归一成与厂商无关的形态（各账单来源的适配器产出）。
type RawLine struct {
	// Day 计费日。
	Day time.Time
	// SubAccount 实际使用资源的子账号 / 成员账号；与付费账号相同时可为空。
	SubAccount string
	// ServiceCode 产品代码（必填；空的归到 "unknown"）；ServiceName 产品名称。
	ServiceCode string
	ServiceName string
	Region      string
	// ResourceID 云厂商侧的资源标识；空 = 这笔费用不落到具体资源。
	ResourceID   string
	ResourceName string
	// Project 云上的项目 / 资源组 / 企业项目。
	Project string
	Tags    map[string]string
	// Charge / Pricing 费用类别与计费方式（Charge* / Pricing* 常量）。
	Charge  int16
	Pricing int16
	// Billed 应付金额（折扣后、抵扣前）；List 目录价金额。
	Billed Amount
	List   Amount
	// Currency 币种；空 = 与账号一致。
	Currency string
}

// 各文本列的宽度（与迁移 0163 的列定义一致）；超出的按字符截断，不让一条异常数据挡住整天入库。
const (
	maxServiceCode  = 64
	maxServiceName  = 128
	maxRegion       = 64
	maxResourceID   = 255
	maxResourceName = 255
	maxSubAccount   = 64
	maxProject      = 128
	maxTagKey       = 128
	maxTagValue     = 255
	maxTags         = 50
)

// unknownService 账单没有给出产品代码时的兜底。
const unknownService = "unknown"

// truncate 按字符截断到至多 n 字节（不切开多字节字符），并去掉首尾空白与 NUL（PostgreSQL 的文本列不接受 NUL）。
func truncate(s string, n int) string {
	s = strings.TrimSpace(strings.ReplaceAll(s, "\x00", ""))
	if len(s) <= n {
		return s
	}
	s = s[:n]
	for len(s) > 0 && !utf8.ValidString(s) {
		s = s[:len(s)-1]
	}
	return s
}

// ResourceKey 资源维表的自然键（账号内）。
type ResourceKey struct {
	ServiceCode string
	Region      string
	ResourceID  string
}

// ResourceDim 账单里出现的一个资源及其属性（取同一天里最后出现的非空值）。
type ResourceDim struct {
	ResourceKey
	ServiceName  string
	ResourceName string
	SubAccount   string
	Project      string
	Tags         map[string]string
	// 以下由用例在入库前填好：关联的 CMDB 资源与归属。
	CI     *CIRef
	DeptID string
	RuleID string
}

// LineKey 一条明细的键（一天之内）。
type LineKey struct {
	ResourceKey
	Charge  int16
	Pricing int16
}

// Line 归并后的一条明细。
type Line struct {
	LineKey
	Billed Amount
	List   Amount
	// Items 归并进来的原始计费项条数。
	Items int32
}

// DayBill 一个账号一个计费日的账单：归并后的明细与涉及的资源。由 BillBuilder 累加得到。
type DayBill struct {
	Day       time.Time
	Resources []*ResourceDim
	Lines     []*Line
	// Billed 当天应付金额合计；RawItems 原始计费项条数。
	Billed   Amount
	RawItems int64
}

// BillBuilder 把原始计费项按（计费日, 资源, 费用类别, 计费方式）归并。非并发安全。
type BillBuilder struct {
	currency string
	days     map[time.Time]*dayAcc
}

type dayAcc struct {
	resources map[ResourceKey]*ResourceDim
	lines     map[LineKey]*Line
	billed    Amount
	items     int64
}

// NewBillBuilder 构造归并器；currency 是账号的币种，币种不符的计费项被拒绝。
func NewBillBuilder(currency string) *BillBuilder {
	return &BillBuilder{currency: currency, days: make(map[time.Time]*dayAcc, 1)}
}

// Add 归并一条计费项。币种不符、金额累加溢出、缺计费日返回 ErrInvalidArgument 的具体说明。
func (b *BillBuilder) Add(r RawLine) error {
	if r.Day.IsZero() {
		return Detail(ErrInvalidArgument, "a bill item has no billing day")
	}
	if r.Currency != "" && !strings.EqualFold(r.Currency, b.currency) {
		return Detail(ErrInvalidArgument, "bill currency %s differs from the account currency %s", strings.ToUpper(r.Currency), b.currency)
	}
	day := time.Date(r.Day.Year(), r.Day.Month(), r.Day.Day(), 0, 0, 0, 0, time.UTC)
	acc := b.days[day]
	if acc == nil {
		acc = &dayAcc{resources: make(map[ResourceKey]*ResourceDim, 256), lines: make(map[LineKey]*Line, 256)}
		b.days[day] = acc
	}
	key := ResourceKey{ServiceCode: truncate(r.ServiceCode, maxServiceCode), Region: truncate(r.Region, maxRegion), ResourceID: truncate(r.ResourceID, maxResourceID)}
	if key.ServiceCode == "" {
		key.ServiceCode = unknownService
	}
	res := acc.resources[key]
	if res == nil {
		res = &ResourceDim{ResourceKey: key}
		acc.resources[key] = res
	}
	mergeDim(res, r)
	charge, pricing := r.Charge, r.Pricing
	if charge < ChargeUsage || charge > ChargeOther {
		charge = ChargeOther
	}
	if pricing < PricingOnDemand || pricing > PricingOther {
		pricing = PricingOther
	}
	lk := LineKey{ResourceKey: key, Charge: charge, Pricing: pricing}
	line := acc.lines[lk]
	if line == nil {
		line = &Line{LineKey: lk}
		acc.lines[lk] = line
	}
	var ok1, ok2, ok3 bool
	line.Billed, ok1 = addAmount(line.Billed, r.Billed)
	line.List, ok2 = addAmount(line.List, r.List)
	acc.billed, ok3 = addAmount(acc.billed, r.Billed)
	if !ok1 || !ok2 || !ok3 {
		return Detail(ErrInvalidArgument, "bill amounts overflow on %s", FormatDay(day))
	}
	line.Items++
	acc.items++
	return nil
}

// mergeDim 用计费项里的非空属性刷新资源属性（同一资源的多条计费项里，名称 / 项目 / 标签可能只出现在其中几条）。
func mergeDim(res *ResourceDim, r RawLine) {
	if v := truncate(r.ServiceName, maxServiceName); v != "" {
		res.ServiceName = v
	}
	if v := truncate(r.ResourceName, maxResourceName); v != "" {
		res.ResourceName = v
	}
	if v := truncate(r.SubAccount, maxSubAccount); v != "" {
		res.SubAccount = v
	}
	if v := truncate(r.Project, maxProject); v != "" {
		res.Project = v
	}
	for k, v := range r.Tags {
		k = truncate(k, maxTagKey)
		if k == "" {
			continue
		}
		if res.Tags == nil {
			res.Tags = make(map[string]string, len(r.Tags))
		}
		if _, exists := res.Tags[k]; !exists && len(res.Tags) >= maxTags {
			continue
		}
		res.Tags[k] = truncate(v, maxTagValue)
	}
}

// Days 归并结果，按计费日升序。金额为 0 且没有资源标识的空行保留：它们也是账单的一部分（对账按行数与金额）。
func (b *BillBuilder) Days() []*DayBill {
	out := make([]*DayBill, 0, len(b.days))
	for day, acc := range b.days {
		bill := &DayBill{
			Day: day, Billed: acc.billed, RawItems: acc.items,
			Resources: make([]*ResourceDim, 0, len(acc.resources)), Lines: make([]*Line, 0, len(acc.lines)),
		}
		for _, r := range acc.resources {
			bill.Resources = append(bill.Resources, r)
		}
		for _, l := range acc.lines {
			bill.Lines = append(bill.Lines, l)
		}
		out = append(out, bill)
	}
	sortDayBills(out)
	return out
}

// Day 取出某一天的归并结果；当天没有任何计费项时返回空账单（整天替换成「没有费用」也是一次有效的入库）。
func (b *BillBuilder) Day(day time.Time) *DayBill {
	for _, bill := range b.Days() {
		if bill.Day.Equal(day) {
			return bill
		}
	}
	return &DayBill{Day: day}
}
