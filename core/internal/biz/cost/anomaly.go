package biz

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"time"

	biznotify "github.com/lanyulei/reborn/backend/core/internal/biz/notify"
	"github.com/lanyulei/reborn/backend/core/internal/biz/notify/events"
	"github.com/lanyulei/reborn/backend/kit/deps"
	"github.com/lanyulei/reborn/backend/kit/txrun"
)

// 异常的状态与方向。
const (
	AnomalyOpen    int32 = 1
	AnomalyHandled int32 = 2

	AnomalyUp   int32 = 1
	AnomalyDown int32 = 2
)

// AnomalyDims 异常检测支持的维度（与报表维度同码）。
var AnomalyDims = []int32{DimAccount, DimService, DimDept}

const (
	// anomalyCatchUpDays 第一次检测、或水位落后很久时，最多回补这么多天。
	anomalyCatchUpDays = 14
	// anomalyMaxDelay 某一天的账单迟迟不齐时最多等这么多天，之后按已有的数据检测（只检上升，不检下降）。
	anomalyMaxDelay = 5
	// anomalyDigestLines 一封提醒里至多逐条列出多少条，其余只给数量。
	anomalyDigestLines = 20
	// anomalyListDays 列表缺省看最近多少天。
	anomalyListDays = 31
	// anomalyMaxNotifyUsers 提醒对象的人数上限。
	anomalyMaxNotifyUsers = 20
)

// AnomalySetting 异常检测的设置（全局一份）。
type AnomalySetting struct {
	Enabled bool
	// Dims 检测的维度（AnomalyDims 的子集）。
	Dims []int32
	// BaselineDays 与之前多少天的日金额中位数比较。
	BaselineDays int32
	// ThresholdPercent 偏离基线超过这个百分比才算异常。
	ThresholdPercent int32
	// MinAmount 与基线的差额至少这么多才算异常（账单币种）。
	MinAmount     Amount
	Notify        bool
	NotifyUserIDs []string
	// LastDetectDay 已经检测到的最后一个计费日（零值 = 从未）。
	LastDetectDay time.Time
	Version       int64
	UpdateTime    time.Time
}

// Anomaly 一条费用异常。
type Anomaly struct {
	ID         string
	BillingDay time.Time
	Dim        int32
	// Key 维度取值（账号 ID / 产品代码 / 部门 ID，未分摊为 UnallocatedKey）；Name 展示名。
	Key              string
	Name             string
	Currency         string
	Actual           Amount
	Expected         Amount
	DeviationPercent int32
	Direction        int32
	Status           int32
	DetectTime       time.Time
	HandleNote       string
	HandleTime       *time.Time
}

// AnomalyQuery 列表与计数的条件。
type AnomalyQuery struct {
	// Status 0 = 不限。
	Status int32
	// Dims 要看的维度（空 = 不限）。
	Dims       []int32
	Start, End time.Time
	// DeptKeys 数据范围：nil = 不限；非 nil = 只看部门维度里这些部门的（空集合 = 什么都看不到）。
	DeptKeys []string
}

// AnomalyRepo 异常检测的仓储（表 cost_anomaly / cost_anomaly_setting）。
type AnomalyRepo interface {
	Setting(ctx context.Context) (*AnomalySetting, error)
	// UpdateSetting 乐观锁；版本不符返回 ErrVersionConflict。
	UpdateSetting(ctx context.Context, s *AnomalySetting, userID string) error
	// TryLock 检测的会话级建议锁：同一时刻只有一个实例在检。
	TryLock(ctx context.Context) (release func(), ok bool, err error)
	// Detect 在事务里对 day 按 dim 检测并写入新的异常，返回本次新写入的（已存在的不重复）。complete = 当天账单已齐：
	// 不齐时只检上升（下降多半是数据还没到）。
	Detect(ctx context.Context, tx txrun.Tx, day time.Time, dim int32, s *AnomalySetting, complete bool) ([]Anomaly, error)
	// MarkDetected 把水位推到 day（只前进）。
	MarkDetected(ctx context.Context, tx txrun.Tx, day time.Time) error
	// List 按计费日倒序分页；open 是条件范围内待处理的条数（不受 q.Status 影响）。
	List(ctx context.Context, q AnomalyQuery, page, pageSize int64) (items []*Anomaly, total, open int64, err error)
	Count(ctx context.Context, q AnomalyQuery) (int64, error)
	Get(ctx context.Context, id string) (*Anomaly, error)
	// SetStatus 条件更新：只在待处理与已处理之间切换；状态已经是目标值时返回 false。
	SetStatus(ctx context.Context, id string, status int32, note, userID string) (bool, error)
}

// AnomalyDeps 异常检测用例的依赖。
type AnomalyDeps struct {
	Anomalies AnomalyRepo
	Reports   ReportRepo
	Periods   PeriodRepo
	Accounts  AccountRepo
	Perms     Permissions
	Depts     Depts
	Notifier  biznotify.NotificationWriter
	Txs       txrun.Manager
	Log       *slog.Logger
}

// AnomalyUsecase 费用异常的检测、查询与处理。
//
// 检测口径：某个计费日某个维度取值（账号 / 产品 / 部门）的应付金额，与它之前 BaselineDays 天的日金额中位数比较
// （没有费用的日子按 0 计），偏离超过 ThresholdPercent 且差额不小于 MinAmount 的记一条。中位数对一次性的购买、
// 退款不敏感，所以周期性的包年包月续费会被当成上升的异常列出——这是有意的：它们正是值得确认的一次性支出。
// 只检「账单已齐」的日子（前天及以前、各账号都已入库）；迟迟不齐的最多等 anomalyMaxDelay 天后按已有数据只检上升。
type AnomalyUsecase struct{ d AnomalyDeps }

// NewAnomalyUsecase new an AnomalyUsecase.
func NewAnomalyUsecase(d AnomalyDeps) (*AnomalyUsecase, error) {
	if err := deps.Require("cost anomaly usecase", map[string]any{
		"Anomalies": d.Anomalies, "Reports": d.Reports, "Periods": d.Periods, "Accounts": d.Accounts, "Perms": d.Perms,
		"Depts": d.Depts, "Notifier": d.Notifier, "Txs": d.Txs, "Log": d.Log,
	}); err != nil {
		return nil, err
	}
	return &AnomalyUsecase{d: d}, nil
}

// Detect 检测水位之后、账单已齐的计费日；返回本轮新检出的异常数。
//
// 多实例：会话级建议锁保证同一时刻只有一个实例在检；每一天的检测、水位推进、提醒在同一个事务里，异常表的唯一键
// 保证重复检测不会重复写入。
func (uc *AnomalyUsecase) Detect(ctx context.Context) (int, error) {
	setting, err := uc.d.Anomalies.Setting(ctx)
	if err != nil || !setting.Enabled || len(setting.Dims) == 0 {
		return 0, err
	}
	unlock, ok, err := uc.d.Anomalies.TryLock(ctx)
	if err != nil || !ok {
		return 0, err
	}
	defer unlock()
	today, err := uc.d.Reports.Today(ctx, BillingTimezone)
	if err != nil {
		return 0, err
	}
	latest := today.AddDate(0, 0, -GapGraceDays)
	from := latest.AddDate(0, 0, -(anomalyCatchUpDays - 1))
	if next := setting.LastDetectDay.AddDate(0, 0, 1); !setting.LastDetectDay.IsZero() && next.After(from) {
		from = next
	}
	found := 0
	for day := from; !day.After(latest); day = day.AddDate(0, 0, 1) {
		if err := ctx.Err(); err != nil {
			return found, err
		}
		missing, err := uc.d.Periods.MissingDays(ctx, BillingTimezone, GapGraceDays, day, day)
		if err != nil {
			return found, err
		}
		complete := missing == 0
		if !complete && day.After(latest.AddDate(0, 0, -anomalyMaxDelay)) {
			// 这一天的账单还没齐、也还没等够：等下一轮（后面的日子更不会齐）。
			break
		}
		n, err := uc.detectDay(ctx, setting, day, complete)
		if err != nil {
			return found, err
		}
		found += n
	}
	return found, nil
}

// detectDay 检测一天：各维度写入新异常、推进水位、有新异常且开了提醒就发一封（同一事务）。
func (uc *AnomalyUsecase) detectDay(ctx context.Context, setting *AnomalySetting, day time.Time, complete bool) (int, error) {
	var found []Anomaly
	err := uc.d.Txs.WithinTx(ctx, func(tx txrun.Tx) error {
		found = found[:0]
		for _, dim := range setting.Dims {
			rows, err := uc.d.Anomalies.Detect(ctx, tx, day, dim, setting, complete)
			if err != nil {
				return err
			}
			found = append(found, rows...)
		}
		if err := uc.d.Anomalies.MarkDetected(ctx, tx, day); err != nil {
			return err
		}
		if len(found) == 0 || !setting.Notify {
			return nil
		}
		if err := uc.fillNames(ctx, found); err != nil {
			return err
		}
		payload := buildAnomalyDigest(FormatDay(day), setting.BaselineDays, found)
		var recipients []string
		if len(setting.NotifyUserIDs) > 0 {
			recipients = setting.NotifyUserIDs
		}
		_, err := uc.d.Notifier.NotifyEvent(ctx, tx, biznotify.Notice{
			BizID: notifyBiz, Title: truncate(payload.Title, 255), Payload: payload, Recipients: recipients,
			GroupKey: "cost.anomaly", DedupKey: "cost.anomaly.digest." + FormatDay(day),
		})
		return err
	})
	if err != nil {
		return 0, err
	}
	if len(found) > 0 {
		uc.d.Log.InfoContext(ctx, "cost anomalies detected", "day", FormatDay(day), "count", len(found), "complete", complete)
	}
	return len(found), nil
}

// fillNames 补账号与部门的展示名（产品名称检出时已记下）。
func (uc *AnomalyUsecase) fillNames(ctx context.Context, list []Anomaly) error {
	var accounts, depts []string
	for _, a := range list {
		switch a.Dim {
		case DimAccount:
			accounts = append(accounts, a.Key)
		case DimDept:
			if a.Key != UnallocatedKey {
				depts = append(depts, a.Key)
			}
		}
	}
	accountNames, err := uc.d.Accounts.Names(ctx, accounts)
	if err != nil {
		return err
	}
	deptNames, err := uc.d.Depts.Names(ctx, depts)
	if err != nil {
		return err
	}
	for i := range list {
		switch list[i].Dim {
		case DimAccount:
			list[i].Name = accountNames[list[i].Key]
		case DimDept:
			list[i].Name = deptNames[list[i].Key]
		}
	}
	return nil
}

// buildAnomalyDigest 把一天的异常写成一封提醒：差额大的在前，至多逐条列 anomalyDigestLines 条。
func buildAnomalyDigest(day string, baselineDays int32, list []Anomaly) events.CostAnomalyDigest {
	slices.SortStableFunc(list, func(a, b Anomaly) int {
		da, db := absAmount(a.Actual-a.Expected), absAmount(b.Actual-b.Expected)
		switch {
		case da != db:
			if da > db {
				return -1
			}
			return 1
		}
		return strings.Compare(a.Key, b.Key)
	})
	p := events.CostAnomalyDigest{Day: day, BaselineDays: baselineDays, Count: int64(len(list))}
	var lines []string
	for _, a := range list {
		if a.Direction == AnomalyUp {
			p.UpCount++
		} else {
			p.DownCount++
		}
		if len(lines) < anomalyDigestLines {
			lines = append(lines, anomalyLine(a))
		}
	}
	if more := len(list) - len(lines); more > 0 {
		lines = append(lines, fmt.Sprintf("……另有 %d 条，请到成本管理的「成本异常」页查看", more))
	}
	p.Summary = strings.Join(lines, "\n")
	var parts []string
	if p.UpCount > 0 {
		parts = append(parts, fmt.Sprintf("%d 项费用上升", p.UpCount))
	}
	if p.DownCount > 0 {
		parts = append(parts, fmt.Sprintf("%d 项费用下降", p.DownCount))
	}
	p.Title = fmt.Sprintf("成本异常提醒：%s %s", day, strings.Join(parts, "，"))
	return p
}

// anomalyLine 提醒里的一行。
func anomalyLine(a Anomaly) string {
	name := a.Name
	switch {
	case a.Dim == DimDept && a.Key == UnallocatedKey:
		name = "未分摊"
	case name == "":
		name = a.Key
	}
	head := fmt.Sprintf("[%s] %s", anomalyDimText(a.Dim), name)
	if a.Expected == 0 {
		return fmt.Sprintf("%s 当天 %s %s，之前没有费用", head, a.Actual.String(), a.Currency)
	}
	verb := "上升"
	if a.Direction == AnomalyDown {
		verb = "下降"
	}
	return fmt.Sprintf("%s 当天 %s %s，较基线 %s %s%d%%", head, a.Actual.String(), a.Currency, a.Expected.String(), verb, absPercent(a.DeviationPercent))
}

func anomalyDimText(dim int32) string {
	switch dim {
	case DimAccount:
		return "账单账号"
	case DimService:
		return "产品"
	case DimDept:
		return "部门"
	}
	return "其它"
}

func absAmount(a Amount) Amount {
	if a < 0 {
		return -a
	}
	return a
}

func absPercent(p int32) int32 {
	if p < 0 {
		return -p
	}
	return p
}

// query 把请求与数据范围合并：只能看部门范围的人只看得到部门维度里本人部门的异常。
func (uc *AnomalyUsecase) query(ctx context.Context, userID string, status, dim int32, start, end time.Time) (AnomalyQuery, scope, error) {
	sc, err := resolveScope(ctx, uc.d.Perms, uc.d.Depts, userID)
	if err != nil {
		return AnomalyQuery{}, sc, err
	}
	if dim != 0 && !slices.Contains(AnomalyDims, dim) {
		return AnomalyQuery{}, sc, Detail(ErrInvalidArgument, "unknown dim %d", dim)
	}
	q := AnomalyQuery{Status: status, Start: start, End: end}
	if dim != 0 {
		q.Dims = []int32{dim}
	}
	if !sc.all {
		if dim != 0 && dim != DimDept {
			return q, sc, ErrForbidden
		}
		q.Dims, q.DeptKeys = []int32{DimDept}, sc.deptKeys()
	}
	return q, sc, nil
}

// List 查询异常。start / end 零值时取最近 anomalyListDays 天。
func (uc *AnomalyUsecase) List(ctx context.Context, userID string, status, dim int32, start, end time.Time, page, pageSize int64) ([]*Anomaly, int64, int64, bool, *AnomalySetting, error) {
	today, err := uc.d.Reports.Today(ctx, BillingTimezone)
	if err != nil {
		return nil, 0, 0, false, nil, err
	}
	if end.IsZero() {
		end = today
	}
	if start.IsZero() {
		start = end.AddDate(0, 0, -(anomalyListDays - 1))
	}
	if err := checkRange(start, end, maxRangeDays); err != nil {
		return nil, 0, 0, false, nil, err
	}
	q, sc, err := uc.query(ctx, userID, status, dim, start, end)
	if err != nil {
		return nil, 0, 0, false, nil, err
	}
	setting, err := uc.d.Anomalies.Setting(ctx)
	if err != nil {
		return nil, 0, 0, false, nil, err
	}
	list, total, open, err := uc.d.Anomalies.List(ctx, q, page, pageSize)
	if err != nil {
		return nil, 0, 0, false, nil, err
	}
	values := make([]Anomaly, len(list))
	for i, a := range list {
		values[i] = *a
	}
	if err := uc.fillNames(ctx, values); err != nil {
		return nil, 0, 0, false, nil, err
	}
	for i := range list {
		list[i].Name = values[i].Name
	}
	return list, total, open, !sc.all, setting, nil
}

// CountOpen 某段计费日内、调用者范围内待处理的异常数（概览用）。
func (uc *AnomalyUsecase) CountOpen(ctx context.Context, sc scope, start, end time.Time) (int64, error) {
	q := AnomalyQuery{Status: AnomalyOpen, Start: start, End: end}
	if !sc.all {
		q.Dims, q.DeptKeys = []int32{DimDept}, sc.deptKeys()
	}
	return uc.d.Anomalies.Count(ctx, q)
}

// SetHandled 标记已处理（带说明）或重新打开。条目须在调用者的数据范围内。
func (uc *AnomalyUsecase) SetHandled(ctx context.Context, userID, id string, handled bool, note string) error {
	sc, err := resolveScope(ctx, uc.d.Perms, uc.d.Depts, userID)
	if err != nil {
		return err
	}
	a, err := uc.d.Anomalies.Get(ctx, id)
	if err != nil {
		return err
	}
	if !sc.all && (a.Dim != DimDept || !slices.Contains(sc.keys, a.Key)) {
		return ErrForbidden
	}
	note = truncate(note, 255)
	status, action := AnomalyOpen, auditReopen
	if handled {
		status, action = AnomalyHandled, auditHandle
	}
	changed, err := uc.d.Anomalies.SetStatus(ctx, id, status, note, userID)
	if err != nil || !changed {
		return err
	}
	detail := map[string]any{"day": FormatDay(a.BillingDay), "dim": anomalyDimText(a.Dim), "key": a.Key}
	if handled {
		detail["note"] = note
	}
	auditModule.RecordDetached(ctx, uc.d.Txs, auditEntry(auditObjectAnomaly, a.ID, anomalyDimText(a.Dim)+" "+a.Key, action, detail))
	return nil
}

// Setting 当前设置。
func (uc *AnomalyUsecase) Setting(ctx context.Context) (*AnomalySetting, error) {
	return uc.d.Anomalies.Setting(ctx)
}

// UpdateSetting 修改设置（整体替换，乐观锁）。
func (uc *AnomalyUsecase) UpdateSetting(ctx context.Context, userID string, in *AnomalySetting) (*AnomalySetting, error) {
	if in.BaselineDays < 7 || in.BaselineDays > 90 {
		return nil, Detail(ErrInvalidArgument, "baseline_days must be between 7 and 90")
	}
	if in.ThresholdPercent < 5 || in.ThresholdPercent > 1000 {
		return nil, Detail(ErrInvalidArgument, "threshold_percent must be between 5 and 1000")
	}
	if in.MinAmount < 0 {
		return nil, Detail(ErrInvalidArgument, "min_amount must not be negative")
	}
	for _, d := range in.Dims {
		if !slices.Contains(AnomalyDims, d) {
			return nil, Detail(ErrInvalidArgument, "unknown dim %d", d)
		}
	}
	if len(in.NotifyUserIDs) > anomalyMaxNotifyUsers {
		return nil, Detail(ErrInvalidArgument, "at most %d users to notify", anomalyMaxNotifyUsers)
	}
	in.Dims = slices.Compact(slices.Sorted(slices.Values(in.Dims)))
	in.NotifyUserIDs = slices.Compact(slices.Sorted(slices.Values(in.NotifyUserIDs)))
	before, err := uc.d.Anomalies.Setting(ctx)
	if err != nil {
		return nil, err
	}
	if err := uc.d.Anomalies.UpdateSetting(ctx, in, userID); err != nil {
		return nil, err
	}
	after, err := uc.d.Anomalies.Setting(ctx)
	if err != nil {
		return nil, err
	}
	recordChange(ctx, uc.d.Txs, auditObjectAnomalySetting, "setting", "成本异常设置", auditUpdate, anomalySettingSnapshot(before), anomalySettingSnapshot(after))
	return after, nil
}

func anomalySettingSnapshot(s *AnomalySetting) map[string]any {
	return map[string]any{
		"enabled": s.Enabled, "dims": anySlice(s.Dims), "baseline_days": s.BaselineDays, "threshold_percent": s.ThresholdPercent,
		"min_amount": s.MinAmount.String(), "notify": s.Notify, "notify_user_ids": anySlice(s.NotifyUserIDs),
	}
}
