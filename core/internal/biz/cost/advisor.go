package biz

import (
	"context"
	stderrors "errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"time"

	biznotify "github.com/lanyulei/reborn/backend/core/internal/biz/notify"
	"github.com/lanyulei/reborn/backend/core/internal/biz/notify/events"
	"github.com/lanyulei/reborn/backend/kit/deps"
	"github.com/lanyulei/reborn/backend/kit/idgen"
	"github.com/lanyulei/reborn/backend/kit/txrun"
)

const (
	// advisorPage 扫描时一页读多少个资源。
	advisorPage = 500
	// findingRetainDays 已解决的条目保留多少天后清掉。
	findingRetainDays = 90
	// findingCostDays 条目上的费用取最近多少个计费日的合计。
	findingCostDays = 30
	// digestHour 每日提醒最早在计费时区的几点发出（避开半夜）。
	digestHour = 9
	// digestLines 一封提醒里至多逐条列出多少个资源，其余只给数量。
	digestLines = 20
	// soonDays 汇总里「即将到期」的近期口径（天）。
	soonDays = 7
)

// errNoDigest 今天没有新需要提醒的条目（内部信号：让事务回滚）。
var errNoDigest = stderrors.New("cost: nothing to notify")

// AdvisorSetting 到期与闲置的识别与提醒设置（全局一份）。
type AdvisorSetting struct {
	// ExpireDays 到期提醒的提前天数（降序）；最大的一档是列表的窗口。
	ExpireDays []int32
	// IdleDays 闲置的观察天数：连续闲置满这么多天才列出并提醒。
	IdleDays int32
	// Kinds 启用的类型。
	Kinds         []int32
	Notify        bool
	NotifyUserIDs []string
	// 低利用率的云主机：数据源（空 = 不识别）、阈值（百分比）、观察天数、表达式（空用内置）与主机地址标签。
	UtilDatasourceID string
	UtilCPUPercent   int32
	UtilDays         int32
	UtilExpr         string
	UtilLabel        string
	// LastScanTime 最近一次扫描完成的时间。
	LastScanTime *time.Time
	Version      int64
	UpdateTime   time.Time
}

// window 列表与提醒共用的可见口径。
func (s *AdvisorSetting) window() FindingWindow {
	w := FindingWindow{Kinds: s.Kinds, ExpireDays: s.ExpireDays, IdleDays: s.IdleDays}
	if w.Kinds == nil {
		w.Kinds = []int32{}
	}
	return w
}

// FindingWindow 哪些条目算「看得见」：类型已启用；到期类在最大提前天数之内到期，闲置类已满观察天数。
type FindingWindow struct {
	Kinds      []int32
	ExpireDays []int32
	IdleDays   int32
}

// Finding 一条到期或闲置的资源。
type Finding struct {
	ID         string
	Kind       int32
	Status     int32
	CIID       string
	CIName     string
	Model      string
	Provider   string
	Region     string
	ExternalID string
	Env        string
	Owner      string
	State      string
	ChargeType string
	ExpireAt   *time.Time
	// DaysLeft 距到期的自然日数（计费时区；今天到期为 0，过期为负）；IdleDays 已持续闲置的整天数。两者都由数据库时钟算出。
	DaysLeft      int32
	IdleDays      int32
	FirstSeenTime time.Time
	// HasCost 账单里找得到这个资源；MonthlyCost 是它最近 findingCostDays 个计费日的应付金额。
	HasCost      bool
	MonthlyCost  Amount
	Currency     string
	DeptID       string
	DeptName     string
	IgnoreReason string
	IgnoreTime   *time.Time
	// UtilPercent 低利用率：最近一次命中时的 CPU 平均使用率（百分比）；其它类型为 nil。
	UtilPercent *float64
}

// FindingInput 扫描得出的一条（写入时的快照）。
type FindingInput struct {
	ID   string
	Kind int32
	CloudAsset
	// ResourceRef 账单里对应的资源（费用最高的那条）；空 = 账单里没有。
	ResourceRef string
	MonthlyCost Amount
	Currency    string
	// UtilPercent 低利用率条目的 CPU 平均使用率；其它类型为 nil。
	UtilPercent *float64
}

// CICostRef 一个 CMDB 资源在账单里的近期费用。
type CICostRef struct {
	ResourceRef string
	Amount      Amount
	Currency    string
}

// FindingQuery 列表与汇总的查询条件。
type FindingQuery struct {
	Window FindingWindow
	// Kinds 要看的类型（已与启用的类型取交集）。
	Kinds    []int32
	Status   int32
	Keyword  string
	Provider string
	// DeptKeys 数据范围：nil = 不限；非 nil = 只看归属在这些部门名下的（空集合 = 什么都看不到）。
	DeptKeys []string
	// ByExpiry 排序：true 按到期时间从近到远，false 按费用从高到低。
	ByExpiry bool
}

// FindingSummary 汇总数字（只统计待处理、在数据范围内的）。
type FindingSummary struct {
	Expiring     int64
	ExpiringSoon int64
	Expired      int64
	Idle         int64
	IdleKinds    map[int32]int64
	IdleCost     Amount
	Currency     string
	Observing    int64
	Ignored      int64
	LastScanTime *time.Time
	Restricted   bool
}

// DigestItem 这一次要提醒的一条。
type DigestItem struct {
	Kind       int32
	Name       string
	Model      string
	Provider   string
	Region     string
	ExternalID string
	DaysLeft   int32
	ExpireDay  string
	IdleDays   int32
	HasCost    bool
	Cost       Amount
	Currency   string
	// UtilPercent 低利用率条目的 CPU 平均使用率；其它类型为 nil。
	UtilPercent *float64
}

// CloudAssets 云上资源的遍历（cmdb 域；组合根绑定）。按资源 ID 升序的游标分页，afterID 为空从头开始。
type CloudAssets interface {
	List(ctx context.Context, afterID string, limit int) ([]CloudAsset, error)
}

// AdvisorRepo 到期与闲置的仓储（表 cost_finding / cost_advisor_setting）。
type AdvisorRepo interface {
	Setting(ctx context.Context) (*AdvisorSetting, error)
	// UpdateSetting 乐观锁；版本不符返回 ErrVersionConflict。
	UpdateSetting(ctx context.Context, s *AdvisorSetting, userID string) error
	// TryLock 扫描的会话级建议锁：同一时刻只有一个实例在扫。
	TryLock(ctx context.Context) (release func(), ok bool, err error)
	// BeginScan 取一个新的扫描序号与数据库的当前时间。
	BeginScan(ctx context.Context) (seq int64, now time.Time, err error)
	// CostByCI 这些 CMDB 资源在账单里最近 days 个计费日的费用（账单里没有的不在结果里）。
	CostByCI(ctx context.Context, tz string, days int, ciIDs []string) (map[string]CICostRef, error)
	// Upsert 写入本轮命中的条目：新的插入；已有的刷新快照并打上本轮序号；已解决的重新打开（观察期与提醒从头算）。
	Upsert(ctx context.Context, seq int64, rows []FindingInput) error
	// FinishScan 完整扫完一轮后：本轮没再命中的条目标为已解决（keepKinds 里的类型除外——这一轮没能判断它们），
	// 过期的已解决条目清掉，记下扫描完成时间。
	FinishScan(ctx context.Context, seq int64, retainDays int, keepKinds []int32) (resolved int64, err error)
	List(ctx context.Context, q FindingQuery, page, pageSize int64) ([]*Finding, int64, error)
	Summary(ctx context.Context, q FindingQuery, soonDays int) (*FindingSummary, error)
	// Get 取一条未解决的条目（带归属部门）；不存在或已解决返回 ErrNotFound。
	Get(ctx context.Context, id string) (*Finding, error)
	// SetIgnored 在待处理与已忽略之间切换；状态已经是目标值时返回 false。
	SetIgnored(ctx context.Context, id string, ignored bool, reason, userID string) (bool, error)
	// ClaimDigest 在事务里认领今天的提醒：今天还没发过、且到了发送钟点时，把需要提醒的条目标成已提醒并返回它们。
	// 今天已经发过或还没到点返回 (nil, false)。
	ClaimDigest(ctx context.Context, tx txrun.Tx, tz string, hour int, w FindingWindow) (items []DigestItem, day string, claimed bool, err error)
}

// AdvisorDeps 到期与闲置用例的依赖。
type AdvisorDeps struct {
	Advisor  AdvisorRepo
	Assets   CloudAssets
	Metrics  Metrics
	Perms    Permissions
	Depts    Depts
	Notifier biznotify.NotificationWriter
	Txs      txrun.Manager
	Log      *slog.Logger
}

// AdvisorUsecase 到期提醒与闲置资源识别。
//
// 数据流：后台每小时把 CMDB 里的云上资源过一遍（经 CloudAssets 端口，不读 cmdb 的表）→ detect 判出命中的类型 →
// 配上账单里的近期费用 → 写入 cost_finding；一轮扫完后本轮没再命中的标为已解决。列表、汇总、提醒都只读
// cost_finding，可见口径（启用的类型、到期窗口、闲置观察期）在查询时套用，所以改设置立即生效。
type AdvisorUsecase struct{ d AdvisorDeps }

// NewAdvisorUsecase new an AdvisorUsecase.
func NewAdvisorUsecase(d AdvisorDeps) (*AdvisorUsecase, error) {
	if err := deps.Require("cost advisor usecase", map[string]any{
		"Advisor": d.Advisor, "Assets": d.Assets, "Metrics": d.Metrics, "Perms": d.Perms, "Depts": d.Depts,
		"Notifier": d.Notifier, "Txs": d.Txs, "Log": d.Log,
	}); err != nil {
		return nil, err
	}
	return &AdvisorUsecase{d: d}, nil
}

// Scan 扫描一轮；返回本轮命中的条目数。
//
// 多实例：会话级建议锁保证同一时刻只有一个实例在扫，抢不到直接返回。中途失败不会误把条目标成已解决——
// 「标为已解决」只在完整扫完一轮之后做，按扫描序号比较。
func (uc *AdvisorUsecase) Scan(ctx context.Context) (int, error) {
	unlock, ok, err := uc.d.Advisor.TryLock(ctx)
	if err != nil || !ok {
		return 0, err
	}
	defer unlock()
	seq, now, err := uc.d.Advisor.BeginScan(ctx)
	if err != nil {
		return 0, err
	}
	util, keep, err := uc.utilization(ctx)
	if err != nil {
		return 0, err
	}
	found, after := 0, ""
	for {
		if err := ctx.Err(); err != nil {
			return found, err
		}
		assets, err := uc.d.Assets.List(ctx, after, advisorPage)
		if err != nil {
			return found, err
		}
		if len(assets) == 0 {
			break
		}
		after = assets[len(assets)-1].CIID
		rows, err := uc.findingsOf(ctx, assets, now, util)
		if err != nil {
			return found, err
		}
		if err := uc.d.Advisor.Upsert(ctx, seq, rows); err != nil {
			return found, err
		}
		found += len(rows)
	}
	resolved, err := uc.d.Advisor.FinishScan(ctx, seq, findingRetainDays, keep)
	if err != nil {
		return found, err
	}
	uc.d.Log.InfoContext(ctx, "cost advisor scan finished", "seq", seq, "findings", found, "resolved", resolved)
	return found, nil
}

// utilization 这一轮的主机利用率：设置里启用了低利用率并选了数据源时查一次指标。查询失败只记日志、这一轮不判断
// 低利用率，并让 FinishScan 保留已有的低利用率条目（否则监控抖一下就把它们全标成已解决）。
type utilization struct {
	values    map[string]float64
	threshold float64
}

func (uc *AdvisorUsecase) utilization(ctx context.Context) (*utilization, []int32, error) {
	setting, err := uc.d.Advisor.Setting(ctx)
	if err != nil {
		return nil, nil, err
	}
	if !setting.utilEnabled() {
		return nil, nil, nil
	}
	values, truncated, err := uc.d.Metrics.ByHost(ctx, setting.UtilDatasourceID, setting.utilExpr(), setting.UtilLabel)
	if err != nil {
		uc.d.Log.WarnContext(ctx, "cost advisor: utilization query failed; skipping low-utilization detection this round",
			"datasource", setting.UtilDatasourceID, "err", err)
		return nil, []int32{FindingLowUtilHost}, nil
	}
	if truncated {
		uc.d.Log.WarnContext(ctx, "cost advisor: utilization query returned too many series; some hosts are not evaluated",
			"datasource", setting.UtilDatasourceID, "hosts", len(values))
	}
	return &utilization{values: values, threshold: float64(setting.UtilCPUPercent)}, nil, nil
}

// findingsOf 一页资源里命中的条目，配好账单里的近期费用。
func (uc *AdvisorUsecase) findingsOf(ctx context.Context, assets []CloudAsset, now time.Time, util *utilization) ([]FindingInput, error) {
	var (
		rows []FindingInput
		ids  []string
	)
	for _, a := range assets {
		kinds := detect(a, now)
		var utilPercent *float64
		if util != nil {
			if v, ok := hostUtil(a, util.values); ok && v < util.threshold {
				kinds = append(kinds, FindingLowUtilHost)
				utilPercent = &v
			}
		}
		if len(kinds) == 0 {
			continue
		}
		ids = append(ids, a.CIID)
		for _, k := range kinds {
			id, err := idgen.NewID()
			if err != nil {
				return nil, err
			}
			a.Name, a.State = truncate(a.Name, 128), truncate(a.State, 64)
			a.Provider, a.Region, a.ExternalID = truncate(a.Provider, 32), truncate(a.Region, 64), truncate(a.ExternalID, 128)
			a.Env, a.Owner, a.ChargeType = truncate(a.Env, 32), truncate(a.Owner, 64), truncate(a.ChargeType, 16)
			row := FindingInput{ID: id, Kind: k, CloudAsset: a}
			if k == FindingLowUtilHost {
				row.UtilPercent = utilPercent
			}
			rows = append(rows, row)
		}
	}
	if len(rows) == 0 {
		return nil, nil
	}
	costs, err := uc.d.Advisor.CostByCI(ctx, BillingTimezone, findingCostDays, ids)
	if err != nil {
		return nil, err
	}
	for i := range rows {
		if c, ok := costs[rows[i].CIID]; ok {
			rows[i].ResourceRef, rows[i].MonthlyCost, rows[i].Currency = c.ResourceRef, c.Amount, c.Currency
		}
	}
	return rows, nil
}

// query 把请求与设置、数据范围合并成查询条件。
func (uc *AdvisorUsecase) query(ctx context.Context, userID string, kinds []int32) (FindingQuery, scope, *AdvisorSetting, error) {
	sc, err := resolveScope(ctx, uc.d.Perms, uc.d.Depts, userID)
	if err != nil {
		return FindingQuery{}, sc, nil, err
	}
	setting, err := uc.d.Advisor.Setting(ctx)
	if err != nil {
		return FindingQuery{}, sc, nil, err
	}
	q := FindingQuery{Window: setting.window(), Kinds: []int32{}, Status: FindingOpen, DeptKeys: sc.deptKeys()}
	for _, k := range kinds {
		if slices.Contains(setting.Kinds, k) {
			q.Kinds = append(q.Kinds, k)
		}
	}
	return q, sc, setting, nil
}

// List 查询一个类别下的条目。kind 只对闲置类有意义（0 = 不限）。
func (uc *AdvisorUsecase) List(ctx context.Context, userID string, category, kind, status int32, keyword, provider string, page, pageSize int64) ([]*Finding, int64, error) {
	kinds := []int32{FindingExpiring}
	if category == CategoryIdle {
		kinds = IdleFindingKinds
		if kind != 0 {
			if !slices.Contains(IdleFindingKinds, kind) {
				return nil, 0, Detail(ErrInvalidArgument, "kind is not an idle kind")
			}
			kinds = []int32{kind}
		}
	}
	q, _, _, err := uc.query(ctx, userID, kinds)
	if err != nil {
		return nil, 0, err
	}
	if status == FindingIgnored {
		q.Status = FindingIgnored
	}
	q.Keyword, q.Provider, q.ByExpiry = strings.TrimSpace(keyword), strings.TrimSpace(provider), category == CategoryExpiring
	list, total, err := uc.d.Advisor.List(ctx, q, page, pageSize)
	if err != nil {
		return nil, 0, err
	}
	var deptIDs []string
	for _, f := range list {
		if f.DeptID != "" {
			deptIDs = append(deptIDs, f.DeptID)
		}
	}
	names, err := uc.d.Depts.Names(ctx, deptIDs)
	if err != nil {
		return nil, 0, err
	}
	for _, f := range list {
		f.DeptName = names[f.DeptID]
	}
	return list, total, nil
}

// Summary 汇总数字。
func (uc *AdvisorUsecase) Summary(ctx context.Context, userID string) (*FindingSummary, error) {
	q, sc, setting, err := uc.query(ctx, userID, AllFindingKinds)
	if err != nil {
		return nil, err
	}
	sum, err := uc.d.Advisor.Summary(ctx, q, soonDays)
	if err != nil {
		return nil, err
	}
	sum.LastScanTime, sum.Restricted = setting.LastScanTime, !sc.all
	return sum, nil
}

// SetIgnored 忽略或取消忽略一条。条目须在调用者的数据范围内。
func (uc *AdvisorUsecase) SetIgnored(ctx context.Context, userID, id string, ignored bool, reason string) error {
	sc, err := resolveScope(ctx, uc.d.Perms, uc.d.Depts, userID)
	if err != nil {
		return err
	}
	f, err := uc.d.Advisor.Get(ctx, id)
	if err != nil {
		return err
	}
	if !sc.all && (f.DeptID == "" || !slices.Contains(sc.keys, f.DeptID)) {
		return ErrForbidden
	}
	reason = truncate(reason, 255)
	changed, err := uc.d.Advisor.SetIgnored(ctx, id, ignored, reason, userID)
	if err != nil || !changed {
		return err
	}
	action, detail := auditRestore, map[string]any{"kind": findingKindText(f.Kind)}
	if ignored {
		action, detail["reason"] = auditIgnore, reason
	}
	auditModule.RecordDetached(ctx, uc.d.Txs, auditEntry(auditObjectFinding, f.ID, f.CIName, action, detail))
	return nil
}

// Setting 当前设置。
func (uc *AdvisorUsecase) Setting(ctx context.Context) (*AdvisorSetting, error) {
	return uc.d.Advisor.Setting(ctx)
}

// UpdateSetting 修改设置（整体替换，乐观锁）。
func (uc *AdvisorUsecase) UpdateSetting(ctx context.Context, userID string, in *AdvisorSetting) (*AdvisorSetting, error) {
	if len(in.ExpireDays) == 0 || len(in.ExpireDays) > 5 {
		return nil, Detail(ErrInvalidArgument, "expire_days needs 1 to 5 values")
	}
	for _, d := range in.ExpireDays {
		if d < 1 || d > int32(scanExpireWindow/(24*time.Hour)) {
			return nil, Detail(ErrInvalidArgument, "expire_days must be between 1 and 90")
		}
	}
	if in.IdleDays < 0 || in.IdleDays > 90 {
		return nil, Detail(ErrInvalidArgument, "idle_days must be between 0 and 90")
	}
	for _, k := range in.Kinds {
		if !slices.Contains(AllFindingKinds, k) {
			return nil, Detail(ErrInvalidArgument, "unknown kind %d", k)
		}
	}
	if len(in.NotifyUserIDs) > 20 {
		return nil, Detail(ErrInvalidArgument, "at most 20 users to notify")
	}
	if err := validateUtil(in); err != nil {
		return nil, err
	}
	in.ExpireDays = slices.Compact(slices.Sorted(slices.Values(in.ExpireDays)))
	slices.Reverse(in.ExpireDays)
	in.Kinds = slices.Compact(slices.Sorted(slices.Values(in.Kinds)))
	in.NotifyUserIDs = slices.Compact(slices.Sorted(slices.Values(in.NotifyUserIDs)))
	before, err := uc.d.Advisor.Setting(ctx)
	if err != nil {
		return nil, err
	}
	if err := uc.d.Advisor.UpdateSetting(ctx, in, userID); err != nil {
		return nil, err
	}
	after, err := uc.d.Advisor.Setting(ctx)
	if err != nil {
		return nil, err
	}
	recordChange(ctx, uc.d.Txs, auditObjectAdvisorSetting, "setting", "到期与闲置设置", auditUpdate, settingSnapshot(before), settingSnapshot(after))
	return after, nil
}

func settingSnapshot(s *AdvisorSetting) map[string]any {
	return map[string]any{
		"expire_days": anySlice(s.ExpireDays), "idle_days": s.IdleDays, "kinds": anySlice(s.Kinds),
		"notify": s.Notify, "notify_user_ids": anySlice(s.NotifyUserIDs),
		"util_datasource_id": s.UtilDatasourceID, "util_cpu_percent": s.UtilCPUPercent, "util_days": s.UtilDays,
		"util_expr": s.UtilExpr, "util_label": s.UtilLabel,
	}
}

func anySlice[T any](in []T) []any {
	out := make([]any, len(in))
	for i, v := range in {
		out[i] = v
	}
	return out
}

// Notify 发今天的提醒（一天至多一封）；返回发出的通知数。
//
// 提醒的是「新越过一档」的条目：到期类每越过一档提前天数提醒一次（已过期再提醒一次），闲置类满观察期时提醒一次。
// 没有新条目就不发。多实例并发安全：认领今天的提醒、把条目标成已提醒、写通知事件在同一个事务里。
func (uc *AdvisorUsecase) Notify(ctx context.Context) (int, error) {
	setting, err := uc.d.Advisor.Setting(ctx)
	if err != nil || !setting.Notify || len(setting.Kinds) == 0 {
		return 0, err
	}
	sent := 0
	err = uc.d.Txs.WithinTx(ctx, func(tx txrun.Tx) error {
		sent = 0
		items, day, claimed, err := uc.d.Advisor.ClaimDigest(ctx, tx, BillingTimezone, digestHour, setting.window())
		if err != nil || !claimed {
			return err
		}
		if len(items) == 0 {
			// 没有新需要提醒的：回滚掉「今天已发」的认领，今天晚些时候有了新条目还能发。
			return errNoDigest
		}
		payload := buildDigest(day, items)
		var recipients []string
		if len(setting.NotifyUserIDs) > 0 {
			recipients = setting.NotifyUserIDs
		}
		if _, err := uc.d.Notifier.NotifyEvent(ctx, tx, biznotify.Notice{
			BizID: notifyBiz, Title: truncate(payload.Title, 255), Payload: payload, Recipients: recipients,
			GroupKey: "cost.advisor", DedupKey: "cost.advisor.digest." + day,
		}); err != nil {
			return err
		}
		sent = 1
		return nil
	})
	if err != nil && !stderrors.Is(err, errNoDigest) {
		return 0, err
	}
	if sent > 0 {
		uc.d.Log.InfoContext(ctx, "cost advisor digest sent")
	}
	return sent, nil
}

// buildDigest 把要提醒的条目写成一封提醒的内容：先到期（越近越靠前）、后闲置（费用越高越靠前），至多逐条列
// digestLines 个，其余只给数量。
func buildDigest(day string, items []DigestItem) events.CostAdvisorDigest {
	slices.SortStableFunc(items, func(a, b DigestItem) int {
		ae, be := a.Kind == FindingExpiring, b.Kind == FindingExpiring
		switch {
		case ae != be:
			if ae {
				return -1
			}
			return 1
		case ae:
			return int(a.DaysLeft) - int(b.DaysLeft)
		case a.Cost != b.Cost:
			if a.Cost > b.Cost {
				return -1
			}
			return 1
		}
		return strings.Compare(a.Name, b.Name)
	})
	p := events.CostAdvisorDigest{Day: day}
	var lines []string
	for _, it := range items {
		switch {
		case it.Kind != FindingExpiring:
			p.IdleCount++
		case it.DaysLeft < 0:
			p.ExpiredCount++
		default:
			p.ExpiringCount++
		}
		if len(lines) < digestLines {
			lines = append(lines, digestLine(it))
		}
	}
	if more := len(items) - len(lines); more > 0 {
		lines = append(lines, fmt.Sprintf("……另有 %d 个，请到成本管理的「到期与闲置」页查看", more))
	}
	p.Summary = strings.Join(lines, "\n")
	var parts []string
	if n := p.ExpiringCount + p.ExpiredCount; n > 0 {
		parts = append(parts, fmt.Sprintf("%d 个资源即将到期或已到期", n))
	}
	if p.IdleCount > 0 {
		parts = append(parts, fmt.Sprintf("%d 个资源闲置", p.IdleCount))
	}
	p.Title = "到期与闲置提醒：" + strings.Join(parts, "，")
	return p
}

// digestLine 提醒里的一行。
func digestLine(it DigestItem) string {
	where := strings.Join(slices.DeleteFunc([]string{it.Provider, it.Region, it.ExternalID}, func(s string) bool { return s == "" }), " ")
	head := fmt.Sprintf("[%s] %s", findingKindText(it.Kind), it.Name)
	if where != "" {
		head += "（" + where + "）"
	}
	if it.Kind == FindingExpiring {
		switch {
		case it.DaysLeft < 0:
			return fmt.Sprintf("%s 已于 %s 到期", head, it.ExpireDay)
		case it.DaysLeft == 0:
			return fmt.Sprintf("%s 今天到期（%s）", head, it.ExpireDay)
		}
		return fmt.Sprintf("%s 将于 %s 到期，还有 %d 天", head, it.ExpireDay, it.DaysLeft)
	}
	line := fmt.Sprintf("%s 已闲置 %d 天", head, it.IdleDays)
	if it.Kind == FindingLowUtilHost && it.UtilPercent != nil {
		line = fmt.Sprintf("%s CPU 平均使用率 %.1f%%，已持续 %d 天", head, *it.UtilPercent, it.IdleDays)
	}
	if it.HasCost {
		line += fmt.Sprintf("，近 %d 天费用 %s %s", findingCostDays, it.Cost.String(), it.Currency)
	}
	return line
}

// findingKindText 类型的中文名（提醒与变更记录里用）。
func findingKindText(kind int32) string {
	switch kind {
	case FindingExpiring:
		return "即将到期"
	case FindingUnattachedDisk:
		return "未挂载的云硬盘"
	case FindingUnboundEIP:
		return "未绑定的弹性公网 IP"
	case FindingStoppedHost:
		return "已停机的云主机"
	case FindingLowUtilHost:
		return "低利用率的云主机"
	}
	return "其它"
}
