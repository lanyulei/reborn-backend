package biz

import (
	"context"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"time"

	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
	"github.com/lanyulei/reborn/backend/kit/idgen"
	"github.com/lanyulei/reborn/backend/kit/paging"
)

// 发布单（P2）：一个环境 × 多个应用及各自版本 × 分批排序。一次汇总预览、一次审批（替代各应用的发布审批），按批执行
// （见 train_run.go），失败停下，可对已完成部分一键回滚。状态见 kit/cicdcontract Train*。

// 发布单的上限。
const (
	maxTrainItems    = 50
	maxTrainTitleLen = 128
	maxTrainDescLen  = 1024
)

// Train 发布单。
type Train struct {
	ID          string
	ProjectID   string
	ProjectName string
	EnvID       string
	EnvName     string
	EnvClass    string
	Title       string
	Description string
	Status      int32
	Error       string
	Actor       string
	ActorName   string
	TicketID    string
	// TicketNumber 审批工单号。
	TicketNumber string
	// CurrentBatch 正在执行 / 等待确认的批号（0 = 尚未开始）；BatchTotal 批数（用例填充）。
	CurrentBatch int32
	BatchTotal   int32
	// PauseBetween 每批完成后暂停等人确认。
	PauseBetween bool
	RequestID    string
	// Items 条目（详情填充）。
	Items      []*TrainItem
	CreateTime time.Time
	StartTime  *time.Time
	FinishTime *time.Time
	UpdateTime time.Time
}

// TrainItem 发布单条目：应用 × 版本 × 批号。Status 0 = 待执行，其余同发布状态。
type TrainItem struct {
	TrainID     string
	AppID       string
	AppName     string
	VersionID   string
	VersionName string
	Batch       int32
	Position    int32
	ReleaseID   string
	Status      int32
	Error       string
}

// TrainItemInput 条目入参。
type TrainItemInput struct {
	AppID     string
	VersionID string
	Batch     int32
}

// TrainInput 新建 / 编辑发布单的入参。
type TrainInput struct {
	EnvID        string
	Title        string
	Description  string
	PauseBetween bool
	Items        []TrainItemInput
	RequestID    string
}

// TrainFilter 发布单列表过滤。
type TrainFilter struct {
	ProjectID  string
	ProjectIDs []string
	EnvID      string
	Statuses   []int32
	Actor      string
}

// TrainItemPreview 一个条目的预览。
type TrainItemPreview struct {
	Item    *TrainItem
	Preview *ReleasePreview
	// Error 该条目无法预览 / 无法发布的原因。
	Error string
}

// TrainPreview 发布单预览汇总。
type TrainPreview struct {
	Items                []*TrainItemPreview
	ApprovalRequired     bool
	ApprovalTemplateName string
	Locked               bool
	LockHint             string
	BatchTotal           int32
}

// TrainRollbackResult 回滚一个条目的结果。
type TrainRollbackResult struct {
	AppID     string
	AppName   string
	ReleaseID string
	Error     string
}

// TrainRepo 发布单仓储。
type TrainRepo interface {
	List(ctx context.Context, filter TrainFilter, page, pageSize int64) ([]*Train, int64, error)
	// Get 不存在返回 ErrTrainNotFound（不含条目）。
	Get(ctx context.Context, id string) (*Train, error)
	// GetTx 事务内加锁读取。
	GetTx(ctx context.Context, tx Tx, id string) (*Train, error)
	Items(ctx context.Context, trainID string) ([]*TrainItem, error)
	ItemsTx(ctx context.Context, tx Tx, trainID string) ([]*TrainItem, error)
	// CreateTx 幂等：(actor, request_id) 已存在返回已有的 ID。
	CreateTx(ctx context.Context, tx Tx, t *Train, items []*TrainItem) (id string, created bool, err error)
	// UpdateTx 替换可编辑内容与全部条目（草稿）。
	UpdateTx(ctx context.Context, tx Tx, t *Train, items []*TrainItem) error
	// SetStatusTx 置状态（执行中写 start_time；终态写 finish_time）。
	SetStatusTx(ctx context.Context, tx Tx, id string, status int32, errMsg string) error
	SetTicketTx(ctx context.Context, tx Tx, id, ticketID, number string) error
	SetBatchTx(ctx context.Context, tx Tx, id string, batch int32) error
	// SetItemTx 记条目的发布与状态。
	SetItemTx(ctx context.Context, tx Tx, trainID, appID, releaseID string, status int32, errMsg string) error
	// ClaimRunningTx 行锁领取一条执行中的发布单（FOR UPDATE SKIP LOCKED）；没有返回 nil。
	ClaimRunningTx(ctx context.Context, tx Tx, exclude []string) (*Train, error)
	// PendingByTicketTx 工单对应的待审批发布单；没有返回 nil。
	PendingByTicketTx(ctx context.Context, tx Tx, ticketID string) (*Train, error)
}

// TrainDeps 发布单用例的依赖。
type TrainDeps struct {
	Txs       TxManager
	Repo      TrainRepo
	Releases  *ReleaseUsecase
	Apps      ApplicationRepo
	AppEnvs   AppEnvRepo
	Envs      EnvironmentRepo
	Projects  ProjectRepo
	Versions  VersionRepo
	Scopes    *ScopeUsecase
	Perms     Permissions
	Dir       Directory
	Settings  SettingRepo
	Approvals Approvals
	Notifier  Notifier
	Site      SiteURL
	Log       *slog.Logger
	Clock     Clock
}

// TrainUsecase 发布单：建单、预览、提交（审批）、批间放行、取消、回滚、查询，以及执行循环（Run）。
type TrainUsecase struct {
	d TrainDeps
}

// NewTrainUsecase new a TrainUsecase.
func NewTrainUsecase(d TrainDeps) *TrainUsecase {
	if d.Clock == nil {
		d.Clock = time.Now
	}
	if d.Log == nil {
		d.Log = slog.Default()
	}
	return &TrainUsecase{d: d}
}

// trainStatusText 发布单状态的中文。
func trainStatusText(s int32) string {
	switch s {
	case cc.TrainDraft:
		return "草稿"
	case cc.TrainPendingApproval:
		return "待审批"
	case cc.TrainRunning:
		return "执行中"
	case cc.TrainPaused:
		return "批间暂停"
	case cc.TrainSucceeded:
		return "成功"
	case cc.TrainFailed:
		return "失败"
	case cc.TrainCancelled:
		return "已取消"
	case cc.TrainRejected:
		return "审批未通过"
	}
	return fmt.Sprintf("状态 %d", s)
}

// featureEnabled 功能开关。
func (uc *TrainUsecase) featureEnabled(ctx context.Context) error {
	if uc.d.Settings == nil {
		return nil
	}
	s, err := uc.d.Settings.Get(ctx)
	if err != nil {
		return err
	}
	if !s.FeatureEnabled(cc.FeatureReleaseTrain) {
		return detail(ErrFeatureDisabled, "release trains are disabled by the platform")
	}
	return nil
}

// ---------------------------------------------------------------------------
// 查询
// ---------------------------------------------------------------------------

// List 分页查询（按数据范围）。
func (uc *TrainUsecase) List(ctx context.Context, userID string, filter TrainFilter, page, pageSize int64) ([]*Train, int64, error) {
	page, pageSize = paging.Normalize(page, pageSize)
	access, err := uc.d.Scopes.Resolve(ctx, userID)
	if err != nil {
		return nil, 0, err
	}
	ids, ok := VisibleProjectIDs(access, filter.ProjectID)
	if !ok || (ids != nil && len(ids) == 0) {
		return nil, 0, nil
	}
	filter.ProjectIDs = ids
	items, total, err := uc.d.Repo.List(ctx, filter, page, pageSize)
	if err != nil {
		return nil, 0, err
	}
	uc.Fill(ctx, items)
	return items, total, nil
}

// Get 详情（含条目；须项目查看档）。
func (uc *TrainUsecase) Get(ctx context.Context, userID, id string) (*Train, error) {
	t, err := uc.d.Repo.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	if _, err := uc.d.Scopes.Require(ctx, userID, t.ProjectID, cc.LevelView); err != nil {
		if errorsIs(err, ErrProjectNotFound) {
			return nil, ErrTrainNotFound
		}
		return nil, err
	}
	return uc.withItems(ctx, t)
}

// withItems 读条目并填名字。
func (uc *TrainUsecase) withItems(ctx context.Context, t *Train) (*Train, error) {
	items, err := uc.d.Repo.Items(ctx, t.ID)
	if err != nil {
		return nil, err
	}
	t.Items = items
	uc.Fill(ctx, []*Train{t})
	return t, nil
}

// Fill 填显示名与批数。
func (uc *TrainUsecase) Fill(ctx context.Context, items []*Train) {
	if len(items) == 0 {
		return
	}
	var users, envs, projects, apps, versions []string
	for _, t := range items {
		users = append(users, t.Actor)
		envs = append(envs, t.EnvID)
		projects = append(projects, t.ProjectID)
		for _, it := range t.Items {
			apps = append(apps, it.AppID)
			versions = append(versions, it.VersionID)
		}
	}
	userNames, _ := uc.d.Dir.UserNames(ctx, users)
	envNames, _ := uc.d.Envs.Names(ctx, envs)
	projectNames, _ := uc.d.Projects.Names(ctx, projects)
	appNames, versionNames := map[string]string{}, map[string]string{}
	if len(apps) > 0 {
		appNames, _ = uc.d.Apps.Names(ctx, apps)
		versionNames, _ = uc.d.Versions.Names(ctx, versions)
	}
	for _, t := range items {
		t.ActorName, t.EnvName, t.ProjectName = userNames[t.Actor], envNames[t.EnvID], projectNames[t.ProjectID]
		if t.EnvClass == "" {
			if env, err := uc.d.Envs.Get(ctx, t.EnvID); err == nil {
				t.EnvClass = env.Class
			}
		}
		for _, it := range t.Items {
			it.AppName, it.VersionName = appNames[it.AppID], versionNames[it.VersionID]
		}
		if len(t.Items) > 0 {
			t.BatchTotal = int32(len(batchNumbers(t.Items))) //nolint:gosec // ≤ maxTrainItems
		}
	}
}

// batchNumbers 条目涉及的批号，升序去重。
func batchNumbers(items []*TrainItem) []int32 {
	seen := map[int32]bool{}
	var out []int32
	for _, it := range items {
		if !seen[it.Batch] {
			seen[it.Batch] = true
			out = append(out, it.Batch)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

// nextBatch 大于 cur 的最小批号；没有返回 0。
func nextBatch(items []*TrainItem, cur int32) int32 {
	for _, b := range batchNumbers(items) {
		if b > cur {
			return b
		}
	}
	return 0
}

// ---------------------------------------------------------------------------
// 建单 / 编辑
// ---------------------------------------------------------------------------

// normalize 校验入参并解析条目：环境存在；应用属于同一项目且绑定了该环境；版本属于该应用；应用不重复；批号 ≥ 1。
func (uc *TrainUsecase) normalize(ctx context.Context, in *TrainInput) (*Environment, []*TrainItem, error) {
	in.Title, in.Description = strings.TrimSpace(in.Title), strings.TrimSpace(in.Description)
	switch {
	case in.Title == "" || len([]rune(in.Title)) > maxTrainTitleLen:
		return nil, nil, detail(ErrTrainInvalid, "title must be 1-%d characters", maxTrainTitleLen)
	case len([]rune(in.Description)) > maxTrainDescLen:
		return nil, nil, detail(ErrTrainInvalid, "description is too long")
	case len(in.Items) == 0:
		return nil, nil, detail(ErrTrainInvalid, "at least one application is required")
	case len(in.Items) > maxTrainItems:
		return nil, nil, detail(ErrTrainInvalid, "at most %d applications", maxTrainItems)
	case !idgen.IsUUID(in.EnvID):
		return nil, nil, detail(ErrTrainInvalid, "environment is required")
	}
	env, err := uc.d.Envs.Get(ctx, in.EnvID)
	if err != nil {
		return nil, nil, err
	}
	seen := map[string]bool{}
	items := make([]*TrainItem, 0, len(in.Items))
	for i, it := range in.Items {
		if !idgen.IsUUID(it.AppID) || !idgen.IsUUID(it.VersionID) {
			return nil, nil, detail(ErrTrainInvalid, "item %d: app and version are required", i+1)
		}
		if seen[it.AppID] {
			return nil, nil, detail(ErrTrainInvalid, "item %d: the application appears more than once", i+1)
		}
		seen[it.AppID] = true
		app, err := uc.d.Apps.Get(ctx, it.AppID)
		if err != nil {
			return nil, nil, err
		}
		if app.ProjectID != env.ProjectID {
			return nil, nil, detail(ErrTrainInvalid, "application %s belongs to another project", app.Name)
		}
		binding, err := uc.d.AppEnvs.Get(ctx, app.ID, env.ID)
		if err != nil {
			return nil, nil, err
		}
		if binding == nil {
			return nil, nil, detail(ErrTrainInvalid, "application %s is not bound to environment %s", app.Name, env.Name)
		}
		v, err := uc.d.Versions.Get(ctx, it.VersionID)
		if err != nil {
			return nil, nil, err
		}
		if v.AppID != app.ID {
			return nil, nil, detail(ErrTrainInvalid, "version %s does not belong to application %s", v.Name, app.Name)
		}
		batch := it.Batch
		if batch <= 0 {
			batch = 1
		}
		if batch > maxTrainItems {
			return nil, nil, detail(ErrTrainInvalid, "item %d: batch must be 1-%d", i+1, maxTrainItems)
		}
		items = append(items, &TrainItem{AppID: app.ID, AppName: app.Name, VersionID: v.ID, VersionName: v.Name, Batch: batch, Position: int32(i)})
	}
	sort.SliceStable(items, func(i, j int) bool { return items[i].Batch < items[j].Batch })
	return env, items, nil
}

// requireActorOrLevel 发起人本人，或具备发布到该环境档位的人。
func (uc *TrainUsecase) requireActorOrLevel(ctx context.Context, userID string, t *Train) (*Environment, error) {
	env, err := uc.d.Envs.Get(ctx, t.EnvID)
	if err != nil {
		return nil, err
	}
	if t.Actor != userID {
		if err := uc.d.Releases.requireLevel(ctx, userID, env); err != nil {
			return nil, err
		}
	} else if _, err := uc.d.Scopes.Require(ctx, userID, t.ProjectID, cc.LevelView); err != nil {
		return nil, err
	}
	return env, nil
}

// Create 新建发布单（草稿）。发起人须具备发布到该环境的档位与发起发布的接口权限。
func (uc *TrainUsecase) Create(ctx context.Context, userID string, in TrainInput) (*Train, error) {
	if err := uc.featureEnabled(ctx); err != nil {
		return nil, err
	}
	env, items, err := uc.normalize(ctx, &in)
	if err != nil {
		return nil, err
	}
	if err := uc.d.Releases.requireLevel(ctx, userID, env); err != nil {
		return nil, err
	}
	ok, err := uc.d.Perms.CanRelease(ctx, userID)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, detail(ErrForbidden, "no permission to create releases")
	}
	id, err := idgen.NewID()
	if err != nil {
		return nil, err
	}
	t := &Train{
		ID: id, ProjectID: env.ProjectID, EnvID: env.ID, Title: in.Title, Description: in.Description, Status: cc.TrainDraft, Actor: userID,
		PauseBetween: in.PauseBetween, RequestID: strings.TrimSpace(in.RequestID),
	}
	if err := uc.d.Txs.WithinTx(ctx, func(tx Tx) error {
		tid, _, err := uc.d.Repo.CreateTx(ctx, tx, t, items)
		t.ID = tid
		return err
	}); err != nil {
		return nil, err
	}
	created, err := uc.d.Repo.Get(ctx, t.ID)
	if err != nil {
		return nil, err
	}
	return uc.withItems(ctx, created)
}

// Update 编辑草稿（整体替换条目）。
func (uc *TrainUsecase) Update(ctx context.Context, userID, id string, in TrainInput) (*Train, error) {
	cur, err := uc.d.Repo.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	if _, err := uc.requireActorOrLevel(ctx, userID, cur); err != nil {
		return nil, err
	}
	if cur.Status != cc.TrainDraft {
		return nil, detail(ErrTrainState, "only a draft release train can be edited")
	}
	env, items, err := uc.normalize(ctx, &in)
	if err != nil {
		return nil, err
	}
	if env.ProjectID != cur.ProjectID {
		return nil, detail(ErrTrainInvalid, "environment belongs to another project")
	}
	if err := uc.d.Releases.requireLevel(ctx, userID, env); err != nil {
		return nil, err
	}
	t := &Train{ID: id, ProjectID: cur.ProjectID, EnvID: env.ID, Title: in.Title, Description: in.Description, PauseBetween: in.PauseBetween}
	if err := uc.d.Txs.WithinTx(ctx, func(tx Tx) error {
		locked, err := uc.d.Repo.GetTx(ctx, tx, id)
		if err != nil {
			return err
		}
		if locked.Status != cc.TrainDraft {
			return detail(ErrTrainState, "only a draft release train can be edited")
		}
		return uc.d.Repo.UpdateTx(ctx, tx, t, items)
	}); err != nil {
		return nil, err
	}
	updated, err := uc.d.Repo.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	return uc.withItems(ctx, updated)
}

// Preview 汇总各条目的发布预览（复用 ReleaseUsecase.Preview；条目级审批被发布单审批替代）。
func (uc *TrainUsecase) Preview(ctx context.Context, userID, id string) (*TrainPreview, error) {
	t, err := uc.Get(ctx, userID, id)
	if err != nil {
		return nil, err
	}
	env, err := uc.d.Envs.Get(ctx, t.EnvID)
	if err != nil {
		return nil, err
	}
	out := &TrainPreview{ApprovalRequired: env.ApprovalRequired, Locked: env.Locked(), BatchTotal: t.BatchTotal}
	if env.ApprovalRequired {
		out.ApprovalTemplateName = "（未配置）"
		if uc.d.Approvals != nil && env.ApprovalTemplateID != "" {
			if name, err := uc.d.Approvals.CheckTemplate(ctx, env.ApprovalTemplateID); err == nil {
				out.ApprovalTemplateName = name
			}
		}
	}
	if out.Locked {
		names, _ := uc.d.Dir.UserNames(ctx, []string{env.LockUser})
		out.LockHint = fmt.Sprintf("环境已被 %s 锁定：%s", names[env.LockUser], env.LockReason)
	}
	for _, it := range t.Items {
		ip := &TrainItemPreview{Item: it}
		p, err := uc.d.Releases.Preview(ctx, ReleaseRequest{
			AppID: it.AppID, EnvID: t.EnvID, VersionID: it.VersionID, Kind: cc.ReleaseDeploy, Trigger: cc.TriggerManual, Actor: userID, TrainID: t.ID,
		})
		if err != nil {
			ip.Error = Message(err)
		} else {
			ip.Preview = p
		}
		out.Items = append(out.Items, ip)
	}
	return out, nil
}

// ---------------------------------------------------------------------------
// 提交 / 放行 / 取消 / 回滚
// ---------------------------------------------------------------------------

// Submit 提交草稿：环境需审批 → 一张工单（通过后由 TrainSyncer 置为执行中）；否则直接开跑。
func (uc *TrainUsecase) Submit(ctx context.Context, userID, id string) (*Train, error) {
	if err := uc.featureEnabled(ctx); err != nil {
		return nil, err
	}
	t, err := uc.d.Repo.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	env, err := uc.requireActorOrLevel(ctx, userID, t)
	if err != nil {
		return nil, err
	}
	if t.Status != cc.TrainDraft {
		return nil, detail(ErrTrainState, "only a draft release train can be submitted")
	}
	if env.Locked() {
		names, _ := uc.d.Dir.UserNames(ctx, []string{env.LockUser})
		return nil, detail(ErrEnvLocked, "environment %s is locked by %s: %s", env.Name, names[env.LockUser], env.LockReason)
	}
	items, err := uc.d.Repo.Items(ctx, id)
	if err != nil {
		return nil, err
	}
	if len(items) == 0 {
		return nil, detail(ErrTrainInvalid, "the release train has no applications")
	}
	t.Items = items
	uc.Fill(ctx, []*Train{t})
	if !env.ApprovalRequired {
		if err := uc.d.Txs.WithinTx(ctx, func(tx Tx) error { return uc.transition(ctx, tx, id, cc.TrainDraft, cc.TrainRunning, "") }); err != nil {
			return nil, err
		}
		return uc.Get(ctx, userID, id)
	}
	if uc.d.Approvals == nil || env.ApprovalTemplateID == "" {
		return nil, ErrApprovalUnavailable
	}
	if _, err := uc.d.Approvals.CheckTemplate(ctx, env.ApprovalTemplateID); err != nil {
		return nil, detail(ErrApprovalUnavailable, "approval template: %s", Message(err))
	}
	if err := uc.d.Txs.WithinTx(ctx, func(tx Tx) error { return uc.transition(ctx, tx, id, cc.TrainDraft, cc.TrainPendingApproval, "") }); err != nil {
		return nil, err
	}
	if err := uc.openApproval(ctx, t, env); err != nil {
		return nil, err
	}
	return uc.Get(ctx, userID, id)
}

// transition 加锁校验当前状态后置新状态。
func (uc *TrainUsecase) transition(ctx context.Context, tx Tx, id string, from, to int32, errMsg string) error {
	cur, err := uc.d.Repo.GetTx(ctx, tx, id)
	if err != nil {
		return err
	}
	if cur.Status != from {
		return detail(ErrTrainState, "the release train is %s", trainStatusText(cur.Status))
	}
	return uc.d.Repo.SetStatusTx(ctx, tx, id, to, errMsg)
}

// openApproval 建审批工单（以发起人名义）并记到发布单上；流程发起即结束时直接落结果。失败回到草稿并记原因。
func (uc *TrainUsecase) openApproval(ctx context.Context, t *Train, env *Environment) error {
	site := strings.TrimRight(string(uc.d.Site), "/")
	title := fmt.Sprintf("发布单审批：%s → %s（%d 个应用）", t.Title, env.Name, len(t.Items))
	var apps, versions, lines []string
	for _, it := range t.Items {
		apps = append(apps, it.AppName)
		versions = append(versions, it.VersionName)
		lines = append(lines, fmt.Sprintf("第 %d 批：%s → %s", it.Batch, it.AppName, it.VersionName))
	}
	id, number, finished, granted, err := uc.d.Approvals.Create(ctx, ApprovalTicket{
		TemplateID: env.ApprovalTemplateID, Creator: t.Actor, Title: truncateRunes(title, 200), RequestID: t.ID,
		Fields: map[string]string{
			TicketFieldSummary: title, TicketFieldApp: truncateRunes(strings.Join(apps, "，"), 1024), TicketFieldEnv: env.Name,
			TicketFieldVersion: truncateRunes(strings.Join(versions, "，"), 1024),
			TicketFieldDetail:  truncateRunes(firstNonEmpty(t.Description+"\n", "")+strings.Join(lines, "\n"), 4096),
			TicketFieldLink:    site + "/cicd/release-train/" + t.ID,
		},
	})
	if err != nil {
		_ = uc.d.Txs.WithinTx(ctx, func(tx Tx) error {
			return uc.d.Repo.SetStatusTx(ctx, tx, t.ID, cc.TrainDraft, "审批工单创建失败："+Message(err))
		})
		return detail(ErrApprovalUnavailable, "the approval ticket could not be created: %s", Message(err))
	}
	return uc.d.Txs.WithinTx(ctx, func(tx Tx) error {
		if err := uc.d.Repo.SetTicketTx(ctx, tx, t.ID, id, number); err != nil {
			return err
		}
		t.TicketNumber = number
		if !finished {
			return uc.notifyTrain(ctx, tx, t, cc.TrainPendingApproval, "")
		}
		// 建工单期间发布单可能已被取消（Cancel 对无工单的待审批直接置已取消）：只在仍是待审批时落结果。
		cur, err := uc.d.Repo.GetTx(ctx, tx, t.ID)
		if err != nil {
			return err
		}
		if cur.Status != cc.TrainPendingApproval {
			return nil
		}
		if !granted {
			if err := uc.d.Repo.SetStatusTx(ctx, tx, t.ID, cc.TrainRejected, msgUnreviewed); err != nil {
				return err
			}
			return uc.notifyTrain(ctx, tx, t, cc.TrainRejected, msgUnreviewed)
		}
		return uc.d.Repo.SetStatusTx(ctx, tx, t.ID, cc.TrainRunning, "")
	})
}

// Resume 批间暂停 → 继续下一批。
func (uc *TrainUsecase) Resume(ctx context.Context, userID, id string) (*Train, error) {
	t, err := uc.d.Repo.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	if _, err := uc.requireActorOrLevel(ctx, userID, t); err != nil {
		return nil, err
	}
	if err := uc.d.Txs.WithinTx(ctx, func(tx Tx) error {
		cur, err := uc.d.Repo.GetTx(ctx, tx, id)
		if err != nil {
			return err
		}
		if cur.Status != cc.TrainPaused {
			return detail(ErrTrainState, "the release train is not paused")
		}
		items, err := uc.d.Repo.ItemsTx(ctx, tx, id)
		if err != nil {
			return err
		}
		next := nextBatch(items, cur.CurrentBatch)
		if next == 0 {
			return uc.d.Repo.SetStatusTx(ctx, tx, id, cc.TrainSucceeded, "")
		}
		if err := uc.d.Repo.SetBatchTx(ctx, tx, id, next); err != nil {
			return err
		}
		return uc.d.Repo.SetStatusTx(ctx, tx, id, cc.TrainRunning, "")
	}); err != nil {
		return nil, err
	}
	return uc.Get(ctx, userID, id)
}

// Cancel 取消：待审批的撤回工单（监听器落状态）；其余未结束的直接置为已取消，并尽力取消进行中的发布。
func (uc *TrainUsecase) Cancel(ctx context.Context, userID, id string) (*Train, error) {
	t, err := uc.d.Repo.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	if _, err := uc.requireActorOrLevel(ctx, userID, t); err != nil {
		return nil, err
	}
	if !cc.TrainActive(t.Status) {
		return nil, detail(ErrTrainState, "the release train has already finished")
	}
	if t.Status == cc.TrainPendingApproval && t.TicketID != "" && uc.d.Approvals != nil {
		if err := uc.d.Approvals.Cancel(ctx, t.TicketID, userID); err != nil {
			return nil, err
		}
		return uc.Get(ctx, userID, id)
	}
	items, err := uc.d.Repo.Items(ctx, id)
	if err != nil {
		return nil, err
	}
	// 通知要用的展示名在事务之前读好：Fill 走连接池，放在事务里会在持有事务连接时再取一条。
	t.Items = items
	uc.Fill(ctx, []*Train{t})
	if err := uc.d.Txs.WithinTx(ctx, func(tx Tx) error {
		cur, err := uc.d.Repo.GetTx(ctx, tx, id)
		if err != nil {
			return err
		}
		if !cc.TrainActive(cur.Status) {
			return detail(ErrTrainState, "the release train has already finished")
		}
		if err := uc.d.Repo.SetStatusTx(ctx, tx, id, cc.TrainCancelled, "已取消"); err != nil {
			return err
		}
		return uc.notifyTrain(ctx, tx, t, cc.TrainCancelled, "已取消")
	}); err != nil {
		return nil, err
	}
	for _, it := range items {
		if it.ReleaseID == "" || !cc.ReleaseActive(it.Status) {
			continue
		}
		if err := uc.d.Releases.Cancel(ctx, userID, it.ReleaseID); err != nil && !errorsIs(err, ErrReleaseFinished) {
			uc.d.Log.WarnContext(ctx, "cicd: cancel train release failed", "train_id", id, "release_id", it.ReleaseID, "error", err)
		}
	}
	return uc.Get(ctx, userID, id)
}

// Rollback 对已结束（成功 / 失败）发布单里发布成功的条目，按批号倒序逐个创建回滚发布（回滚到该发布之前的发布），
// 以操作人身份、走各自的发布流程（含环境审批）。逐条尽力而为，结果逐条返回。
func (uc *TrainUsecase) Rollback(ctx context.Context, userID, id string) ([]*TrainRollbackResult, error) {
	t, err := uc.d.Repo.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	if _, err := uc.requireActorOrLevel(ctx, userID, t); err != nil {
		return nil, err
	}
	if t.Status != cc.TrainSucceeded && t.Status != cc.TrainFailed {
		return nil, detail(ErrTrainState, "only a finished (succeeded / failed) release train can be rolled back")
	}
	items, err := uc.d.Repo.Items(ctx, id)
	if err != nil {
		return nil, err
	}
	t.Items = items
	uc.Fill(ctx, []*Train{t})
	sort.SliceStable(items, func(i, j int) bool {
		if items[i].Batch != items[j].Batch {
			return items[i].Batch > items[j].Batch
		}
		return items[i].Position > items[j].Position
	})
	var out []*TrainRollbackResult
	for _, it := range items {
		if it.ReleaseID == "" || it.Status != cc.ReleaseSucceeded {
			continue
		}
		res := &TrainRollbackResult{AppID: it.AppID, AppName: it.AppName}
		rel, err := uc.d.Releases.GetByID(ctx, it.ReleaseID)
		switch {
		case err != nil:
			res.Error = Message(err)
		case rel.PreviousReleaseID == "":
			res.Error = "该应用在此之前没有成功发布过，无法回滚"
		default:
			rb, err := uc.d.Releases.Create(ctx, ReleaseRequest{
				AppID: it.AppID, EnvID: t.EnvID, Kind: cc.ReleaseRollback, ReleaseID: rel.PreviousReleaseID, Trigger: cc.TriggerManual, Actor: userID,
				RequestID: requestID("rollback", t.ID, it.AppID),
			})
			if err != nil {
				res.Error = Message(err)
			} else {
				res.ReleaseID = rb.ID
			}
		}
		out = append(out, res)
	}
	return out, nil
}

// ---------------------------------------------------------------------------
// 审批结果（流程引擎的监听器）
// ---------------------------------------------------------------------------

// TrainSyncer 工单流程结束时把结果落到发布单上。独立于 TrainUsecase（后者经 Approvals 依赖工单 / 流程用例，合在一起成环）。
type TrainSyncer struct {
	repo TrainRepo
}

// NewTrainSyncer new a TrainSyncer.
func NewTrainSyncer(repo TrainRepo) *TrainSyncer { return &TrainSyncer{repo: repo} }

// Resolve 在流程引擎的事务内落审批结果：通过且有人审批过 → 执行中；否则 → 审批未通过 / 已取消。
func (s *TrainSyncer) Resolve(ctx context.Context, tx Tx, ticketID string, ticketStatus int32, granted bool) error {
	t, err := s.repo.PendingByTicketTx(ctx, tx, ticketID)
	if err != nil || t == nil {
		return err
	}
	switch ticketStatus {
	case TicketApproved:
		if !granted {
			return s.repo.SetStatusTx(ctx, tx, t.ID, cc.TrainRejected, msgUnreviewed)
		}
		return s.repo.SetStatusTx(ctx, tx, t.ID, cc.TrainRunning, "")
	case TicketCancelled:
		return s.repo.SetStatusTx(ctx, tx, t.ID, cc.TrainCancelled, "审批已撤回")
	case TicketRejected:
		return s.repo.SetStatusTx(ctx, tx, t.ID, cc.TrainRejected, "审批被驳回")
	case TicketTerminated:
		return s.repo.SetStatusTx(ctx, tx, t.ID, cc.TrainRejected, "审批流程被终止")
	default:
		return fmt.Errorf("resolve cicd release train %s: ticket %s has no terminal status (%d)", t.ID, ticketID, ticketStatus)
	}
}

// CheckApprover 发起人不能审批自己的发布单；系统的超时自动同意也不算数。
func (s *TrainSyncer) CheckApprover(ctx context.Context, tx Tx, ticketID, userID string) error {
	t, err := s.repo.PendingByTicketTx(ctx, tx, ticketID)
	if err != nil || t == nil {
		return err
	}
	if userID == "" || userID == t.Actor {
		return detail(ErrForbidden, "a release train must be approved by someone other than its requester")
	}
	return nil
}
