package biz

import (
	"context"
	"fmt"
	"strings"
	"time"

	notifyevents "github.com/lanyulei/reborn/backend/core/internal/biz/notify/events"
	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
	"github.com/lanyulei/reborn/backend/kit/idgen"
	"github.com/lanyulei/reborn/backend/kit/paging"
)

// ---------------------------------------------------------------------------
// 派生仓库合并请求的放行（§5.3）：webhook 收到来自派生仓库的 MR 时不触发，记一条待放行并通知应用负责人；
// 有权限的人放行后按原始投递载荷再触发一次（以放行人为运行身份）。派生运行的 Event.MR 非空，引擎的 protectedRun
// 据此不注入受保护凭据（cicd/internal/biz/dispatch.go），core 侧无需额外处理。
// ---------------------------------------------------------------------------

// 放行记录状态（cicd_fork_request.status）。
const (
	ForkPending  int32 = 1
	ForkApproved int32 = 2
	ForkRejected int32 = 3
)

// ForkRequest 派生仓库合并请求的放行记录。
type ForkRequest struct {
	ID            string
	ProjectID     string
	ProjectName   string
	AppID         string
	AppName       string
	DeliveryID    string
	MRIID         int64
	MRTitle       string
	SourceBranch  string
	TargetBranch  string
	Author        string
	SHA           string
	URL           string
	Status        int32
	DecidedBy     string
	DecidedByName string
	DecidedTime   *time.Time
	RunIDs        []string
	CreateTime    time.Time
}

// ForkFilter 放行记录列表过滤。
type ForkFilter struct {
	ProjectID  string
	ProjectIDs []string
	AppID      string
	Status     *int32
}

// ForkRepo 放行记录。
type ForkRepo interface {
	// CreateTx 幂等：(app_id, mr_iid, sha) 已存在返回 created=false 并回填已有记录的 ID 与状态。
	CreateTx(ctx context.Context, tx Tx, r *ForkRequest) (created bool, err error)
	List(ctx context.Context, filter ForkFilter, page, pageSize int64) ([]*ForkRequest, int64, error)
	// Get 不存在返回 ErrForkNotFound。
	Get(ctx context.Context, id string) (*ForkRequest, error)
	// Decide 待放行 → 已放行 / 已拒绝（CAS）；已决定返回 ErrForkDecided。
	Decide(ctx context.Context, id string, status int32, actor string, runIDs []string) error
	// Pending 待放行的记录（工作台；projectIDs 为 nil 不限）。
	Pending(ctx context.Context, projectIDs []string, limit int) ([]*ForkRequest, error)
}

// ForkDeps 放行用例的依赖。
type ForkDeps struct {
	Repo       ForkRepo
	Deliveries DeliveryRepo
	Apps       ApplicationRepo
	Projects   ProjectRepo
	Scopes     *ScopeUsecase
	Dir        Directory
	Trigger    *TriggerUsecase
}

// ForkUsecase 放行记录的查询与决定。
type ForkUsecase struct {
	d ForkDeps
}

// NewForkUsecase new a ForkUsecase.
func NewForkUsecase(d ForkDeps) *ForkUsecase { return &ForkUsecase{d: d} }

// List 分页查询（按数据范围）。
func (uc *ForkUsecase) List(ctx context.Context, userID string, filter ForkFilter, page, pageSize int64) ([]*ForkRequest, int64, error) {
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
	uc.fill(ctx, items)
	return items, total, nil
}

// Get 单条（须项目查看档）。
func (uc *ForkUsecase) Get(ctx context.Context, userID, id string) (*ForkRequest, error) {
	r, err := uc.d.Repo.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	if _, err := uc.d.Scopes.Require(ctx, userID, r.ProjectID, cc.LevelView); err != nil {
		if errorsIs(err, ErrProjectNotFound) {
			return nil, ErrForkNotFound
		}
		return nil, err
	}
	uc.fill(ctx, []*ForkRequest{r})
	return r, nil
}

// fill 填显示名。
func (uc *ForkUsecase) fill(ctx context.Context, items []*ForkRequest) {
	if len(items) == 0 {
		return
	}
	var projects, apps, users []string
	for _, r := range items {
		projects = append(projects, r.ProjectID)
		apps = append(apps, r.AppID)
		if r.DecidedBy != "" {
			users = append(users, r.DecidedBy)
		}
	}
	projectNames, _ := uc.d.Projects.Names(ctx, projects)
	appNames, _ := uc.d.Apps.Names(ctx, apps)
	userNames, _ := uc.d.Dir.UserNames(ctx, users)
	for _, r := range items {
		r.ProjectName, r.AppName, r.DecidedByName = projectNames[r.ProjectID], appNames[r.AppID], userNames[r.DecidedBy]
	}
}

// Decide 放行 / 拒绝：须项目开发档。放行 = 按原始投递载荷对该应用再触发一次（允许派生、以放行人为运行身份），
// 投递幂等键带放行记录 ID，重复放行不会重复触发。
func (uc *ForkUsecase) Decide(ctx context.Context, userID, id string, approve bool) (*ForkRequest, error) {
	r, err := uc.d.Repo.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	if _, err := uc.d.Scopes.Require(ctx, userID, r.ProjectID, cc.LevelDevelop); err != nil {
		if errorsIs(err, ErrProjectNotFound) {
			return nil, ErrForkNotFound
		}
		return nil, err
	}
	if r.Status != ForkPending {
		return nil, ErrForkDecided
	}
	if !approve {
		if err := uc.d.Repo.Decide(ctx, id, ForkRejected, userID, nil); err != nil {
			return nil, err
		}
		return uc.Get(ctx, userID, id)
	}
	d, err := uc.d.Deliveries.Get(ctx, r.DeliveryID)
	if err != nil {
		return nil, err
	}
	runIDs, err := uc.d.Trigger.ReplayFork(ctx, d, r, userID)
	if err != nil {
		return nil, err
	}
	if err := uc.d.Repo.Decide(ctx, id, ForkApproved, userID, runIDs); err != nil {
		return nil, err
	}
	return uc.Get(ctx, userID, id)
}

// ---------------------------------------------------------------------------
// TriggerUsecase 侧：登记待放行、放行重放
// ---------------------------------------------------------------------------

// fireOptions fireApp 的附加选项。
type fireOptions struct {
	// AllowFork 允许派生仓库的合并请求触发（放行重放）。
	AllowFork bool
	// DeliveryID 本次投递记录 ID（登记待放行时引用）。
	DeliveryID string
	// OnlyAppID 非空时只处理这个应用（放行重放）。
	OnlyAppID string
	// Actor 非空时覆盖运行身份（放行人），否则为应用负责人。
	Actor string
	// RecoverSince 非零 = 恢复一条处理被打断的投递（其登记时间）：建运行前先查这次投递是否已经建过，建过的不再建。
	RecoverSince time.Time
}

// holdFork 把派生仓库的合并请求登记为待放行并通知应用负责人（幂等：同 app + MR + 提交只记一条、只通知一次）。
// 返回写进投递原因的说明。
func (uc *TriggerUsecase) holdFork(ctx context.Context, app *Application, parsed *parsedWebhook, deliveryID string) string {
	mr := parsed.Event.MR
	if uc.d.Forks == nil || mr == nil || deliveryID == "" {
		return app.Name + ": 来自派生仓库的合并请求缺省不触发"
	}
	id, err := idgen.NewID()
	if err != nil {
		return app.Name + ": " + err.Error()
	}
	req := &ForkRequest{
		ID: id, ProjectID: app.ProjectID, AppID: app.ID, DeliveryID: deliveryID, MRIID: mr.IID, MRTitle: truncateRunes(mr.Title, 255),
		SourceBranch: truncateRunes(mr.SourceBranch, 255), TargetBranch: truncateRunes(mr.TargetBranch, 255), Author: truncateRunes(parsed.Event.Author, 255),
		SHA: parsed.Event.SHA, URL: truncateRunes(mr.URL, 512), Status: ForkPending,
	}
	err = uc.d.Txs.WithinTx(ctx, func(tx Tx) error {
		created, err := uc.d.Forks.CreateTx(ctx, tx, req)
		if err != nil || !created || uc.d.Notifier == nil || app.Owner == "" {
			return err
		}
		title := fmt.Sprintf("派生合并请求待放行：%s !%d", app.Name, mr.IID)
		return uc.d.Notifier.NotifyTx(ctx, tx, Notice{
			Severity: 1, Title: truncateBytes(truncateRunes(title, 80), noticeTitleMaxBytes),
			Payload: notifyevents.CicdForkPending{
				RequestID: req.ID, AppName: app.Name, MRIID: mr.IID, MRTitle: mr.Title, Author: parsed.Event.Author,
				SourceBranch: mr.SourceBranch, TargetBranch: mr.TargetBranch, URL: strings.TrimRight(string(uc.d.PipelineUC.d.Site), "/") + "/cicd/fork-request/" + req.ID,
			},
			DedupKey: "cicd:fork:" + strings.ReplaceAll(req.ID, "-", ""), Recipients: []string{app.Owner},
		})
	})
	if err != nil {
		uc.d.Log.WarnContext(ctx, "cicd: record fork request failed", "app", app.Name, "mr", mr.IID, "error", err)
		return app.Name + ": 登记待放行失败：" + Message(err)
	}
	// 同一提交已有记录时按它的实际状态说明：已拒绝的不会再登记、已放行的不再重复触发。
	switch req.Status {
	case ForkRejected:
		return app.Name + ": 派生仓库合并请求已被拒绝，同一提交不再触发"
	case ForkApproved:
		return app.Name + ": 派生仓库合并请求已放行过，同一提交不再重复触发"
	}
	return app.Name + ": 派生仓库合并请求待放行"
}

// hasMRTrigger 应用是否有会被合并请求触发的流水线（平台定义看编译结果；仓库定义要读文件，视为有）。
func hasMRTrigger(pipelines []*Pipeline) bool {
	for _, p := range pipelines {
		if p.IsRelease || !p.Enabled {
			continue
		}
		if p.Source == cc.SourceRepo || (p.Spec != nil && p.Spec.Triggers.MergeRequest != nil) {
			return true
		}
	}
	return false
}

// replayHeaders 重放时按投递事件补回路由用的事件头（各平台的解析器据此分流）。
func replayHeaders(event string) WebhookHeaders {
	var h WebhookHeaders
	switch event {
	case "push":
		h.GithubEvent, h.GiteaEvent, h.GiteeEvent = "push", "push", giteeEventPush
	case "tag":
		h.GithubEvent, h.GiteaEvent, h.GiteeEvent = "push", "push", giteeEventTag
	case "merge_request":
		h.GithubEvent, h.GiteaEvent, h.GiteeEvent = "pull_request", "pull_request", giteeEventMR
	}
	return h
}

// ReplayFork 放行重放：按原始载荷只对该应用触发一次，允许派生、以放行人为运行身份。返回产生的运行；
// 处理失败（非「没有匹配」）返回错误。
func (uc *TriggerUsecase) ReplayFork(ctx context.Context, d *WebhookDelivery, req *ForkRequest, actor string) ([]string, error) {
	if len(d.Payload) == 0 {
		return nil, detail(ErrWebhookInvalid, "the original payload is no longer available")
	}
	src, err := uc.d.Integration.GetSCM(ctx, d.SourceID)
	if err != nil {
		return nil, err
	}
	if !src.Enabled {
		return nil, detail(ErrWebhookInvalid, "the scm source is disabled")
	}
	parsed, err := parse(src.Kind, replayHeaders(d.Event), d.Payload)
	if err != nil {
		return nil, err
	}
	if parsed.Event.MR == nil {
		return nil, detail(ErrWebhookInvalid, "the delivery is not a merge request")
	}
	out, err := uc.process(ctx, src, d.DeliveryID+":fork:"+req.ID, parsed, d.Payload, false, fireOptions{AllowFork: true, OnlyAppID: req.AppID, Actor: actor})
	if err != nil {
		return nil, err
	}
	if out.Result == cc.DeliveryFailed {
		return nil, detail(ErrWebhookInvalid, "%s", out.Reason)
	}
	if out.Result == cc.DeliverySkipped && len(out.RunIDs) == 0 && out.Reason != "" && out.Reason != "处理中" {
		return nil, detail(ErrWebhookInvalid, "no run was created: %s", out.Reason)
	}
	return out.RunIDs, nil
}
