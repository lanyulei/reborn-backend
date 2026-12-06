package biz

import (
	"context"
	"log/slog"
	"time"

	"github.com/lanyulei/reborn/backend/kit/deps"
)

// 故障域的依赖按用例簇分成三组（都由 wire.Struct 装配，各用例只收自己要的那几组；必填项由构造函数用
// kit/deps.Require 在启动时校验）：
//   - CoreDeps        本域自己的仓储（故障本体 / 时间线 / 成员 / 关联 / 候选 / 配置 / 动作与出站队列）与所有用例
//     共用的平台服务（事务、通知、目录、权限、密钥、站点、日志）。
//   - IntegrationDeps 对其他域的窄接口（deps.go 里定义，组合根适配）。
//   - ReviewDeps      复盘 / 改进项 / 对外公告分享 / 统计，只有事后处理的用例用。

// CoreDeps 故障本体与配置的仓储，以及全部用例共用的平台服务。字段都是必填。
type CoreDeps struct {
	Txm        TxManager
	Incidents  IncidentReader
	Writer     IncidentWriter
	Members    MemberRepo
	Events     EventRepo
	Links      AlertLinkRepo
	Changes    ChangeRefRepo
	Candidates CandidateRepo
	Cursor     CursorRepo
	Rules      RuleRepo
	Businesses BusinessRepo
	Playbooks  PlaybookRepo
	Proposals  ProposalRepo
	Updates    UpdateRepo
	Sources    SourceRepo
	Actions    ActionRepo
	Webhooks   WebhookRepo
	Outbox     OutboxRepo
	Notify     EventWriter
	Dir        Directory
	Admins     Admins
	Perms      Permissions
	Cipher     TokenCipher
	Sender     WebhookSender
	Site       SiteURL
	Logger     *slog.Logger
}

// require 报告缺失的必填项；what 是用例名。
func (d *CoreDeps) require(what string) error {
	if d == nil {
		return deps.Require(what, map[string]any{"CoreDeps": nil})
	}
	return deps.Require(what, map[string]any{
		"Txm": d.Txm, "Incidents": d.Incidents, "Writer": d.Writer, "Members": d.Members, "Events": d.Events, "Links": d.Links,
		"Changes": d.Changes, "Candidates": d.Candidates, "Cursor": d.Cursor, "Rules": d.Rules, "Businesses": d.Businesses,
		"Playbooks": d.Playbooks, "Proposals": d.Proposals, "Updates": d.Updates, "Sources": d.Sources, "Actions": d.Actions,
		"Webhooks": d.Webhooks, "Outbox": d.Outbox, "Notify": d.Notify, "Dir": d.Dir, "Admins": d.Admins, "Perms": d.Perms,
		"Cipher": d.Cipher, "Sender": d.Sender, "Logger": d.Logger,
	})
}

// IntegrationDeps 故障域对其他域的依赖（监控 / CMDB / 工单 / 流程 / 作业 / 值班 / 组织 / 附件 / 助手）。
// 除 AI 外都是必填。
type IntegrationDeps struct {
	Alerts   Alerts
	Matchers MatcherCompiler
	CMDB     CMDB
	// ChangeSources 其他域的变更来源（故障上下文里的「相关变更」）。
	ChangeSources ChangeSources
	Tickets       Tickets
	Flows         Workflows
	Jobs          Jobs
	// AI 可选：nil = 未接入智能助手，不生成 AI 摘要 / 复盘草稿（各处以 AI == nil || !AI.Available() 判定）。
	AI        Summarizer
	Files     Files
	Workdays  Workdays
	Duty      Duty
	Groups    OncallGroups
	Leaders   DeptLeaders
	Schedules Schedules
	// Agents 可选：故障开启时在同一事务里通知智能体域（触发自主运行）；nil = 不接入。
	Agents OpenedListener
}

// OpenedListener 故障开启监听（智能体域实现）：在开启故障的事务里调用，返回错误即回滚开启。
type OpenedListener interface {
	OnIncidentOpened(ctx context.Context, tx Tx, inc *Incident) error
}

// require 报告缺失的必填项；what 是用例名。
func (d *IntegrationDeps) require(what string) error {
	if d == nil {
		return deps.Require(what, map[string]any{"IntegrationDeps": nil})
	}
	return deps.Require(what, map[string]any{
		"Alerts": d.Alerts, "Matchers": d.Matchers, "CMDB": d.CMDB, "ChangeSources": d.ChangeSources, "Tickets": d.Tickets,
		"Flows": d.Flows, "Jobs": d.Jobs, "Files": d.Files, "Workdays": d.Workdays, "Duty": d.Duty, "Groups": d.Groups,
		"Leaders": d.Leaders, "Schedules": d.Schedules,
	})
}

// ReviewDeps 事后处理：复盘、改进项、对外公告的分享、统计。字段都是必填。
type ReviewDeps struct {
	Postmortems PostmortemRepo
	Items       ActionItemRepo
	Shares      ShareRepo
	Stats       StatsRepo
}

// require 报告缺失的必填项；what 是用例名。
func (d *ReviewDeps) require(what string) error {
	if d == nil {
		return deps.Require(what, map[string]any{"ReviewDeps": nil})
	}
	return deps.Require(what, map[string]any{"Postmortems": d.Postmortems, "Items": d.Items, "Shares": d.Shares, "Stats": d.Stats})
}

// ChangeSources 各域变更来源（组合根装配）。
type ChangeSources []ChangeSource

// 上限。
const (
	maxAlertsPerIncident = 5000
	maxMembers           = 200
	maxCommentBytes      = 8000
	timelineMaxPageSize  = 200
	webhookCacheTTL      = 30 * time.Second
)

// IncidentUsecase 故障的生命周期、角色、时间线与关联。
type IncidentUsecase struct {
	d        *CoreDeps
	x        *IntegrationDeps
	settings *SettingsUsecase
	hooks    *webhookCache
	now      func() time.Time
}

// NewIncidentUsecase new an IncidentUsecase；必填依赖缺失时返回错误。
func NewIncidentUsecase(d *CoreDeps, x *IntegrationDeps, settings *SettingsUsecase) (*IncidentUsecase, error) {
	const what = "incident usecase"
	if err := d.require(what); err != nil {
		return nil, err
	}
	if err := x.require(what); err != nil {
		return nil, err
	}
	if err := deps.Require(what, map[string]any{"SettingsUsecase": settings}); err != nil {
		return nil, err
	}
	return newIncidentUsecase(d, x, settings), nil
}

// newIncidentUsecase 不做必填校验的装配（单元测试只填被测路径用到的依赖）。
func newIncidentUsecase(d *CoreDeps, x *IntegrationDeps, settings *SettingsUsecase) *IncidentUsecase {
	return &IncidentUsecase{d: d, x: x, settings: settings, hooks: newWebhookCache(d.Webhooks), now: time.Now}
}
