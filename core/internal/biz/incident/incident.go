package biz

import (
	"log/slog"
	"time"
)

// Deps 故障域全部用例共用的依赖（wire.Struct 装配）。仓储由 data 层实现；跨域窄接口由组合根适配。
type Deps struct {
	Txm         TxManager
	Incidents   IncidentReader
	Writer      IncidentWriter
	Members     MemberRepo
	Events      EventRepo
	Links       AlertLinkRepo
	Changes     ChangeRefRepo
	Candidates  CandidateRepo
	Rules       RuleRepo
	Businesses  BusinessRepo
	Playbooks   PlaybookRepo
	Proposals   ProposalRepo
	Updates     UpdateRepo
	Shares      ShareRepo
	Postmortems PostmortemRepo
	Items       ActionItemRepo
	Sources     SourceRepo
	Webhooks    WebhookRepo
	Outbox      OutboxRepo
	Actions     ActionRepo
	Cursor      CursorRepo
	Stats       StatsRepo
	Notify      EventWriter
	Dir         Directory
	Leaders     DeptLeaders
	Admins      Admins
	Perms       Permissions
	Duty        Duty
	Groups      OncallGroups
	Schedules   Schedules
	Alerts      Alerts
	Matchers    MatcherCompiler
	CMDB        CMDB
	Sources2    ChangeSources
	Tickets     Tickets
	Flows       Workflows
	Jobs        Jobs
	AI          Summarizer
	Files       Files
	Workdays    Workdays
	Cipher      TokenCipher
	Sender      WebhookSender
	Site        SiteURL
	Accounts    Accounts
	Agent       AgentDispatcher
	Logger      *slog.Logger
}

// ChangeSources 各域变更来源（组合根装配）。
type ChangeSources []ChangeSource

// 上限。
const (
	maxAlertsPerIncident = 5000
	maxMembers           = 200
	maxCommentBytes      = 8000
	agentLeaseDefault    = 30 * time.Minute
	agentLeaseMax        = 2 * time.Hour
	timelineMaxPageSize  = 200
	webhookCacheTTL      = 30 * time.Second
)

// IncidentUsecase 故障的生命周期、角色、时间线与关联。
type IncidentUsecase struct {
	d        *Deps
	settings *SettingsUsecase
	hooks    *webhookCache
	now      func() time.Time
}

// NewIncidentUsecase new an IncidentUsecase.
func NewIncidentUsecase(d *Deps, settings *SettingsUsecase) *IncidentUsecase {
	return &IncidentUsecase{d: d, settings: settings, hooks: newWebhookCache(d.Webhooks), now: time.Now}
}
