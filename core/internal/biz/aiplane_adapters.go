package biz

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	bizaiplane "github.com/lanyulei/reborn/backend/core/internal/biz/aiplane"
	bizincident "github.com/lanyulei/reborn/backend/core/internal/biz/incident"
	bizknowledge "github.com/lanyulei/reborn/backend/core/internal/biz/knowledge"
	bizmonitor "github.com/lanyulei/reborn/backend/core/internal/biz/monitor"
	bizsystem "github.com/lanyulei/reborn/backend/core/internal/biz/system"
	"github.com/lanyulei/reborn/backend/kit/aicontract"
	"github.com/lanyulei/reborn/backend/kit/eventbus"
	"github.com/lanyulei/reborn/backend/kit/eventbus/events"
	"github.com/lanyulei/reborn/backend/kit/idgen"
	mc "github.com/lanyulei/reborn/backend/kit/monitorcontract"

	"github.com/google/wire"
)

// AI 网关域的跨域适配器（组合根）：aiplane 域定义的窄接口（biz/aiplane/deps.go）在这里用 system / incident /
// knowledge / monitor 各域**已有的公开用例方法**实现；反过来 incident 域的自动起诊断任务、monitor / incident /
// knowledge 域的 AI 摘要也在这里接到 AI 网关上（故障事件进发件箱、摘要调数据面的一次性补全）。
// 依赖单向：各业务域不感知 aiplane。

// AIPlaneProviderSet 上述适配器的构造函数，由 ProviderSet 聚合。
var AIPlaneProviderSet = wire.NewSet(
	NewAIAccounts, NewAIIncidents, NewAIContexts, NewAIAudience, NewIncidentAgentDispatcher,
	NewMonitorSummarizer, NewIncidentSummarizer,
)

// ---------------------------------------------------------------------------
// system：账号
// ---------------------------------------------------------------------------

type aiAccounts struct {
	users *bizsystem.UserUsecase
	dir   *bizsystem.DirectoryUsecase
}

// NewAIAccounts 构造账号适配器。
func NewAIAccounts(users *bizsystem.UserUsecase, dir *bizsystem.DirectoryUsecase) bizaiplane.Accounts {
	return aiAccounts{users: users, dir: dir}
}

// Describe implements bizaiplane.Accounts：不存在（含已删除）返回 (nil, nil)。
func (a aiAccounts) Describe(ctx context.Context, id string) (*bizaiplane.Account, error) {
	u, err := a.users.Get(ctx, id)
	if err != nil {
		if errors.Is(err, bizsystem.ErrUserNotFound) {
			return nil, nil
		}
		return nil, err
	}
	return &bizaiplane.Account{ID: u.ID, Username: u.Username, Nickname: u.Nickname, IsAdmin: u.IsAdmin, Machine: u.IsMachine(), Enabled: u.Status == bizsystem.StatusEnabled}, nil
}

// Names implements bizaiplane.Accounts.
func (a aiAccounts) Names(ctx context.Context, ids []string) (map[string]string, error) {
	return a.dir.UserNames(ctx, ids)
}

// ---------------------------------------------------------------------------
// incident：故障快照与成员身份；故障事件 → 发件箱（自动起诊断 / 经验沉淀任务）
// ---------------------------------------------------------------------------

type aiIncidents struct {
	incidents *bizincident.IncidentUsecase
}

// NewAIIncidents 构造故障只读适配器。
func NewAIIncidents(incidents *bizincident.IncidentUsecase) bizaiplane.Incidents {
	return aiIncidents{incidents: incidents}
}

// Snapshot implements bizaiplane.Incidents：不存在返回 (nil, nil)。
func (a aiIncidents) Snapshot(ctx context.Context, id string) (*aicontract.IncidentSnapshot, error) {
	inc, err := a.incidents.Snapshot(ctx, id)
	if err != nil {
		if bizincident.ErrNotFound.Is(err) {
			return nil, nil
		}
		return nil, err
	}
	now := time.Now()
	return &aicontract.IncidentSnapshot{
		ID: inc.ID, Number: inc.Number, Title: inc.Title, Severity: inc.Severity, Status: inc.Status, Active: bizincident.IsActive(inc.Status),
		BusinessID: inc.BusinessID, CommanderID: inc.CommanderID, RespondTime: inc.RespondTime, OccurTime: inc.OccurTime, ResolveTime: inc.ResolveTime,
		AgentOwner: inc.AgentOwner, LeaseValid: inc.AgentOwner != "" && inc.AgentLeaseUntil != nil && inc.AgentLeaseUntil.After(now), IsDrill: inc.IsDrill,
	}, nil
}

// MemberAccess implements bizaiplane.Incidents.
func (a aiIncidents) MemberAccess(ctx context.Context, userID, incidentID string) (bool, bool, bool, error) {
	return a.incidents.MemberAccess(ctx, userID, incidentID)
}

// incidentAgentDispatcher incident → AI 的入队窄接口：以前在同一事务里直接插 agent_task，现在在同一事务里往 core 的
// 发件箱写一条事件（incident.opened / incident.postmortem），数据面消费后建任务。不接入总线的部署里事件留在发件箱，
// 接入后由 relay 补发。
type incidentAgentDispatcher struct {
	pub bizaiplane.EventPublisher
}

// NewIncidentAgentDispatcher 构造入队适配器。
func NewIncidentAgentDispatcher(pub bizaiplane.EventPublisher) bizincident.AgentDispatcher {
	return incidentAgentDispatcher{pub: pub}
}

// Enqueue implements bizincident.AgentDispatcher。
func (d incidentAgentDispatcher) Enqueue(ctx context.Context, tx bizincident.Tx, ref bizincident.AgentTaskRef) error {
	id, err := idgen.NewID()
	if err != nil {
		return err
	}
	topic := events.TopicIncidentOpened
	if ref.Kind == "postmortem" {
		topic = events.TopicIncidentPostmortem
	}
	payload, err := json.Marshal(events.IncidentOpened{
		IncidentID: ref.IncidentID, Number: ref.Number, Title: ref.Title, Severity: ref.Severity, BusinessID: ref.BusinessID,
		RuleID: ref.RuleID, Reason: ref.Reason, Kind: ref.Kind, Version: ref.Version,
	})
	if err != nil {
		return err
	}
	return d.pub.PublishTx(ctx, tx, &eventbus.Event{ID: id, Topic: topic, Key: ref.IncidentID, Time: time.Now(), Payload: payload})
}

// ---------------------------------------------------------------------------
// knowledge / incident：页内上下文
// ---------------------------------------------------------------------------

// aiContexts 按对象类型把助手的页内上下文请求分发到持有该对象的业务域。
type aiContexts struct {
	knowledge *bizknowledge.DocumentUsecase
	incidents *bizincident.IncidentUsecase
}

// NewAIContexts 装配助手页内上下文提供者（对象类型 → 业务域）。
func NewAIContexts(knowledge *bizknowledge.DocumentUsecase, incidents *bizincident.IncidentUsecase) bizaiplane.ContextDescriber {
	return aiContexts{knowledge: knowledge, incidents: incidents}
}

// DescribeContext implements bizaiplane.ContextDescriber.
func (p aiContexts) DescribeContext(ctx context.Context, userID, typ, id string) (module, text string, err error) {
	if typ == bizincident.ContextType {
		return p.incidents.DescribeContext(ctx, userID, typ, id)
	}
	return p.knowledge.DescribeContext(ctx, userID, typ, id)
}

// ---------------------------------------------------------------------------
// monitor：自监控通知的收件人；monitor / incident / knowledge 的 AI 摘要
// ---------------------------------------------------------------------------

// NewAIAudience 平台自监控通知的收件人 = 监控域自监控通知的角色配置（同一配置 monitor.engine_notify_roles）。
func NewAIAudience(a bizmonitor.EngineAudience) bizaiplane.Audience { return a }

// 摘要参数：输出读取上限与拆分前一致（监控域落库时还会再截断）。
const summaryMaxBytes = 4 * mc.MaxAISummaryBytes

// planeSummarizer 用数据面的一次性补全生成摘要：不带工具、不落会话；并发与预算由数据面按调用方限制。
type planeSummarizer struct {
	uc      *bizaiplane.Completer
	purpose string
}

// Available implements bizmonitor.Summarizer / bizincident.Summarizer：数据面已配置即可用（模型是否启用由数据面回答）。
func (s planeSummarizer) Available() bool { return s.uc.Available() }

// Summarize implements bizmonitor.Summarizer / bizincident.Summarizer.
func (s planeSummarizer) Summarize(ctx context.Context, system, prompt string) (string, error) {
	return s.uc.Complete(ctx, s.purpose, system, prompt, summaryMaxBytes)
}

// NewMonitorSummarizer 监控域（与知识库域共用）的 AI 摘要。
func NewMonitorSummarizer(uc *bizaiplane.Completer) bizmonitor.Summarizer {
	return planeSummarizer{uc: uc, purpose: "monitor.summary"}
}

// NewIncidentSummarizer 故障域的 AI 摘要。
func NewIncidentSummarizer(uc *bizaiplane.Completer) bizincident.Summarizer {
	return planeSummarizer{uc: uc, purpose: "incident.summary"}
}
