package biz

import (
	"context"
	"errors"
	"strings"

	assistantv1 "github.com/lanyulei/reborn/backend/core/api/assistant/v1"
	bizagent "github.com/lanyulei/reborn/backend/core/internal/biz/agent"
	bizaiplane "github.com/lanyulei/reborn/backend/core/internal/biz/aiplane"
	bizincident "github.com/lanyulei/reborn/backend/core/internal/biz/incident"
	bizmonitor "github.com/lanyulei/reborn/backend/core/internal/biz/monitor"
	bizsystem "github.com/lanyulei/reborn/backend/core/internal/biz/system"
	bizticket "github.com/lanyulei/reborn/backend/core/internal/biz/ticket"
	"github.com/lanyulei/reborn/backend/core/internal/conf"
	"github.com/lanyulei/reborn/backend/kit/aicontract"
	mc "github.com/lanyulei/reborn/backend/kit/monitorcontract"
	"github.com/lanyulei/reborn/backend/kit/txrun"

	"github.com/google/wire"
)

// 智能体域的跨域适配器（组合根）：agent 域定义的窄接口由 system / aiplane 各域已有的公开用例实现；故障域的
// 「故障开启」监听由 agent 域的触发器用例实现。依赖单向：各域不感知 agent。

// AgentProviderSet 上述适配器的构造函数，由 ProviderSet 聚合。
var AgentProviderSet = wire.NewSet(NewAgentAccounts, NewAgentRunMessages, NewIncidentAgentListener, NewAgentToolCatalog, NewAgentEventFeeds, NewAgentSiteURL, NewAgentAnchorSinks,
	// 会话运行时（assistant 域）的度量聚合，见 agent_adapters_assistant.go。
	NewAgentMetrics)

// ---------------------------------------------------------------------------
// system：机器账号
// ---------------------------------------------------------------------------

type agentAccounts struct {
	users *bizsystem.UserUsecase
}

// NewAgentAccounts 构造机器账号适配器。
func NewAgentAccounts(users *bizsystem.UserUsecase) bizagent.AccountSource {
	return agentAccounts{users: users}
}

// Describe implements bizagent.AccountSource：不存在（含已删除）返回 (nil, nil)。
func (a agentAccounts) Describe(ctx context.Context, id string) (*bizagent.AccountInfo, error) {
	u, err := a.users.Get(ctx, id)
	if err != nil {
		if errors.Is(err, bizsystem.ErrUserNotFound) {
			return nil, nil
		}
		return nil, err
	}
	return &bizagent.AccountInfo{Username: u.Username, Nickname: u.Nickname, Enabled: u.Status == bizsystem.StatusEnabled, IsAdmin: u.IsAdmin, PasswordStamp: u.PasswordStamp}, nil
}

// ---------------------------------------------------------------------------
// aiplane：工具目录（存在性、授权 ∩ 目录、可自动放行的写工具）
// ---------------------------------------------------------------------------

type agentToolCatalog struct {
	catalog *bizaiplane.Catalog
}

// NewAgentToolCatalog 构造工具目录适配器。
func NewAgentToolCatalog(catalog *bizaiplane.Catalog) bizagent.ToolCatalog {
	return agentToolCatalog{catalog: catalog}
}

// HasTool implements bizagent.ToolCatalog.
func (a agentToolCatalog) HasTool(name string) bool { return a.catalog.HasTool(name) }

// NamesForCodes implements bizagent.ToolCatalog.
func (a agentToolCatalog) NamesForCodes(codes []string) []string {
	return a.catalog.NamesForCodes(codes)
}

// AutoApprovable implements bizagent.ToolCatalog：在目录里、且契约（kit/aicontract）认定可以自动放行。
func (a agentToolCatalog) AutoApprovable(name string) bool {
	spec := a.catalog.Find(name)
	return spec != nil && aicontract.AutoApprovable(*spec)
}

// AutoTools implements bizagent.ToolCatalog：目录里可以自动放行的写工具，按名称升序。
func (a agentToolCatalog) AutoTools() []bizagent.AutoTool {
	var out []bizagent.AutoTool
	for _, name := range aicontract.AutoApprovableTools() {
		if spec := a.catalog.Find(name); spec != nil && aicontract.AutoApprovable(*spec) {
			out = append(out, bizagent.AutoTool{Name: spec.Name, Title: spec.Title})
		}
	}
	return out
}

// ---------------------------------------------------------------------------
// aiplane：运行会话的消息（以机器账号身份向数据面取）
// ---------------------------------------------------------------------------

type agentRunMessages struct {
	plane *bizaiplane.PlaneUsecase
}

// NewAgentRunMessages 构造运行消息适配器。
func NewAgentRunMessages(plane *bizaiplane.PlaneUsecase) bizagent.RunMessages {
	return agentRunMessages{plane: plane}
}

// ListMessages implements bizagent.RunMessages：core 以机器账号为操作者转发助手的 ListMessages（一元、不回环）。
func (a agentRunMessages) ListMessages(ctx context.Context, machineUserID, conversationID string) ([]bizagent.RunMessage, error) {
	resp, err := bizaiplane.Forward[*assistantv1.ListMessagesRequest, *assistantv1.ListMessagesResponse](
		ctx, a.plane, bizaiplane.Caller{UserID: machineUserID}, assistantv1.OperationAssistantServiceListMessages,
		&assistantv1.ListMessagesRequest{Id: conversationID})
	if err != nil {
		return nil, err
	}
	out := make([]bizagent.RunMessage, 0, len(resp.GetItems()))
	for _, m := range resp.GetItems() {
		item := bizagent.RunMessage{Role: m.GetRole(), Content: m.GetContent(), Reasoning: m.GetReasoning(), CreateTime: m.GetCreateTime().AsTime()}
		for _, tc := range m.GetToolCalls() {
			item.ToolCalls = append(item.ToolCalls, bizagent.RunToolCall{
				ID: tc.GetId(), ToolName: tc.GetToolName(), Title: tc.GetTitle(), Status: tc.GetStatus(), Input: tc.GetInput(), Output: tc.GetOutput(),
				Error: tc.GetError(), Write: tc.GetWrite(), Intent: tc.GetIntent(), AutoApproved: tc.GetAutoApproved(), CreateTime: tc.GetCreateTime().AsTime(),
			})
		}
		out = append(out, item)
	}
	return out, nil
}

// ---------------------------------------------------------------------------
// incident：故障开启 → 智能体触发器
// ---------------------------------------------------------------------------

type incidentAgentListener struct {
	triggers *bizagent.TriggerUsecase
	site     bizincident.SiteURL
}

// NewIncidentAgentListener 构造故障开启监听（故障域事务内调用，运行与故障同事务入队）。
func NewIncidentAgentListener(triggers *bizagent.TriggerUsecase, site bizincident.SiteURL) bizincident.OpenedListener {
	return incidentAgentListener{triggers: triggers, site: site}
}

// OnIncidentOpened implements bizincident.OpenedListener.
func (l incidentAgentListener) OnIncidentOpened(ctx context.Context, tx txrun.Tx, inc *bizincident.Incident) error {
	return l.triggers.OnIncidentOpened(ctx, tx, bizagent.IncidentOpened{
		ID: inc.ID, Number: inc.Number, Title: inc.Title, Severity: inc.Severity, BusinessID: inc.BusinessID, URL: l.site.IncidentURL(inc.ID),
	})
}

// ---------------------------------------------------------------------------
// 事件流触发器的来源：monitor 的告警事件、ticket 的新建工单
// ---------------------------------------------------------------------------

// NewAgentEventFeeds 登记事件流来源（键即触发器类型）。新接一种来源在这里加一项。
func NewAgentEventFeeds(alerts bizmonitor.AlertRepo, tickets bizticket.TicketFeed) bizagent.EventFeeds {
	return bizagent.EventFeeds{
		bizagent.TriggerAlert:  agentAlertFeed{alerts: alerts},
		bizagent.TriggerTicket: agentTicketFeed{tickets: tickets},
	}
}

// NewAgentSiteURL 通知里链接的站点地址：与监控告警共用 monitor.site_url。
func NewAgentSiteURL(c *conf.Monitor) bizagent.SiteURL {
	return bizagent.SiteURL(strings.TrimRight(strings.TrimSpace(c.GetSiteUrl()), "/"))
}

type agentAlertFeed struct {
	alerts bizmonitor.AlertRepo
}

// agentAlertSeverityLabels 告警级别中文名（1 提示 – 4 致命）。
var agentAlertSeverityLabels = [...]string{"", "提示", "警告", "严重", "致命"}

// After implements bizagent.EventFeed：告警中、未被屏蔽、(首次触发时间, ID) 在游标之后的告警事件，按该序升序
// （监控域 Scan 带 FireAfter 时即按此序返回）。标签与规则名进 Fields，供触发器的提示模板引用。
func (f agentAlertFeed) After(ctx context.Context, cursor bizagent.FeedCursor, limit int) ([]*bizagent.FeedEvent, error) {
	unmuted := false
	items, err := f.alerts.Scan(ctx, bizmonitor.AlertFilter{
		Groups: bizmonitor.GroupFilter{All: true}, Statuses: []int32{mc.AlertFiring}, Muted: &unmuted,
		FireAfter: &bizmonitor.AlertCursor{FirstFireTime: cursor.Time, ID: cursor.ID},
	}, limit)
	if err != nil {
		return nil, err
	}
	out := make([]*bizagent.FeedEvent, 0, len(items))
	for _, a := range items {
		fields := make(map[string]string, len(a.Labels)+3)
		for k, v := range a.Labels {
			fields[k] = v
		}
		fields["rule_name"], fields["datasource_name"] = a.RuleName, a.DatasourceName
		if a.Severity >= 1 && int(a.Severity) < len(agentAlertSeverityLabels) {
			fields["severity_label"] = agentAlertSeverityLabels[a.Severity]
		}
		out = append(out, &bizagent.FeedEvent{ID: a.ID, Time: a.FirstFireTime, Severity: a.Severity, Title: a.RuleName, Fields: fields})
	}
	return out, nil
}

type agentTicketFeed struct {
	tickets bizticket.TicketFeed
}

// After implements bizagent.EventFeed：(提单时间, ID) 在游标之后的新工单，按该序升序。级别取工单优先级。
func (f agentTicketFeed) After(ctx context.Context, cursor bizagent.FeedCursor, limit int) ([]*bizagent.FeedEvent, error) {
	items, err := f.tickets.CreatedAfter(ctx, cursor.Time, cursor.ID, limit)
	if err != nil {
		return nil, err
	}
	out := make([]*bizagent.FeedEvent, 0, len(items))
	for _, t := range items {
		out = append(out, &bizagent.FeedEvent{
			ID: t.ID, Time: t.CreateTime, Severity: t.Priority, Title: t.Title,
			Fields: map[string]string{"number": t.Number, "template_name": t.TemplateName, "category_name": t.CategoryName},
		})
	}
	return out, nil
}

// ---------------------------------------------------------------------------
// 结论写回关联对象：故障 → 时间线上的一条平台说明
// ---------------------------------------------------------------------------

// NewAgentAnchorSinks 登记结论写回的目标（键 = 运行的锚点类型）。新接一种对象在这里加一项。
func NewAgentAnchorSinks(incidents *bizincident.IncidentUsecase) bizagent.AnchorSinks {
	return bizagent.AnchorSinks{"incident": agentIncidentSink{incidents: incidents}}
}

type agentIncidentSink struct {
	incidents *bizincident.IncidentUsecase
}

// Post implements bizagent.AnchorSink：以平台身份在故障时间线上写一条说明。故障不存在、已合并的不再写（ErrAnchorGone）。
func (s agentIncidentSink) Post(ctx context.Context, incidentID string, note bizagent.AnchorNote) error {
	var b strings.Builder
	b.WriteString("【智能体结论 · ")
	b.WriteString(note.AgentTitle)
	b.WriteString("】\n")
	b.WriteString(note.Text)
	if note.VerifyText != "" {
		b.WriteString("\n\n核验：")
		b.WriteString(note.VerifyText)
	}
	b.WriteString("\n\n运行详情：")
	b.WriteString(note.URL)
	err := s.incidents.AddSystemNote(ctx, incidentID, b.String())
	if errors.Is(err, bizincident.ErrNotFound) || errors.Is(err, bizincident.ErrStateInvalid) {
		return bizagent.ErrAnchorGone
	}
	return err
}
