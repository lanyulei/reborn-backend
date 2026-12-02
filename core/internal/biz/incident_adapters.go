package biz

import (
	"context"
	"errors"
	"net/url"
	"strings"
	"time"

	bizassistant "github.com/lanyulei/reborn/backend/core/internal/biz/assistant"
	bizfile "github.com/lanyulei/reborn/backend/core/internal/biz/file"
	bizincident "github.com/lanyulei/reborn/backend/core/internal/biz/incident"
	bizworkflow "github.com/lanyulei/reborn/backend/core/internal/biz/workflow"
	"github.com/lanyulei/reborn/backend/core/internal/conf"
	"github.com/lanyulei/reborn/backend/core/internal/pkg/txrun"

	"github.com/google/wire"
)

// 故障管理域的跨域适配器（组合根）：incident 域定义的窄接口（biz/incident/deps.go）在这里用 system / oncall /
// monitor / cmdb / ticket / workflow / job / assistant / file 各域**已有的公开用例方法**实现。依赖单向
// （incident → 各域）：各域不感知故障域；对它们的改动只有几处可选过滤字段（cmdb 历史按资源集合、job 执行按
// 资源集合、k8s 变更按时间窗、workflow 实例按业务对象与时间窗）与监控域新增的只读告警事件视图。

// IncidentProviderSet 上述适配器的构造函数，由 ProviderSet 聚合。
var IncidentProviderSet = wire.NewSet(
	NewIncidentDirectory, NewIncidentAdmins, NewIncidentAccounts, NewIncidentPermissions, NewIncidentDuty, NewIncidentOncallGroups, NewIncidentSchedules,
	NewIncidentAlerts, NewIncidentMatchers, NewIncidentCMDB, NewIncidentChangeSources, NewIncidentTickets, NewIncidentWorkflows,
	NewIncidentJobs, NewIncidentSummarizer, NewIncidentFiles, NewIncidentWorkdays, NewIncidentSiteURL,
)

// ---------------------------------------------------------------------------
// assistant / file / workflow calendar / 配置
// ---------------------------------------------------------------------------

// NewIncidentSummarizer 构造故障域的文本摘要适配器（与监控域同一模型客户端、同一并发上限）。
// 不复用监控域的 Summarizer 实例：它依赖助手的 AgentUsecase，而 AgentUsecase 又经页内上下文提供者依赖故障用例，
// 直接复用会成环；这里只取模型客户端与启用开关，摘要逻辑与并发名额和监控域同一实现。
func NewIncidentSummarizer(cfg bizassistant.AgentConfig, model bizassistant.ChatModel) bizincident.Summarizer {
	return incidentSummarizer{monitorSummarizer: monitorSummarizer{model: model, sem: make(chan struct{}, monitorSummaryConcurrency)}, enabled: cfg.Enabled}
}

type incidentSummarizer struct {
	monitorSummarizer
	enabled bool
}

// Available implements bizincident.Summarizer.
func (s incidentSummarizer) Available() bool { return s.enabled }

type incidentFiles struct {
	files *bizfile.Usecase
}

// NewIncidentFiles 构造附件绑定适配器。
func NewIncidentFiles(files *bizfile.Usecase) bizincident.Files { return incidentFiles{files: files} }

func (f incidentFiles) BindTx(ctx context.Context, tx txrun.Tx, uploader, incidentID string, fileIDs []string) error {
	return f.files.Bind(ctx, tx, uploader, bizincident.BusinessType, incidentID, fileIDs)
}

type incidentWorkdays struct {
	calendar *bizworkflow.CalendarUsecase
}

// NewIncidentWorkdays 构造工作日历适配器（复盘期限按工作日）。
func NewIncidentWorkdays(calendar *bizworkflow.CalendarUsecase) bizincident.Workdays {
	return incidentWorkdays{calendar: calendar}
}

func (w incidentWorkdays) AddWorkdays(ctx context.Context, from time.Time, days int) (time.Time, error) {
	return w.calendar.Due(ctx, from, bizworkflow.Duration{Value: days, Unit: bizworkflow.UnitDay, WorkTime: true})
}

// NewIncidentSiteURL 前端站点地址（沿用 monitor.site_url）。
func NewIncidentSiteURL(c *conf.Monitor) (bizincident.SiteURL, error) {
	raw := strings.TrimSpace(c.GetSiteUrl())
	if raw == "" {
		return "", nil
	}
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return "", errors.New("monitor.site_url must be an http(s) address")
	}
	return bizincident.SiteURL(strings.TrimRight(raw, "/")), nil
}
