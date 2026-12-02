package biz

import (
	"context"
	"errors"
	"slices"
	"strings"

	"github.com/google/wire"

	bizassistant "github.com/lanyulei/reborn/backend/core/internal/biz/assistant"
	bizmonitor "github.com/lanyulei/reborn/backend/core/internal/biz/monitor"
	bizsystem "github.com/lanyulei/reborn/backend/core/internal/biz/system"
	bizworkflow "github.com/lanyulei/reborn/backend/core/internal/biz/workflow"
	"github.com/lanyulei/reborn/backend/core/internal/conf"
	mc "github.com/lanyulei/reborn/backend/kit/monitorcontract"
	"github.com/lanyulei/reborn/backend/kit/paging"
)

// 监控告警域第二、三期的跨域适配器（组合根）：monitor 域定义的窄接口（biz/monitor/deps_p2.go 与同步来源
// CISource）在这里用 ticket / workflow / cmdb / oncall / assistant / system 各域**已有的公开用例方法**实现。
// 依赖单向（monitor → 各域）：各域不感知监控域，也没有为它新增任何方法。

// MonitorP2ProviderSet 上述适配器的构造函数，由 ProviderSet 聚合。
var MonitorP2ProviderSet = wire.NewSet(
	NewMonitorTicketCatalog, NewMonitorTicketDesk, NewMonitorWorkflows, NewMonitorCMDBViewer, NewMonitorCMDBCatalog,
	NewMonitorOncallGroups, NewMonitorDutyRoster, NewMonitorShifts, NewMonitorSummarizer, NewMonitorEngineAudience,
	NewMonitorCalendarSource, NewMonitorOncallAccess, NewMonitorCISource,
)

// monitorListCap 候选项类列表的条数上限（各域的列表接口一页至多 paging.MaxPageSize 条，按页读到这个数为止）。
const monitorListCap = 500

// monitorPages 按页读取一个「页码 + 页大小」的列表接口，至多 monitorListCap 条。
func monitorPages[T any](list func(page, pageSize int64) ([]T, int64, error)) ([]T, error) {
	out := make([]T, 0, paging.MaxPageSize)
	for page := int64(1); len(out) < monitorListCap; page++ {
		items, _, err := list(page, paging.MaxPageSize)
		if err != nil {
			return nil, err
		}
		out = append(out, items...)
		if int64(len(items)) < paging.MaxPageSize {
			break
		}
	}
	return out[:min(len(out), monitorListCap)], nil
}

// ---------------------------------------------------------------------------
// 智能助手、组织目录、工作日历
// ---------------------------------------------------------------------------

// monitorSummaryBytes 摘要输出的读取上限：读到这么多就不再等模型继续生成（监控域落库时还会再截断）。
const monitorSummaryBytes = 4 * mc.MaxAISummaryBytes

// errMonitorSummaryFull 输出已达读取上限，中止流式读取（内部控制流）。
var errMonitorSummaryFull = errors.New("monitor: summary output limit reached")

// monitorSummaryConcurrency 同时进行的摘要生成数上限：摘要直接调模型客户端，不经过对话的并发
// 名额；告警集中爆发时不加限制会挤占对话的模型连接并触发上游限流。
const monitorSummaryConcurrency = 2

type monitorSummarizer struct {
	agent *bizassistant.AgentUsecase
	model bizassistant.ChatModel
	sem   chan struct{}
}

// NewMonitorSummarizer 构造监控域的文本摘要适配器：直接调助手域的模型客户端，不带任何工具、不落会话。
func NewMonitorSummarizer(agent *bizassistant.AgentUsecase, model bizassistant.ChatModel) bizmonitor.Summarizer {
	return monitorSummarizer{agent: agent, model: model, sem: make(chan struct{}, monitorSummaryConcurrency)}
}

// Available implements bizmonitor.Summarizer.
func (m monitorSummarizer) Available() bool { return m.agent.Enabled() }

// Summarize implements bizmonitor.Summarizer.
func (m monitorSummarizer) Summarize(ctx context.Context, system, prompt string) (string, error) {
	// 排队等名额：等到调用方的超时为止（超时按失败返回，由动作队列按既有策略重试）。
	select {
	case m.sem <- struct{}{}:
		defer func() { <-m.sem }()
	case <-ctx.Done():
		return "", ctx.Err()
	}
	var b strings.Builder
	out, err := m.model.Stream(ctx, bizassistant.ChatRequest{
		System: system, Messages: []*bizassistant.Message{{Role: bizassistant.RoleUser, Content: prompt}},
	}, func(d bizassistant.Delta) error {
		if b.WriteString(d.Text); b.Len() >= monitorSummaryBytes {
			return errMonitorSummaryFull
		}
		return nil
	})
	if errors.Is(err, errMonitorSummaryFull) {
		return b.String(), nil
	}
	if err != nil {
		return "", err
	}
	if out != nil && out.Content != "" {
		return out.Content, nil
	}
	return b.String(), nil
}

type monitorEngineAudience struct {
	dir   *bizsystem.DirectoryUsecase
	roles []string
}

// NewMonitorEngineAudience 构造平台自监控通知的收件人解析器：部署配置 monitor.engine_notify_roles 里各角色的
// 可用成员；没有配置时不指定收件人。
func NewMonitorEngineAudience(dir *bizsystem.DirectoryUsecase, c *conf.Monitor) bizmonitor.EngineAudience {
	var roles []string
	for _, code := range c.GetEngineNotifyRoles() {
		if code = strings.TrimSpace(code); code != "" && !slices.Contains(roles, code) {
			roles = append(roles, code)
		}
	}
	return monitorEngineAudience{dir: dir, roles: roles}
}

// UserIDs implements bizmonitor.EngineAudience.
func (m monitorEngineAudience) UserIDs(ctx context.Context) ([]string, error) {
	if len(m.roles) == 0 {
		return nil, nil
	}
	return m.dir.UserIDsByRoles(ctx, m.roles)
}

type monitorCalendarSource struct {
	calendar *bizworkflow.CalendarUsecase
}

// NewMonitorCalendarSource 构造监控域的工作日历来源。
func NewMonitorCalendarSource(calendar *bizworkflow.CalendarUsecase) bizmonitor.CalendarSource {
	return monitorCalendarSource{calendar: calendar}
}

// WorkCalendar implements bizmonitor.CalendarSource：流程域的日历配置逐字段搬到契约结构（两边的 json 键
// 相同）。配置通不过流程域自己的校验（尚未配置）时 ok 为 false。
func (m monitorCalendarSource) WorkCalendar(ctx context.Context) (mc.CalendarSnapshot, bool, error) {
	c, err := m.calendar.Get(ctx)
	if err != nil {
		return mc.CalendarSnapshot{}, false, err
	}
	if _, err := bizworkflow.NewCalendar(c); err != nil {
		return mc.CalendarSnapshot{}, false, nil
	}
	// 空列表写成 []（不是 null）：快照的内容只在日历真的变了才不同。
	snap := mc.CalendarSnapshot{
		Timezone: c.Timezone, Weekdays: append([]int32{}, c.Weekdays...), Holidays: append([]string{}, c.Holidays...),
		Workdays: append([]string{}, c.Workdays...), Segments: make([]mc.CalendarSegment, 0, len(c.Segments)),
	}
	for _, seg := range c.Segments {
		snap.Segments = append(snap.Segments, mc.CalendarSegment{Start: seg.Start, End: seg.End})
	}
	return snap, true, nil
}
