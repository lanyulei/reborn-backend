package biz

import (
	"context"
	"errors"

	bizaiplane "github.com/lanyulei/reborn/backend/core/internal/biz/aiplane"
	bizincident "github.com/lanyulei/reborn/backend/core/internal/biz/incident"
	bizknowledge "github.com/lanyulei/reborn/backend/core/internal/biz/knowledge"
	bizmonitor "github.com/lanyulei/reborn/backend/core/internal/biz/monitor"
	bizsystem "github.com/lanyulei/reborn/backend/core/internal/biz/system"
	mc "github.com/lanyulei/reborn/backend/kit/monitorcontract"

	"github.com/google/wire"
)

// AI 网关域的跨域适配器（组合根）：aiplane 域定义的窄接口（biz/aiplane/deps.go）在这里用 system / incident /
// knowledge 各域**已有的公开用例方法**实现；反过来 monitor / incident / knowledge 域的 AI 摘要也在这里接到
// AI 网关上（摘要调数据面的一次性补全）。
// 依赖单向：各业务域不感知 aiplane。

// AIPlaneProviderSet 上述适配器的构造函数，由 ProviderSet 聚合。
var AIPlaneProviderSet = wire.NewSet(
	NewAIAccounts, NewAIContexts,
	NewMonitorSummarizer, NewIncidentSummarizer,
)

// ---------------------------------------------------------------------------
// system：账号
// ---------------------------------------------------------------------------

type aiAccounts struct {
	users *bizsystem.UserUsecase
}

// NewAIAccounts 构造账号适配器。
func NewAIAccounts(users *bizsystem.UserUsecase) bizaiplane.Accounts {
	return aiAccounts{users: users}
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
	return &bizaiplane.Account{ID: u.ID, Username: u.Username, Nickname: u.Nickname, IsAdmin: u.IsAdmin, Enabled: u.Status == bizsystem.StatusEnabled, PasswordStamp: u.PasswordStamp}, nil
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
// monitor / incident / knowledge 的 AI 摘要
// ---------------------------------------------------------------------------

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
