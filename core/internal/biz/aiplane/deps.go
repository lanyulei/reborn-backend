// Package aiplane 是 core 侧的 AI 网关域：助手 / 智能体的用户接口在 core 完成鉴权、授权、校验与限流后，由本域
// 转给 AI 数据面（backend/ai）执行；数据面反过来只能经本域开放的内部接口（工具目录、机器令牌、账号与故障查询）
// 和以委托 / 机器令牌回环调 core 的公开接口。委托令牌的签发规则、可用工具清单的计算、机器令牌的签发条件、
// 503 口径的统一都是策略，收在这里（样板是 biz/k8s 的 PlaneUsecase）；协议见 kit/aicontract。
//
// 依赖只经窄接口：system 域（令牌、授权、账号）与 incident / knowledge 域（故障快照、页内上下文）的实现由组合根
// 适配；本包不 import 其它业务域。
package aiplane

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"time"

	"github.com/lanyulei/reborn/backend/core/internal/pkg/txrun"
	"github.com/lanyulei/reborn/backend/kit/aicontract"
	"github.com/lanyulei/reborn/backend/kit/eventbus"
	"github.com/lanyulei/reborn/backend/kit/planeid"
)

// Caller 发起转发的用户（来自登录态）。
type Caller struct {
	UserID   string
	Username string
	ClientIP string
}

// Plane AI 数据面的客户端（internal/pkg/aiplane 实现：HTTP + 身份头）。
type Plane interface {
	// Configured 是否配置了数据面地址（ai.addr 非空且密钥合法）。
	Configured() bool
	// Call 一元转发：返回响应消息的 protojson；数据面的错误体已还原为业务错误。
	Call(ctx context.Context, id planeid.Identity, operation string, env *aicontract.Envelope) (json.RawMessage, error)
	// Stream 流式转发：返回数据面的 SSE 响应体，调用方负责 Close；建立前的失败是普通业务错误。
	Stream(ctx context.Context, id planeid.Identity, operation string, env *aicontract.Envelope) (io.ReadCloser, error)
	// Complete 一次性补全（core 以服务身份调用）。
	Complete(ctx context.Context, id planeid.Identity, req aicontract.CompleteRequest) (*aicontract.CompleteResponse, error)
	// Status 数据面的能力状态（模型是否配置等）。
	Status(ctx context.Context, id planeid.Identity) (*aicontract.PlaneStatus, error)
}

// MachineTokenRecord 一次机器令牌签发（审计 + 限频 + 防重放的依据）。
type MachineTokenRecord struct {
	ID        string
	UserID    string
	RequestID string
	Caller    string
	ProfileID string
	TaskID    string
	TTL       time.Duration
}

// TokenAudit 机器令牌签发记录（data 层实现，多副本一致）：Issue 在「同一 request_id 未出现过」且「该账号最近一分钟内的
// 签发数未超 perMinute」时记一行并返回 true；否则不记、返回 false。Prune 按保留期清理。
type TokenAudit interface {
	Issue(ctx context.Context, rec MachineTokenRecord, perMinute int) (bool, error)
	Prune(ctx context.Context, retention time.Duration, limit int) (int, error)
}

// Delegator 委托令牌签发（system 域 TokenSigner）：sub=用户、aud=ai-loopback、cid=会话。
type Delegator interface {
	SignDelegated(userID, username, conversationID string, now time.Time, ttl time.Duration) (string, error)
}

// MachineTokens 机器账号的短期访问令牌（system 域 AuthUsecase）。
type MachineTokens interface {
	IssueMachineToken(ctx context.Context, userID string, ttl time.Duration) (string, time.Time, error)
}

// Authz 接口授权（system 域 AuthzUsecase）。
type Authz interface {
	// EffectiveOperations 用户有效授权操作 code 并集；超管返回空集（由 Account.IsAdmin 直通）。
	EffectiveOperations(ctx context.Context, userID string) ([]string, error)
	Allowed(ctx context.Context, userID, operationCode string) (bool, error)
	EffectiveGrants(ctx context.Context, userID string) (menus []string, elements []string, err error)
}

// Account 账号描述。
type Account struct {
	ID       string
	Username string
	Nickname string
	IsAdmin  bool
	Machine  bool
	Enabled  bool
}

// Accounts 账号（system 域）。
type Accounts interface {
	// Describe 不存在（含已删除）返回 (nil, nil)。
	Describe(ctx context.Context, id string) (*Account, error)
	// Names 批量显示名（不存在的不在结果中）。
	Names(ctx context.Context, ids []string) (map[string]string, error)
}

// Incidents 故障（incident 域）的只读窄接口。
type Incidents interface {
	// Snapshot 不存在返回 (nil, nil)。
	Snapshot(ctx context.Context, id string) (*aicontract.IncidentSnapshot, error)
	// MemberAccess 该账号在故障里的身份；故障不存在返回 incident 域的 NotFound 错误。
	MemberAccess(ctx context.Context, userID, incidentID string) (admin, commander, responder bool, err error)
}

// ContextDescriber 页内上下文（知识文档 / 故障）的描述文本：按对象类型分发到持有对象的域。
type ContextDescriber interface {
	DescribeContext(ctx context.Context, userID, typ, id string) (module, text string, err error)
}

// ProfileAccounts 智能体 Profile 登记的代理机器账号（data 层只读 agent_profile：机器令牌只给登记过的账号签）。
type ProfileAccounts interface {
	IsRegistered(ctx context.Context, userID string) (bool, error)
}

// EventPublisher 往 core 的发件箱写事件（data 层实现；在调用方事务里）。
type EventPublisher interface {
	PublishTx(ctx context.Context, tx txrun.Tx, ev *eventbus.Event) error
}

// EventGate 消费门闩（data 层实现）。
type EventGate interface {
	Consume(ctx context.Context, tx txrun.Tx, consumer, eventID string) (bool, error)
}

// Audience 平台自监控通知的收件人（monitor 域的 engine_notify_roles 配置）。
type Audience interface {
	UserIDs(ctx context.Context) ([]string, error)
}

// Deps PlaneUsecase 的依赖（wire.Struct 装配）。
type Deps struct {
	Plane     Plane
	Delegator Delegator
	Machine   MachineTokens
	Authz     Authz
	Accounts  Accounts
	Incidents Incidents
	Contexts  ContextDescriber
	Profiles  ProfileAccounts
	Catalog   *Catalog
	// Tokens 机器令牌的签发记录；nil 时退回进程内的限频与防重放（仅单元测试）。
	Tokens TokenAudit
	Logger *slog.Logger
}
