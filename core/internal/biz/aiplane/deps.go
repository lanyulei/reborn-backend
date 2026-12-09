// Package aiplane 是 core 侧的 AI 网关域：助手的用户接口在 core 完成鉴权、授权、校验与限流后，由本域
// 转给 AI 数据面（backend/ai）执行；数据面反过来只能经本域开放的内部接口（工具目录、账号查询）
// 和以委托令牌回环调 core 的公开接口。委托令牌的签发规则、可用工具清单的计算、
// 503 口径的统一都是策略，收在这里（样板是 biz/k8s 的 PlaneUsecase）；协议见 kit/aicontract。
//
// 依赖只经窄接口：system 域（令牌、授权、账号）与 incident / knowledge 域（页内上下文）的实现由组合根
// 适配；本包不 import 其它业务域。
package aiplane

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"time"

	"github.com/lanyulei/reborn/backend/kit/aicontract"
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

// Delegator 委托令牌签发（system 域 TokenSigner）：sub=用户、aud=ai-loopback、cid=会话、pwd=签发时的口令指纹
// （Account.PasswordStamp；口令改写后令牌失效）。
type Delegator interface {
	SignDelegated(userID, username, passwordStamp, conversationID string, now time.Time, ttl time.Duration) (string, error)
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
	Enabled  bool
	// PasswordStamp 当前口令的指纹（system 域 PasswordStamp）：写进委托令牌，口令改写后令牌失效。
	PasswordStamp string
}

// Accounts 账号（system 域）。
type Accounts interface {
	// Describe 不存在（含已删除）返回 (nil, nil)。
	Describe(ctx context.Context, id string) (*Account, error)
}

// ContextDescriber 页内上下文（知识文档 / 故障）的描述文本：按对象类型分发到持有对象的域。
type ContextDescriber interface {
	DescribeContext(ctx context.Context, userID, typ, id string) (module, text string, err error)
}

// MCPScope 跨域窄接口：用户可用的 MCP 服务名（智能体域按启用状态与角色范围解析）。nil = 不提供 MCP 工具。
type MCPScope interface {
	AllowedServers(ctx context.Context, userID string) ([]string, error)
}

// RunSpecSource 跨域窄接口：自主运行的运行规格（智能体域 RunUsecase.Spec）。由 service/aiplane 的内部接口直接消费
// （不经 PlaneUsecase：智能体域反过来要经 PlaneUsecase 读运行会话的消息，放进 Deps 会成环）。
type RunSpecSource interface {
	Spec(ctx context.Context, runID string) (*aicontract.AgentRunSpecResponse, error)
}

// Deps PlaneUsecase 的依赖（wire.Struct 装配）。
type Deps struct {
	Plane     Plane
	Delegator Delegator
	Authz     Authz
	Accounts  Accounts
	Contexts  ContextDescriber
	MCP       MCPScope
	Catalog   *Catalog
	Logger    *slog.Logger
}
