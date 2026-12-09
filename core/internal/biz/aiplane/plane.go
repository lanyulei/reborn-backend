package aiplane

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"sync"
	"time"

	bizsystem "github.com/lanyulei/reborn/backend/core/internal/biz/system"
	"github.com/lanyulei/reborn/backend/kit/aicontract"
	"github.com/lanyulei/reborn/backend/kit/planeid"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

// PlaneUsecase 把用户请求连同身份转给 AI 数据面，并对数据面开放内部接口（internal.go）。
//
// 身份只在这里构造：用户 ID 来自登录态；可用工具按用户当前的有效授权 ∩ 工具目录实时计算（权限收回即刻生效）；
// 委托令牌每次现签、只在流式接口（一轮对话）发放。
type PlaneUsecase struct {
	d   *Deps
	now func() time.Time
}

// NewPlaneUsecase new a PlaneUsecase.
func NewPlaneUsecase(d *Deps) *PlaneUsecase {
	return &PlaneUsecase{d: d, now: time.Now}
}

// Catalog 工具目录。
func (uc *PlaneUsecase) Catalog() *Catalog { return uc.d.Catalog }

// Available 数据面是否已配置（监控 / 故障 AI 摘要据此决定是否发起）。
func (uc *PlaneUsecase) Available() bool { return uc.d.Plane.Configured() }

// identity 用户请求的身份头（Service=core 标明是 core 转发的）。
func (uc *PlaneUsecase) identity(caller Caller) planeid.Identity {
	return planeid.Identity{UserID: caller.UserID, Username: caller.Username, Service: aicontract.ServiceCore, ClientIP: caller.ClientIP, IssuedAt: uc.now().Unix()}
}

// envelope 一元请求的信封：只带请求与操作者（一元接口不回环、不需要工具）。同时返回操作者账号（nil = 账号已不存在），
// 流式转发据此签委托令牌。
func (uc *PlaneUsecase) envelope(ctx context.Context, caller Caller, req proto.Message) (*aicontract.Envelope, *Account, error) {
	raw, err := protojson.Marshal(req)
	if err != nil {
		return nil, nil, err
	}
	env := &aicontract.Envelope{Request: raw, CatalogVersion: uc.d.Catalog.Version()}
	acc, err := uc.d.Accounts.Describe(ctx, caller.UserID)
	if err != nil {
		return nil, nil, err
	}
	if acc != nil {
		env.Actor = &aicontract.Actor{Username: acc.Username, Nickname: acc.Nickname, IsAdmin: acc.IsAdmin}
	}
	return env, acc, nil
}

// Forward 一元转发：返回响应消息的 protojson（service 层解到具体类型）。
func (uc *PlaneUsecase) Forward(ctx context.Context, caller Caller, operation string, req proto.Message) (json.RawMessage, error) {
	if !uc.d.Plane.Configured() {
		return nil, ErrPlaneUnavailable
	}
	env, _, err := uc.envelope(ctx, caller, req)
	if err != nil {
		return nil, err
	}
	return uc.d.Plane.Call(ctx, uc.identity(caller), operation, env)
}

// Forward 泛型转发：取身份 → 信封 → Plane.Call → 解码响应。每个一元接口一行映射。
func Forward[Req, Resp proto.Message](ctx context.Context, uc *PlaneUsecase, caller Caller, operation string, req Req) (Resp, error) {
	var zero Resp
	raw, err := uc.Forward(ctx, caller, operation, req)
	if err != nil {
		return zero, err
	}
	out, ok := zero.ProtoReflect().New().Interface().(Resp)
	if !ok {
		return zero, errors.New("aiplane: response type mismatch")
	}
	if err := (protojson.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(raw, out); err != nil {
		return zero, PlaneError(502, aicontract.ReasonUpstream, "AI service returned an unreadable response: "+err.Error(), nil)
	}
	return out, nil
}

// ChatContext 页内上下文引用（请求里的 type / id）。
type ChatContext struct {
	Type string
	ID   string
}

// StreamInput 一轮对话（Chat / Confirm）的转发输入。
type StreamInput struct {
	Operation string
	Request   proto.Message
	// ConversationID 已有会话（新对话为空）：写进委托令牌的 cid。
	ConversationID string
	// Context 页内上下文（可选）：转发前由持有对象的域生成描述文本。
	Context *ChatContext
}

// Stream 流式转发：签委托令牌（一轮对话的有效期）、算可用工具（有效授权 ∩ 目录）、生成页内上下文文本，
// 交给数据面；返回数据面的 SSE 响应体。用户的访问令牌不出 core。
func (uc *PlaneUsecase) Stream(ctx context.Context, caller Caller, in StreamInput) (io.ReadCloser, error) {
	if !uc.d.Plane.Configured() {
		return nil, ErrPlaneUnavailable
	}
	env, acc, err := uc.envelope(ctx, caller, in.Request)
	if err != nil {
		return nil, err
	}
	if env.Actor == nil {
		// 令牌有效但账号已不存在（刚被删除）：与授权中间件同口径按无效令牌处理。
		return nil, bizsystem.ErrTokenInvalid
	}
	if !env.Actor.IsAdmin {
		codes, err := uc.d.Authz.EffectiveOperations(ctx, caller.UserID)
		if err != nil {
			return nil, err
		}
		env.AllowedTools = uc.d.Catalog.NamesForCodes(codes)
	}
	if in.Context != nil {
		if uc.d.Contexts == nil {
			return nil, ErrInvalidArgument
		}
		module, text, err := uc.d.Contexts.DescribeContext(ctx, caller.UserID, in.Context.Type, in.Context.ID)
		if err != nil {
			return nil, err
		}
		env.Context = &aicontract.ContextText{Module: module, Text: text}
	}
	// 委托令牌带签发时的口令指纹：用户口令在这一轮里被重置 / 修改，数据面的回环调用随之被拒。
	token, err := uc.d.Delegator.SignDelegated(caller.UserID, caller.Username, acc.PasswordStamp, in.ConversationID, uc.now(), aicontract.DelegatedStreamTTL)
	if err != nil {
		return nil, err
	}
	env.Delegated = token
	// 交互式对话的运行规格：写操作当场交给用户确认；技能取全部启用的（nil）；MCP 服务按启用状态与角色范围。
	env.Spec = &aicontract.RunSpec{WritePolicy: aicontract.WritePolicyConfirm}
	if in.Context != nil {
		env.Spec.Anchor = in.Context.Type + ":" + in.Context.ID
	}
	if uc.d.MCP != nil {
		// MCP 是可选能力：解析失败只记日志、本轮不带 MCP 工具，不让对话本身失败。
		servers, err := uc.d.MCP.AllowedServers(ctx, caller.UserID)
		if err != nil {
			uc.d.Logger.WarnContext(ctx, "aiplane: resolve mcp servers failed; continuing without mcp tools", "error", err)
		} else {
			env.Spec.MCPServers = servers
		}
	}
	return uc.d.Plane.Stream(ctx, uc.identity(caller), in.Operation, env)
}

// 能力状态缓存：成功的结果保留 statusTTL，失败的保留 statusFailTTL（数据面暂时连不上时不每次都去探）。
const (
	statusTTL     = 30 * time.Second
	statusFailTTL = 10 * time.Second
	statusTimeout = 3 * time.Second
)

// Completer 一次性补全（监控 / 故障 / 知识库的 AI 摘要）：只依赖数据面客户端，不经 PlaneUsecase——摘要器被
// incident 域消费，而 PlaneUsecase 又经页内上下文依赖 incident 用例，走同一个用例会成环。
//
// Available 看的不只是 ai.addr 配了没有，还要数据面报告「模型已配置」：数据面部署了但没配模型密钥时，
// 摘要动作不该一次次发起再一次次失败。状态按短 TTL 缓存。
type Completer struct {
	plane Plane
	now   func() time.Time

	mu      sync.Mutex
	status  *aicontract.PlaneStatus
	checked time.Time
	ok      bool
}

// NewCompleter new a Completer.
func NewCompleter(plane Plane) *Completer { return &Completer{plane: plane, now: time.Now} }

// Available 数据面已配置且报告模型已启用（未配置时恒 false；状态取不到时按不可用）。
func (c *Completer) Available() bool {
	if !c.plane.Configured() {
		return false
	}
	st := c.currentStatus()
	return st != nil && st.ModelEnabled
}

// currentStatus 取缓存的能力状态，过期则同步刷新一次（限时）。
func (c *Completer) currentStatus() *aicontract.PlaneStatus {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.now()
	ttl := statusFailTTL
	if c.ok {
		ttl = statusTTL
	}
	if !c.checked.IsZero() && now.Sub(c.checked) < ttl {
		return c.status
	}
	ctx, cancel := context.WithTimeout(context.Background(), statusTimeout)
	defer cancel()
	st, err := c.plane.Status(ctx, planeid.Identity{Service: aicontract.ServiceCore, IssuedAt: now.Unix()})
	c.checked = now
	if err != nil {
		c.ok = false
		// 探测失败沿用上一次成功的结果（数据面抖动时不让已有的摘要能力忽隐忽现）；从没成功过则为 nil。
		return c.status
	}
	c.ok, c.status = true, st
	return st
}

// Complete 执行一次补全：core 以服务身份调用；数据面按调用方计预算与并发。超时取 ctx 的截止时间。
func (c *Completer) Complete(ctx context.Context, purpose, system, prompt string, maxBytes int) (string, error) {
	if !c.plane.Configured() {
		return "", ErrPlaneUnavailable
	}
	timeout := 0
	if dl, ok := ctx.Deadline(); ok {
		if secs := int(time.Until(dl) / time.Second); secs > 0 {
			timeout = secs
		}
	}
	id := planeid.Identity{Service: aicontract.ServiceCore, IssuedAt: c.now().Unix()}
	resp, err := c.plane.Complete(ctx, id, aicontract.CompleteRequest{Purpose: purpose, System: system, Prompt: prompt, MaxBytes: maxBytes, TimeoutSeconds: timeout})
	if err != nil {
		return "", err
	}
	return resp.Text, nil
}
