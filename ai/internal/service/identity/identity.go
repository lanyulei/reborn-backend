// Package identity 把 core 签在请求头里的身份（kit/planeid）与信封里的随请求信息（委托令牌、可用工具、操作者
// 展示信息、页内上下文）放进 ctx，供 service / data 层读取。本服务不解析 JWT：用户身份只来自 core 的签名身份头。
package identity

import (
	"context"

	"github.com/lanyulei/reborn/backend/kit/aicontract"
	"github.com/lanyulei/reborn/backend/kit/planeid"

	"github.com/go-kratos/kratos/v3/errors"
)

// Request 一次内部请求随身携带的身份与信封信息。
type Request struct {
	Identity planeid.Identity
	// Delegated 委托令牌（裸令牌，不含 Bearer 前缀）；没有则为空。
	Delegated string
	// AllowedTools 可用工具名清单（nil = core 没给：超管或不需要工具的请求）；Actor / Context 见 aicontract.Envelope。
	AllowedTools []string
	HasAllowed   bool
	// CatalogVersion core 当前工具目录的版本（与本地缓存不一致时先刷新）。
	CatalogVersion string
	Actor          *aicontract.Actor
	Context        *aicontract.ContextText
	// Spec 运行规格（nil = 缺省）。
	Spec *aicontract.RunSpec
}

type ctxKey struct{}

// WithRequest 把请求身份放进 ctx。
func WithRequest(ctx context.Context, r *Request) context.Context {
	return context.WithValue(ctx, ctxKey{}, r)
}

// FromContext 取请求身份；没有返回 nil。
func FromContext(ctx context.Context) *Request {
	r, _ := ctx.Value(ctxKey{}).(*Request)
	return r
}

// ErrNoIdentity 请求没有用户身份。
var ErrNoIdentity = errors.Unauthorized("AI_IDENTITY_INVALID", "request carries no user identity")

// UserIDFromContext 当前请求的用户 ID；服务身份或没有身份返回 ErrNoIdentity。
func UserIDFromContext(ctx context.Context) (string, error) {
	r := FromContext(ctx)
	if r == nil || r.Identity.UserID == "" {
		return "", ErrNoIdentity
	}
	return r.Identity.UserID, nil
}

// ClientIP 当前请求的用户来源 IP（core 放进身份头）；没有返回空。
func ClientIP(ctx context.Context) string {
	if r := FromContext(ctx); r != nil {
		return r.Identity.ClientIP
	}
	return ""
}

// Bearer 当前请求的委托令牌（带 Bearer 前缀，可直接作 Authorization 头）；没有返回空。
func Bearer(ctx context.Context) string {
	if r := FromContext(ctx); r != nil && r.Delegated != "" {
		return "Bearer " + r.Delegated
	}
	return ""
}

// Spec 当前请求的运行规格；没有返回 nil（缺省）。
func Spec(ctx context.Context) *aicontract.RunSpec {
	if r := FromContext(ctx); r != nil {
		return r.Spec
	}
	return nil
}
