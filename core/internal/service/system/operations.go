package service

import (
	"cmp"
	"fmt"
	"slices"
	"sync"

	v1 "github.com/lanyulei/reborn/backend/core/api/system/v1"
	biz "github.com/lanyulei/reborn/backend/core/internal/biz/system"
	"github.com/lanyulei/reborn/backend/core/internal/pkg/opcode"

	"github.com/go-kratos/kratos/v3/errors"
	"google.golang.org/genproto/googleapis/api/annotations"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// 接口操作的事实源是 internal/pkg/opcode（从 proto 的方法选项读：perm / anonymous / self_service / title）。
// 本文件只是它面向 service / server 层的视图：可授权操作的枚举（ListOperations）、授权请求的校验、
// 助手工具目录用的方法级视图。免检与否不再在 Go 里维护清单，改在 rpc 上标注。

// OperationK8sExecConnect / OperationJobOpenFire 两个不是 proto rpc 的入口的操作名（见 opcode）。
const (
	OperationK8sExecConnect = opcode.K8sExecConnect
	OperationJobOpenFire    = opcode.JobOpenFire
	OperationCicdWebhook    = opcode.CicdWebhook
	OperationCicdOpenRun    = opcode.CicdOpenRun
	OperationCicdBadge      = opcode.CicdBadge
	// OperationCicdDebugConnect 持续交付调试终端的 WebSocket 入口。
	OperationCicdDebugConnect = opcode.CicdDebugConnect
)

// IsAuthzExempt 报告操作是否免授权检查（匿名或自助接口）；供 server 层 authz 中间件使用，与 ListOperations
// 的排除口径同源（都读 opcode）。
func IsAuthzExempt(operation string) bool { return opcode.IsAuthzExempt(operation) }

// operation 是可授权操作条目：Code 是授权存储与 authz 判定的唯一口径（proto 的 perm 选项），
// Name/Title/Path/Method 仅供展示与排查。
type operation struct {
	Name   string
	Code   string
	Title  string
	Path   string
	Method string
}

// listOperations 枚举全部可授权接口操作，按 Name 字典序；sync.OnceValue 缓存（描述符不可变）。
var listOperations = sync.OnceValue(func() []operation {
	entries := opcode.Authorizable()
	ops := make([]operation, 0, len(entries))
	for _, e := range entries {
		method, path := httpRoute(e.Method)
		ops = append(ops, operation{Name: e.Name, Code: e.Code, Title: e.Title, Path: path, Method: method})
	}
	return ops
})

// httpRoute 见 opcode.HTTPRoute。
func httpRoute(m protoreflect.MethodDescriptor) (method, path string) { return opcode.HTTPRoute(m) }

// ErrOperationInvalid 哨兵：授权请求携带未枚举的操作 code（400）。
var ErrOperationInvalid = errors.BadRequest(v1.ErrorReason_OPERATION_INVALID.String(), "unknown operation")

// validateOperations 校验操作 code 全部在可枚举集合内（拒绝拼写错误/越权试探）；未命中返回 ErrOperationInvalid。
// 策略 matcher 为精确相等，垃圾 code 存库也永不命中，但入口校验保证配置面干净、问题尽早暴露。
func validateOperations(operations []string) error {
	for _, code := range operations {
		e, ok := opcode.ByCode(code)
		if !ok || !e.Authorizable() {
			return fmt.Errorf("%w: %s", ErrOperationInvalid, code)
		}
	}
	return nil
}

// AuthorizableMethod 是可授权 RPC 的方法级视图：供 AI 网关域生成模型工具目录（与 listOperations 同源）。
type AuthorizableMethod struct {
	// Name proto full method；Code 权限码（perm 选项）。
	Name string
	Code string
	// Title 中文显示名（system.v1.title 注解）。
	Title string
	// HTTPMethod / Path / Body 来自 google.api.http 主绑定；Body 为 "" 或 "*"。
	HTTPMethod string
	Path       string
	Body       string
	// Input 请求消息描述符（生成入参 JSON Schema 用）；Method 方法描述符（读 system.v1 的方法选项用）。
	Input  protoreflect.MessageDescriptor
	Method protoreflect.MethodDescriptor
}

// Flag 读 rpc 上的布尔方法选项（system.v1.no_tool / secret_response / tool_allowed / read_only / resident …）。
func (m AuthorizableMethod) Flag(ext protoreflect.ExtensionType) bool {
	return opcode.Flag(m.Method, ext)
}

// MethodFlag 读方法描述符上的布尔选项；未标注返回 false。
func MethodFlag(m protoreflect.MethodDescriptor, ext protoreflect.ExtensionType) bool {
	return opcode.Flag(m, ext)
}

// AuthorizableMethods 枚举全部可授权 RPC（扣除免授权操作），按 Name 字典序；描述符不可变，结果缓存。
var AuthorizableMethods = sync.OnceValue(func() []AuthorizableMethod {
	entries := opcode.Authorizable()
	out := make([]AuthorizableMethod, 0, len(entries))
	for _, e := range entries {
		method, path := httpRoute(e.Method)
		out = append(out, AuthorizableMethod{
			Name:       e.Name,
			Code:       e.Code,
			Title:      e.Title,
			HTTPMethod: method,
			Path:       path,
			Body:       httpBody(e.Method),
			Input:      e.Method.Input(),
			Method:     e.Method,
		})
	}
	slices.SortFunc(out, func(a, b AuthorizableMethod) int { return cmp.Compare(a.Name, b.Name) })
	return out
})

// httpBody 读 rpc 的 google.api.http 注解 body 字段；未标注返回空串。
func httpBody(m protoreflect.MethodDescriptor) string {
	opts := m.Options()
	if opts == nil || !proto.HasExtension(opts, annotations.E_Http) {
		return ""
	}
	rule, ok := proto.GetExtension(opts, annotations.E_Http).(*annotations.HttpRule)
	if !ok || rule == nil {
		return ""
	}
	return rule.GetBody()
}

// 编译期确认 biz 的权限码换算与注册表同源（OperationCode 只是 opcode.Code 的视图）。
var _ = biz.OperationCode
