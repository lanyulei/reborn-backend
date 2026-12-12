package v1

import (
	"google.golang.org/protobuf/encoding/prototext"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// 访问日志脱敏：Kratos 的 logging 中间件把整个请求的 proto 文本写进 args。kit/httpx 按字段名打码只认 token /
// secret / credential 这类名字，二次验证请求里的 code（动态口令或恢复码）、ticket（有效期内可重复使用的管理票据）、
// challenge（一次性凭证）不在其列，而这几个名字在别的接口里是业务字段，不能并进通用规则。这些请求实现
// logging.Redacter，在序列化前把它们整体替换掉。由 TestMfaRequestsRedacted 把关：MfaService 的请求里新加字符串
// 字段时要么列在这里，要么在测试里显式列为可记录。

// mfaRedactedFields 二次验证请求里不得进访问日志的字段名。
var mfaRedactedFields = map[protoreflect.Name]struct{}{
	"mfa_token": {}, "code": {}, "credential": {}, "challenge": {}, "ticket": {},
}

func redactMfa(m proto.Message) string {
	c := proto.Clone(m)
	r := c.ProtoReflect()
	r.Range(func(fd protoreflect.FieldDescriptor, v protoreflect.Value) bool {
		if _, ok := mfaRedactedFields[fd.Name()]; ok && fd.Kind() == protoreflect.StringKind && !fd.IsList() && v.String() != "" {
			r.Set(fd, protoreflect.ValueOfString("***"))
		}
		return true
	})
	return prototext.MarshalOptions{}.Format(c)
}

// Redact implements logging.Redacter.
func (x *StartMfaLoginPasskeyRequest) Redact() string { return redactMfa(x) }

// Redact implements logging.Redacter.
func (x *CompleteMfaLoginRequest) Redact() string { return redactMfa(x) }

// Redact implements logging.Redacter.
func (x *VerifyMyMfaRequest) Redact() string { return redactMfa(x) }

// Redact implements logging.Redacter.
func (x *StartTotpEnrollmentRequest) Redact() string { return redactMfa(x) }

// Redact implements logging.Redacter.
func (x *ConfirmTotpEnrollmentRequest) Redact() string { return redactMfa(x) }

// Redact implements logging.Redacter.
func (x *RemoveTotpRequest) Redact() string { return redactMfa(x) }

// Redact implements logging.Redacter.
func (x *StartPasskeyRegistrationRequest) Redact() string { return redactMfa(x) }

// Redact implements logging.Redacter.
func (x *ConfirmPasskeyRegistrationRequest) Redact() string { return redactMfa(x) }

// Redact implements logging.Redacter.
func (x *RemovePasskeyRequest) Redact() string { return redactMfa(x) }

// Redact implements logging.Redacter.
func (x *RegenerateRecoveryCodesRequest) Redact() string { return redactMfa(x) }
