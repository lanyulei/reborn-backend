package server

import (
	"bytes"
	"context"
	"log/slog"
	"regexp"
	"strings"
	"time"

	v1 "github.com/lanyulei/reborn/backend/core/api/system/v1"
	biz "github.com/lanyulei/reborn/backend/core/internal/biz/system"
	"github.com/lanyulei/reborn/backend/core/internal/pkg/opcode"
	service "github.com/lanyulei/reborn/backend/core/internal/service/system"
	"github.com/lanyulei/reborn/backend/kit/idgen"
	kitoperator "github.com/lanyulei/reborn/backend/kit/operator"

	"github.com/go-kratos/kratos/v3/errors"
	"github.com/go-kratos/kratos/v3/middleware"
	"github.com/go-kratos/kratos/v3/transport"
	"google.golang.org/genproto/googleapis/api/httpbody"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/known/structpb"
)

// 操作审计：所有「会改数据」的接口调用——非 GET 且没标 read_only 的 rpc、作业开放触发——不论成功、被拒绝
// 还是失败，都记一行到 system_operation_log（kit/audit 异步缓冲，不阻塞请求）。GET 一律不记。
// 中间件挂在 auth 之后、authz 之前：授权拒绝（403）也要留痕；匿名入口没有操作者，记来源 IP。

// auditedOperations 需要审计的操作（启动期由注册表算一次）。
var auditedOperations = func() map[string]opcode.Entry {
	out := map[string]opcode.Entry{}
	for _, e := range opcode.All() {
		if e.Method == nil {
			if e.Name == opcode.JobOpenFire { // 唯一会改数据的非 proto 入口；Web 终端是 GET 的 WebSocket
				out[e.Name] = e
			}
			continue
		}
		method, _ := opcode.HTTPRoute(e.Method)
		if method == "" || method == "GET" || opcode.Flag(e.Method, v1.E_ReadOnly) || opcode.Flag(e.Method, v1.E_NoAudit) {
			continue
		}
		out[e.Name] = e
	}
	return out
}()

// auditSecretField 请求里要打码的字段名（与日志脱敏同一口径再加凭据类）。
// auditSecretField 请求消息里要打码的字段名（proto 字段名，snake_case）：显式清单 + 几个后缀；不用宽泛的 `*_key` /
// `*credential*`——`definition_key`、`workflow_key`、`credential_id`、`token_prefix` 这类是业务标识，抹掉它们审计就看不出
// 「改了哪个流程 / 用了哪个凭据」。新加凭据字段时要么按这些命名，要么追加到清单。
var auditSecretField = regexp.MustCompile(`(?i)^(password|passwd|secret|secrets|token|tokens|credential|credentials|kubeconfig|authorization|headers|cookie|` +
	`api_key|apikey|access_key|secret_key|private_key|ssh_key|client_key|send_key|sign_key|signing_key|sign_secret|encryption_key|master_key|` +
	`access_token|refresh_token|bearer_token|id_token|client_secret|become_secret|webhook_secret|plain|plaintext)$|` +
	`(_password|_passwd|_secret|_token)$`)

// auditMfaFile / auditMfaSecretField 二次验证接口（system/v1/mfa.proto）的请求里另有三个要打码的字段：code 可能是
// 恢复码，ticket 在有效期内可重复使用，challenge 是一次性凭证。这几个名字在别的接口里是业务字段（部门编码等），所以
// 只对这个文件里的消息生效，不并进上面的通用清单。由 TestAuditMasksMfaRequests 把关：该服务的请求里新加字符串字段时
// 要么打码、要么显式列为可记录。
const auditMfaFile = "system/v1/mfa.proto"

var auditMfaSecretField = map[protoreflect.Name]bool{"code": true, "ticket": true, "challenge": true}

// auditSecret 这个字段的取值是否不得进审计。
func auditSecret(fd protoreflect.FieldDescriptor) bool {
	if auditSecretField.MatchString(string(fd.Name())) {
		return true
	}
	return auditMfaSecretField[fd.Name()] && fd.ParentFile().Path() == auditMfaFile
}

// auditSecretKey map 键名（请求头、Struct 字段、extra 配置）的打码规则：键名风格不定（X-API-Key / PRIVATE-TOKEN /
// apiKey），按连字符 / 下划线 / 点分段，任一段像凭据就整条打码；宁可多打。
var auditSecretKey = regexp.MustCompile(`(?i)(^|[_\-.])(api[_-]?key|key|token|secret|password|passwd|auth|authorization|credential|credentials|signature|sign|cookie)([_\-.]|$)`)

// maxAuditBytesField 请求里 bytes 字段落审计的上限：上传内容（附件 / 头像 / logo）不进审计表，只留长度。
const maxAuditBytesField = 256

// maxAuditRequestBytes 请求 JSON 落库上限。
const maxAuditRequestBytes = 4096

// auditMiddleware 组装操作审计中间件；recorder 为 nil 时不记（测试）。
func auditMiddleware(recorder *biz.OperationLogRecorder, logger *slog.Logger) middleware.Middleware {
	return func(handler middleware.Handler) middleware.Handler {
		return func(ctx context.Context, req any) (any, error) {
			tr, ok := transport.FromServerContext(ctx)
			if !ok || recorder == nil {
				return handler(ctx, req)
			}
			entry, audited := auditedOperations[tr.Operation()]
			if !audited {
				return handler(ctx, req)
			}
			start := time.Now()
			// 这一行操作日志的主键同时是本次请求的服务端请求 ID：先生成、放进 ctx，各域写自己的变更记录
			// （资源变更历史、容器操作审计）时填进 request_id，就能从那边找回这一行。
			id, idErr := idgen.NewID()
			if idErr != nil {
				logger.WarnContext(ctx, "operation audit: cannot generate id", "error", idErr)
				return handler(ctx, req)
			}
			resp, err := handler(kitoperator.WithRequestID(ctx, id), req)
			log := &biz.OperationLog{
				ID: id, Operation: entry.Name, Code: entry.Code, Title: entry.Title,
				IP: service.ClientIP(ctx), Latency: time.Since(start), CreateTime: start,
			}
			if userID, uerr := service.UserIDFromContext(ctx); uerr == nil {
				log.UserID = userID
				log.Username = service.UsernameFromContext(ctx)
			}
			if cid, delegated := service.DelegationFromContext(ctx); delegated {
				log.ConversationID = cid
			}
			if err != nil {
				ke := errors.FromError(err)
				log.Status = ke.Code
				log.Reason = ke.Reason
			}
			log.Target, log.Request = auditRequest(req)
			recorder.Record(log)
			return resp, err
		}
	}
}

// auditRequest 把请求消息压成（对象标识, 打码后的 JSON）：凭据字段换成 ***，二进制请求体不记，超长截断。
func auditRequest(req any) (target, body string) {
	msg, ok := req.(proto.Message)
	if !ok || msg == nil {
		return "", ""
	}
	if _, binary := msg.(*httpbody.HttpBody); binary {
		return "", ""
	}
	clone := proto.Clone(msg)
	maskMessage(clone.ProtoReflect())
	raw, err := protojson.MarshalOptions{UseProtoNames: true}.Marshal(clone)
	if err != nil {
		return "", ""
	}
	// NUL 进不了 jsonb / text 列（PG 拒绝 \u0000），而审计是整批 COPY：一行带 NUL 就让同批其它人的审计一起丢。
	// 入口已经拒绝 NUL，这里是兜底——审计不能依赖入口没有漏网的编码。
	raw = stripNULEscape(raw)
	if len(raw) > maxAuditRequestBytes {
		// 截断后不再是合法 JSON：包成字符串对象，保留头部便于排查。
		cut := strings.ToValidUTF8(string(raw[:maxAuditRequestBytes]), "")
		truncated, _ := protojsonString(cut + "…(truncated)")
		raw = []byte(`{"_truncated":` + truncated + `}`)
	}
	return strings.ReplaceAll(auditTarget(clone.ProtoReflect()), "\x00", ""), string(raw)
}

// stripNULEscape 去掉 JSON 文本里的 NUL 转义（\u0000）。按转义对从左到右扫，`\\u0000`（转义的反斜杠 + 字面
// u0000）不动；去掉后仍是合法 JSON。
func stripNULEscape(raw []byte) []byte {
	esc := []byte(`\u0000`)
	if !bytes.Contains(raw, esc) {
		return raw
	}
	out := make([]byte, 0, len(raw))
	for i := 0; i < len(raw); {
		switch {
		case bytes.HasPrefix(raw[i:], esc):
			i += len(esc)
		case raw[i] == '\\' && i+1 < len(raw):
			out = append(out, raw[i], raw[i+1])
			i += 2
		default:
			out = append(out, raw[i])
			i++
		}
	}
	return out
}

// auditTarget 对象标识：顶层字符串字段 id，否则第一个以 _id 结尾的顶层字符串字段。
func auditTarget(m protoreflect.Message) string {
	fields := m.Descriptor().Fields()
	if fd := fields.ByName("id"); fd != nil && fd.Kind() == protoreflect.StringKind && !fd.IsList() {
		return clip(m.Get(fd).String(), 128)
	}
	for i := range fields.Len() {
		fd := fields.Get(i)
		if fd.Kind() == protoreflect.StringKind && !fd.IsList() && strings.HasSuffix(string(fd.Name()), "_id") && m.Has(fd) {
			return clip(m.Get(fd).String(), 128)
		}
	}
	return ""
}

// maskMessage 递归把凭据字段的取值换成 ***（字符串置 ***，bytes 清空）。
func maskMessage(m protoreflect.Message) {
	m.Range(func(fd protoreflect.FieldDescriptor, v protoreflect.Value) bool {
		if fd.Kind() == protoreflect.BytesKind && !fd.IsMap() {
			// 大块二进制（上传内容）不进审计：整个字段清掉（JSON 里留空串），长度信息对排查足够。
			if fd.IsList() {
				m.Clear(fd)
			} else if len(v.Bytes()) > maxAuditBytesField {
				m.Set(fd, protoreflect.ValueOfBytes(nil))
			}
			return true
		}
		if auditSecret(fd) {
			switch {
			case fd.IsList():
				m.Clear(fd)
			case fd.IsMap():
				m.Clear(fd)
			case fd.Kind() == protoreflect.StringKind:
				m.Set(fd, protoreflect.ValueOfString("***"))
			case fd.Kind() == protoreflect.BytesKind:
				m.Set(fd, protoreflect.ValueOfBytes(nil))
			default:
				m.Clear(fd)
			}
			return true
		}
		switch {
		case fd.IsMap():
			if fd.MapValue().Kind() == protoreflect.MessageKind {
				// 先按键名打码（google.protobuf.Struct 的 fields、map<string, Message> 里名为 password / token 的键），再递归。
				if fd.MapKey().Kind() == protoreflect.StringKind {
					maskMapKeys(v.Map(), fd.MapValue())
				}
				v.Map().Range(func(_ protoreflect.MapKey, mv protoreflect.Value) bool {
					maskMessage(mv.Message())
					return true
				})
			} else if fd.MapKey().Kind() == protoreflect.StringKind {
				// map<string, string> 这类按键名打码（如 headers / extra 里的 token）。
				keys := []protoreflect.MapKey{}
				v.Map().Range(func(k protoreflect.MapKey, _ protoreflect.Value) bool {
					if auditSecretKey.MatchString(k.String()) {
						keys = append(keys, k)
					}
					return true
				})
				for _, k := range keys {
					if fd.MapValue().Kind() == protoreflect.StringKind {
						v.Map().Set(k, protoreflect.ValueOfString("***"))
					} else {
						v.Map().Clear(k)
					}
				}
			}
		case fd.IsList() && fd.Kind() == protoreflect.MessageKind:
			list := v.List()
			for i := range list.Len() {
				maskMessage(list.Get(i).Message())
			}
		case fd.Kind() == protoreflect.MessageKind:
			maskMessage(v.Message())
		}
		return true
	})
}

// maskMapKeys 对 map<string, Message> 里键名像凭据的条目打码：值是 google.protobuf.Value 就换成字符串 "***"
// （Struct 的表单 / 参数 / 配置），其它消息类型整条删掉。
func maskMapKeys(m protoreflect.Map, valueDesc protoreflect.FieldDescriptor) {
	var keys []protoreflect.MapKey
	m.Range(func(k protoreflect.MapKey, _ protoreflect.Value) bool {
		if auditSecretKey.MatchString(k.String()) {
			keys = append(keys, k)
		}
		return true
	})
	isValue := valueDesc.Message() != nil && valueDesc.Message().FullName() == "google.protobuf.Value"
	for _, k := range keys {
		if isValue {
			m.Set(k, protoreflect.ValueOfMessage(structpb.NewStringValue("***").ProtoReflect()))
		} else {
			m.Clear(k)
		}
	}
}

func clip(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return strings.ToValidUTF8(s[:n], "")
}

func protojsonString(s string) (string, error) {
	b, err := protojson.Marshal(&v1.OperationLog{Request: s})
	if err != nil {
		return `""`, err
	}
	// 取 {"request":"..."} 里的字符串字面量。
	raw := string(b)
	i := strings.Index(raw, `"request":`)
	if i < 0 {
		return `""`, nil
	}
	return strings.TrimSuffix(raw[i+len(`"request":`):], "}"), nil
}
