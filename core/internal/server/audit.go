package server

import (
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

	"github.com/go-kratos/kratos/v3/errors"
	"github.com/go-kratos/kratos/v3/middleware"
	"github.com/go-kratos/kratos/v3/transport"
	"google.golang.org/genproto/googleapis/api/httpbody"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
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
		if method == "" || method == "GET" || opcode.Flag(e.Method, v1.E_ReadOnly) {
			continue
		}
		out[e.Name] = e
	}
	return out
}()

// auditSecretField 请求里要打码的字段名（与日志脱敏同一口径再加凭据类）。
var auditSecretField = regexp.MustCompile(`(?i)(^|_)(password|passwd|secret|token|api_key|apikey|access_key|private_key|credential|kubeconfig|authorization|sign_secret)($|_)`)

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
			resp, err := handler(ctx, req)
			id, idErr := idgen.NewID()
			if idErr != nil {
				logger.WarnContext(ctx, "operation audit: cannot generate id", "error", idErr)
				return resp, err
			}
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
	if len(raw) > maxAuditRequestBytes {
		// 截断后不再是合法 JSON：包成字符串对象，保留头部便于排查。
		cut := strings.ToValidUTF8(string(raw[:maxAuditRequestBytes]), "")
		truncated, _ := protojsonString(cut + "…(truncated)")
		raw = []byte(`{"_truncated":` + truncated + `}`)
	}
	return auditTarget(clone.ProtoReflect()), string(raw)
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
		if auditSecretField.MatchString(string(fd.Name())) {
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
				v.Map().Range(func(_ protoreflect.MapKey, mv protoreflect.Value) bool {
					maskMessage(mv.Message())
					return true
				})
			} else if fd.MapKey().Kind() == protoreflect.StringKind {
				// map<string, string> 这类按键名打码（如 headers / extra 里的 token）。
				keys := []protoreflect.MapKey{}
				v.Map().Range(func(k protoreflect.MapKey, _ protoreflect.Value) bool {
					if auditSecretField.MatchString(k.String()) {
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
