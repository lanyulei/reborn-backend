package server

import (
	"testing"

	v1 "github.com/lanyulei/reborn/backend/core/api/system/v1"
	"github.com/lanyulei/reborn/backend/kit/auditevent"

	"google.golang.org/protobuf/reflect/protoreflect"
)

func TestAuditSecretFieldRegex(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"password", "secret", "token", "api_key", "ssh_key", "client_key", "sign_secret", "become_secret", "access_token", "smtp_password", "webhook_secret", "credential", "credentials", "kubeconfig", "headers", "authorization", "plaintext"} {
		if !auditevent.SecretField(name) {
			t.Errorf("%q must be masked", name)
		}
	}
	for _, name := range []string{"key", "definition_key", "workflow_key", "group_key", "dedup_key", "credential_id", "token_prefix", "keys", "definition_keys", "public_key_fingerprint", "tokenize"} {
		if auditevent.SecretField(name) {
			t.Errorf("%q must NOT be masked (business identifier)", name)
		}
	}
	for _, key := range []string{"X-API-Key", "X-Auth-Token", "PRIVATE-TOKEN", "X-Amz-Security-Token", "X-Secret", "Api-Key", "apiKey", "Authorization", "Cookie", "password"} {
		if !auditSecretKey.MatchString(key) {
			t.Errorf("map key %q must be masked", key)
		}
	}
	for _, key := range []string{"Content-Type", "X-Request-Id", "namespace", "cluster", "User-Agent"} {
		if auditSecretKey.MatchString(key) {
			t.Errorf("map key %q must NOT be masked", key)
		}
	}
}

// 审计落 jsonb：NUL 转义必须去掉（PG 拒绝 \u0000，且整批 COPY 会被一行拖垮）；字面文本 `\\u0000` 不动。
func TestStripNULEscape(t *testing.T) {
	t.Parallel()
	for in, want := range map[string]string{
		`{"a":"b"}`:                `{"a":"b"}`,
		`{"a":"x\u0000y\u0000"}`:   `{"a":"xy"}`,
		`{"a":"\\u0000"}`:          `{"a":"\\u0000"}`,
		`{"a":"\\\u0000\"\u0001"}`: `{"a":"\\\"\u0001"}`,
	} {
		if got := string(stripNULEscape([]byte(in))); got != want {
			t.Errorf("stripNULEscape(%s) = %s, want %s", in, got, want)
		}
	}
	target, body := auditRequest(&v1.GetUserRequest{Id: "a\x00b"})
	if target != "ab" || body != `{"id":"ab"}` {
		t.Errorf("auditRequest(NUL id) = (%q, %s)", target, body)
	}
}

// 二次验证接口的请求里，除了显式列出的展示性字段，其余字符串字段（验证码 / 恢复码 / 票据 / 浏览器凭据）都必须打码：
// 审计日志的读者不该从里面拿到还能用的票据或恢复码。新加字段时在这里做出选择。
func TestAuditMasksMfaRequests(t *testing.T) {
	t.Parallel()
	recordable := map[string]bool{"ConfirmPasskeyRegistrationRequest.name": true, "RemovePasskeyRequest.id": true}
	svc := v1.File_system_v1_mfa_proto.Services().ByName("MfaService")
	if svc == nil {
		t.Fatal("MfaService not found")
	}
	checked := 0
	for i := range svc.Methods().Len() {
		in := svc.Methods().Get(i).Input()
		for j := range in.Fields().Len() {
			fd := in.Fields().Get(j)
			if fd.Kind() != protoreflect.StringKind {
				t.Errorf("%s.%s: non-string request field, decide whether it may be recorded", in.Name(), fd.Name())
				continue
			}
			checked++
			key := string(in.Name()) + "." + string(fd.Name())
			if auditSecret(fd) == recordable[key] {
				t.Errorf("%s: masked=%v, want %v", key, auditSecret(fd), !recordable[key])
			}
		}
	}
	if checked == 0 {
		t.Fatal("no request fields checked")
	}
	// 同名字段在别的接口里是业务字段，不受影响。
	if fd := (&v1.CreateDeptRequest{}).ProtoReflect().Descriptor().Fields().ByName("code"); fd == nil || auditSecret(fd) {
		t.Errorf("CreateDeptRequest.code must stay recordable (fd=%v)", fd)
	}
}
